"""
DAG : ecommerce_sales_pipeline
Dataset : Online Retail (UCI) - transactions e-commerce UK
Pipeline : FileSensor → Qualité → Branch → KPIs → MongoDB → Rapport
"""

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.trigger_rule import TriggerRule
from datetime import datetime, timedelta
import csv
import os

DATA_FILE  = "/opt/airflow/data/dataset.csv"
ERROR_FILE = "/opt/airflow/data/errors.csv"

default_args = {
    "owner"          : "airflow",
    "retries"        : 1,
    "retry_delay"    : timedelta(minutes=2),
    "start_date"     : datetime(2026, 1, 1),
    "email_on_failure": False,
}

dag = DAG(
    dag_id="ecommerce_sales_pipeline",
    default_args=default_args,
    description="Pipeline ETL Online Retail : validation, KPIs, MongoDB",
    schedule_interval="@daily",
    catchup=False,
    tags=["ecommerce", "etl", "mongodb", "online-retail"],
)

# ─── 1. ATTENDRE LE FICHIER ──────────────────────────────────────────────────
wait_for_file = FileSensor(
    task_id="wait_for_file",
    filepath=DATA_FILE,
    poke_interval=10,
    timeout=60,
    mode="poke",
    dag=dag,
)

# ─── 2. VÉRIFIER FICHIER ─────────────────────────────────────────────────────
def check_file(**kwargs):
    if not os.path.exists(DATA_FILE):
        raise FileNotFoundError(f"Fichier introuvable : {DATA_FILE}")
    if os.path.getsize(DATA_FILE) == 0:
        raise ValueError("Le fichier est vide — arrêt du pipeline.")
    print(f"✅ Fichier OK : {DATA_FILE}")

check_file_task = PythonOperator(
    task_id="check_file",
    python_callable=check_file,
    provide_context=True,
    dag=dag,
)

# ─── 3. CONTRÔLE QUALITÉ ─────────────────────────────────────────────────────
def quality_check(**kwargs):
    valid_rows, invalid_rows = [], []

    with open(DATA_FILE, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            try:
                invoice_no = int(row["InvoiceNo"])
                quantity   = float(row["Quantity"])
                unit_price = float(row["UnitPrice"])
                montant    = float(row["Montant"])

                if invoice_no <= 0 or quantity <= 0 or unit_price < 0 or montant < 0:
                    row["error"] = "Valeur négative ou nulle détectée"
                    invalid_rows.append(row)
                else:
                    valid_rows.append(row)
            except (ValueError, KeyError) as e:
                row["error"] = str(e)
                invalid_rows.append(row)

    # Isoler les lignes invalides
    if invalid_rows:
        fieldnames = list(invalid_rows[0].keys())
        with open(ERROR_FILE, "w", newline="", encoding="utf-8") as ef:
            writer = csv.DictWriter(ef, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(invalid_rows)
        print(f"⚠️  {len(invalid_rows)} lignes invalides → {ERROR_FILE}")

    print(f"✅ Qualité : {len(valid_rows)} valides | {len(invalid_rows)} rejetées")
    kwargs["ti"].xcom_push(key="valid_rows",    value=valid_rows)
    kwargs["ti"].xcom_push(key="valid_count",   value=len(valid_rows))
    kwargs["ti"].xcom_push(key="invalid_count", value=len(invalid_rows))

quality_task = PythonOperator(
    task_id="quality_check",
    python_callable=quality_check,
    provide_context=True,
    dag=dag,
)

# ─── 4. BRANCH ───────────────────────────────────────────────────────────────
def decide_branch(**kwargs):
    valid_count = kwargs["ti"].xcom_pull(key="valid_count", task_ids="quality_check")
    return "load_data" if valid_count and valid_count > 0 else "stop_pipeline"

branch_task = BranchPythonOperator(
    task_id="branch_quality",
    python_callable=decide_branch,
    provide_context=True,
    dag=dag,
)

stop_task = DummyOperator(task_id="stop_pipeline", dag=dag)

# ─── 5. CHARGER DONNÉES ──────────────────────────────────────────────────────
def load_data(**kwargs):
    rows = kwargs["ti"].xcom_pull(key="valid_rows", task_ids="quality_check")
    print(f"✅ {len(rows)} lignes chargées")
    kwargs["ti"].xcom_push(key="data", value=rows)

load_task = PythonOperator(
    task_id="load_data",
    python_callable=load_data,
    provide_context=True,
    dag=dag,
)

# ─── 6. CALCUL KPIs ──────────────────────────────────────────────────────────
def compute_kpis(**kwargs):
    rows = kwargs["ti"].xcom_pull(key="data", task_ids="load_data")

    nb_commandes     = len(rows)
    nb_clients       = len(set(r["CustomerID"] for r in rows))
    chiffre_affaires = sum(float(r["Montant"]) for r in rows)
    panier_moyen     = round(chiffre_affaires / nb_commandes, 2) if nb_commandes else 0

    # Top 10 produits
    produit_rev = {}
    for r in rows:
        p = r["Description"]
        produit_rev[p] = produit_rev.get(p, 0) + float(r["Montant"])
    top_products = sorted(produit_rev.items(), key=lambda x: x[1], reverse=True)[:10]
    top_products = [{"produit": p, "revenue": round(v, 2)} for p, v in top_products]

    # CA par pays (= région)
    ca_pays = {}
    for r in rows:
        pays = r["Country"]
        ca_pays[pays] = ca_pays.get(pays, 0) + float(r["Montant"])
    region_metrics = [{"region": k, "revenue": round(v, 2)} for k, v in sorted(ca_pays.items(), key=lambda x: x[1], reverse=True)]

    # Ventes par mois
    ventes_mois = {}
    for r in rows:
        mois = r["InvoiceDate"][:7]
        ventes_mois[mois] = ventes_mois.get(mois, 0) + float(r["Montant"])

    kpis = {
        "nb_commandes"    : nb_commandes,
        "nb_clients"      : nb_clients,
        "chiffre_affaires": round(chiffre_affaires, 2),
        "panier_moyen"    : panier_moyen,
        "top_products"    : top_products,
        "region_metrics"  : region_metrics,
        "ventes_par_mois" : ventes_mois,
    }

    print(f"✅ KPIs : CA={chiffre_affaires:.2f}€ | {nb_commandes} commandes | {nb_clients} clients")
    kwargs["ti"].xcom_push(key="kpis", value=kpis)

kpi_task = PythonOperator(
    task_id="compute_kpis",
    python_callable=compute_kpis,
    provide_context=True,
    dag=dag,
)

# ─── 7. STOCKAGE MONGODB ─────────────────────────────────────────────────────
def store_mongodb(**kwargs):
    from pymongo import MongoClient

    kpis          = kwargs["ti"].xcom_pull(key="kpis",          task_ids="compute_kpis")
    valid_count   = kwargs["ti"].xcom_pull(key="valid_count",   task_ids="quality_check")
    invalid_count = kwargs["ti"].xcom_pull(key="invalid_count", task_ids="quality_check")

    client = MongoClient("mongodb://admin:admin123@mongodb:27017/")
    db     = client["ecommerce_analytics"]
    col    = db["sales_metrics"]

    status = "success" if invalid_count == 0 else "partial"

    document = {
        "execution_date" : datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "dag_id"         : "ecommerce_sales_pipeline",
        "dataset"        : "online_retail_uci",
        "source_file"    : "dataset.csv",
        "status"         : status,
        "global_metrics" : {
            "nb_commandes"    : kpis["nb_commandes"],
            "nb_clients"      : kpis["nb_clients"],
            "chiffre_affaires": kpis["chiffre_affaires"],
            "panier_moyen"    : kpis["panier_moyen"],
        },
        "top_products"   : kpis["top_products"],
        "region_metrics" : kpis["region_metrics"],
        "ventes_par_mois": kpis["ventes_par_mois"],
        "quality"        : {
            "valid_rows"  : valid_count,
            "invalid_rows": invalid_count,
            "error_file"  : "errors.csv" if invalid_count > 0 else None,
        },
    }

    col.insert_one(document)
    print(f"✅ Données stockées dans ecommerce_analytics.sales_metrics (status={status})")

mongo_task = PythonOperator(
    task_id="store_mongodb",
    python_callable=store_mongodb,
    provide_context=True,
    trigger_rule=TriggerRule.ALL_SUCCESS,
    dag=dag,
)

# ─── 8. RAPPORT FINAL ────────────────────────────────────────────────────────
def generate_report(**kwargs):
    kpis = kwargs["ti"].xcom_pull(key="kpis", task_ids="compute_kpis")
    print("=" * 55)
    print("      RAPPORT FINAL — ONLINE RETAIL PIPELINE")
    print("=" * 55)
    print(f"  Commandes totales  : {kpis['nb_commandes']}")
    print(f"  Clients uniques    : {kpis['nb_clients']}")
    print(f"  Chiffre d'affaires : {kpis['chiffre_affaires']} €")
    print(f"  Panier moyen       : {kpis['panier_moyen']} €")
    print(f"\n  Top 3 produits :")
    for i, p in enumerate(kpis["top_products"][:3], 1):
        print(f"    {i}. {p['produit']} — {p['revenue']} €")
    print(f"\n  Top 3 pays :")
    for i, r in enumerate(kpis["region_metrics"][:3], 1):
        print(f"    {i}. {r['region']} — {r['revenue']} €")
    print("=" * 55)

report_task = PythonOperator(
    task_id="generate_report",
    python_callable=generate_report,
    provide_context=True,
    trigger_rule=TriggerRule.ALL_SUCCESS,
    dag=dag,
)

# ─── PIPELINE ────────────────────────────────────────────────────────────────
wait_for_file >> check_file_task >> quality_task >> branch_task
branch_task >> [load_task, stop_task]
load_task >> kpi_task >> mongo_task >> report_task
