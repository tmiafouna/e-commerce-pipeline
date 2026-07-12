from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import random

# ─── CONFIGURATION ──────────────────────────────────────────────────────────
default_args = {
    "owner"       : "airflow",
    "retries"     : 1,
    "retry_delay" : timedelta(minutes=2),
    "start_date"  : datetime(2024, 1, 1),
}

dag = DAG(
    dag_id="ecommerce_pipeline",
    default_args=default_args,
    description="Pipeline ETL e-commerce : Extract → Transform → Load",
    schedule_interval="@daily",
    catchup=False,
)

# ─── TÂCHE 1 : EXTRACTION ───────────────────────────────────────────────────
def task_extract(**kwargs):
    produits = ["Laptop", "Phone", "Tablet", "Headphones", "Camera"]
    clients  = ["Alice", "Bob", "Charlie", "Diana", "Eve"]

    commandes = []
    for i in range(1, 11):
        commandes.append({
            "order_id" : i,
            "client"   : random.choice(clients),
            "produit"  : random.choice(produits),
            "quantite" : random.randint(1, 5),
            "prix"     : round(random.uniform(50, 1500), 2),
            "date"     : datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "statut"   : random.choice(["en attente", "expédié", "livré"])
        })

    kwargs["ti"].xcom_push(key="raw_data", value=commandes)
    print(f"✅ Extraction : {len(commandes)} commandes récupérées")

# ─── TÂCHE 2 : TRANSFORMATION ───────────────────────────────────────────────
def task_transform(**kwargs):
    raw = kwargs["ti"].xcom_pull(key="raw_data", task_ids="extract")
    for c in raw:
        c["total"]  = round(c["prix"] * c["quantite"], 2)
        c["statut"] = c["statut"].upper()
    kwargs["ti"].xcom_push(key="processed_data", value=raw)
    print(f"✅ Transformation : {len(raw)} commandes transformées")

# ─── TÂCHE 3 : CHARGEMENT MONGODB ───────────────────────────────────────────
def task_load(**kwargs):
    from pymongo import MongoClient
    data = kwargs["ti"].xcom_pull(key="processed_data", task_ids="transform")
    client = MongoClient("mongodb://admin:admin123@mongodb:27017/")
    db = client["ecommerce"]
    db["orders"].delete_many({})
    db["orders"].insert_many(data)
    print(f"✅ {len(data)} commandes insérées dans MongoDB")

# ─── PIPELINE ───────────────────────────────────────────────────────────────
extract_task = PythonOperator(task_id="extract", python_callable=task_extract, provide_context=True, dag=dag)
transform_task = PythonOperator(task_id="transform", python_callable=task_transform, provide_context=True, dag=dag)
load_task = PythonOperator(task_id="load", python_callable=task_load, provide_context=True, dag=dag)

extract_task >> transform_task >> load_task
