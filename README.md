# Pipeline E-Commerce — Data Engineering

Industrialisation d'un pipeline de données e-commerce avec Git, Jenkins, Airflow et MongoDB.

## Dataset

**Online Retail Dataset** (UCI Machine Learning Repository)  
Source : https://archive.ics.uci.edu/dataset/352/online+retail  
Transactions réelles de ventes en ligne (UK), avec produits, quantités, prix et pays.

## Architecture

```
GitHub → Jenkins → Airflow → MongoDB
                     |
              FileSensor → Qualité → Branch
                                      |
                              Load → KPIs → MongoDB → Rapport
```

## Technologies

| Outil | Rôle |
|---|---|
| Git / GitHub | Versionnement du code |
| Jenkins | CI/CD : tests, validation, déploiement |
| Apache Airflow 2.7 | Orchestration du pipeline ETL |
| MongoDB 6.0 | Stockage des métriques |
| Docker Compose | Conteneurisation |
| Python 3.8 | Scripts ETL et tests |

## Structure du projet

```
e-commerce-pipeline/
├── dags/
│   └── ecommerce_sales_pipeline.py
├── scripts/
│   ├── etl.py
│   └── check_mongodb.py
├── tests/
│   └── test_pipeline.py
├── data/
│   └── dataset.csv
├── docker/
├── Jenkinsfile
├── docker-compose.yml
├── requirements.txt
└── README.md
```

## Lancer le projet

```bash
# 1. Cloner le repo
git clone https://github.com/tmiafouna/e-commerce-pipeline.git
cd e-commerce-pipeline

# 2. Lancer les services
docker-compose up -d

# 3. Accéder à Airflow : http://localhost:8080 (admin / admin)

# 4. Lancer les tests
pip install -r requirements.txt
pytest tests/ -v

# 5. Vérifier MongoDB
python scripts/check_mongodb.py
```

## DAG : ecommerce_sales_pipeline

1. **wait_for_file** — FileSensor
2. **check_file** — vérifie existence et taille
3. **quality_check** — rejette les lignes invalides
4. **branch_quality** — BranchPythonOperator
5. **load_data** — charge les données valides
6. **compute_kpis** — calcule les indicateurs
7. **store_mongodb** — stocke dans MongoDB
8. **generate_report** — rapport final

## Indicateurs

- Nombre de commandes et clients
- Chiffre d'affaires total et panier moyen
- Top 10 produits
- CA par pays
- Évolution mensuelle des ventes
- Lignes valides / invalides

## MongoDB

- Base : `ecommerce_analytics`
- Collection : `sales_metrics`
- Statuts : `success`, `partial`, `failed`

## Branches Git

- `main` : version stable
- `develop` : développement
