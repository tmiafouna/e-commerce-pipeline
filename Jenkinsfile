pipeline {
    agent any

    environment {
        AIRFLOW_URL = "http://airflow:8080"
        DAG_ID      = "ecommerce_sales_pipeline"
    }

    stages {

        stage('Checkout') {
            steps {
                echo '📥 Récupération du code depuis Git...'
                checkout scm
            }
        }

        stage('Install dependencies') {
            steps {
                echo '📦 Installation des dépendances Python...'
                sh 'pip install -r requirements.txt --break-system-packages || pip install -r requirements.txt'
            }
        }

        stage('Run tests') {
            steps {
                echo '🧪 Exécution des tests unitaires...'
                sh 'python -m pytest tests/test_pipeline.py -v'
            }
        }

        stage('Validate DAG') {
            steps {
                echo '✅ Validation syntaxique du DAG Airflow...'
                sh 'python -m py_compile dags/ecommerce_sales_pipeline.py'
                echo 'DAG syntaxiquement valide.'
            }
        }

        stage('Deploy DAG') {
            steps {
                echo '🚀 Déploiement du DAG vers Airflow...'
                sh 'cp dags/ecommerce_sales_pipeline.py /opt/airflow/dags/ || echo "Copie manuelle requise"'
            }
        }

        stage('Trigger DAG') {
            steps {
                echo '▶️  Déclenchement du DAG Airflow...'
                sh '''
                    airflow dags trigger ${DAG_ID} || \
                    curl -X POST "${AIRFLOW_URL}/api/v1/dags/${DAG_ID}/dagRuns" \
                         -H "Content-Type: application/json" \
                         -u admin:admin \
                         -d "{}"
                '''
            }
        }

        stage('Verify MongoDB') {
            steps {
                echo '🔍 Vérification des données dans MongoDB...'
                sh 'python scripts/check_mongodb.py'
            }
        }
    }

    post {
        success {
            echo '✅ Pipeline Jenkins terminé avec succès !'
        }
        failure {
            echo '❌ Échec du pipeline Jenkins.'
        }
    }
}
