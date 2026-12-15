"""DAG Airflow : nettoyage du CSV, insertion dans MongoDB, puis contrôle qualité.

Deux tâches enchaînées : clean_and_load >> check_data
Déclenchement manuel (schedule=None).
"""

from datetime import datetime

from airflow import DAG

# Airflow 3 a déplacé les opérateurs classiques dans le provider "standard".
# Ce double import garde le DAG compatible avec Airflow 2 et 3.
try:
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:  # Airflow 2.x
    from airflow.operators.python import PythonOperator

import data_processing

with DAG(
    dag_id="simple_harassment_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule=None,  # déclenchement manuel uniquement
    catchup=False,
    tags=["pfe", "harassment"],
) as dag:

    # 1. Nettoie le CSV et remplit MongoDB.
    clean_and_load = PythonOperator(
        task_id="clean_and_load",
        python_callable=data_processing.main,
    )

    # 2. Vérifie que le chargement est exploitable (sinon la tâche échoue).
    check_data = PythonOperator(
        task_id="check_data",
        python_callable=data_processing.verify,
    )

    clean_and_load >> check_data
