"""DAG Airflow : nettoyage du CSV + insertion dans MongoDB.

À copier dans le dossier dags/ d'Airflow. Déclenchement manuel.
"""

from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

import data_processing

with DAG(
    dag_id="simple_harassment_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule=None,  # déclenchement manuel uniquement
    catchup=False,
    tags=["pfe", "harassment"],
) as dag:

    clean_and_load = PythonOperator(
        task_id="clean_and_load",
        python_callable=data_processing.main,
    )
