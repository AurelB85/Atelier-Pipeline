from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import sys

sys.path.append('/opt/airflow/scripts')
from ingest_velib import ingest
from transform_velib import transform_and_load # Nouvelle importation

with DAG(
    'pipeline_velib_paris',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@hourly',
    catchup=False
) as dag:

    task_ingest = PythonOperator(
        task_id='api_to_minio',
        python_callable=ingest
    )

    task_transform = PythonOperator(
        task_id='minio_to_postgres',
        python_callable=transform_and_load
    )

    # On lie les deux : d'abord l'ingestion, puis la transformation
    task_ingest >> task_transform
