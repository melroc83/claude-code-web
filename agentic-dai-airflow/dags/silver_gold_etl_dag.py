from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import os
from google.cloud import bigquery
import json

AIRFLOW_BASE_PATH =  "/home/airflow/gcs/data/"

with open(f"{AIRFLOW_BASE_PATH}configuration.json") as conf_file:
    config = json.load(conf_file)
    PROJECT_ID = config["project_id"]
    SILVER_DATASET_ID = config["silver_dataset_id"]
    GOLD_DATASET_ID = config["gold_dataset_id"]
    SQL_QUERIES_FOLDER = config["sql_queries_folder"]
    SILVER_QUERIES_SUBFOLDER = config["silver_queries_subfolder"]
    GOLD_QUERIES_SUBFOLDER = config["gold_queries_subfolder"]
    UTILITY_DATASET = config["utility_dataset"]
    STATUS_TABLE_ID = config["status_table_id"]
    UTILITY_QUERIES_SUBFOLDER = config["utility_queries_subfolder"]


def update_status_table(task_id, status, depends_by=[], task_dt=datetime.now().isoformat()):
    client = bigquery.Client()

    rows_to_insert = [
        {
            'task_id': task_id,
            'status': status,
            'depends_by': depends_by,
            'task_dt': task_dt
        }
    ]
    table_id = f"{UTILITY_DATASET}.{STATUS_TABLE_ID}"

    errors = client.insert_rows_json(table_id, rows_to_insert)

    if errors:
        print(f"Errors during {table_id} update: {errors}")
    else:
        print(f"{table_id} successfully updated")


def read_and_execute_queries_from_gcs(relative_folder_path, dataset):
    """
    Read file .bqsql and update BigQuery tables.

    :param relative_folder_path: Path with .bqsql files
    :param dataset: BigQuery datasetId
    """

    # Absolute path in file system Composer
    folder_path = os.path.join(AIRFLOW_BASE_PATH, relative_folder_path)

    client = bigquery.Client()

    for file_name in os.listdir(folder_path):
        if file_name.endswith(".bqsql"):
            table_name = file_name.replace(".bqsql", "")
            table_id = f"{client.project}.{dataset}.{table_name}"

            with open(os.path.join(folder_path, file_name), "r") as sql_file:
                query = sql_file.read()

            job_config = bigquery.QueryJobConfig(
                destination=table_id,
                write_disposition="WRITE_TRUNCATE"
            )

            query_job = client.query(query, job_config=job_config)
            query_job.result()
            print(f"Table: {table_id} - updated successfully.")



default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 2,
}

# Dag definition
dag = DAG(
    "silver_and_gold_etl_pipeline",
    default_args=default_args,
    description="ETL pipeline to write on SILVER and GOLD layer in BigQuery",
    schedule_interval="30 0 * * *",   # Every day at 00:30
    start_date=datetime(2025, 1, 1),
    catchup=False,
)

silver_task = PythonOperator(
    task_id="update_silver_tables",
    python_callable=read_and_execute_queries_from_gcs,
    op_kwargs={
        "relative_folder_path": f"{SQL_QUERIES_FOLDER}{SILVER_QUERIES_SUBFOLDER}",
        "dataset": SILVER_DATASET_ID,
    },
    dag=dag,
)



gold_task = PythonOperator(
    task_id="update_gold_tables",
    python_callable=read_and_execute_queries_from_gcs,
    op_kwargs={
        "relative_folder_path": f"{SQL_QUERIES_FOLDER}{GOLD_QUERIES_SUBFOLDER}",
        "dataset": GOLD_DATASET_ID,
    },
    dag=dag,
)


garbage_table_task = PythonOperator(
    task_id="update_garbage_table",
    python_callable=read_and_execute_queries_from_gcs,
    op_kwargs={
        "relative_folder_path": f"{SQL_QUERIES_FOLDER}{UTILITY_QUERIES_SUBFOLDER}",
        "dataset": UTILITY_DATASET,
    },
    dag=dag,
)


silver_starting_status_task = PythonOperator(
    task_id='silver_starting_status',
    python_callable=update_status_table,
    op_kwargs={
        'task_id': 'silver_update',
        'status': 'STARTING',
        'depends_by': [],
        'task_dt': datetime.now().isoformat()
    },
    dag=dag,
)

gold_starting_status_task = PythonOperator(
    task_id='gold_starting_status',
    python_callable=update_status_table,
    op_kwargs={
        'task_id': 'gold_update',
        'status': 'STARTING',
        'depends_by': ["silver_update"],
        'task_dt': datetime.now().isoformat()
    },
    dag=dag,
)

silver_completed_status_task = PythonOperator(
    task_id='silver_completed_status',
    python_callable=update_status_table,
    op_kwargs={
        'task_id': 'silver_update',
        'status': 'COMPLETED',
        'depends_by': [],
        'task_dt': datetime.now().isoformat()
    },
    dag=dag,
)

gold_completed_status_task = PythonOperator(
    task_id='gold_completed_status',
    python_callable=update_status_table,
    op_kwargs={
        'task_id': 'gold_update',
        'status': 'COMPLETED',
        'depends_by': ["silver_update"],
        'task_dt': datetime.now().isoformat()
    },
    dag=dag,
)


silver_starting_status_task >> silver_task >> garbage_table_task >> silver_completed_status_task >> gold_starting_status_task >> gold_task >> gold_completed_status_task
