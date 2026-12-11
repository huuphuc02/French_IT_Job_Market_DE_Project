# airflow/dags/dag_data_freshness.py
from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator
from alerts import notify_failure

DATASET = "french_it_jobs"
MAX_LAG_HOURS = 12


def check_freshness():
    from google.cloud import bigquery

    client = bigquery.Client()   # GOOGLE_APPLICATION_CREDENTIALS of container
    sql = f"""
        SELECT TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(ts), MINUTE) AS minutes_since
        FROM (
          SELECT MAX(SAFE_CAST(ingested_at AS TIMESTAMP)) AS ts
          FROM `{client.project}.{DATASET}.stg_job_offers`
          UNION ALL
          SELECT MAX(SAFE_CAST(ingested_at AS TIMESTAMP))
          FROM `{client.project}.{DATASET}.stg_offer_expirations`
        )
    """
    client = bigquery.Client()
    location = client.get_dataset(f"{client.project}.{DATASET}").location
    minutes = list(client.query(sql, location=location).result())[0].minutes_since
    if minutes is None:
        raise AirflowException("There is no data in the staging table")

    print(f"Lastest data: {minutes} minutes ago")
    if minutes > MAX_LAG_HOURS * 60:
        raise AirflowException(
            f"Old data {minutes / 60:.1f} hours (threshold {MAX_LAG_HOURS} hours). "
            "Check kafka and spark"
        )


with DAG(
    dag_id="dag_data_freshness",
    start_date=datetime(2026, 1, 1),
    schedule="@hourly",
    catchup=False,
    default_args={"retries": 0, "retry_delay": timedelta(minutes=5),"on_failure_callback": notify_failure},
    tags=["quality"],
) as dag:
    PythonOperator(task_id="check_freshness", python_callable=check_freshness)