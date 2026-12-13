"""Export today's active Data Engineer offers from BigQuery to Google Sheets."""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta

import pendulum
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator

from alerts import notify_failure

log = logging.getLogger(__name__)

BQ_PROJECT = "basic-decoder-415403"
BQ_DATASET = "french_it_jobs"
SHEETS_SCOPE = "https://www.googleapis.com/auth/spreadsheets"
SHEET_HEADERS = [
    "title",
    "company_name",
    "commune_name",
    "region_name",
    "contract_type",
    "experience_label",
    "experience_group",
    "salary_text",
    "description",
    "date_created",
    "date_updated",
]


def _export_daily_data_engineer_jobs() -> None:
    """Append today's active Data Engineer offers to the target worksheet.

    `date_key_created` is a DATE in the mart.  The Paris time zone keeps the
    report date aligned with the French job market instead of BigQuery's UTC
    default. The header is only added when the worksheet is empty.
    """
    from google.cloud import bigquery
    import google.auth
    from googleapiclient.discovery import build

    spreadsheet_id = os.getenv("GOOGLE_SHEET_ID", "15rs8Gh5TmhkHnyUYglYafZLHzSkowKZdGTKA6uSeHsQ")
    worksheet_name = os.getenv("GOOGLE_SHEET_TAB", "daily_data_engineer_jobs")
    project = os.getenv("BQ_PROJECT", BQ_PROJECT)
    dataset = os.getenv("BQ_DATASET", BQ_DATASET)

    if not spreadsheet_id:
        raise AirflowException(
            "GOOGLE_SHEET_ID is required. Set it in .env to the ID from the "
            "target Google Sheets URL."
        )

    client = bigquery.Client(project=project)
    query = f"""
        SELECT
            f.title,
            c.company_name,
            l.commune_name,
            l.region_name,
            f.contract_type,
            f.experience_label,
            f.experience_group,
            f.salary_text,
            f.description,
            f.date_created,
            f.date_updated
        FROM `{project}.{dataset}.fact_job_offers` AS f
        JOIN `{project}.{dataset}.dim_rome` AS r
          ON f.rome_key = r.rome_key
        JOIN `{project}.{dataset}.dim_company` AS c
          ON f.company_key = c.company_key
        JOIN `{project}.{dataset}.dim_location` AS l
          ON f.location_key = l.location_key
        WHERE LOWER(r.rome_label) = 'data engineer'
          AND f.is_active = TRUE
          AND f.date_key_created = CURRENT_DATE('Europe/Paris')
          AND f.experience_group = 'Entry Level (0-6 months)'
        ORDER BY f.date_created DESC, f.title
    """
    rows = [
        ["" if value is None else str(value) for value in row.values()]
        for row in client.query(query).result()
    ]

    credentials, _ = google.auth.default(scopes=[SHEETS_SCOPE])
    sheets = build("sheets", "v4", credentials=credentials, cache_discovery=False)
    sheet_range = f"'{worksheet_name.replace("'", "''")}'!A:K"

    # The tab must already exist; this avoids silently exporting to an
    # unexpected spreadsheet or creating a typo-named worksheet.
    existing_values = sheets.spreadsheets().values().get(
        spreadsheetId=spreadsheet_id,
        range=f"'{worksheet_name.replace("'", "''")}'!A1",
    ).execute().get("values", [])
    values_to_append = ([SHEET_HEADERS] if not existing_values else []) + rows

    if not values_to_append:
        log.info("No Data Engineer offers created today; nothing to append.")
        return

    sheets.spreadsheets().values().append(
        spreadsheetId=spreadsheet_id,
        range=sheet_range,
        valueInputOption="RAW",
        insertDataOption="INSERT_ROWS",
        body={"values": values_to_append},
    ).execute()

    log.info(
        "Exported %d active Data Engineer offer(s) created today to %s/%s.",
        len(rows),
        spreadsheet_id,
        worksheet_name,
    )


with DAG(
    dag_id="dag_export_daily_data_engineer_jobs",
    description="Export today's active Data Engineer jobs from BigQuery to Google Sheets.",
    schedule="55 19 * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="Europe/Paris"),
    catchup=False,
    max_active_runs=1,
    tags=["export", "google-sheets", "daily"],
    default_args={
        "owner": "data-engineering",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(minutes=15),
        "on_failure_callback": notify_failure,
    },
) as dag:
    PythonOperator(
        task_id="export_daily_data_engineer_jobs",
        python_callable=_export_daily_data_engineer_jobs,
        doc_md=(
            "Query active Data Engineer jobs created today and append them to "
            "the configured Google Sheets worksheet."
        ),
    )
