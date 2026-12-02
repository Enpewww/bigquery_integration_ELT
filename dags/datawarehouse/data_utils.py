import logging
import os
from pathlib import Path
from google.cloud import bigquery

logger = logging.getLogger(__name__)
SQL_DIR = Path(__file__).resolve().parents[2] / "include" / "sql_files"


def get_bq_client():
    """Return an authenticated BigQuery client."""
    try:
        project_id = os.getenv("GCP_PROJECT_ID")
        location = os.getenv("BQ_LOCATION")
        return bigquery.Client(project=project_id, location=location)
    except Exception as e:
        logger.error(f"Error creating BigQuery client: {e}")
        raise


def get_table_schema(dataset_id):
    """Return the BigQuery SchemaField list for staging or core."""
    if dataset_id == os.getenv("BQ_STAGING_DATASET"):
        return [
            bigquery.SchemaField("Video_Id", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("Video_Title", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("Upload_Date", "TIMESTAMP", mode="REQUIRED"),
            bigquery.SchemaField("Duration", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("Video_Views", "INT64", mode="NULLABLE"),
            bigquery.SchemaField("Likes_Count", "INT64", mode="NULLABLE"),
            bigquery.SchemaField("Comments_Count", "INT64", mode="NULLABLE"),
        ]

    return [
        bigquery.SchemaField("Video_Id", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("Video_Title", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("Upload_Date", "TIMESTAMP", mode="REQUIRED"),
        bigquery.SchemaField("Duration", "TIME", mode="REQUIRED"),
        bigquery.SchemaField("Video_Type", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("Video_Views", "INT64", mode="NULLABLE"),
        bigquery.SchemaField("Likes_Count", "INT64", mode="NULLABLE"),
        bigquery.SchemaField("Comments_Count", "INT64", mode="NULLABLE"),
    ]


def render_sql_file(client, filename):
    """Load and substitute placeholders in a SQL file from include/sql_files/."""
    sql = (SQL_DIR / filename).read_text(encoding="utf-8")
    replacements = {
        "{project_id}": client.project,
        "{location}": os.getenv("BQ_LOCATION"),
        "{staging_dataset}": os.getenv("BQ_STAGING_DATASET"),
        "{core_dataset}": os.getenv("BQ_CORE_DATASET"),
        "{table}": os.getenv("BQ_TABLE"),
    }
    for placeholder, value in replacements.items():
        sql = sql.replace(placeholder, value)
    return sql


def run_sql_file(client, filename):
    """Render and execute a SQL file from include/sql_files/ in BigQuery."""
    try:
        sql = render_sql_file(client, filename)
        client.query(sql).result()
        logger.info(f"Executed BigQuery SQL file: {filename}")
    except Exception as e:
        logger.error(f"Error executing SQL file '{filename}': {e}")
        raise


def create_tables(client):
    """Ensure staging and core BigQuery datasets and tables exist."""
    run_sql_file(client, "create_tables.sql")
