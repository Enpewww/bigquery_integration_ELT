import logging
import os
from google.cloud import bigquery
from datawarehouse.data_utils import get_table_schema, run_sql_file

logger = logging.getLogger(__name__)


def load_rows(client, dataset_id, rows):
    """Batch-load JSON rows into a BigQuery table using WRITE_TRUNCATE."""
    table = os.getenv("BQ_TABLE")
    if not rows:
        logger.warning(f"No rows to load into {dataset_id}.{table}.")
        return

    table_ref = f"{client.project}.{dataset_id}.{table}"
    job_config = bigquery.LoadJobConfig(
        schema=get_table_schema(dataset_id),
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
    )

    try:
        load_job = client.load_table_from_json(rows, table_ref, job_config=job_config)
        load_job.result()
        logger.info(f"Loaded {len(rows)} rows into {table_ref}.")
    except Exception as e:
        logger.error(f"Error loading rows into {table_ref}: {e}")
        raise


def merge_core(client):
    """Transform and merge staging rows into core via include/sql_files/merge_core.sql."""
    run_sql_file(client, "merge_core.sql")
