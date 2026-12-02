import logging
import os
from airflow.decorators import task
from datawarehouse.data_loading import load_data
from datawarehouse.data_modification import load_rows, merge_core
from datawarehouse.data_utils import create_tables, get_bq_client

logger = logging.getLogger(__name__)


def _to_int(value):
    return int(value) if value is not None else None


def _format_staging_rows(raw_rows):
    return [
        {
            "Video_Id": row["video_id"],
            "Video_Title": row["title"],
            "Upload_Date": row["published_at"],
            "Duration": row["duration"],
            "Video_Views": _to_int(row.get("views_count")),
            "Likes_Count": _to_int(row.get("likes_count")),
            "Comments_Count": _to_int(row.get("comments_count")),
        }
        for row in raw_rows
    ]


@task
def staging_table():
    schema = os.getenv("BQ_STAGING_DATASET")
    table = os.getenv("BQ_TABLE")

    try:
        client = get_bq_client()
        yt_data = load_data()

        create_tables(client)
        load_rows(client, schema, _format_staging_rows(yt_data))

        logger.info(f"Staging table '{schema}.{table}' updated successfully.")
    except Exception as e:
        logger.error(f"Error updating staging table '{schema}.{table}': {e}")
        raise


@task
def core_table():
    schema = os.getenv("BQ_CORE_DATASET")
    table = os.getenv("BQ_TABLE")

    try:
        client = get_bq_client()

        create_tables(client)
        merge_core(client)

        logger.info(f"Core table '{schema}.{table}' updated successfully.")
    except Exception as e:
        logger.error(f"Error updating Core table '{schema}.{table}': {e}")
        raise
