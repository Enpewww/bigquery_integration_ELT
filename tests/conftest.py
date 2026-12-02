import os
import pytest
from unittest import mock
from airflow.models import Variable, DagBag
from google.cloud import bigquery


@pytest.fixture
def api_key():
    with mock.patch.dict("os.environ", AIRFLOW_VAR_API_KEY="MOCK_KEY1234"):
        yield Variable.get("API_KEY")


@pytest.fixture
def channel_handle():
    with mock.patch.dict("os.environ", AIRFLOW_VAR_CHANNEL_HANDLE="STATSQUEST"):
        yield Variable.get("CHANNEL_HANDLE")


@pytest.fixture
def mock_bigquery_env():
    env_vars = {
        "GCP_PROJECT_ID": "mock-gcp-project",
        "GCS_BUCKET": "mock-yt-landing",
        "BQ_LOCATION": "asia-southeast2",
        "BQ_STAGING_DATASET": "staging",
        "BQ_CORE_DATASET": "core",
        "BQ_TABLE": "yt_api",
        "GOOGLE_APPLICATION_CREDENTIALS": "/opt/airflow/secrets/gcp-key.json",
    }
    with mock.patch.dict("os.environ", env_vars):
        yield {
            "project_id": os.getenv("GCP_PROJECT_ID"),
            "bucket": os.getenv("GCS_BUCKET"),
            "location": os.getenv("BQ_LOCATION"),
            "staging_dataset": os.getenv("BQ_STAGING_DATASET"),
            "core_dataset": os.getenv("BQ_CORE_DATASET"),
            "table": os.getenv("BQ_TABLE"),
            "credentials": os.getenv("GOOGLE_APPLICATION_CREDENTIALS"),
        }


@pytest.fixture()
def dagbag():
    yield DagBag()


@pytest.fixture()
def airflow_variable():
    def get_airflow_variable(variable_name):
        env_var = f"AIRFLOW_VAR_{variable_name.upper()}"
        return os.getenv(env_var)

    return get_airflow_variable


@pytest.fixture
def real_bigquery_client():
    project_id = os.getenv("GCP_PROJECT_ID")
    location = os.getenv("BQ_LOCATION")

    try:
        client = bigquery.Client(project=project_id, location=location)
        yield client
    except Exception as e:
        pytest.fail(f"Failed to initialize BigQuery client: {e}")
