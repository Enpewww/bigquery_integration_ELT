def test_api_key(api_key):
    assert api_key == "MOCK_KEY1234"


def test_channel(channel_handle):
    assert channel_handle == "STATSQUEST"


def test_bigquery_env(mock_bigquery_env):
    assert mock_bigquery_env["project_id"] == "mock-gcp-project"
    assert mock_bigquery_env["bucket"] == "mock-yt-landing"
    assert mock_bigquery_env["location"] == "asia-southeast2"
    assert mock_bigquery_env["staging_dataset"] == "staging"
    assert mock_bigquery_env["core_dataset"] == "core"
    assert mock_bigquery_env["table"] == "yt_api"
    assert mock_bigquery_env["credentials"] == "/opt/airflow/secrets/gcp-key.json"


def test_dag_integrity(dagbag):
    # 1 Rule Test
    assert dagbag.import_errors == {}, f"Import error found as: {dagbag.import_errors}"

    # 2 Rule Test
    expected_dag_ids = ["produce_json", "update_db", "data_quality"]
    loaded_dag_ids = list(dagbag.dags.keys())

    for dag_id in expected_dag_ids:
        assert dag_id in loaded_dag_ids, f"DAG {dag_id} is missing."

    # 3 Rule Test
    assert dagbag.size() == 3

    # 4 Rule Test
    expected_task_counts = {
        "produce_json": 5,
        "update_db": 3,
        "data_quality": 2,
    }
    for dag_id, dag in dagbag.dags.items():
        expected_count = expected_task_counts[dag_id]
        actual_count = len(dag.tasks)
        assert expected_count == actual_count, (
            f"DAG {dag_id} has {actual_count} tasks, expected {expected_count}."
        )
