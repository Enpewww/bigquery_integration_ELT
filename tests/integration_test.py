import requests
import pytest


def test_youtube_api_response(airflow_variable):
    api_key = airflow_variable("api_key")
    channel_handle = airflow_variable("channel_handle")

    url = f"https://youtube.googleapis.com/youtube/v3/channels?part=contentDetails&forHandle={channel_handle}&key={api_key}"

    try:
        response = requests.get(url)
        assert response.status_code == 200
    except requests.RequestException as e:
        pytest.fail(f"Request to Youtube API failed: {e}")


def test_real_bigquery_connection(real_bigquery_client):
    try:
        result = list(real_bigquery_client.query("SELECT 1").result())
        assert result[0][0] == 1
    except Exception as e:
        pytest.fail(f"BigQuery query failed: {e}")
