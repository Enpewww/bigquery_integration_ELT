# ELT pipeline data into BigQuery and Looker Studio for Visualization

A production-style **ELT (Extract–Load–Transform) data pipeline** that pulls video metadata from the YouTube Data API v3, lands it in Google Cloud Storage, loads it into a two-layer **BigQuery** warehouse (`staging` → `core`), validates it at every stage with automated data-quality checks, and serves it to a **Looker Studio** dashboard. Everything is orchestrated by Apache Airflow, containerized with Docker, and shipped through a GitHub Actions CI/CD pipeline.

---

## 1. Overview

This project (`de_datapipeline`) continuously tracks a YouTube channel's video catalog (views, likes, comments, duration, publish date, etc.), keeping a BigQuery warehouse in sync with the channel's current state, including inserts, updates, and deletions (videos removed or made private are also cleaned out of the tables).

The pipeline is built around **three chained Airflow DAGs**:

| DAG | Purpose | Trigger |
|---|---|---|
| `produce_json` | Calls the YouTube API, extracts video statistics, and saves them to a dated JSON file in Cloud Storage | Scheduled daily at `09:00` (Asia/Jakarta) |
| `update_db` | Loads the JSON file into a BigQuery `staging` table, then transforms/loads it into a `core` table | Triggered automatically by `produce_json` |
| `data_quality` | Runs Soda Core checks against the `staging` and `core` datasets | Triggered automatically by `update_db` |

## 2. Architecture & Data Flow

```mermaid
flowchart LR
    A[YouTube Data API v3] -->|channel handle to playlist to video IDs| B[Extract<br/>dags/api/stats_video.py]
    B -->|JSON file| C[(Cloud Storage bucket)]
    C -->|load job| D[(BigQuery<br/>staging.yt_api)]
    D -->|transform and load| E[(BigQuery<br/>core.yt_api)]
    D -.->|Soda scan| F[Data Quality: staging]
    E -.->|Soda scan| G[Data Quality: core]
    E --> H[Looker Studio dashboard]

    subgraph Airflow Orchestration
        B
        D
        E
        F
        G
    end
```

**Step-by-step flow**

1. **Extract**: `get_playlist_id()` resolves the channel's uploads playlist via its handle, `get_video_ids()` paginates through all videos in that playlist, and `extract_video_data()` fetches statistics (views, likes, comments, duration, title, publish date) for every video in batches of 50.
2. **Save**: `save_to_json()` writes the extracted records to `YT_data_API<YYYY-MM-DD>.json` and stores it in the Cloud Storage landing bucket.
3. **Load → Staging**: the JSON file is loaded into the BigQuery `staging.yt_api` table, which holds the raw ISO-8601 duration.
4. **Transform → Core**: the staging data is transformed (ISO-8601 durations parsed into `TIME`, each video classified as `Normal`, `Short`, or `Unavailable`) and upserted into `core.yt_api`. Videos no longer present in the source are removed.
5. **Validate**: `data_quality` runs [Soda Core](https://www.soda.io/core) checks (completeness, uniqueness, format, business-rule, and temporal validations) against both the `staging` and `core` datasets.
6. **Visualize**: Looker Studio reads the `core` layer to power the dashboard.

## 3. Tech Stack & Tools

| Category | Technology |
|---|---|
| **Orchestration** | Apache Airflow 2.9.2 (CeleryExecutor) |
| **Language** | Python 3.10 |
| **Data Warehouse** | Google BigQuery |
| **Landing Zone** | Google Cloud Storage |
| **Visualization** | Looker Studio |
| **Airflow Backend** | PostgreSQL 13 (Airflow metadata and Celery result backend) |
| **Task Queue / Broker** | Redis 7.2 |
| **Data Quality** | Soda Core (`soda-core-bigquery`) |
| **External API** | YouTube Data API v3 |
| **Testing** | Pytest 8.3.3 (unit, integration, and Airflow DAG/E2E tests) |
| **Containerization** | Docker & Docker Compose |
| **CI/CD** | GitHub Actions (build & push Docker image, run tests, run E2E DAG tests) |
| **Image Registry** | Docker Hub |
| **Cloud Auth** | GCP service account (JSON key, mounted read-only into the containers) |

## 4. Project Structure

```
de_datapipeline/
├── .github/workflows/
│   └── ci-cd_yt_elt.yaml        # CI/CD: build/push image, run unit/integration/E2E tests
├── dags/
│   ├── main.py                  # Defines the 3 DAGs: produce_json, update_db, data_quality
│   ├── api/
│   │   └── stats_video.py       # YouTube API extraction tasks
│   ├── datawarehouse/
│   │   ├── dwh.py               # staging_table() / core_table() task definitions (BigQuery)
│   │   ├── data_loading.py      # Reads the daily JSON extract
│   │   ├── data_modification.py # Row-level insert / update / delete logic
│   │   ├── data_transformation.py # Duration parsing & video-type classification
│   │   └── data_utils.py        # BigQuery client, dataset/table DDL helpers
│   └── dataquality/
│       └── soda.py              # Builds the Soda scan BashOperator task
├── data/                        # Temporary daily JSON extracts (YT_data_API<date>.json)
├── docker/postgres/
│   └── init-multiple-databases.sh # Bootstraps the Airflow Postgres databases/users on first run
├── docs/images/                 # README screenshots (Airflow runs, BigQuery ingestion result)
├── include/soda/
│   ├── configuration.yml        # Soda data source configuration (BigQuery)
│   ├── staging_checks.yml       # Data quality checks for the staging dataset
│   └── core_checks.yml          # Data quality checks for the core dataset
├── secrets/                     # GCP service account key (git-ignored, never commit)
├── tests/
│   ├── conftest.py              # Shared pytest fixtures (mocked & real connections)
│   ├── unit_test.py             # Variable/connection mocks + DAG integrity checks
│   └── integration_test.py      # Live YouTube API & BigQuery connectivity checks
├── docker-compose.yaml          # Airflow (webserver/scheduler/worker/init), Redis, Postgres
├── dockerfile                   # Custom Airflow image (installs requirements.txt)
├── requirements.txt             # soda-core-bigquery, pytest, Google Cloud client libraries
└── .gitignore
```

## 5. Data Model

Both datasets share the same core columns; `core` adds a derived `Video_Type` column.

**`staging.yt_api`**

| Column | Type |
|---|---|
| Video_Id | `STRING` (primary key, not enforced) |
| Video_Title | `STRING` |
| Upload_Date | `TIMESTAMP` |
| Duration | `STRING` (raw ISO-8601, e.g. `PT26M38S`) |
| Video_Views | `INT64` |
| Likes_Count | `INT64` |
| Comments_Count | `INT64` |

**`core.yt_api`**

| Column | Type |
|---|---|
| Video_Id | `STRING` (primary key, not enforced) |
| Video_Title | `STRING` |
| Upload_Date | `TIMESTAMP` |
| Duration | `TIME` (parsed) |
| Video_Type | `STRING` (`Normal` \| `Short` \| `Unavailable`) |
| Video_Views | `INT64` |
| Likes_Count | `INT64` |
| Comments_Count | `INT64` |

> BigQuery does not enforce primary keys, so uniqueness of `Video_Id` is guaranteed by the load logic and verified by the Soda checks.

## 6. Dashboard (Looker Studio)

The `core.yt_api` table is connected to a Looker Studio report for visualizing channel performance (views, likes, comments, video types, and upload trends over time).

**Dashboard:** [Open the Looker Studio report](https://datastudio.google.com/u/0/reporting/efd8bad2-3b74-4609-8577-e70f7b3f038c/page/YKoEG/edit)

Because the dashboard reads the live `core` table, each daily pipeline run is reflected in the report. Looker Studio caches query results, so the report may take a short while to show new data.

## 7. Data Quality

Both `staging_checks.yml` and `core_checks.yml` enforce checks such as:

- **Completeness**: no missing values in key columns, `row_count > 0`
- **Uniqueness**: no duplicate `Video_Id`, valid 11-character YouTube ID format
- **Business rules**: likes/comments cannot exceed views; `Video_Type` restricted to `Normal`/`Short`/`Unavailable`; duration must match the classified type
- **Temporal validity**: upload date can't be in the future or before YouTube's founding (2005-04-23)
- **Numeric sanity**: no negative view/like/comment counts

Checks run via the Soda CLI:

```bash
soda scan -d <datasource_name> -c include/soda/configuration.yml -v SCHEMA=<dataset> include/soda/<dataset>_checks.yml
```

## 8. Getting Started

### Prerequisites

- Docker & Docker Compose
- A YouTube Data API v3 key and the target channel's handle
- A Google Cloud project with billing enabled
- At least 4 GB RAM / 2 CPUs / 10 GB disk available to Docker

### Google Cloud setup

Use one region for the bucket and both BigQuery datasets (load jobs fail if the locations differ).

```bash
gcloud config set project <your-project-id>
gcloud services enable bigquery.googleapis.com storage.googleapis.com

# Landing bucket and datasets (same region)
gcloud storage buckets create gs://<your-bucket> \
  --location=<region> --uniform-bucket-level-access
bq --location=<region> mk --dataset <your-project-id>:staging
bq --location=<region> mk --dataset <your-project-id>:core

# Service account used by Airflow
gcloud iam service-accounts create elt-pipeline --display-name="ELT pipeline"
SA=elt-pipeline@<your-project-id>.iam.gserviceaccount.com

gcloud projects add-iam-policy-binding <your-project-id> \
  --member="serviceAccount:$SA" --role="roles/bigquery.jobUser"
gcloud projects add-iam-policy-binding <your-project-id> \
  --member="serviceAccount:$SA" --role="roles/bigquery.dataEditor"
gcloud storage buckets add-iam-policy-binding gs://<your-bucket> \
  --member="serviceAccount:$SA" --role="roles/storage.objectAdmin"
```

Create a JSON key for the service account (IAM & Admin → Service Accounts → Keys → Add key → JSON) and save it as `secrets/gcp-key.json`.

> **Security:** `secrets/` and `.env` must be listed in `.gitignore`. Never commit the key. If it ever leaks, delete it in the Console and create a new one.

### Setup

1. **Clone the repository**
   ```bash
   git clone https://github.com/Enpewww/de_datapipeline.git
   cd de_datapipeline
   ```

2. **Add the GCP key**: place the service account key at `secrets/gcp-key.json`. `docker-compose.yaml` mounts the `secrets/` folder read-only into the containers at `/opt/airflow/secrets`.

3. **Configure environment variables**: create a `.env` file in the repository root. Docker Compose reads it automatically to fill in the `${...}` values in `docker-compose.yaml`. Do not commit this file.

   | Variable | Purpose |
   |---|---|
   | `AIRFLOW_UID` | User ID for the Airflow containers (on Linux use `id -u`) |
   | `AIRFLOW_WWW_USER_USERNAME` / `AIRFLOW_WWW_USER_PASSWORD` | Airflow admin login |
   | `FERNET_KEY` | Airflow encryption key |
   | `DOCKERHUB_NAMESPACE` / `DOCKERHUB_REPOSITORY` | Docker Hub image name |
   | `POSTGRES_CONN_HOST` / `POSTGRES_CONN_PORT` / `POSTGRES_PORT` | Postgres connection (Airflow backend) |
   | `POSTGRES_CONN_USERNAME` / `POSTGRES_CONN_PASSWORD` | Postgres admin credentials |
   | `METADATA_DATABASE_NAME` / `_USERNAME` / `_PASSWORD` | Airflow metadata database |
   | `CELERY_BACKEND_NAME` / `_USERNAME` / `_PASSWORD` | Celery result backend database |
   | `API_KEY` | YouTube Data API v3 key |
   | `CHANNEL_HANDLE` | Target YouTube channel handle |
   | `GCP_PROJECT_ID` | Google Cloud project ID |
   | `GCS_BUCKET` | Landing bucket name (no `gs://` prefix) |
   | `BQ_LOCATION` | BigQuery/bucket region |
   | `BQ_STAGING_DATASET` / `BQ_CORE_DATASET` | BigQuery dataset names (`staging`, `core`) |
   | `BQ_TABLE` | Table name (`yt_api`) |
   | `GOOGLE_APPLICATION_CREDENTIALS` | Key path inside the container: `/opt/airflow/secrets/gcp-key.json` |

   Generate a Fernet key with:
   ```bash
   python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
   ```

4. **Build and start the stack**
   ```bash
   docker compose build
   docker compose up airflow-init   # first-time DB migration & admin user creation
   docker compose up -d
   ```

5. **Access the Airflow UI** at `http://localhost:8080` (credentials from `AIRFLOW_WWW_USER_USERNAME` / `AIRFLOW_WWW_USER_PASSWORD`) and unpause the `produce_json`, `update_db`, and `data_quality` DAGs.

   **Result: `update_db` DAG run succeeded.** The `staging_table` task loads the 306 rows of the daily extract into `staging.yt_api`:

   ![Airflow staging_table task log: 306 rows loaded into BigQuery staging.yt_api](docs/images/airflow_staging_table_success.png)

   The `core_table` task then runs `merge_core.sql` to update `core.yt_api`, and the `trigger_data_quality` task starts the `data_quality` DAG:

   ![Airflow core_table task log: merge_core.sql executed and core.yt_api updated successfully](docs/images/airflow_core_table_success.png)

6. **Verify the load** (optional) with the BigQuery CLI:
   ```bash
   bq query --use_legacy_sql=false --location=<region> \
     'SELECT COUNT(*) FROM `<your-project-id>.core.yt_api`'
   ```

   **Result: data successfully ingested into BigQuery.** After a pipeline run, both layers hold the same 306 rows. `staging.yt_api` keeps the raw ISO-8601 duration (e.g. `PT2M57S`), while `core.yt_api` has the parsed `TIME` duration and the derived `Video_Type` column.

   ![Successful data ingestion into BigQuery: row counts and sample rows from the staging and core tables](docs/images/bigquery_ingestion_success.png)

## 9. Testing

```bash
docker exec -t airflow-worker sh -c "pytest tests/ -v"
```

- **`unit_test.py`**: validates Airflow Variable/Connection mocking and DAG integrity (correct DAG IDs and task counts).
- **`integration_test.py`**: verifies live connectivity to the YouTube API and BigQuery.
- End-to-end DAG runs are exercised in CI via `airflow dags test <dag_id>` for all three DAGs.

## 10. CI/CD Pipeline

`.github/workflows/ci-cd_yt_elt.yaml` runs on pushes to `main`/`feature/*`, pull requests to `main`, a daily schedule, and manual dispatch:

1. **Build & push image**: builds the custom Airflow image (only when `dockerfile`/`requirements.txt` changed, or on schedule/manual runs) and pushes it to Docker Hub tagged `latest` and with the commit SHA.
2. **Test**: spins up the full `docker compose` stack, runs `pytest` unit/integration tests inside `airflow-worker`, and executes end-to-end `airflow dags test` runs for `produce_json`, `update_db`, and `data_quality`, then tears the stack down.

The key file is git-ignored, so the workflow needs the GCP credentials and the `GCP_*` / `BQ_*` / `GCS_BUCKET` values supplied as GitHub repository secrets.

## 11. License

The `docker-compose.yaml` base configuration is adapted from the Apache Airflow project and licensed under the [Apache License 2.0](http://www.apache.org/licenses/LICENSE-2.0).