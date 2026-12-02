# ELT pipeline data into BigQuery and Looker Studio for Visualization

A production-style **ELT (Extract–Load–Transform) data pipeline** that pulls video metadata from the YouTube Data API v3, loads it into a two-layer **BigQuery** warehouse (`staging` → `core`), transforms it with BigQuery SQL, validates it at every stage with automated data-quality checks, and serves it to a **Looker Studio** dashboard. Everything is orchestrated by Apache Airflow, containerized with Docker, and shipped through a GitHub Actions CI/CD pipeline.

---

## 1. Overview

This project (`bigquery_integration_ELT`) continuously tracks a YouTube channel's video catalog (views, likes, comments, duration, publish date, etc.) and keeps a BigQuery warehouse in sync with the channel's current state. Raw data lands in a `staging` table, and the `core` table is rebuilt from it with SQL, so the transformation happens inside the warehouse (ELT).

The pipeline is built around **three chained Airflow DAGs**:

| DAG | Purpose | Trigger |
|---|---|---|
| `produce_json` | Calls the YouTube API, extracts video statistics, and saves them to a dated JSON file | Scheduled daily at `09:00` (Asia/Jakarta) |
| `update_db` | Loads the JSON file into the BigQuery `staging` table, then rebuilds the `core` table from it | Triggered automatically by `produce_json` |
| `data_quality` | Runs Soda Core checks against the `staging` and `core` datasets | Triggered automatically by `update_db` (`trigger_data_quality` task) |

## 2. Architecture & Data Flow

```mermaid
flowchart LR
    A[YouTube Data API v3] -->|channel handle to playlist to video IDs| B[Extract<br/>dags/api/stats_video.py]
    B -->|JSON file| C[(./data/YT_data_API-DATE-.json)]
    C -->|create_tables.sql + load| D[(BigQuery<br/>staging.yt_api)]
    D -->|merge_core.sql| E[(BigQuery<br/>core.yt_api)]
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
2. **Save**: `save_to_json()` writes the extracted records to `./data/YT_data_API<YYYY-MM-DD>.json`.
3. **Load → Staging**: the `staging_table` task runs `include/sql_files/create_tables.sql` (creates the datasets and tables if they do not exist), then loads the JSON records into `staging.yt_api`, which holds the raw ISO-8601 duration.
4. **Transform → Core**: the `core_table` task runs `create_tables.sql` and then `include/sql_files/merge_core.sql`, which rebuilds `core.yt_api` from `staging.yt_api` with `CREATE OR REPLACE TABLE ... AS SELECT`. It parses durations into `TIME` and classifies each video as `Normal`, `Short`, or `Unavailable` (rules in section 5).
5. **Validate**: `data_quality` runs [Soda Core](https://www.soda.io/core) checks (completeness, uniqueness, format, business-rule, and temporal validations) against both the `staging` and `core` datasets.
6. **Visualize**: Looker Studio reads the `core` layer to power the dashboard.

## 3. Tech Stack & Tools

| Category | Technology |
|---|---|
| **Orchestration** | Apache Airflow 2.9.2 (CeleryExecutor) |
| **Language** | Python 3.10 |
| **Data Warehouse** | Google BigQuery (SQL transformations) |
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
bigquery_integration_ELT/
├── .github/workflows/
│   └── ci-cd_yt_elt.yaml        # CI/CD: build/push image, run unit/integration/E2E tests
├── dags/
│   ├── main.py                  # Defines the 3 DAGs: produce_json, update_db, data_quality
│   ├── api/
│   │   └── stats_video.py       # YouTube API extraction tasks
│   ├── datawarehouse/
│   │   ├── dwh.py               # staging_table() / core_table() task definitions
│   │   ├── data_loading.py      # Reads the daily JSON extract
│   │   ├── data_modification.py # Loads the extract into the BigQuery staging table
│   │   └── data_utils.py        # BigQuery client; runs the SQL files with placeholders filled in
│   └── dataquality/
│       └── soda.py              # Builds the Soda scan BashOperator task
├── data/                        # Daily JSON extracts (YT_data_API<date>.json)
├── docker/postgres/
│   └── init-multiple-databases.sh # Bootstraps the Airflow Postgres databases/users on first run
├── include/
│   ├── sql_files/
│   │   ├── create_tables.sql    # Creates the staging/core datasets and tables if missing
│   │   └── merge_core.sql       # Rebuilds core.yt_api from staging.yt_api
│   └── soda/
│       ├── configuration.yml    # Soda data source configuration (BigQuery)
│       ├── staging_checks.yml   # Data quality checks for the staging dataset
│       └── core_checks.yml      # Data quality checks for the core dataset
├── pic/                         # README screenshots (Airflow runs, BigQuery ingestion result)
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

The SQL files use placeholders (`{project_id}`, `{location}`, `{staging_dataset}`, `{core_dataset}`, `{table}`) that `data_utils.py` fills from the environment variables in section 8, so the same files work for any project.

## 5. Data Model

Both datasets share the same core columns; `core` adds a derived `Video_Type` column.

**`staging.yt_api`**

| Column | Type |
|---|---|
| Video_Id | `STRING NOT NULL` |
| Video_Title | `STRING NOT NULL` |
| Upload_Date | `TIMESTAMP NOT NULL` |
| Duration | `STRING NOT NULL` (raw ISO-8601, e.g. `PT26M38S`) |
| Video_Views | `INT64` |
| Likes_Count | `INT64` |
| Comments_Count | `INT64` |

**`core.yt_api`**

| Column | Type |
|---|---|
| Video_Id | `STRING NOT NULL` |
| Video_Title | `STRING NOT NULL` |
| Upload_Date | `TIMESTAMP NOT NULL` |
| Duration | `TIME NOT NULL` (parsed) |
| Video_Type | `STRING NOT NULL` (`Normal` \| `Short` \| `Unavailable`) |
| Video_Views | `INT64` |
| Likes_Count | `INT64` |
| Comments_Count | `INT64` |

> BigQuery does not enforce primary keys and none are declared here, so uniqueness of `Video_Id` is verified by the Soda checks.

**How `core` is built (`merge_core.sql`)**

`core.yt_api` is fully rebuilt from `staging.yt_api` on every run with `CREATE OR REPLACE TABLE`, so it always mirrors staging. This also avoids DML `MERGE` statements, which are restricted in the BigQuery sandbox, so the pipeline runs on both sandbox and billed projects.

| Output column | Rule |
|---|---|
| `Duration` | The ISO-8601 value (e.g. `PT1H1M2S`) is converted to total seconds (days, hours, minutes, seconds) and cast to `TIME` |
| `Video_Type = Unavailable` | The raw duration is a placeholder (`P0D` or a bare three-digit value); `Duration` is set to `00:00:00` |
| `Video_Type = Short` | Total duration is under 60 seconds |
| `Video_Type = Normal` | Everything else |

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
- A Google Cloud project with the BigQuery API enabled (the BigQuery sandbox is enough, since the pipeline avoids DML `MERGE`)
- At least 4 GB RAM / 2 CPUs / 10 GB disk available to Docker

### Google Cloud setup

```bash
gcloud config set project <your-project-id>
gcloud services enable bigquery.googleapis.com

# Service account used by Airflow
gcloud iam service-accounts create elt-pipeline --display-name="ELT pipeline"
SA=elt-pipeline@<your-project-id>.iam.gserviceaccount.com

gcloud projects add-iam-policy-binding <your-project-id> \
  --member="serviceAccount:$SA" --role="roles/bigquery.jobUser"
gcloud projects add-iam-policy-binding <your-project-id> \
  --member="serviceAccount:$SA" --role="roles/bigquery.dataEditor"
```

The `staging` and `core` datasets and their tables are created automatically on the first run by `create_tables.sql`, in the region set by `BQ_LOCATION`. If dataset creation is denied for your account, create them once by hand:

```bash
bq --location=<region> mk --dataset <your-project-id>:staging
bq --location=<region> mk --dataset <your-project-id>:core
```

Create a JSON key for the service account (IAM & Admin → Service Accounts → Keys → Add key → JSON) and save it as `secrets/gcp-key.json`.

> **Security:** `secrets/` and `.env` must be listed in `.gitignore`. Never commit the key. If it ever leaks, delete it in the Console and create a new one.

### Setup

1. **Clone the repository**
   ```bash
   git clone https://github.com/Enpewww/bigquery_integration_ELT.git
   cd bigquery_integration_ELT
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
   | `GCP_PROJECT_ID` | Google Cloud project ID (`{project_id}` in the SQL files) |
   | `BQ_LOCATION` | BigQuery region (`{location}`) |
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

   ![Airflow staging_table task log: 306 rows loaded into BigQuery staging.yt_api](pic/Airflow%20staging%20table%20success.png)

   The `core_table` task then runs `merge_core.sql` to rebuild `core.yt_api`, and the `trigger_data_quality` task starts the `data_quality` DAG:

   ![Airflow core_table task log: merge_core.sql executed and core.yt_api updated successfully](pic/Airflow%20core%20table%20success.png)

6. **Verify the load** (optional) with the BigQuery CLI:
   ```bash
   bq query --use_legacy_sql=false --location=<region> \
     'SELECT COUNT(*) FROM `<your-project-id>.core.yt_api`'
   ```

   **Result: data successfully ingested into BigQuery.** After a pipeline run, both layers hold the same 306 rows. `staging.yt_api` keeps the raw ISO-8601 duration (e.g. `PT2M57S`), while `core.yt_api` has the parsed `TIME` duration and the derived `Video_Type` column.

   ![Successful data ingestion into BigQuery: row counts and sample rows from the staging and core tables](pic/Bigquery%20ingestion%20success.png)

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

The key file is git-ignored, so the workflow needs the GCP credentials and the `GCP_*` / `BQ_*` values supplied as GitHub repository secrets.

## 11. License

The `docker-compose.yaml` base configuration is adapted from the Apache Airflow project and licensed under the [Apache License 2.0](http://www.apache.org/licenses/LICENSE-2.0).
