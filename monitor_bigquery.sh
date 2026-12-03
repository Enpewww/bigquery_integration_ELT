#!/bin/bash

# ==========================================
# BIGQUERY ELT PIPELINE MONITORING
# ==========================================

GCP_PROJECT_ID=${GCP_PROJECT_ID}
BQ_LOCATION=${BQ_LOCATION}

# Load environment variables
if [ -f ".env" ]; then
    set -a
    source .env
    set +a
else
    echo "ERROR: .env file not found!"
    exit 1
fi

# Validate required variables
: "${BQ_STAGING_DATASET:?Missing BQ_STAGING_DATASET}"
: "${BQ_CORE_DATASET:?Missing BQ_CORE_DATASET}"
: "${BQ_TABLE:?Missing BQ_TABLE}"

# ==========================================
# FUNCTION: MONITOR BIGQUERY TABLE
# ==========================================

monitor_table() {
    local DATASET=$1
    local TABLE="${GCP_PROJECT_ID}:${DATASET}.${BQ_TABLE}"

    echo ""
    echo "=========================================="
    echo " DATASET: ${DATASET}"
    echo " TABLE: ${BQ_TABLE}"
    echo "=========================================="

    # Table metadata
    echo ""
    echo "[1] TABLE METADATA"

    bq show --format=prettyjson "$TABLE" |
        jq '{numRows, numBytes, lastModifiedTime}'

    # Latest records
    echo ""
    echo "[2] LATEST 5 RECORDS"

    bq head -n 5 "$TABLE"

    # Total record count
    echo ""
    echo "[3] TOTAL RECORD COUNT"

    bq query \
        --use_legacy_sql=false \
        --location="$BQ_LOCATION" \
        "SELECT COUNT(*) AS total_records FROM \`${GCP_PROJECT_ID}.${DATASET}.${BQ_TABLE}\`"

}

# ==========================================
# EXECUTE MONITORING
# ==========================================

monitor_table "$BQ_STAGING_DATASET"
monitor_table "$BQ_CORE_DATASET"

echo ""
echo "=========================================="
echo " MONITORING COMPLETED"
echo "=========================================="