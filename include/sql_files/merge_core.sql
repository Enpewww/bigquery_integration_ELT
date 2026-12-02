-- Uses CREATE OR REPLACE TABLE so core sync works in both billed BigQuery and BigQuery Sandbox (where DML MERGE is restricted).
CREATE OR REPLACE TABLE `{project_id}.{core_dataset}.{table}` (
    Video_Id STRING NOT NULL,
    Video_Title STRING NOT NULL,
    Upload_Date TIMESTAMP NOT NULL,
    Duration TIME NOT NULL,
    Video_Type STRING NOT NULL,
    Video_Views INT64,
    Likes_Count INT64,
    Comments_Count INT64
) AS
WITH parsed AS (
    SELECT
        Video_Id,
        Video_Title,
        Upload_Date,
        TRIM(Duration) AS raw_duration,
        (
            COALESCE(SAFE_CAST(REGEXP_EXTRACT(TRIM(Duration), r'P(\d+)D') AS INT64), 0) * 86400
            + COALESCE(SAFE_CAST(REGEXP_EXTRACT(TRIM(Duration), r'(\d+)H') AS INT64), 0) * 3600
            + COALESCE(SAFE_CAST(REGEXP_EXTRACT(TRIM(Duration), r'(\d+)M') AS INT64), 0) * 60
            + COALESCE(SAFE_CAST(REGEXP_EXTRACT(TRIM(Duration), r'(\d+)S') AS INT64), 0)
        ) AS total_seconds,
        Video_Views,
        Likes_Count,
        Comments_Count
    FROM `{project_id}.{staging_dataset}.{table}`
)
SELECT
    Video_Id,
    Video_Title,
    Upload_Date,
    CASE
        WHEN REGEXP_CONTAINS(raw_duration, r'^[0-9]{3}$') OR raw_duration = 'P0D'
            THEN TIME(0, 0, 0)
        ELSE TIME_ADD(TIME '00:00:00', INTERVAL total_seconds SECOND)
    END AS Duration,
    CASE
        WHEN REGEXP_CONTAINS(raw_duration, r'^[0-9]{3}$') OR raw_duration = 'P0D'
            THEN 'Unavailable'
        WHEN total_seconds < 60
            THEN 'Short'
        ELSE 'Normal'
    END AS Video_Type,
    Video_Views,
    Likes_Count,
    Comments_Count
FROM parsed;
