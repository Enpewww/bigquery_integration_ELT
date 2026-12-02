CREATE SCHEMA IF NOT EXISTS `{project_id}.{staging_dataset}`
OPTIONS (location = '{location}');

CREATE TABLE IF NOT EXISTS `{project_id}.{staging_dataset}.{table}` (
    Video_Id STRING NOT NULL,
    Video_Title STRING NOT NULL,
    Upload_Date TIMESTAMP NOT NULL,
    Duration STRING NOT NULL,
    Video_Views INT64,
    Likes_Count INT64,
    Comments_Count INT64
);

CREATE SCHEMA IF NOT EXISTS `{project_id}.{core_dataset}`
OPTIONS (location = '{location}');

CREATE TABLE IF NOT EXISTS `{project_id}.{core_dataset}.{table}` (
    Video_Id STRING NOT NULL,
    Video_Title STRING NOT NULL,
    Upload_Date TIMESTAMP NOT NULL,
    Duration TIME NOT NULL,
    Video_Type STRING NOT NULL,
    Video_Views INT64,
    Likes_Count INT64,
    Comments_Count INT64
);
