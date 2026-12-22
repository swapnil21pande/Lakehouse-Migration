use airflow_backend;

CREATE TABLE IF NOT EXISTS airflow_backend.etl_configuration_reporting (
    file_name                           VARCHAR(255) PRIMARY KEY,
    dag_name                            VARCHAR(255) NOT NULL,
    RAW_table_name                      VARCHAR(255) NOT NULL,
    RAW_snowpipe_ingestion              VARCHAR(255) NOT NULL,
    RAW_iceberg_metadata_folder         VARCHAR(512) NOT NULL,
    CONFORMED_table_name                VARCHAR(255) NOT NULL,
    CONFORMED_iceberg_metadata_folder   VARCHAR(512) NOT NULL,
    consumption_table_name              VARCHAR(255) NOT NULL DEFAULT 'N/A',
    consumption_iceberg_metadata_folder VARCHAR(512) NOT NULL DEFAULT 'N/A',
    dbt_project                         VARCHAR(255) NOT NULL,
    dbt_environment                     VARCHAR(255) NOT NULL,
    dbt_job_name                        VARCHAR(255) NOT NULL,
    source_bucket                       VARCHAR(512) NOT NULL,
    archive_location                    VARCHAR(512) NOT NULL,
    error_location                      VARCHAR(512) NOT NULL,
    rejected_bucket                     VARCHAR(512) NOT NULL,
    date_format                         VARCHAR(255) NOT NULL DEFAULT 'N/A',
    template_location                   VARCHAR(512) NOT NULL DEFAULT 'N/A',
    consumption_template_location       VARCHAR(512) NOT NULL DEFAULT 'N/A',
    CONFORMED_template_location         VARCHAR(512) NOT NULL DEFAULT 'N/A',
    consumption_bucket                  VARCHAR(512) NOT NULL DEFAULT 'N/A',
    upsert_keys                         VARCHAR(512) NOT NULL DEFAULT 'N/A',
    default_values                      VARCHAR(512) NOT NULL DEFAULT 'N/A',
    region                              VARCHAR(255) NOT NULL DEFAULT 'N/A',
    sensitive_columns                   VARCHAR(512) NOT NULL DEFAULT 'N/A',
    sensitive_table_name                VARCHAR(255) NOT NULL DEFAULT 'N/A',
    composer_env                        VARCHAR(255) NOT NULL DEFAULT 'N/A',
    CONSTRAINT reporting_paired_dbt_settings
        CHECK ((CONFORMED_table_name = 'N/A') = (dbt_job_name = 'N/A'))
);
