from airflow.sdk import DAG, get_current_context, task


with DAG(
    dag_id="generic_ingestion",
    schedule=None,
    catchup=False
) as dag:

    @task
    def validate_config():

        run = get_current_context()["dag_run"]

        conf = run.conf or {}

        required = (
            "file_name",
            "batch_id",
            "object_generation",
            "RAW_table_name",
            "RAW_snowpipe_ingestion",
            "dbt_job_name",
        )

        for key in required:
            if not conf.get(key):
                raise ValueError(
                    f"Missing dag_run.conf field: {key}"
                )

        print(
            f"CONFIG_RECEIVED run_id={run.run_id} "
            f"file={conf['file_name']} "
            f"batch={conf['batch_id']} "
            f"table={conf['RAW_table_name']} "
            f"pipe={conf['RAW_snowpipe_ingestion']} "
            f"dbt={conf['dbt_job_name']}"
        )

    validate_config()