from airflow.sdk import dag, get_current_context, task, task_group


@dag(
    dag_id="generic_ingestion",
    schedule=None,
    catchup=False,
    default_args={"retries": 0},
)
def generic_ingestion():

    @task.branch
    def input_file_check() -> str:
        from google.cloud import storage

        file_name = get_current_context()["dag_run"].conf["file_name"]

        blob = storage.Blob.from_uri(
            file_name,
            client=storage.Client()
        )

        blob.reload()

        print(f"File: {file_name}, size: {blob.size} bytes")

        if blob.size == 0:
            return "empty_file_found"

        return "snowflake_ingest.raw_iceberg_load"

    @task
    def empty_file_found():
        pass

    @task_group
    def snowflake_ingest():

        @task
        def raw_iceberg_load():
            print("Step 6: RAW branch selected. No Snowflake load performed.")

        raw_iceberg_load()

    input_file_check() >> [
        empty_file_found(),
        snowflake_ingest(),
    ]


ingestion_dag = generic_ingestion()