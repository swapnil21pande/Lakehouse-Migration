import json
import logging
import time
from pathlib import Path
from urllib.parse import urlsplit

from airflow.sdk import (
    Asset,
    AssetAlias,
    Metadata,
    Variable,
    dag,
    get_current_context,
    task,
    task_group,
)


def get_snowflake_secrets() -> tuple[bytes, bytes]:

    from google.cloud import secretmanager

    project_id = Variable.get("project_id_oplk")

    prefix = f"projects/{project_id}/secrets/snowflake_svc_cloud_composer"

    with secretmanager.SecretManagerServiceClient() as client:

        private_key = client.access_secret_version(
            name=f"{prefix}_private_key/versions/latest"
        ).payload.data

        passphrase = client.access_secret_version(
            name=f"{prefix}_passphrase/versions/latest"
        ).payload.data

    return private_key, passphrase.rstrip(b"\r\n")


def publish_iceberg_metadata(metadata_folder: str):

    from google.api_core.exceptions import (
        GoogleAPICallError,
        NotFound,
    )
    from google.cloud import storage

    bucket_name = Variable.get("iceberg_bucket")

    prefix = f"iceberg/{metadata_folder}"

    destination = (
        f"external_biglake/{metadata_folder}/iceberg.metadata.json"
    )

    logging.info(
        "Waiting 90 seconds for Iceberg metadata under %s",
        prefix,
    )

    time.sleep(90)

    bucket = storage.Client().bucket(bucket_name)

    latest_file = None

    try:
        for blob in bucket.list_blobs(prefix=prefix):

            # Match TABLE/ or TABLE.<id>/ without including TABLE_HISTORY/.
            if not blob.name.startswith(
                (prefix + "/", prefix + ".")
            ):
                continue

            if (
                "/metadata/" not in blob.name
                or not blob.name.endswith(".json")
            ):
                continue

            if (
                latest_file is None
                or blob.updated > latest_file.updated
            ):
                latest_file = blob

    except NotFound as exc:

        logging.warning(
            "Bucket %s not found: %s",
            bucket_name,
            exc,
        )

        return

    if latest_file is None:

        logging.warning(
            "No metadata JSON found under gs://%s/%s",
            bucket_name,
            prefix,
        )

        return

    try:
        bucket.copy_blob(
            latest_file,
            bucket,
            new_name=destination,
        )

    except GoogleAPICallError as exc:

        logging.warning(
            "Could not copy %s to %s: %s",
            latest_file.name,
            destination,
            exc,
        )

        return

    logging.info(
        "Published %s to gs://%s/%s",
        latest_file.name,
        bucket_name,
        destination,
    )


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
            client=storage.Client(),
        )

        blob.reload()

        logging.info(
            "File: %s, size: %s bytes",
            file_name,
            blob.size,
        )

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

            from cryptography.hazmat.primitives import serialization
            from snowflake.ingest import SimpleIngestManager, StagedFile

            context = get_current_context()
            conf = context["dag_run"].conf

            file_name = conf["file_name"]
            pipe_name = conf["RAW_snowpipe_ingestion"]

            target_file = urlsplit(file_name).path.lstrip("/")

            snowflake_account = Variable.get("snowflake_account_id")
            snowflake_user = Variable.get("snowflake_user")

            private_key, passphrase = get_snowflake_secrets()

            private_key_obj = serialization.load_pem_private_key(
                private_key,
                passphrase,
            )

            private_key_text = private_key_obj.private_bytes(
                serialization.Encoding.PEM,
                serialization.PrivateFormat.PKCS8,
                serialization.NoEncryption(),
            ).decode("ascii")

            ingest_manager = SimpleIngestManager(
                account=snowflake_account,
                user=snowflake_user,
                pipe=pipe_name,
                private_key=private_key_text,
            )

            staged_file_list = [StagedFile(target_file, None)]

            resp = ingest_manager.ingest_files(staged_file_list)

            if resp.get("responseCode") != "SUCCESS":
                raise RuntimeError(
                    f"Snowpipe rejected {target_file} on {pipe_name}"
                )

            logging.info(
                "Snowpipe accepted request: %s, %s",
                pipe_name,
                target_file,
            )

            poll_interval = 30
            max_wait_seconds = 1800
            start_time = time.monotonic()

            while time.monotonic() - start_time < max_wait_seconds:

                history_resp = ingest_manager.get_history()

                file_entries = [
                    entry
                    for entry in history_resp.get("files", [])
                    if entry.get("path") == target_file
                ]

                if not file_entries:

                    logging.info(
                        "Waiting for %s in Snowpipe history",
                        target_file,
                    )

                    time.sleep(poll_interval)
                    continue

                load_status = file_entries[0]["status"]

                logging.info(
                    "Snowpipe status for %s: %s",
                    target_file,
                    load_status,
                )

                if load_status == "LOAD_IN_PROGRESS":
                    time.sleep(poll_interval)
                    continue

                if load_status == "LOAD_FAILED":
                    raise RuntimeError(
                        f"Snowpipe LOAD_FAILED: {target_file}"
                    )

                if load_status != "LOADED":

                    logging.warning(
                        "Finishing %s with status %s",
                        target_file,
                        load_status,
                    )

                break

            else:
                raise TimeoutError(
                    f"Snowpipe timed out after "
                    f"{max_wait_seconds}s: {target_file}"
                )

            context["ti"].xcom_push(
                key="trusted_job_status",
                value="JOB_STATE_DONE",
            )

        @task
        def update_raw_iceberg_metadata():

            conf = get_current_context()["dag_run"].conf

            publish_iceberg_metadata(
                conf["RAW_iceberg_metadata_folder"]
            )

        raw_iceberg_load() >> update_raw_iceberg_metadata()

    @task.branch(
        trigger_rule="none_failed_min_one_success"
    )
    def dbt_job_check() -> str:

        dbt_job_name = get_current_context()[
            "dag_run"
        ].conf["dbt_job_name"]

        if dbt_job_name in (None, "", "N/A"):
            return "move_file_to_processed"

        return "run_dbt_job"

    @task(
        trigger_rule="none_failed_min_one_success",
        retries=0,
    )
    def run_dbt_job() -> int:

        from shlex import quote

        from airflow.providers.dbt.cloud.hooks.dbt import DbtCloudHook

        conf = get_current_context()["dag_run"].conf

        hook = DbtCloudHook(
            dbt_cloud_conn_id="dbt_cloud_default",
            timeout_seconds=30,
        )

        job = hook.get_job_by_name(
            project_name=conf["dbt_project"],
            environment_name=conf["dbt_environment"],
            job_name=conf["dbt_job_name"],
        )

        job_id = int(job["id"])

        steps = hook.get_job(
            job_id=job_id
        ).json()["data"]["execute_steps"]

        vars_dict = {
            "etlbatchid": str(conf["batch_id"])
        }

        vars_arg = quote(json.dumps(vars_dict))

        steps_override = [
            f"{step.strip()} --vars {vars_arg}"
            if step.strip().startswith("dbt build")
            else step
            for step in steps
        ]

        if steps_override == steps:
            raise ValueError(
                f"No dbt build command in {conf['dbt_job_name']}"
            )

        response = hook.trigger_job_run(
            job_id=job_id,
            cause=(
                f"generic_ingestion: {conf['dbt_job_name']} "
                f"batch {conf['batch_id']}"
            ),
            steps_override=steps_override,
        )

        run_id = int(response.json()["data"]["id"])

        logging.info(
            "dbt Cloud job_id=%s run_id=%s",
            job_id,
            run_id,
        )

        if not hook.wait_for_job_run_status(
            run_id=run_id,
            check_interval=10,
            timeout=300,
        ):
            raise RuntimeError(
                f"dbt Cloud run {run_id} did not succeed"
            )

        return run_id

    @task
    def update_conformed_iceberg_metadata():

        conf = get_current_context()["dag_run"].conf

        publish_iceberg_metadata(
            conf["CONFORMED_iceberg_metadata_folder"]
        )

    @task(
        trigger_rule="none_failed_min_one_success"
    )
    def move_file_to_processed():

        from google.cloud import storage

        conf = get_current_context()["dag_run"].conf

        client = storage.Client()

        src = storage.Blob.from_uri(
            conf["file_name"],
            client=client,
        )

        dst = storage.Blob.from_uri(
            conf["archive_location"],
            client=client,
        )

        src.bucket.copy_blob(
            src,
            dst.bucket,
            new_name=dst.name,
        )

        src.delete()

        logging.info(
            "Moved %s to %s",
            conf["file_name"],
            conf["archive_location"],
        )

    # Load dataset configuration during DAG parsing.

    dataset_alias = AssetAlias("generic_ingestion_dag")

    dataset_file = (
        Path(__file__).parent
        / "datasets"
        / "reporting_datasets.json"
    )

    with dataset_file.open(encoding="utf-8") as f:
        dataset_config = json.load(f)

    datasets_to_emit: dict[str, list[Asset]] = {}

    for table_name, value in dataset_config.items():

        names = value if isinstance(value, list) else [value]

        datasets_to_emit[table_name.upper()] = [
            Asset(name) for name in names
        ]

    @task(
        outlets=[dataset_alias],
        trigger_rule="none_failed_min_one_success",
    )
    def update_dataset():

        conf = get_current_context()["dag_run"].conf

        table = conf["CONFORMED_table_name"].upper()

        datasets = datasets_to_emit.get(table)

        if not datasets:

            logging.info(
                "No asset mapping for %s; no event emitted",
                table,
            )

            return

        for dataset in datasets:

            logging.info(
                "Emitting asset %s for %s",
                dataset.name,
                table,
            )

            yield Metadata(
                dataset,
                alias=dataset_alias,
            )

    snowflake_ingest_group = snowflake_ingest()

    dbt_branch = dbt_job_check()

    dbt_run = run_dbt_job()

    conformed_metadata = update_conformed_iceberg_metadata()

    move_file = move_file_to_processed()

    dataset_event_task = update_dataset()

    input_file_check() >> [
        empty_file_found(),
        snowflake_ingest_group,
    ]

    snowflake_ingest_group >> dbt_branch

    dbt_branch >> dbt_run >> conformed_metadata >> move_file

    dbt_branch >> move_file

    move_file >> dataset_event_task


ingestion_dag = generic_ingestion()