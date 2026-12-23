import json
import os
import re
from datetime import datetime
from functools import cache

import functions_framework
from google.cloud.sql.connector import Connector, IPTypes
from sqlalchemy import create_engine, text

import hashlib
import google.auth
from google.auth.transport.requests import AuthorizedSession


@cache
def get_engine():
    # Reuse a small connection pool, but read the current configuration on every upload.
    connector = Connector(refresh_strategy="LAZY")

    def connect():
        return connector.connect(
            os.environ["INSTANCE_CONNECTION_NAME"],
            "pymysql",
            user="lakehouse-runtime",
            db="airflow_backend",
            enable_iam_auth=True,
            ip_type=IPTypes.PUBLIC,
        )

    return create_engine(
        "mysql+pymysql://",
        creator=connect,
        pool_size=1,
        max_overflow=0,
        pool_pre_ping=True,
    )


def read_config(file_name):
    query = text("""
        SELECT dag_name, RAW_table_name, RAW_snowpipe_ingestion, RAW_iceberg_metadata_folder,
               CONFORMED_table_name, CONFORMED_iceberg_metadata_folder,
               dbt_project, dbt_environment, dbt_job_name,
               source_bucket, archive_location, error_location, rejected_bucket
        FROM etl_configuration_reporting
        WHERE file_name = :file_name
    """)

    with get_engine().connect() as connection:
        result = connection.execute(query, {"file_name": file_name})
        return result.mappings().one_or_none()


def log(message, **fields):
    print(json.dumps({"message": message, **fields}), flush=True)


def trigger_airflow(dag_conf):

    dag_id = dag_conf["dag_name"]

    if dag_id != "generic_ingestion":
        raise ValueError(f"Unexpected DAG: {dag_id}")

    base_url = os.environ["AIRFLOW_URL"].rstrip("/")

    url = f"{base_url}/api/v2/dags/{dag_id}/dagRuns"

    version = (
        f"{dag_conf['file_name']}#"
        f"{dag_conf['object_generation']}"
    )

    run_id = "gcs__" + hashlib.sha256(
        version.encode()
    ).hexdigest()

    payload = {
        "dag_run_id": run_id,
        "logical_date": None,
        "conf": dag_conf
    }

    credentials, _ = google.auth.default(
        scopes=[
            "https://www.googleapis.com/auth/cloud-platform"
        ]
    )

    with AuthorizedSession(credentials) as session:

        response = session.post(
            url,
            json=payload,
            timeout=30
        )

        exists = response.status_code == 409

        if exists:
            response = session.get(
                f"{url}/{run_id}",
                timeout=30
            )

        response.raise_for_status()

        run = response.json()

    if run["dag_run_id"] != run_id:
        raise RuntimeError(
            "Airflow returned an unexpected run ID"
        )

    log(
        "AIRFLOW_RUN_EXISTS" if exists else "AIRFLOW_RUN_CREATED",
        dag_run_id=run_id,
        batch_id=dag_conf["batch_id"],
        state=run["state"]
    )

@functions_framework.cloud_event
def handle_upload(cloud_event):

    attrs = cloud_event.data.get("message", {}).get("attributes", {})

    bucket = attrs.get("bucketId")

    if bucket != "lakehouse-project" or attrs.get("eventType") != "OBJECT_FINALIZE":
        print("SKIPPED: not a file arrival in lakehouse-project")
        return

    name = attrs.get("objectId", "")

    match = re.fullmatch(
        r"unprocessed/([a-z][a-z0-9_]*)\.([0-9]{17})\.csv",
        name
    )

    if not match:
        print("SKIPPED: expected unprocessed/<file_name>.<17 digits>.csv")
        return

    file_name, batch_id = match.groups()

    try:
        datetime.strptime(batch_id[:14], "%Y%m%d%H%M%S")
    except ValueError:
        print("SKIPPED: invalid batch date or time")
        return

    generation = attrs.get("objectGeneration")

    if not generation:
        print("SKIPPED: missing object generation")
        return

    source_uri = f"gs://{bucket}/{name}"

    source_folder, csv_name = source_uri.rsplit("/", 1)

    log(
        "INGESTION_FILE_READY",
        file_name=file_name,
        batch_id=batch_id,
        source_uri=source_uri,
        object_generation=generation,
    )

    config = read_config(file_name)

    if config is None:
        log(
            "INGESTION_CONFIG_NOT_FOUND",
            severity="WARNING",
            file_name=file_name,
            batch_id=batch_id
        )
        return

    if config["source_bucket"].rstrip("/") != source_folder:
        log(
            "INGESTION_SOURCE_MISMATCH",
            severity="ERROR",
            file_name=file_name,
            source_uri=source_uri
        )
        return

    # MySQL uses the short name for lookup; the DAG needs the actual uploaded object.
    dag_conf = {
        **config,
        "file_name": source_uri,
        "batch_id": batch_id,
        "object_generation": generation,
        "archive_location": f"{config['archive_location'].rstrip('/')}/{csv_name}",
    }

    log(
        "INGESTION_CONFIG_READY",
        file_name=file_name,
        dag_conf=dag_conf
    )
    
    trigger_airflow(dag_conf)
