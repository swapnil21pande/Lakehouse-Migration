# Event-Driven Data Lakehouse – Project Overview

## 1. Project Introduction

This project impl# Event-Driven Data Lakehouse – Project Overview

## 1. Project Introduction

This project implements an event-driven, metadata-driven data ingestion
framework using Google Cloud Platform (GCP), Apache Airflow, Snowflake,
Apache Iceberg and dbt Cloud.

The framework automatically processes incoming files, ingests data into
Snowflake-managed Iceberg tables, performs incremental transformations,
publishes Iceberg metadata and triggers downstream workflows using
Airflow Assets.

A single reusable Airflow DAG handles multiple source tables through
configuration-driven processing, eliminating the need to develop
individual ingestion DAGs for every table.

---

## 2. End-to-End Architecture

```mermaid
flowchart TD

    A[Source System] --> B["Google Cloud Storage<br/>unprocessed/"]

    subgraph EVENT["1. Event-Driven Ingestion"]
        B -->|Object Finalize Event| C[Cloud Pub/Sub]
        C --> D[Eventarc]
        D --> E[Cloud Run Function]
        E --> F{Valid File Name?}
        F -->|No| G[Log and Skip]
        F -->|Yes| H[Extract Table Name and Batch ID]
        H --> I[Fetch Ingestion Configuration]
        J[("Cloud SQL - MySQL<br/>etl_configuration_reporting")] --> I
        I --> K{Matching Configuration?}
        K -->|No| G
        K -->|Yes| L[Prepare Dynamic DAG Configuration]
    end

    L -->|Airflow REST API v2| M

    subgraph AIRFLOW["2. Cloud Composer - Apache Airflow"]
        M["generic_ingestion DAG"]
        M --> N{input_file_check}
        N -->|Empty File| O[empty_file_found]
        N -->|Non-Empty File| P[raw_iceberg_load]
    end

    subgraph BRONZE["3. Bronze Layer - Snowflake"]
        Q[Google Secret Manager] -.->|Key Pair Authentication| P
        P --> R[Snowpipe REST API]
        R --> S[Snowflake External Stage]
        B -.->|Read Source File| S
        S --> T[COPY INTO]
        T --> U[("BRONZE<br/>Snowflake-managed Iceberg Table")]
        U --> V[Monitor Snowpipe Load Status]
        V --> W{Load Failed or Timed Out?}
        W -->|Yes| X[Fail Airflow Task]
        W -->|No| Y[update_raw_iceberg_metadata]
    end

    Y --> Z{dbt_job_check}

    subgraph PLUS["4. Bronze Plus Layer - dbt Cloud"]
        Z -->|Job Configured| AA[run_dbt_job]
        AA --> AB[Trigger dbt Cloud Job]
        AB --> AC["dbt build with ETL Batch ID"]
        U -.->|Read Current Batch| AC
        AC --> AD[Incremental Append Transformation]
        AD --> AE[("BRONZE_PLUS<br/>Snowflake-managed Iceberg Table")]
        AE --> AF[update_conformed_iceberg_metadata]
    end

    subgraph STORAGE["5. Iceberg Storage - GCS"]
        AG[("iceberg/<br/>Parquet Data and Metadata")]
        AH[("external_biglake/<br/>iceberg.metadata.json")]
    end

    U -.->|Physical Storage| AG
    AE -.->|Physical Storage| AG
    Y -.->|Publish Latest Metadata| AH
    AF -.->|Publish Latest Metadata| AH

    subgraph ARCHIVE["6. Archival and Downstream Processing"]
        Z -->|No dbt Job| AI[move_file_to_processed]
        AF --> AI
        AI --> AJ["Google Cloud Storage<br/>processed/"]
        AJ --> AK[update_dataset]
        AL[reporting_datasets.json] -.-> AK
        AK --> AM{Asset Mapping Exists?}
        AM -->|Yes| AN[Publish Airflow Asset Event]
        AM -->|No| AO[End]
        AN --> AP[Table-Specific Downstream DAGs]
    end

    classDef gcp fill:#4285F4,color:#ffffff,stroke:#174EA6
    classDef snowflake fill:#29B5E8,color:#000000,stroke:#0077A8
    classDef airflow fill:#017CEE,color:#ffffff,stroke:#0057A8
    classDef dbt fill:#FF694B,color:#ffffff,stroke:#C43E25
    classDef success fill:#34A853,color:#ffffff,stroke:#137333
    classDef failure fill:#EA4335,color:#ffffff,stroke:#A50E0E
    classDef decision fill:#FBBC04,color:#000000,stroke:#E37400

    class B,C,D,E,J,Q,AG,AH,AJ gcp
    class R,S,T,U,AE snowflake
    class M,P,Y,AF,AI,AK airflow
    class AA,AB,AC,AD dbt
    class AN,AP,AO success
    class X failure
    class F,K,N,W,Z,AM decision
```

---

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Google Cloud Storage | Source file landing, archival and Iceberg storage |
| Cloud Pub/Sub | Event-driven messaging |
| Eventarc | Event routing |
| Cloud Run Functions | File validation and dynamic DAG triggering |
| Cloud SQL (MySQL) | Centralized ingestion configuration |
| Cloud Composer | Managed Apache Airflow environment |
| Apache Airflow 3 | Workflow orchestration |
| Google Secret Manager | Secure credential management |
| Snowflake | Data processing and Iceberg table management |
| Snowpipe | Serverless file ingestion |
| Apache Iceberg | Open table format |
| Apache Parquet | Columnar physical data storage |
| dbt Cloud | SQL-based data transformation |
| Airflow Assets | Data-aware downstream scheduling |
| Google Cloud Logging | Operational logging and troubleshooting |
| Python | Orchestration and application development |
| SQL | Data ingestion and transformation |
| GitHub | Source code management and version control |

---

## 4. End-to-End Processing Flow

### Step 1: Source File Arrival

- Source systems upload CSV files into Google Cloud Storage.
- Files are placed inside the `unprocessed/` directory.
- Each file follows a predefined naming convention.
- The filename contains the dataset name and a unique 17-digit batch ID.
- Files are headerless and use a customized `~|*` delimiter.

**File naming convention:**

```text
<table_name>.<YYYYMMDDHHMMSSmmm>.csv
```

**Example:**

```text
customers.20261222103000666.csv
orders.20261222103000999.csv
```

### Step 2: Event-Driven Trigger

- Google Cloud Storage generates an `OBJECT_FINALIZE` event.
- The event is published to a Cloud Pub/Sub topic.
- Eventarc routes the message to a Cloud Run Function.
- The function executes automatically without requiring a scheduled process.

### Step 3: File Validation and Configuration Lookup

The Cloud Run Function performs the following operations:

- Validates the source bucket and incoming directory.
- Validates the filename convention.
- Extracts the dataset name.
- Extracts and validates the ETL batch ID.
- Captures the GCS object generation.
- Connects to Cloud SQL using IAM database authentication.
- Retrieves table-specific ingestion configuration.
- Constructs a dynamic Airflow DAG payload.
- Generates a deterministic DAG run ID to prevent duplicate DAG
  creation for repeated notifications of the same object generation.

### Step 4: Dynamic Airflow DAG Triggering

- The Cloud Run Function invokes the Airflow REST API v2.
- The `generic_ingestion` DAG is triggered dynamically.
- Table-specific configuration is passed through `dag_run.conf`.
- The DAG does not require a fixed execution schedule.
- Multiple datasets can be processed independently using the same DAG.

### Step 5: Input File Validation

- Airflow retrieves the source file metadata from GCS.
- The file size is checked before processing.
- Zero-byte files are routed to the `empty_file_found` task.
- Non-empty files proceed to Snowflake ingestion.

### Step 6: Bronze Layer Ingestion

- Airflow retrieves Snowflake authentication credentials from
  Google Secret Manager.
- Snowflake key-pair authentication establishes secure connectivity.
- The Snowflake Ingest SDK submits the file to the configured Snowpipe.
- Snowpipe reads the file through a Snowflake external stage.
- The `COPY INTO` statement loads records into a Snowflake-managed
  Iceberg table.
- Audit columns are populated during ingestion.
- Physical data is stored in GCS in Apache Parquet format.
- Airflow polls Snowpipe ingestion history to monitor file processing.

**Audit columns include:**

- Surrogate key
- ETL batch ID
- ETL batch date
- Record creation timestamp
- Record update timestamp
- Source filename

### Step 7: Bronze Iceberg Metadata Publication

- Airflow waits for Snowflake to generate Iceberg metadata.
- The latest available metadata JSON file is identified in GCS.
- The metadata file is copied to a standardized external location.
- A consistent metadata filename is maintained for external consumers.

```text
external_biglake/BRONZE/RETAIL/CUSTOMERS/iceberg.metadata.json
```

### Step 8: Conditional dbt Execution

- Airflow checks whether a dbt Cloud job is configured for the dataset.
- If a job is configured, processing continues to the Bronze Plus layer.
- If no job is configured, transformation is skipped.
- Bronze-only datasets proceed directly to file archival.

### Step 9: Bronze Plus Transformation

- Airflow connects to dbt Cloud using `DbtCloudHook`.
- The dbt project, environment and job are identified dynamically.
- The ETL batch ID is injected into the dbt execution command.
- dbt reads the corresponding batch from the Bronze layer.
- Incremental append transformations are performed.
- Transformed records are loaded into Bronze Plus Iceberg tables.
- Airflow monitors dbt Cloud execution until completion or timeout.

**Example dbt command:**

```bash
dbt build --select +customers --vars '{"etlbatchid":"20261222103000666"}'
```

### Step 10: Bronze Plus Metadata Publication

- The latest Bronze Plus Iceberg metadata file is identified.
- Metadata is copied to the standardized external location.
- The same reusable metadata publication logic is used for both layers.

```text
external_biglake/BRONZE_PLUS/RETAIL/customers/iceberg.metadata.json
```

### Step 11: Source File Archival

- Successfully processed source files are copied into `processed/`.
- The original files are deleted from `unprocessed/` after copying.
- Original filenames are preserved for traceability.
- Files remain available for auditing and controlled reprocessing.

### Step 12: Airflow Asset Publication

- Airflow identifies the processed table using runtime configuration.
- Asset definitions are retrieved from `reporting_datasets.json`.
- The corresponding Airflow Asset event is published dynamically.
- Downstream DAGs can subscribe to individual table-level assets.
- Unmapped datasets complete without publishing an asset event.

For example, a Customers load can trigger a Customers-specific downstream
DAG without triggering an Orders-specific DAG.

---

## 5. Airflow DAG Workflow

**DAG Name:** `generic_ingestion`

**Schedule:** Event-driven (`schedule=None`)

**Implementation:** Airflow TaskFlow API

**Total Tasks:** 9

```mermaid
flowchart TD

    A{input_file_check}

    A -->|Empty| B[empty_file_found]
    A -->|Non-Empty| C

    subgraph SG["snowflake_ingest - Task Group"]
        C[raw_iceberg_load]
        C --> D[update_raw_iceberg_metadata]
    end

    D --> E{dbt_job_check}

    E -->|Configured| F[run_dbt_job]
    F --> G[update_conformed_iceberg_metadata]

    E -->|Not Configured| H[move_file_to_processed]

    G --> H

    H --> I[update_dataset]

    classDef branch fill:#FBBC04,color:#000000
    classDef snowflake fill:#29B5E8,color:#000000
    classDef dbt fill:#FF694B,color:#ffffff
    classDef complete fill:#34A853,color:#ffffff

    class A,E branch
    class C,D snowflake
    class F,G dbt
    class H,I complete
```

### DAG Task Details

| No. | Task Name | Responsibility |
|---|---|---|
| 1 | `input_file_check` | Validate source file size and determine execution path |
| 2 | `empty_file_found` | Handle zero-byte files |
| 3 | `raw_iceberg_load` | Trigger Snowpipe and monitor ingestion |
| 4 | `update_raw_iceberg_metadata` | Publish Bronze Iceberg metadata |
| 5 | `dbt_job_check` | Determine whether transformation is required |
| 6 | `run_dbt_job` | Trigger and monitor dbt Cloud execution |
| 7 | `update_conformed_iceberg_metadata` | Publish Bronze Plus Iceberg metadata |
| 8 | `move_file_to_processed` | Archive the processed source file |
| 9 | `update_dataset` | Publish table-specific Airflow Asset events |

---

## 6. Metadata-Driven Architecture

The ingestion framework is controlled through a centralized Cloud SQL
configuration table.

**Database:** `airflow_backend`

**Configuration Table:** `etl_configuration_reporting`

The configuration determines how each dataset should be processed
without requiring changes to the Airflow DAG.

### Sample Configuration

| Configuration | Customers | Orders | Products |
|---|---|---|---|
| File name | customers | orders | products |
| DAG | generic_ingestion | generic_ingestion | generic_ingestion |
| Bronze database | BRONZE | BRONZE | BRONZE |
| Schema | RETAIL | RETAIL | RETAIL |
| Bronze table | CUSTOMERS | ORDERS | PRODUCTS |
| Snowpipe | INGESTION_CUSTOMERS | INGESTION_ORDERS | INGESTION_PRODUCTS |
| Bronze Plus table | CUSTOMERS | ORDERS | N/A |
| dbt job | job_customers | job_orders | N/A |
| Transformation | Yes | Yes | No |

### Benefits

- Single reusable ingestion DAG.
- Centralized configuration management.
- Reduced code duplication.
- Table-specific execution behavior.
- Independent processing of multiple datasets.
- Support for both ingestion-only and transformation-enabled datasets.
- New datasets can be onboarded without modifying DAG logic, once
  their required Snowflake objects, permissions and dbt models are configured.

---

## 7. Lakehouse Data Architecture

```mermaid
flowchart LR

    A["Source Files<br/>CSV"] --> B["Landing Zone<br/>GCS"]

    B -->|Snowpipe| C["Bronze Layer<br/>Iceberg Tables"]

    C -->|dbt Cloud| D["Bronze Plus Layer<br/>Iceberg Tables"]

    D --> E["Downstream Processing<br/>Airflow Assets"]

    C -.-> F[("GCS<br/>Parquet and Iceberg Metadata")]
    D -.-> F

    classDef bronze fill:#CD7F32,color:#ffffff
    classDef plus fill:#A0522D,color:#ffffff
    classDef storage fill:#4285F4,color:#ffffff
    classDef downstream fill:#34A853,color:#ffffff

    class C bronze
    class D plus
    class B,F storage
    class E downstream
```

### Landing Zone

- Stores original incoming source files.
- Preserves the original file format.
- Acts as the entry point for event-driven ingestion.

### Bronze Layer

- Stores source-level records with minimal transformation.
- Converts delimited source files into structured Iceberg tables.
- Adds ingestion metadata and audit columns.
- Maintains batch-level traceability.
- Uses Snowpipe for serverless ingestion.

### Bronze Plus Layer

- Reads data from Bronze Iceberg tables.
- Performs batch-specific SQL transformations using dbt.
- Uses incremental append materialization.
- Stores transformed data in Snowflake-managed Iceberg tables.
- Provides a foundation for downstream business transformations.

---

## 8. Google Cloud Storage Structure

```text
lakehouse-project/
│
├── unprocessed/
│   ├── customers.20261222103000666.csv
│   └── orders.20261222103000999.csv
│
├── processed/
│
├── rejected/
│
├── error/
│
├── iceberg/
│   ├── BRONZE/
│   │   └── RETAIL/
│   │       ├── CUSTOMERS/
│   │       └── ORDERS/
│   │
│   └── BRONZE_PLUS/
│       └── RETAIL/
│           ├── customers/
│           └── orders/
│
└── external_biglake/
    ├── BRONZE/
    │   └── RETAIL/
    │       ├── CUSTOMERS/
    │       │   └── iceberg.metadata.json
    │       └── ORDERS/
    │           └── iceberg.metadata.json
    │
    └── BRONZE_PLUS/
        └── RETAIL/
            ├── customers/
            │   └── iceberg.metadata.json
            └── orders/
                └── iceberg.metadata.json
```

The above represents the logical storage structure. Snowflake may
append generated identifiers to physical Iceberg table directories.

The `rejected/` and `error/` directories are reserved for future
automated exception handling.

---

## 9. Airflow Asset-Based Dependencies

The framework supports dynamic, table-specific downstream dependencies
using Airflow Assets and AssetAlias.

```mermaid
flowchart TD

    A[generic_ingestion DAG]

    A --> B[Customers Processing]
    A --> C[Orders Processing]

    B --> D[update_dataset]
    C --> E[update_dataset]

    D --> F["Asset<br/>BRONZE_PLUS.RETAIL.CUSTOMERS"]
    E --> G["Asset<br/>BRONZE_PLUS.RETAIL.ORDERS"]

    F --> H[Customers Downstream DAG]
    G --> I[Orders Downstream DAG]

    classDef asset fill:#4285F4,color:#ffffff
    classDef consumer fill:#34A853,color:#ffffff

    class F,G asset
    class H,I consumer
```

### Asset Configuration

```json
{
    "BRONZE_PLUS.RETAIL.CUSTOMERS": "BRONZE_PLUS.RETAIL.CUSTOMERS",
    "BRONZE_PLUS.RETAIL.ORDERS": "BRONZE_PLUS.RETAIL.ORDERS"
}
```

- A single producer DAG can publish multiple distinct assets.
- Each table maintains an independent asset identity.
- Downstream DAGs subscribe to specific assets.
- Consumers can execute based on data availability rather than
  fixed schedules.
- New asset mappings can be introduced through JSON configuration.

---

## 10. Security and Authentication

- Google Cloud IAM-based service account authentication.
- Cloud SQL IAM database authentication.
- Google Secret Manager for Snowflake credentials.
- Snowflake RSA key-pair authentication.
- Snowflake role-based access control (RBAC).
- Dedicated Snowflake service accounts for ingestion and transformation.
- Snowflake storage integration for accessing GCS.
- Snowflake external volumes for Iceberg storage.
- Airflow Connections for dbt Cloud authentication.
- Sensitive credentials are not embedded in DAG source code.

---

## 11. Monitoring and Error Handling

- Centralized operational logging through Google Cloud Logging.
- Airflow task-level execution monitoring.
- Snowpipe file-specific ingestion history monitoring.
- Snowflake COPY_HISTORY for ingestion troubleshooting.
- dbt Cloud execution status monitoring.
- Batch-level traceability using ETL batch IDs.
- Deterministic DAG run IDs for duplicate notification handling.
- Conditional execution for empty files.
- Task failures for rejected Snowpipe requests and reported load failures.
- Timeout handling for Snowpipe and dbt Cloud execution.
- Warning-based handling for missing Iceberg metadata and metadata
  copy failures.
- Failed processing tasks prevent normal downstream archival.

---

## 12. Key Features

- Event-driven data ingestion.
- Metadata-driven workflow orchestration.
- Reusable generic Airflow DAG.
- Serverless Snowflake ingestion using Snowpipe.
- Open table architecture using Apache Iceberg.
- Separation of compute and storage.
- Incremental data transformation using dbt Cloud.
- Dynamic runtime parameter injection.
- Conditional workflow branching.
- Automated source file archival.
- Table-level data dependency management.
- Secure credential management.
- Batch-level data traceability.
- Configuration-driven dataset onboarding.
- Automated execution without local machine dependencies.

---

## 13. Future Enhancements

- Centralized telemetry framework using Pub/Sub and BigQuery.
- Pipeline execution audit tables.
- End-to-end correlation IDs and workflow lineage.
- Automated rejected and failed file handling.
- Data quality validation using dbt tests.
- Source-to-target reconciliation.
- Idempotent transformation and batch replay handling.
- SCD Type 1 and SCD Type 2 implementations.
- Silver and Gold data layers.
- BigQuery external Iceberg table integration.
- Automated failure notifications.
- CI/CD implementation using GitHub Actions.
- Infrastructure provisioning using Terraform.
- Data consumption through BI dashboards.ements an event-driven, metadata-driven data ingestion
framework using Google Cloud Platform (GCP), Apache Airflow, Snowflake,
Apache Iceberg and dbt Cloud.

The framework automatically processes incoming files, ingests data into
Snowflake-managed Iceberg tables, performs incremental transformations,
publishes Iceberg metadata and triggers downstream workflows using
Airflow Assets.

A single reusable Airflow DAG handles multiple source tables through
configuration-driven processing, eliminating the need to develop
individual ingestion DAGs for every table.

---

## 2. End-to-End Architecture

```mermaid
flowchart TD

    A[Source System] --> B["Google Cloud Storage<br/>unprocessed/"]

    subgraph EVENT["1. Event-Driven Ingestion"]
        B -->|Object Finalize Event| C[Cloud Pub/Sub]
        C --> D[Eventarc]
        D --> E[Cloud Run Function]
        E --> F{Valid File Name?}
        F -->|No| G[Log and Skip]
        F -->|Yes| H[Extract Table Name and Batch ID]
        H --> I[Fetch Ingestion Configuration]
        J[("Cloud SQL - MySQL<br/>etl_configuration_reporting")] --> I
        I --> K{Matching Configuration?}
        K -->|No| G
        K -->|Yes| L[Prepare Dynamic DAG Configuration]
    end

    L -->|Airflow REST API v2| M

    subgraph AIRFLOW["2. Cloud Composer - Apache Airflow"]
        M["generic_ingestion DAG"]
        M --> N{input_file_check}
        N -->|Empty File| O[empty_file_found]
        N -->|Non-Empty File| P[raw_iceberg_load]
    end

    subgraph BRONZE["3. Bronze Layer - Snowflake"]
        Q[Google Secret Manager] -.->|Key Pair Authentication| P
        P --> R[Snowpipe REST API]
        R --> S[Snowflake External Stage]
        B -.->|Read Source File| S
        S --> T[COPY INTO]
        T --> U[("BRONZE<br/>Snowflake-managed Iceberg Table")]
        U --> V[Monitor Snowpipe Load Status]
        V --> W{Load Failed or Timed Out?}
        W -->|Yes| X[Fail Airflow Task]
        W -->|No| Y[update_raw_iceberg_metadata]
    end

    Y --> Z{dbt_job_check}

    subgraph PLUS["4. Bronze Plus Layer - dbt Cloud"]
        Z -->|Job Configured| AA[run_dbt_job]
        AA --> AB[Trigger dbt Cloud Job]
        AB --> AC["dbt build with ETL Batch ID"]
        U -.->|Read Current Batch| AC
        AC --> AD[Incremental Append Transformation]
        AD --> AE[("BRONZE_PLUS<br/>Snowflake-managed Iceberg Table")]
        AE --> AF[update_conformed_iceberg_metadata]
    end

    subgraph STORAGE["5. Iceberg Storage - GCS"]
        AG[("iceberg/<br/>Parquet Data and Metadata")]
        AH[("external_biglake/<br/>iceberg.metadata.json")]
    end

    U -.->|Physical Storage| AG
    AE -.->|Physical Storage| AG
    Y -.->|Publish Latest Metadata| AH
    AF -.->|Publish Latest Metadata| AH

    subgraph ARCHIVE["6. Archival and Downstream Processing"]
        Z -->|No dbt Job| AI[move_file_to_processed]
        AF --> AI
        AI --> AJ["Google Cloud Storage<br/>processed/"]
        AJ --> AK[update_dataset]
        AL[reporting_datasets.json] -.-> AK
        AK --> AM{Asset Mapping Exists?}
        AM -->|Yes| AN[Publish Airflow Asset Event]
        AM -->|No| AO[End]
        AN --> AP[Table-Specific Downstream DAGs]
    end

    classDef gcp fill:#4285F4,color:#ffffff,stroke:#174EA6
    classDef snowflake fill:#29B5E8,color:#000000,stroke:#0077A8
    classDef airflow fill:#017CEE,color:#ffffff,stroke:#0057A8
    classDef dbt fill:#FF694B,color:#ffffff,stroke:#C43E25
    classDef success fill:#34A853,color:#ffffff,stroke:#137333
    classDef failure fill:#EA4335,color:#ffffff,stroke:#A50E0E
    classDef decision fill:#FBBC04,color:#000000,stroke:#E37400

    class B,C,D,E,J,Q,AG,AH,AJ gcp
    class R,S,T,U,AE snowflake
    class M,P,Y,AF,AI,AK airflow
    class AA,AB,AC,AD dbt
    class AN,AP,AO success
    class X failure
    class F,K,N,W,Z,AM decision
```

---

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Google Cloud Storage | Source file landing, archival and Iceberg storage |
| Cloud Pub/Sub | Event-driven messaging |
| Eventarc | Event routing |
| Cloud Run Functions | File validation and dynamic DAG triggering |
| Cloud SQL (MySQL) | Centralized ingestion configuration |
| Cloud Composer | Managed Apache Airflow environment |
| Apache Airflow 3 | Workflow orchestration |
| Google Secret Manager | Secure credential management |
| Snowflake | Data processing and Iceberg table management |
| Snowpipe | Serverless file ingestion |
| Apache Iceberg | Open table format |
| Apache Parquet | Columnar physical data storage |
| dbt Cloud | SQL-based data transformation |
| Airflow Assets | Data-aware downstream scheduling |
| Google Cloud Logging | Operational logging and troubleshooting |
| Python | Orchestration and application development |
| SQL | Data ingestion and transformation |
| GitHub | Source code management and version control |

---

## 4. End-to-End Processing Flow

### Step 1: Source File Arrival

- Source systems upload CSV files into Google Cloud Storage.
- Files are placed inside the `unprocessed/` directory.
- Each file follows a predefined naming convention.
- The filename contains the dataset name and a unique 17-digit batch ID.
- Files are headerless and use a customized `~|*` delimiter.

**File naming convention:**

```text
<table_name>.<YYYYMMDDHHMMSSmmm>.csv
```

**Example:**

```text
customers.20261222103000666.csv
orders.20261222103000999.csv
```

### Step 2: Event-Driven Trigger

- Google Cloud Storage generates an `OBJECT_FINALIZE` event.
- The event is published to a Cloud Pub/Sub topic.
- Eventarc routes the message to a Cloud Run Function.
- The function executes automatically without requiring a scheduled process.

### Step 3: File Validation and Configuration Lookup

The Cloud Run Function performs the following operations:

- Validates the source bucket and incoming directory.
- Validates the filename convention.
- Extracts the dataset name.
- Extracts and validates the ETL batch ID.
- Captures the GCS object generation.
- Connects to Cloud SQL using IAM database authentication.
- Retrieves table-specific ingestion configuration.
- Constructs a dynamic Airflow DAG payload.
- Generates a deterministic DAG run ID to prevent duplicate DAG
  creation for repeated notifications of the same object generation.

### Step 4: Dynamic Airflow DAG Triggering

- The Cloud Run Function invokes the Airflow REST API v2.
- The `generic_ingestion` DAG is triggered dynamically.
- Table-specific configuration is passed through `dag_run.conf`.
- The DAG does not require a fixed execution schedule.
- Multiple datasets can be processed independently using the same DAG.

### Step 5: Input File Validation

- Airflow retrieves the source file metadata from GCS.
- The file size is checked before processing.
- Zero-byte files are routed to the `empty_file_found` task.
- Non-empty files proceed to Snowflake ingestion.

### Step 6: Bronze Layer Ingestion

- Airflow retrieves Snowflake authentication credentials from
  Google Secret Manager.
- Snowflake key-pair authentication establishes secure connectivity.
- The Snowflake Ingest SDK submits the file to the configured Snowpipe.
- Snowpipe reads the file through a Snowflake external stage.
- The `COPY INTO` statement loads records into a Snowflake-managed
  Iceberg table.
- Audit columns are populated during ingestion.
- Physical data is stored in GCS in Apache Parquet format.
- Airflow polls Snowpipe ingestion history to monitor file processing.

**Audit columns include:**

- Surrogate key
- ETL batch ID
- ETL batch date
- Record creation timestamp
- Record update timestamp
- Source filename

### Step 7: Bronze Iceberg Metadata Publication

- Airflow waits for Snowflake to generate Iceberg metadata.
- The latest available metadata JSON file is identified in GCS.
- The metadata file is copied to a standardized external location.
- A consistent metadata filename is maintained for external consumers.

```text
external_biglake/BRONZE/RETAIL/CUSTOMERS/iceberg.metadata.json
```

### Step 8: Conditional dbt Execution

- Airflow checks whether a dbt Cloud job is configured for the dataset.
- If a job is configured, processing continues to the Bronze Plus layer.
- If no job is configured, transformation is skipped.
- Bronze-only datasets proceed directly to file archival.

### Step 9: Bronze Plus Transformation

- Airflow connects to dbt Cloud using `DbtCloudHook`.
- The dbt project, environment and job are identified dynamically.
- The ETL batch ID is injected into the dbt execution command.
- dbt reads the corresponding batch from the Bronze layer.
- Incremental append transformations are performed.
- Transformed records are loaded into Bronze Plus Iceberg tables.
- Airflow monitors dbt Cloud execution until completion or timeout.

**Example dbt command:**

```bash
dbt build --select +customers --vars '{"etlbatchid":"20261222103000666"}'
```

### Step 10: Bronze Plus Metadata Publication

- The latest Bronze Plus Iceberg metadata file is identified.
- Metadata is copied to the standardized external location.
- The same reusable metadata publication logic is used for both layers.

```text
external_biglake/BRONZE_PLUS/RETAIL/customers/iceberg.metadata.json
```

### Step 11: Source File Archival

- Successfully processed source files are copied into `processed/`.
- The original files are deleted from `unprocessed/` after copying.
- Original filenames are preserved for traceability.
- Files remain available for auditing and controlled reprocessing.

### Step 12: Airflow Asset Publication

- Airflow identifies the processed table using runtime configuration.
- Asset definitions are retrieved from `reporting_datasets.json`.
- The corresponding Airflow Asset event is published dynamically.
- Downstream DAGs can subscribe to individual table-level assets.
- Unmapped datasets complete without publishing an asset event.

For example, a Customers load can trigger a Customers-specific downstream
DAG without triggering an Orders-specific DAG.

---

## 5. Airflow DAG Workflow

**DAG Name:** `generic_ingestion`

**Schedule:** Event-driven (`schedule=None`)

**Implementation:** Airflow TaskFlow API

**Total Tasks:** 9

```mermaid
flowchart TD

    A{input_file_check}

    A -->|Empty| B[empty_file_found]
    A -->|Non-Empty| C

    subgraph SG["snowflake_ingest - Task Group"]
        C[raw_iceberg_load]
        C --> D[update_raw_iceberg_metadata]
    end

    D --> E{dbt_job_check}

    E -->|Configured| F[run_dbt_job]
    F --> G[update_conformed_iceberg_metadata]

    E -->|Not Configured| H[move_file_to_processed]

    G --> H

    H --> I[update_dataset]

    classDef branch fill:#FBBC04,color:#000000
    classDef snowflake fill:#29B5E8,color:#000000
    classDef dbt fill:#FF694B,color:#ffffff
    classDef complete fill:#34A853,color:#ffffff

    class A,E branch
    class C,D snowflake
    class F,G dbt
    class H,I complete
```

### DAG Task Details

| No. | Task Name | Responsibility |
|---|---|---|
| 1 | `input_file_check` | Validate source file size and determine execution path |
| 2 | `empty_file_found` | Handle zero-byte files |
| 3 | `raw_iceberg_load` | Trigger Snowpipe and monitor ingestion |
| 4 | `update_raw_iceberg_metadata` | Publish Bronze Iceberg metadata |
| 5 | `dbt_job_check` | Determine whether transformation is required |
| 6 | `run_dbt_job` | Trigger and monitor dbt Cloud execution |
| 7 | `update_conformed_iceberg_metadata` | Publish Bronze Plus Iceberg metadata |
| 8 | `move_file_to_processed` | Archive the processed source file |
| 9 | `update_dataset` | Publish table-specific Airflow Asset events |

---

## 6. Metadata-Driven Architecture

The ingestion framework is controlled through a centralized Cloud SQL
configuration table.

**Database:** `airflow_backend`

**Configuration Table:** `etl_configuration_reporting`

The configuration determines how each dataset should be processed
without requiring changes to the Airflow DAG.

### Sample Configuration

| Configuration | Customers | Orders | Products |
|---|---|---|---|
| File name | customers | orders | products |
| DAG | generic_ingestion | generic_ingestion | generic_ingestion |
| Bronze database | BRONZE | BRONZE | BRONZE |
| Schema | RETAIL | RETAIL | RETAIL |
| Bronze table | CUSTOMERS | ORDERS | PRODUCTS |
| Snowpipe | INGESTION_CUSTOMERS | INGESTION_ORDERS | INGESTION_PRODUCTS |
| Bronze Plus table | CUSTOMERS | ORDERS | N/A |
| dbt job | job_customers | job_orders | N/A |
| Transformation | Yes | Yes | No |

### Benefits

- Single reusable ingestion DAG.
- Centralized configuration management.
- Reduced code duplication.
- Table-specific execution behavior.
- Independent processing of multiple datasets.
- Support for both ingestion-only and transformation-enabled datasets.
- New datasets can be onboarded without modifying DAG logic, once
  their required Snowflake objects, permissions and dbt models are configured.

---

## 7. Lakehouse Data Architecture

```mermaid
flowchart LR

    A["Source Files<br/>CSV"] --> B["Landing Zone<br/>GCS"]

    B -->|Snowpipe| C["Bronze Layer<br/>Iceberg Tables"]

    C -->|dbt Cloud| D["Bronze Plus Layer<br/>Iceberg Tables"]

    D --> E["Downstream Processing<br/>Airflow Assets"]

    C -.-> F[("GCS<br/>Parquet and Iceberg Metadata")]
    D -.-> F

    classDef bronze fill:#CD7F32,color:#ffffff
    classDef plus fill:#A0522D,color:#ffffff
    classDef storage fill:#4285F4,color:#ffffff
    classDef downstream fill:#34A853,color:#ffffff

    class C bronze
    class D plus
    class B,F storage
    class E downstream
```

### Landing Zone

- Stores original incoming source files.
- Preserves the original file format.
- Acts as the entry point for event-driven ingestion.

### Bronze Layer

- Stores source-level records with minimal transformation.
- Converts delimited source files into structured Iceberg tables.
- Adds ingestion metadata and audit columns.
- Maintains batch-level traceability.
- Uses Snowpipe for serverless ingestion.

### Bronze Plus Layer

- Reads data from Bronze Iceberg tables.
- Performs batch-specific SQL transformations using dbt.
- Uses incremental append materialization.
- Stores transformed data in Snowflake-managed Iceberg tables.
- Provides a foundation for downstream business transformations.

---

## 8. Google Cloud Storage Structure

```text
lakehouse-project/
│
├── unprocessed/
│   ├── customers.20261222103000666.csv
│   └── orders.20261222103000999.csv
│
├── processed/
│
├── rejected/
│
├── error/
│
├── iceberg/
│   ├── BRONZE/
│   │   └── RETAIL/
│   │       ├── CUSTOMERS/
│   │       └── ORDERS/
│   │
│   └── BRONZE_PLUS/
│       └── RETAIL/
│           ├── customers/
│           └── orders/
│
└── external_biglake/
    ├── BRONZE/
    │   └── RETAIL/
    │       ├── CUSTOMERS/
    │       │   └── iceberg.metadata.json
    │       └── ORDERS/
    │           └── iceberg.metadata.json
    │
    └── BRONZE_PLUS/
        └── RETAIL/
            ├── customers/
            │   └── iceberg.metadata.json
            └── orders/
                └── iceberg.metadata.json
```

The above represents the logical storage structure. Snowflake may
append generated identifiers to physical Iceberg table directories.

The `rejected/` and `error/` directories are reserved for future
automated exception handling.

---

## 9. Airflow Asset-Based Dependencies

The framework supports dynamic, table-specific downstream dependencies
using Airflow Assets and AssetAlias.

```mermaid
flowchart TD

    A[generic_ingestion DAG]

    A --> B[Customers Processing]
    A --> C[Orders Processing]

    B --> D[update_dataset]
    C --> E[update_dataset]

    D --> F["Asset<br/>BRONZE_PLUS.RETAIL.CUSTOMERS"]
    E --> G["Asset<br/>BRONZE_PLUS.RETAIL.ORDERS"]

    F --> H[Customers Downstream DAG]
    G --> I[Orders Downstream DAG]

    classDef asset fill:#4285F4,color:#ffffff
    classDef consumer fill:#34A853,color:#ffffff

    class F,G asset
    class H,I consumer
```

### Asset Configuration

```json
{
    "BRONZE_PLUS.RETAIL.CUSTOMERS": "BRONZE_PLUS.RETAIL.CUSTOMERS",
    "BRONZE_PLUS.RETAIL.ORDERS": "BRONZE_PLUS.RETAIL.ORDERS"
}
```

- A single producer DAG can publish multiple distinct assets.
- Each table maintains an independent asset identity.
- Downstream DAGs subscribe to specific assets.
- Consumers can execute based on data availability rather than
  fixed schedules.
- New asset mappings can be introduced through JSON configuration.

---

## 10. Security and Authentication

- Google Cloud IAM-based service account authentication.
- Cloud SQL IAM database authentication.
- Google Secret Manager for Snowflake credentials.
- Snowflake RSA key-pair authentication.
- Snowflake role-based access control (RBAC).
- Dedicated Snowflake service accounts for ingestion and transformation.
- Snowflake storage integration for accessing GCS.
- Snowflake external volumes for Iceberg storage.
- Airflow Connections for dbt Cloud authentication.
- Sensitive credentials are not embedded in DAG source code.

---

## 11. Monitoring and Error Handling

- Centralized operational logging through Google Cloud Logging.
- Airflow task-level execution monitoring.
- Snowpipe file-specific ingestion history monitoring.
- Snowflake COPY_HISTORY for ingestion troubleshooting.
- dbt Cloud execution status monitoring.
- Batch-level traceability using ETL batch IDs.
- Deterministic DAG run IDs for duplicate notification handling.
- Conditional execution for empty files.
- Task failures for rejected Snowpipe requests and reported load failures.
- Timeout handling for Snowpipe and dbt Cloud execution.
- Warning-based handling for missing Iceberg metadata and metadata
  copy failures.
- Failed processing tasks prevent normal downstream archival.

---

## 12. Key Features

- Event-driven data ingestion.
- Metadata-driven workflow orchestration.
- Reusable generic Airflow DAG.
- Serverless Snowflake ingestion using Snowpipe.
- Open table architecture using Apache Iceberg.
- Separation of compute and storage.
- Incremental data transformation using dbt Cloud.
- Dynamic runtime parameter injection.
- Conditional workflow branching.
- Automated source file archival.
- Table-level data dependency management.
- Secure credential management.
- Batch-level data traceability.
- Configuration-driven dataset onboarding.
- Automated execution without local machine dependencies.

---

## 13. Future Enhancements

- Centralized telemetry framework using Pub/Sub and BigQuery.
- Pipeline execution audit tables.
- End-to-end correlation IDs and workflow lineage.
- Automated rejected and failed file handling.
- Data quality validation using dbt tests.
- Source-to-target reconciliation.
- Idempotent transformation and batch replay handling.
- SCD Type 1 and SCD Type 2 implementations.
- Silver and Gold data layers.
- BigQuery external Iceberg table integration.
- Automated failure notifications.
- CI/CD implementation using GitHub Actions.
- Infrastructure provisioning using Terraform.
- Data consumption through BI dashboards.
