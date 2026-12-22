# Lakehouse-Migration
This repository contains Lakehouse Migration code of Airflow, Snowflake and DBT


personal-lakehouse-project/
│
├── cloud_function/
│   ├── main.py
│   └── requirements.txt
│
├── cloud_sql/
│   └── ingestion_config.sql
│
├── airflow/
│   └── generic_ingestion.py
│
├── snowflake/
│   ├── setup.sql
│   └── bronze/
│       ├── customers.sql
│       └── orders.sql
│
├── dbt/
│   ├── dbt_project.yml
│   └── models/
│       ├── schema.yml
│       ├── staging/
│       │   ├── stg_customers.sql
│       │   └── stg_orders.sql
│       └── bronze_plus/
│           ├── customers.sql
│           └── orders.sql
│
└── README.md

<img width="838" height="373" alt="image" src="https://github.com/user-attachments/assets/27d1341a-8d74-4456-a3aa-76294ced4a8b" />
