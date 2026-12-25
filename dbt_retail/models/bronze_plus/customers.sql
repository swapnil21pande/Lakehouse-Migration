{{
    config(
        materialized='incremental',
        incremental_strategy='append',
        table_format='iceberg',
        external_volume='RAW_ICEBERG_TABLES',
        base_location_root='BRONZE_PLUS'
    )
}}

{% set batch_id = dbt.escape_single_quotes(var('etlbatchid') | string) %}

select
    customers_sk,
    etlbatchid,
    etl_batch_date,
    create_date_time,
    update_date_time,
    enriched_filename,
    customer_id,
    name 

from {{ source('bronze.retail', 'customers') }}

where etlbatchid = to_number('{{ batch_id }}')

  and etl_batch_date = to_date(
      left('{{ batch_id }}', 8),
      'YYYYMMDD'
  )  