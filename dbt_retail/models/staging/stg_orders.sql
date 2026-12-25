with source_data as (
    select
        orders_sk,
        etlbatchid,
        etl_batch_date,
        cast(sysdate() as timestamp_ntz(6)) as create_date_time,
        cast(sysdate() as timestamp_ntz(6)) as update_date_time,
        trim(enriched_filename) as enriched_filename,
        coalesce(trim(order_id), '') as order_id,
        trim(customer_id) as customer_id,
        trim(order_date) as order_date,
        trim(order_status) as order_status,
        try_to_number(trim(order_amount), 18, 2) as order_amount,
        trim(payment_method) as payment_method,
        trim(date_modified) as date_modified
    from {{ source('bronze.retail', 'orders') }}
    where etlbatchid = '{{ var("etlbatchid", "29990813033518227") }}'
),
stg_data as (
    select
        source_data.*,
        0 as current_ind,
        sha2(concat_ws('|',
            coalesce(order_id, ''),
            coalesce(customer_id, ''),
            coalesce(order_date, ''),
            coalesce(order_status, ''),
            coalesce(to_varchar(order_amount), ''),
            coalesce(payment_method, ''),
            coalesce(date_modified, '')
        ), 256) as hash_key
    from source_data
)
select *
from stg_data
qualify row_number() over (
    partition by order_id
    order by date_modified desc nulls last, create_date_time desc, hash_key asc
) = 1
