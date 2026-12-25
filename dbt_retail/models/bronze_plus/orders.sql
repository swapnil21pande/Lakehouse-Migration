with stg_data as (
    select * from {{ ref('stg_orders') }}
)
{% if is_incremental() %}
, target_keys as (
    select order_id, hash_key, current_ind
    from {{ this }}
),
upsert_data as (
    -- new, changed and reactivated records
    select stg_data.*
    from stg_data
    left join target_keys on target_keys.order_id = stg_data.order_id
    where target_keys.order_id is null
       or target_keys.current_ind = 1
       or not equal_null(target_keys.hash_key, stg_data.hash_key)
),
unchanged_data as (
    -- active records identical to the source: only the batch columns move to the current batch
    select t.* replace (
        stg_data.orders_sk as orders_sk,
        stg_data.etlbatchid as etlbatchid,
        stg_data.etl_batch_date as etl_batch_date,
        stg_data.enriched_filename as enriched_filename
    )
    from {{ this }} t
    inner join stg_data on stg_data.order_id = t.order_id
    where t.current_ind = 0
      and equal_null(t.hash_key, stg_data.hash_key)
),
expired_data as (
    -- active target rows missing from a non-empty full-snapshot batch;
    -- etlbatchid / etl_batch_date are intentionally left unchanged
    select t.* replace (
        cast(sysdate() as timestamp_ntz(6)) as update_date_time,
        1 as current_ind
    )
    from {{ this }} t
    where t.current_ind = 0
      and exists (select 1 from stg_data)
      and not exists (select 1 from stg_data s where s.order_id = t.order_id)
)
select * from upsert_data
union all
select * from unchanged_data
union all
select * from expired_data
{% else %}
select * from stg_data
{% endif %}
