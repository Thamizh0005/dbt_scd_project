{% set scd_type = var('scd_type', 'type2') %}

{{ config(
    alias='dim_customer_' ~ scd_type,
    materialized='incremental'
) }}

with source_data as (
    select * from {{ ref('stg_customer') }}
),

snapshot_data as (
    select * from {{ ref('customer_snapshot') }}
)

{% if scd_type == 'type2' %}

-- SCD Type 2 logic from snapshot
, final as (
    select
        CUSTOMER_ID,
        NAME,
        ADDRESS,
        EMAIL,
        dbt_valid_from,
        dbt_valid_to,
        is_current
    from snapshot_data
)

{% elif scd_type == 'type3' %}

-- SCD Type 3 logic using current and previous addresses
, ranked as (
    select *,
           row_number() over (partition by CUSTOMER_ID order by dbt_valid_from desc) as rn
    from snapshot_data
)

, current as (
    select CUSTOMER_ID, ADDRESS as current_address from ranked where rn = 1
)

, previous as (
    select CUSTOMER_ID, ADDRESS as previous_address from ranked where rn = 2
)

, final as (
    select
        curr.CUSTOMER_ID,
        curr.current_address,
        prev.previous_address
    from current curr
    left join previous prev
      on curr.CUSTOMER_ID = prev.CUSTOMER_ID
)

{% else %}

-- SCD Type 1 logic using just the latest source data
, final as (
    select * from source_data
)

{% endif %}

select * from final



dbt run --select dim_customer --vars '{"scd_type": "type2"}'