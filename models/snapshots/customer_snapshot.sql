{% snapshot customer_snapshot %}

{{
  config(
    target_schema='PUBLIC',
    unique_key='CUSTOMER_ID',
    strategy='timestamp',
    updated_at='UPDATED_AT'
  )
}}

select
  CUSTOMER_ID,
  NAME,
  ADDRESS,
  EMAIL,
  UPDATED_AT
from {{ source('exercise_source', 'CUSTOMER_SOURCE') }}

{% endsnapshot %}
