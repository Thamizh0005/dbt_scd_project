select
  CUSTOMER_ID,
  NAME,
  ADDRESS,
  EMAIL,
  UPDATED_AT
from {{ source('exercise_source', 'CUSTOMER_SOURCE') }}