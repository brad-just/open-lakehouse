-- Silver: one clean row per user (latest extract wins), typed, without Airbyte bookkeeping columns.
select id, name, email, age, gender, nationality, occupation, created_at, updated_at
from (
  select *, row_number() over (partition by id order by _airbyte_extracted_at desc) as rn
  from {{ source('faker_demo_bronze', 'faker_demo_users') }}
)
where rn = 1
