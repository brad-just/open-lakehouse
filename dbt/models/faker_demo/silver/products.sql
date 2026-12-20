select id, make, model, year, price
from (
  select *, row_number() over (partition by id order by _airbyte_extracted_at desc) as rn
  from {{ source('faker_demo_bronze', 'faker_demo_products') }}
)
where rn = 1
