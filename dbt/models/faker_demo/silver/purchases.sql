select id, user_id, product_id, purchased_at, added_to_cart_at, returned_at,
       returned_at is not null as is_returned
from (
  select *, row_number() over (partition by id order by _airbyte_extracted_at desc) as rn
  from {{ source('faker_demo_bronze', 'faker_demo_purchases') }}
)
where rn = 1
