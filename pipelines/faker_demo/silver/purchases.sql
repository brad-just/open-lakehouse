SELECT id, user_id, product_id, purchased_at, added_to_cart_at, returned_at,
       returned_at IS NOT NULL AS is_returned
FROM (
  SELECT *, row_number() OVER (PARTITION BY id ORDER BY _airbyte_extracted_at DESC) AS rn
  FROM iceberg.bronze.faker_demo_purchases
)
WHERE rn = 1
