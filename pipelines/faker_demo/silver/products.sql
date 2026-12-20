SELECT id, make, model, year, price
FROM (
  SELECT *, row_number() OVER (PARTITION BY id ORDER BY _airbyte_extracted_at DESC) AS rn
  FROM iceberg.bronze.faker_demo_products
)
WHERE rn = 1
