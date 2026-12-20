-- Silver: one clean row per user (latest extract wins), typed, without Airbyte bookkeeping columns.
SELECT id, name, email, age, gender, nationality, occupation, created_at, updated_at
FROM (
  SELECT *, row_number() OVER (PARTITION BY id ORDER BY _airbyte_extracted_at DESC) AS rn
  FROM iceberg.bronze.faker_demo_users
)
WHERE rn = 1
