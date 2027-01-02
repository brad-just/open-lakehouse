-- The cleaned table, from the same read of Kafka as bronze: one SELECT, row by row (no joins, no aggregates).
-- `deduplicated` has the same columns as `events` in bronze.sql, without the repeats that stream.yaml says to drop.
SELECT
  event_id,
  run_id,
  `sequence`,
  TO_TIMESTAMP_LTZ(event_time, 3) AS event_time,
  user_id,
  product_id,
  quantity,
  CAST(amount_cents / 100.0 AS DECIMAL(18, 2)) AS amount,
  _kafka_partition,
  _kafka_offset,
  _ingested_at
FROM deduplicated
WHERE quantity > 0 AND amount_cents > 0
