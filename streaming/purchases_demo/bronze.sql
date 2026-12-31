-- What lands in the sink table, like a dbt model: one SELECT, no INSERT and no DDL.
-- `events` holds the schema's fields (timestamp-millis arrives as epoch milliseconds) plus where and when they arrived.
-- Bronze keeps every delivered record, so no filtering or de-duplication here, and always the four `_` columns.
SELECT
  event_id,
  run_id,
  `sequence`,
  TO_TIMESTAMP_LTZ(event_time, 3) AS event_time,
  user_id,
  product_id,
  quantity,
  amount_cents,
  _kafka_topic,
  _kafka_partition,
  _kafka_offset,
  _ingested_at
FROM events
