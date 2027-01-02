-- Gold: units and revenue per product and hour of purchase (UTC).
-- Silver only drops repeats that arrive within its window, so keep the first row of each event here as well.
-- Rebuilt in full, so late events land in the right hour; make it incremental when silver gets large.
select product_id,
       date_trunc('hour', event_time) as hour_start,
       count(*) as purchases,
       sum(quantity) as units,
       sum(amount) as revenue
from (
  select *, row_number() over (partition by event_id order by _kafka_partition, _kafka_offset) as delivery
  from {{ source('purchases_demo_silver', 'purchases_demo') }}
)
where delivery = 1
group by 1, 2
