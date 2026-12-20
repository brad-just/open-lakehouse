-- Gold: business-ready mart, one row per product with units, returns and revenue.
select p.make, p.model, p.year,
       count(*) as purchases,
       count_if(u.is_returned) as returns,
       round(sum(if(u.is_returned, 0, p.price)), 2) as net_revenue
from {{ ref('purchases') }} u
join {{ ref('products') }} p on p.id = u.product_id
group by 1, 2, 3
