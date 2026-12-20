-- Gold: business-ready mart, one row per product with units, returns and revenue.
SELECT p.make, p.model, p.year,
       count(*) AS purchases,
       count_if(u.is_returned) AS returns,
       round(sum(IF(u.is_returned, 0, p.price)), 2) AS net_revenue
FROM iceberg.silver.purchases u
JOIN iceberg.silver.products p ON p.id = u.product_id
GROUP BY 1, 2, 3
