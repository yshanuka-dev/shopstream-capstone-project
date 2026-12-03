INSERT OVERWRITE TABLE shopstream_mart.daily_sales
SELECT CAST(d.full_date AS STRING),COUNT(DISTINCT f.order_id),SUM(f.quantity),CAST(SUM(f.net_amount) AS DECIMAL(20,2))
FROM shopstream_gold.missing_table_simulated_failure f JOIN shopstream_gold.dim_date d ON f.date_key=d.date_key
GROUP BY CAST(d.full_date AS STRING);
INSERT OVERWRITE TABLE shopstream_mart.monthly_category_sales
SELECT substr(CAST(d.full_date AS STRING), 1, 7),p.category,COUNT(DISTINCT f.order_id),SUM(f.quantity),CAST(SUM(f.net_amount) AS DECIMAL(20,2))
FROM shopstream_gold.fact_sales f JOIN shopstream_gold.dim_date d ON f.date_key=d.date_key
JOIN shopstream_gold.dim_product p ON f.product_key=p.product_key
GROUP BY substr(CAST(d.full_date AS STRING), 1, 7),p.category;
INSERT OVERWRITE TABLE shopstream_mart.customer_summary
SELECT c.customer_id,c.customer_name,COUNT(DISTINCT f.order_id),SUM(f.quantity),CAST(SUM(f.net_amount) AS DECIMAL(20,2))
FROM shopstream_gold.fact_sales f JOIN shopstream_gold.dim_customer c ON f.customer_key=c.customer_key
GROUP BY c.customer_id,c.customer_name;
