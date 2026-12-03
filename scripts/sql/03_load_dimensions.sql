INSERT OVERWRITE TABLE shopstream_gold.dim_customer
SELECT customer_id,customer_id,customer_name,city,created_date FROM shopstream_silver.customers;
INSERT OVERWRITE TABLE shopstream_gold.dim_product
SELECT product_id,product_id,product_name,category,list_price,product_status FROM shopstream_silver.products;
INSERT OVERWRITE TABLE shopstream_gold.dim_date
SELECT DISTINCT CAST(regexp_replace(CAST(order_date AS STRING), '-', '') AS INT),order_date,YEAR(order_date),MONTH(order_date),DAY(order_date)
FROM shopstream_silver.orders;
