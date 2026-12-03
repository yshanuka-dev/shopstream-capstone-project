-- Grain: one order line on an order that is COMPLETED and has a PAID payment.
-- Use an order-key set to avoid payment-to-line fanout.
INSERT OVERWRITE TABLE shopstream_gold.fact_sales
SELECT li.order_item_id,o.order_id,c.customer_key,p.product_key,
 CAST(regexp_replace(CAST(o.order_date AS STRING), '-', '') AS INT),li.quantity,li.unit_price,
 CAST(li.quantity * li.unit_price AS DECIMAL(18,2)),
 CAST(li.quantity * li.unit_price - li.net_amount AS DECIMAL(18,2)),li.net_amount
FROM shopstream_silver.order_items li
JOIN shopstream_silver.orders o ON li.order_id=o.order_id
JOIN shopstream_gold.dim_customer c ON o.customer_id=c.customer_id
JOIN shopstream_gold.dim_product p ON li.product_id=p.product_id
JOIN (SELECT DISTINCT order_id FROM shopstream_silver.payments WHERE payment_status='PAID') paid ON o.order_id=paid.order_id
WHERE o.order_status='COMPLETED';
