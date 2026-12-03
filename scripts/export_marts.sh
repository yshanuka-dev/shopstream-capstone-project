#!/usr/bin/env bash
set -euo pipefail

# Export validated Hive mart tables to deterministic tab-delimited HDFS directories.
# Runs inside the quickstart container.

sudo -u hdfs hdfs dfs -mkdir -p /shopstream/export
sudo -u hdfs hdfs dfs -chmod -R 777 /shopstream/export

beeline -u 'jdbc:hive2://localhost:10000/default' -e "
INSERT OVERWRITE DIRECTORY '/shopstream/export/daily_sales'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT sale_date, orders_count, units_sold, net_revenue
FROM shopstream_mart.daily_sales;

INSERT OVERWRITE DIRECTORY '/shopstream/export/customer_summary'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT customer_id, customer_name, orders_count, units_purchased, lifetime_value
FROM shopstream_mart.customer_summary;

INSERT OVERWRITE DIRECTORY '/shopstream/export/monthly_category_sales'
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT sale_month, category, orders_count, units_sold, net_revenue
FROM shopstream_mart.monthly_category_sales;
"
