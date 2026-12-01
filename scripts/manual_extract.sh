#!/usr/bin/env bash
set -euo pipefail
OUT=${1:-/c/Users/yshan/OneDrive/Desktop/Capstones/shopstream-capstone/shopstream-capstone-project/data/shopstream_extract}
rm -rf "$OUT"; mkdir -p "$OUT"
declare -A COLS=(
 [customers]="customer_id,customer_name,email,city,created_date"
 [products]="product_id,product_name,category,list_price,product_status"
 [orders]="order_id,customer_id,order_date,order_status"
 [order_items]="order_item_id,order_id,product_id,quantity,unit_price,discount_pct,net_amount"
 [payments]="payment_id,order_id,amount,payment_date,payment_status"
)
for t in "${!COLS[@]}"; do
  docker exec shopstream-pg psql -U postgres -X -d shopstream -At \
    -c "\copy (SELECT ${COLS[$t]} FROM $t ORDER BY 1) TO STDOUT WITH (FORMAT csv)" > "$OUT/$t.csv"
  echo "$t: $(wc -l < "$OUT/$t.csv") lines"
done
