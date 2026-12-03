#!/usr/bin/env bash
set -euo pipefail

# Create generation-specific pre-split HBase tables, generate sorted HFiles via
# ShopStreamHFileLoader, and bulk-load them via LoadIncrementalHFiles.
# Runs inside the quickstart container.
# Note: Does NOT flip shopstream_meta; pointer flip happens only after reconcile.py passes.

if [ "$#" -ne 1 ]; then
  echo "Usage: $0 <generation_id>" >&2
  exit 1
fi

GEN="$1"
WORK_DIR="/home/cloudera/shopstream-capstone"
cd "$WORK_DIR"

# Compile JAR if missing or source changed
if [ ! -f hbase/shopstream-hfile.jar ] || [ hbase/ShopStreamHFileLoader.java -nt hbase/shopstream-hfile.jar ]; then
  mkdir -p hbase/build
  javac -cp "$(hbase classpath)" -d hbase/build hbase/ShopStreamHFileLoader.java
  jar cf hbase/shopstream-hfile.jar -C hbase/build .
fi

# Ensure metadata table and generation-specific tables exist (idempotent across retries)
hbase shell -n << EOF
unless list('shopstream_meta').include?('shopstream_meta')
  create 'shopstream_meta', {NAME => 'm', VERSIONS => 5, BLOOMFILTER => 'ROW', DATA_BLOCK_ENCODING => 'NONE', COMPRESSION => 'NONE'}
end
unless list('daily_sales_${GEN}').include?('daily_sales_${GEN}')
  create 'daily_sales_${GEN}', {NAME => 'm', VERSIONS => 1, BLOOMFILTER => 'ROW', DATA_BLOCK_ENCODING => 'NONE', COMPRESSION => 'NONE'}, SPLITS => ['2026-04', '2026-07', '2026-10']
end
unless list('customer_summary_${GEN}').include?('customer_summary_${GEN}')
  create 'customer_summary_${GEN}', {NAME => 'm', VERSIONS => 1, BLOOMFILTER => 'ROW', DATA_BLOCK_ENCODING => 'NONE', COMPRESSION => 'NONE'}, SPLITS => ['1', '2', '3']
end
unless list('monthly_category_${GEN}').include?('monthly_category_${GEN}')
  create 'monthly_category_${GEN}', {NAME => 'm', VERSIONS => 1, BLOOMFILTER => 'ROW', DATA_BLOCK_ENCODING => 'NONE', COMPRESSION => 'NONE'}, SPLITS => ['2026-07']
end
EOF

export HADOOP_CLASSPATH=$(hbase mapredcp)

hdfs dfs -rm -r -f "/shopstream/hfiles/${GEN}"
hdfs dfs -mkdir -p "/shopstream/hfiles/${GEN}"

hadoop jar hbase/shopstream-hfile.jar ShopStreamHFileLoader \
  daily_sales "daily_sales_${GEN}" /shopstream/export/daily_sales "/shopstream/hfiles/${GEN}/daily_sales"

hadoop jar hbase/shopstream-hfile.jar ShopStreamHFileLoader \
  customer_summary "customer_summary_${GEN}" /shopstream/export/customer_summary "/shopstream/hfiles/${GEN}/customer_summary"

hadoop jar hbase/shopstream-hfile.jar ShopStreamHFileLoader \
  monthly_category_sales "monthly_category_${GEN}" /shopstream/export/monthly_category_sales "/shopstream/hfiles/${GEN}/monthly_category_sales"

sudo -u hdfs hdfs dfs -chmod -R 777 "/shopstream/hfiles/${GEN}"

hbase org.apache.hadoop.hbase.mapreduce.LoadIncrementalHFiles "/shopstream/hfiles/${GEN}/daily_sales" "daily_sales_${GEN}"
hbase org.apache.hadoop.hbase.mapreduce.LoadIncrementalHFiles "/shopstream/hfiles/${GEN}/customer_summary" "customer_summary_${GEN}"
hbase org.apache.hadoop.hbase.mapreduce.LoadIncrementalHFiles "/shopstream/hfiles/${GEN}/monthly_category_sales" "monthly_category_${GEN}"

echo "Bulk load complete for generation ${GEN}"
