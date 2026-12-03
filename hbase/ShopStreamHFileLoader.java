import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.RegionLocator;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.io.ImmutableBytesWritable;
import org.apache.hadoop.hbase.mapreduce.HFileOutputFormat2;
import org.apache.hadoop.hbase.util.Bytes;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * MapReduce job that converts Hive mart TSV exports in HDFS into sorted HFiles
 * ready for HBase bulk loading via LoadIncrementalHFiles.
 *
 * Java 7 / HBase 1.2.0-cdh5.7.0 compatible.
 */
public class ShopStreamHFileLoader extends Configured implements Tool {

    private static final String MODE_CONF_KEY = "shopstream.mart.mode";
    private static final byte[] CF = Bytes.toBytes("m");

    public static class MartMapper
            extends Mapper<LongWritable, Text, ImmutableBytesWritable, KeyValue> {

        private String mode;
        private final ImmutableBytesWritable outKey = new ImmutableBytesWritable();

        @Override
        protected void setup(Context context) {
            mode = context.getConfiguration().get(MODE_CONF_KEY);
        }

        private void emitCell(Context context, byte[] rkBytes, String qualifier, String value)
                throws IOException, InterruptedException {
            KeyValue kv = new KeyValue(rkBytes, CF, Bytes.toBytes(qualifier), Bytes.toBytes(value));
            context.write(outKey, kv);
        }

        private String formatMoney(String raw) {
            return new BigDecimal(raw.trim()).setScale(2, RoundingMode.HALF_UP).toPlainString();
        }

        private String customerRowKey(String customerId) {
            // Deterministic 4-way bucket prefix matching SPLITS => ['1', '2', '3']
            int numericId = Integer.parseInt(customerId.substring(1));
            int bucket = numericId % 4;
            return bucket + "|" + customerId;
        }

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString();
            if (line.trim().isEmpty()) {
                return;
            }
            String[] cols = line.split("\t", -1);

            if ("daily_sales".equals(mode)) {
                if (cols.length < 4) {
                    throw new IOException("Expected 4 columns for daily_sales, got: " + line);
                }
                byte[] rkBytes = Bytes.toBytes(cols[0].trim());
                outKey.set(rkBytes);
                emitCell(context, rkBytes, "orders_count", cols[1].trim());
                emitCell(context, rkBytes, "units_sold", cols[2].trim());
                emitCell(context, rkBytes, "net_revenue", formatMoney(cols[3]));
            } else if ("customer_summary".equals(mode)) {
                if (cols.length < 5) {
                    throw new IOException("Expected 5 columns for customer_summary, got: " + line);
                }
                String customerId = cols[0].trim();
                byte[] rkBytes = Bytes.toBytes(customerRowKey(customerId));
                outKey.set(rkBytes);
                emitCell(context, rkBytes, "customer_name", cols[1].trim());
                emitCell(context, rkBytes, "orders_count", cols[2].trim());
                emitCell(context, rkBytes, "units_purchased", cols[3].trim());
                emitCell(context, rkBytes, "lifetime_value", formatMoney(cols[4]));
            } else if ("monthly_category_sales".equals(mode)) {
                if (cols.length < 5) {
                    throw new IOException("Expected 5 columns for monthly_category_sales, got: " + line);
                }
                String rowKeyStr = cols[0].trim() + "#" + cols[1].trim();
                byte[] rkBytes = Bytes.toBytes(rowKeyStr);
                outKey.set(rkBytes);
                emitCell(context, rkBytes, "orders_count", cols[2].trim());
                emitCell(context, rkBytes, "units_sold", cols[3].trim());
                emitCell(context, rkBytes, "net_revenue", formatMoney(cols[4]));
            } else {
                throw new IllegalArgumentException("Unsupported mode: " + mode);
            }
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 4) {
            System.err.println(
                "Usage: ShopStreamHFileLoader <daily_sales|customer_summary|monthly_category_sales> "
                + "<hbase_table> <input_hdfs_dir> <output_hfile_dir>");
            return 1;
        }

        String mode = args[0];
        String tableNameStr = args[1];
        Path inputDir = new Path(args[2]);
        Path outputDir = new Path(args[3]);

        Configuration conf = getConf();
        conf.set(MODE_CONF_KEY, mode);

        Job job = Job.getInstance(conf, "ShopStream HFile Load - " + tableNameStr);
        job.setJarByClass(ShopStreamHFileLoader.class);
        job.setMapperClass(MartMapper.class);
        job.setMapOutputKeyClass(ImmutableBytesWritable.class);
        job.setMapOutputValueClass(KeyValue.class);
        job.setInputFormatClass(TextInputFormat.class);

        FileInputFormat.addInputPath(job, inputDir);
        FileOutputFormat.setOutputPath(job, outputDir);

        Connection conn = ConnectionFactory.createConnection(conf);
        try {
            TableName tableName = TableName.valueOf(tableNameStr);
            Table table = conn.getTable(tableName);
            RegionLocator regionLocator = conn.getRegionLocator(tableName);
            try {
                // Configures TotalOrderPartitioner, KeyValueSortReducer, and HFileOutputFormat2
                // using the target table's live region split boundaries.
                HFileOutputFormat2.configureIncrementalLoad(job, table, regionLocator);
                return job.waitForCompletion(true) ? 0 : 1;
            } finally {
                regionLocator.close();
                table.close();
            }
        } finally {
            conn.close();
        }
    }

    public static void main(String[] args) throws Exception {
        Configuration conf = HBaseConfiguration.create();
        int exitCode = ToolRunner.run(conf, new ShopStreamHFileLoader(), args);
        System.exit(exitCode);
    }
}
