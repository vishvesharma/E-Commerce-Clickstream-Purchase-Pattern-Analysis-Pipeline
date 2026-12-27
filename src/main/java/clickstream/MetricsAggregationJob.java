package clickstream;

import java.io.IOException;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

/**
 * JOB 2: daily and overall metric aggregation (reads the output of Job 1).
 *
 * Mapper : one session line  ->  (session_start_date, count vector) and ("ALL", same count vector)
 * Reducer: adds the vectors element by element, like Word Count adds 1s.
 *
 * Output (tab separated, one line per date plus one "ALL" line):
 *   date_or_ALL  followed by the METRICS columns below, in this order.
 *
 * Percentages are NOT calculated here: they are derived later from these summed integer counts, so an overall
 * rate is never an average of daily rates.
 */
public class MetricsAggregationJob {

    public static final String TOTAL_KEY = "ALL";

    /** Column order of the count vector (and of the output file after the date column). */
    public static final String[] METRICS = {
        "sessions",
        "view_events",
        "cart_events",
        "transaction_events",
        "sessions_with_view",
        "sessions_with_cart",
        "sessions_with_purchase",
        "ordered_view_cart_sessions",
        "ordered_view_cart_purchase_sessions",
        "carted_item_sessions",
        "converted_carted_item_sessions",
        "unconverted_carted_item_sessions"
    };

    public enum MetricCounters { SESSION_RECORDS_READ, MALFORMED_SESSION_RECORDS, OUTPUT_ROWS }

    // ------------------------------------------------------------------ Mapper

    public static class SessionMetricsMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text dateKey = new Text();
        private final Text totalKey = new Text(TOTAL_KEY);
        private final Text vector = new Text();

        @Override
        protected void map(LongWritable offset, Text line, Context context) throws IOException, InterruptedException {
            // Job 1 schema: key, date, start_ms, end_ms, views, carts, purchases, has_view, has_cart, has_purchase,
            //               ordered_vc, ordered_vcp, carted_items, converted_items, unconverted_items  (15 fields)
            String[] f = line.toString().split("\t", -1);
            if (f.length != 15) {
                context.getCounter(MetricCounters.MALFORMED_SESSION_RECORDS).increment(1);
                return;
            }
            context.getCounter(MetricCounters.SESSION_RECORDS_READ).increment(1);
            // Same order as METRICS: 1 session, 3 event counts, 3 "any" flags, 2 ordered-funnel flags, 3 item counts.
            String counts = "1," + f[4] + "," + f[5] + "," + f[6]
                    + "," + f[7] + "," + f[8] + "," + f[9]
                    + "," + f[10] + "," + f[11]
                    + "," + f[12] + "," + f[13] + "," + f[14];
            vector.set(counts);
            dateKey.set(f[1]);
            context.write(dateKey, vector);   // daily total
            context.write(totalKey, vector);  // overall total
        }
    }

    // ------------------------------------------------------------------ Combiner (optional optimisation)

    /**
     * Pre-adds vectors on the map side to shrink the shuffle. Addition is associative and commutative and the
     * combiner's input and output use the same comma format, so results are identical with or without it.
     */
    public static class SumCombiner extends Reducer<Text, Text, Text, Text> {
        private final Text out = new Text();

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            out.set(join(sum(values), ","));
            context.write(key, out);
        }
    }

    // ------------------------------------------------------------------ Reducer

    public static class SumReducer extends Reducer<Text, Text, Text, Text> {
        private final Text out = new Text();

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            out.set(join(sum(values), "\t"));
            context.write(key, out);
            context.getCounter(MetricCounters.OUTPUT_ROWS).increment(1);
        }
    }

    static long[] sum(Iterable<Text> values) {
        long[] total = new long[METRICS.length];
        for (Text value : values) {
            String[] parts = value.toString().split(",");
            for (int i = 0; i < total.length; i++) {
                total[i] += Long.parseLong(parts[i]);
            }
        }
        return total;
    }

    static String join(long[] numbers, String separator) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < numbers.length; i++) {
            if (i > 0) {
                sb.append(separator);
            }
            sb.append(numbers[i]);
        }
        return sb.toString();
    }

    // ------------------------------------------------------------------ Job set-up

    public static void configure(Job job, Path input, Path output) throws IOException {
        job.setJarByClass(MetricsAggregationJob.class);
        job.setInputFormatClass(TextInputFormat.class);
        FileInputFormat.addInputPath(job, input);
        job.setMapperClass(SessionMetricsMapper.class);
        job.setCombinerClass(SumCombiner.class);
        job.setReducerClass(SumReducer.class);
        job.setNumReduceTasks(1); // ~140 dates + ALL: one small, date-sorted output file
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        FileOutputFormat.setOutputPath(job, output);
    }
}
