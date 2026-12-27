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
import org.apache.hadoop.mapreduce.lib.reduce.LongSumReducer;

/**
 * JOB 4: product-affinity counts (reads the output of Job 3). This is the Word Count practical with
 * "item_a item_b" pairs in place of words.
 *
 * Mapper : "item_a  item_b  1"  ->  ("item_a<TAB>item_b", 1)
 * Combiner: Hadoop's own LongSumReducer pre-adds the 1s on the map side (safe: addition, same types).
 * Reducer: adds the counts for each pair.
 *
 * Output: item_a  item_b  co_purchase_basket_count  (number of distinct baskets that contained both items)
 */
public class PairFrequencyJob {

    public enum PairCounters { PAIR_RECORDS_READ, MALFORMED_PAIR_RECORDS, SELF_PAIRS_REJECTED, DISTINCT_PAIRS }

    // ------------------------------------------------------------------ Mapper

    public static class PairMapper extends Mapper<LongWritable, Text, Text, LongWritable> {
        private final Text pairKey = new Text();
        private final LongWritable count = new LongWritable();

        @Override
        protected void map(LongWritable offset, Text line, Context context) throws IOException, InterruptedException {
            String[] f = line.toString().split("\t", -1);
            long a;
            long b;
            long c;
            try {
                a = Long.parseLong(f[0]);
                b = Long.parseLong(f[1]);
                c = Long.parseLong(f[2]);
            } catch (RuntimeException ex) { // wrong number of fields or not a number
                context.getCounter(PairCounters.MALFORMED_PAIR_RECORDS).increment(1);
                return;
            }
            if (f.length != 3 || c <= 0) {
                context.getCounter(PairCounters.MALFORMED_PAIR_RECORDS).increment(1);
                return;
            }
            if (a == b) {
                context.getCounter(PairCounters.SELF_PAIRS_REJECTED).increment(1);
                return;
            }
            // Normalise so that the same two items always form the same key (smaller id first).
            pairKey.set(Math.min(a, b) + "\t" + Math.max(a, b));
            count.set(c);
            context.write(pairKey, count);
            context.getCounter(PairCounters.PAIR_RECORDS_READ).increment(1);
        }
    }

    // ------------------------------------------------------------------ Reducer

    public static class PairCountReducer extends Reducer<Text, LongWritable, Text, LongWritable> {
        private final LongWritable total = new LongWritable();

        @Override
        protected void reduce(Text pair, Iterable<LongWritable> counts, Context context)
                throws IOException, InterruptedException {
            long sum = 0;
            for (LongWritable c : counts) {
                sum += c.get();
            }
            total.set(sum);
            context.write(pair, total);
            context.getCounter(PairCounters.DISTINCT_PAIRS).increment(1);
        }
    }

    // ------------------------------------------------------------------ Job set-up

    public static void configure(Job job, Path input, Path output, int reducers) throws IOException {
        job.setJarByClass(PairFrequencyJob.class);
        job.setInputFormatClass(TextInputFormat.class);
        FileInputFormat.addInputPath(job, input);
        job.setMapperClass(PairMapper.class);
        job.setCombinerClass(LongSumReducer.class);
        job.setReducerClass(PairCountReducer.class);
        job.setNumReduceTasks(reducers);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(LongWritable.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        FileOutputFormat.setOutputPath(job, output);
    }
}
