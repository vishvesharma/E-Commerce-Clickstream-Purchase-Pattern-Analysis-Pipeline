package clickstream;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.TreeSet;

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
 * JOB 3: purchase baskets -> product pairs.
 *
 * Mapper : raw CSV line  ->  ("visitorid:transactionid", itemid)   only for transaction rows that have an id
 * Shuffle: all items bought in one basket meet in one reduce() call.
 * Reducer: removes duplicate items, sorts the ids, and writes every unordered pair (a < b) once with count 1:
 *
 *   item_a  item_b  1
 *
 * A basket with k distinct items gives k*(k-1)/2 pairs; a one-item basket gives none.
 */
public class TransactionPairJob {

    public enum BasketCounters {
        BASKET_ITEM_ROWS,          // transaction rows with an id that reached the reducer
        SKIPPED_NO_TRANSACTION_ID, // transaction rows without a basket id (cannot be grouped)
        BASKETS,                   // distinct (visitor, transaction id) baskets
        MULTI_ITEM_BASKETS,        // baskets with 2 or more distinct items
        DUPLICATE_ITEM_ROWS,       // repeated item rows inside a basket (removed before pairing)
        PAIRS_EMITTED
    }

    // ------------------------------------------------------------------ Mapper

    public static class BasketMapper extends Mapper<LongWritable, Text, Text, LongWritable> {
        private final Text basketKey = new Text();
        private final LongWritable item = new LongWritable();

        @Override
        protected void map(LongWritable offset, Text line, Context context) throws IOException, InterruptedException {
            EventParser.Parsed e = EventParser.parseAndCount(offset.get(), line.toString(), context);
            if (e == null || e.type != EventParser.TRANSACTION) {
                return;
            }
            if (e.transactionId.isEmpty()) {
                context.getCounter(BasketCounters.SKIPPED_NO_TRANSACTION_ID).increment(1);
                return; // never guess which basket it belongs to
            }
            // Visitor id is part of the key so two visitors can never be mixed even if ids repeated.
            basketKey.set(e.visitorId + ":" + e.transactionId);
            item.set(e.itemId);
            context.write(basketKey, item);
        }
    }

    // ------------------------------------------------------------------ Reducer

    public static class PairReducer extends Reducer<Text, LongWritable, Text, LongWritable> {
        private static final LongWritable ONE = new LongWritable(1);
        private final Text pair = new Text();

        @Override
        protected void reduce(Text basket, Iterable<LongWritable> items, Context context)
                throws IOException, InterruptedException {
            List<Long> rows = new ArrayList<>();
            for (LongWritable item : items) {
                rows.add(item.get()); // copy the primitive value; Hadoop re-uses the LongWritable object
            }
            List<long[]> pairs = canonicalPairs(rows);
            long distinct = distinctCount(rows);

            context.getCounter(BasketCounters.BASKET_ITEM_ROWS).increment(rows.size());
            context.getCounter(BasketCounters.BASKETS).increment(1);
            context.getCounter(BasketCounters.DUPLICATE_ITEM_ROWS).increment(rows.size() - distinct);
            if (distinct >= 2) {
                context.getCounter(BasketCounters.MULTI_ITEM_BASKETS).increment(1);
            }
            for (long[] p : pairs) {
                pair.set(p[0] + "\t" + p[1]);
                context.write(pair, ONE);
                context.getCounter(BasketCounters.PAIRS_EMITTED).increment(1);
            }
        }
    }

    /**
     * Pure helper: de-duplicates the items of one basket, sorts them ascending and returns every pair
     * {a, b} with a < b exactly once (no self-pairs, no b-a duplicates).
     */
    public static List<long[]> canonicalPairs(Collection<Long> basketItems) {
        Long[] items = new TreeSet<>(basketItems).toArray(new Long[0]);
        List<long[]> pairs = new ArrayList<>();
        for (int i = 0; i < items.length; i++) {
            for (int j = i + 1; j < items.length; j++) {
                pairs.add(new long[] {items[i], items[j]});
            }
        }
        return pairs;
    }

    private static long distinctCount(Collection<Long> items) {
        return new TreeSet<>(items).size();
    }

    // ------------------------------------------------------------------ Job set-up

    public static void configure(Job job, Path input, Path output, int reducers) throws IOException {
        job.setJarByClass(TransactionPairJob.class);
        job.setInputFormatClass(TextInputFormat.class);
        FileInputFormat.addInputPath(job, input);
        job.setMapperClass(BasketMapper.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(LongWritable.class);
        job.setReducerClass(PairReducer.class);
        job.setNumReduceTasks(reducers);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(LongWritable.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        FileOutputFormat.setOutputPath(job, output);
    }
}
