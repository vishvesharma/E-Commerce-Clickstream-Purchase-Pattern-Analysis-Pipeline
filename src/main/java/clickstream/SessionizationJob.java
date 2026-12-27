package clickstream;

import java.io.IOException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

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
 * JOB 1: visitor sessionization and per-session behaviour summary.
 *
 * Mapper : (byte offset, raw CSV line)  ->  (visitorid, "timestamp,eventCode,itemid,transactionid")
 * Shuffle: Hadoop groups every event of one visitor under one key. It does NOT sort the values by time.
 * Reducer: copies the visitor's events into a list, sorts them by timestamp, cuts sessions at gaps
 *          longer than 30 minutes, and writes one line per session:
 *
 *   visitor_session_key  session_start_date  session_start_ms  session_end_ms
 *   view_events  cart_events  transaction_events
 *   has_view  has_any_cart  has_any_purchase  has_ordered_view_cart  has_ordered_view_cart_purchase
 *   carted_item_sessions  converted_carted_item_sessions  unconverted_carted_item_sessions
 *
 * The session key (visitorid-sessionNumber) is for local debugging and spot checks only; it is never exported.
 */
public class SessionizationJob {

    /** A new session starts when the gap to the previous event is MORE than 30 minutes (exactly 30 stays). */
    public static final long SESSION_GAP_MS = 30L * 60L * 1000L;

    /** Marks "not seen yet" in the per-item state (all valid timestamps are positive). */
    private static final long NONE = -1L;

    public enum SessionCounters {
        VISITORS,              // reduce() calls = distinct visitors with at least one valid event
        SESSIONS,              // session lines written
        SESSION_EVENTS,        // events placed into sessions (must equal EventParser VALID_EVENTS)
        SESSIONS_SPLIT_BY_GAP, // sessions that started because of a > 30 minute gap (not a visitor's first)
        TIED_TIMESTAMP_EVENTS  // events with exactly the same timestamp as the previous event of the visitor
    }

    // ------------------------------------------------------------------ Mapper

    public static class EventMapper extends Mapper<LongWritable, Text, LongWritable, Text> {
        private final LongWritable visitorKey = new LongWritable();
        private final Text eventValue = new Text();

        @Override
        protected void map(LongWritable offset, Text line, Context context) throws IOException, InterruptedException {
            EventParser.Parsed e = EventParser.parseAndCount(offset.get(), line.toString(), context);
            if (e == null) {
                return; // rejected or header line, already counted
            }
            visitorKey.set(e.visitorId);
            eventValue.set(e.timestamp + "," + e.type + "," + e.itemId + "," + e.transactionId);
            context.write(visitorKey, eventValue);
        }
    }

    // ------------------------------------------------------------------ Reducer

    public static class SessionReducer extends Reducer<LongWritable, Text, Text, Text> {
        private final Text sessionKey = new Text();
        private final Text sessionValue = new Text();

        @Override
        protected void reduce(LongWritable visitor, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            // Hadoop re-uses the same Text object for every value, so copy the numbers out immediately.
            List<long[]> events = new ArrayList<>();
            for (Text value : values) {
                String[] f = value.toString().split(",", -1);
                events.add(new long[] {Long.parseLong(f[0]), Long.parseLong(f[1]), Long.parseLong(f[2])});
            }
            context.getCounter(SessionCounters.VISITORS).increment(1);

            List<SessionSummary> sessions = summarize(events);
            context.getCounter(SessionCounters.TIED_TIMESTAMP_EVENTS).increment(countTies(events));
            for (int i = 0; i < sessions.size(); i++) {
                SessionSummary s = sessions.get(i);
                sessionKey.set(visitor.get() + "-" + (i + 1));
                sessionValue.set(s.toTsv());
                context.write(sessionKey, sessionValue);
                context.getCounter(SessionCounters.SESSIONS).increment(1);
                context.getCounter(SessionCounters.SESSION_EVENTS).increment(s.views + s.carts + s.purchases);
                if (i > 0) {
                    context.getCounter(SessionCounters.SESSIONS_SPLIT_BY_GAP).increment(1);
                }
            }
        }
    }

    // ------------------------------------------------------------------ Session logic (pure Java, unit-testable)

    /** Result for one session. */
    public static final class SessionSummary {
        public long startMs;
        public long endMs;
        public long views;
        public long carts;
        public long purchases;
        public boolean orderedViewCart;          // some item: view, then strictly later addtocart
        public boolean orderedViewCartPurchase;  // some item: view < addtocart < transaction (strictly)
        public long cartedItems;                 // distinct items added to cart in this session
        public long convertedCartedItems;        // ... of which the same item was bought strictly later

        public String startDateUtc() {
            return Instant.ofEpochMilli(startMs).atOffset(ZoneOffset.UTC).toLocalDate().toString();
        }

        public String toTsv() {
            return startDateUtc() + "\t" + startMs + "\t" + endMs
                    + "\t" + views + "\t" + carts + "\t" + purchases
                    + "\t" + flag(views > 0) + "\t" + flag(carts > 0) + "\t" + flag(purchases > 0)
                    + "\t" + flag(orderedViewCart) + "\t" + flag(orderedViewCartPurchase)
                    + "\t" + cartedItems + "\t" + convertedCartedItems + "\t" + (cartedItems - convertedCartedItems);
        }

        private static int flag(boolean b) {
            return b ? 1 : 0;
        }
    }

    /** Earliest/latest times of each event type for ONE item inside ONE session. */
    private static final class ItemState {
        long firstView = NONE;
        long firstCart = NONE;
        long firstCartAfterView = NONE; // earliest addtocart strictly later than the first view
        long lastPurchase = NONE;
    }

    /**
     * Splits one visitor's events into sessions and summarises each session.
     * Each event is {timestamp, eventCode, itemId}. The list is sorted here because the reducer receives values
     * in no particular order.
     */
    public static List<SessionSummary> summarize(List<long[]> events) {
        // Sort by time. The extra tie-breaks only make the order repeatable; no rule below depends on the
        // order of events that share a timestamp, because every "later" test uses strict '<' / '>'.
        events.sort(Comparator.<long[]>comparingLong(e -> e[0]).thenComparingLong(e -> e[1]).thenComparingLong(e -> e[2]));

        List<SessionSummary> sessions = new ArrayList<>();
        int start = 0;
        for (int i = 1; i <= events.size(); i++) {
            boolean endOfSession = i == events.size() || events.get(i)[0] - events.get(i - 1)[0] > SESSION_GAP_MS;
            if (endOfSession) {
                sessions.add(summarizeOneSession(events.subList(start, i)));
                start = i;
            }
        }
        return sessions;
    }

    private static SessionSummary summarizeOneSession(List<long[]> events) {
        SessionSummary s = new SessionSummary();
        s.startMs = events.get(0)[0];
        s.endMs = events.get(events.size() - 1)[0];
        Map<Long, ItemState> items = new HashMap<>();

        for (long[] e : events) { // chronological order
            long time = e[0];
            int type = (int) e[1];
            ItemState st = items.computeIfAbsent(e[2], k -> new ItemState());
            if (type == EventParser.VIEW) {
                s.views++;
                if (st.firstView == NONE) {
                    st.firstView = time;
                }
            } else if (type == EventParser.ADD_TO_CART) {
                s.carts++;
                if (st.firstCart == NONE) {
                    st.firstCart = time;
                }
                // A view at the same millisecond does not count as "before" the cart.
                if (st.firstCartAfterView == NONE && st.firstView != NONE && st.firstView < time) {
                    st.firstCartAfterView = time;
                }
            } else {
                s.purchases++;
                st.lastPurchase = time; // events are sorted, so this ends as the latest purchase time
            }
        }

        for (ItemState st : items.values()) {
            if (st.firstCartAfterView != NONE) {
                s.orderedViewCart = true;
                if (st.lastPurchase > st.firstCartAfterView) {
                    s.orderedViewCartPurchase = true;
                }
            }
            if (st.firstCart != NONE) {
                s.cartedItems++;
                if (st.lastPurchase > st.firstCart) {
                    s.convertedCartedItems++;
                }
            }
        }
        return s;
    }

    /** Number of events whose timestamp equals the previous event's (list must already be sorted). */
    static long countTies(List<long[]> sortedEvents) {
        long ties = 0;
        for (int i = 1; i < sortedEvents.size(); i++) {
            if (sortedEvents.get(i)[0] == sortedEvents.get(i - 1)[0]) {
                ties++;
            }
        }
        return ties;
    }

    // ------------------------------------------------------------------ Job set-up (called by PipelineDriver)

    public static void configure(Job job, Path input, Path output, int reducers) throws IOException {
        job.setJarByClass(SessionizationJob.class);
        job.setInputFormatClass(TextInputFormat.class);
        FileInputFormat.addInputPath(job, input);
        job.setMapperClass(EventMapper.class);
        job.setMapOutputKeyClass(LongWritable.class);
        job.setMapOutputValueClass(Text.class);
        job.setReducerClass(SessionReducer.class);
        job.setNumReduceTasks(reducers);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        FileOutputFormat.setOutputPath(job, output);
    }
}
