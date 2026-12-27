package clickstream;

import org.apache.hadoop.mapreduce.TaskInputOutputContext;

/**
 * Parses and validates one line of the Retailrocket events.csv file:
 *
 *     timestamp,visitorid,event,itemid,transactionid
 *     1433221332117,257597,view,355908,
 *
 * Job 1 (sessions) and Job 3 (baskets) both read the raw file through this class, so both branches of the
 * pipeline accept exactly the same rows and report the same data-quality counters.
 *
 * The file was inspected before coding: it contains only numbers, three event words and empty fields, with no
 * quotes or embedded commas, so String.split(",", -1) is a correct parser. The -1 keeps the trailing empty
 * transactionid field instead of dropping it.
 */
public final class EventParser {

    public static final String HEADER = "timestamp,visitorid,event,itemid,transactionid";

    // Small integer codes for the three event types.
    public static final int VIEW = 0;
    public static final int ADD_TO_CART = 1;
    public static final int TRANSACTION = 2;

    /** Hadoop counters describing every raw line (shown in the job output and on the JobHistory page). */
    public enum Quality {
        INPUT_LINES,              // every line the mapper saw, including the header
        HEADER_ROWS,              // the header line at byte offset 0 of the file
        BLANK_ROWS,
        BAD_FIELD_COUNT,          // not exactly 5 comma-separated fields
        BAD_TIMESTAMP,            // not a positive whole number of milliseconds
        BAD_VISITOR_ID,
        BAD_ITEM_ID,
        UNKNOWN_EVENT_TYPE,       // anything other than view / addtocart / transaction
        VALID_EVENTS,
        VALID_VIEW,
        VALID_ADDTOCART,
        VALID_TRANSACTION,
        TRANSACTION_WITHOUT_ID,   // valid transaction event, but no basket id (cannot be used for pairs)
        NON_TRANSACTION_WITH_ID   // valid view/addtocart that unexpectedly carries a transaction id (id ignored)
    }

    /** Outcome of parsing one line. If status is not VALID_EVENTS the line is rejected and the fields are unused. */
    public static final class Parsed {
        public final Quality status;
        public final long timestamp;
        public final long visitorId;
        public final int type;
        public final long itemId;
        public final String transactionId; // "" when absent

        private Parsed(Quality status, long timestamp, long visitorId, int type, long itemId, String transactionId) {
            this.status = status;
            this.timestamp = timestamp;
            this.visitorId = visitorId;
            this.type = type;
            this.itemId = itemId;
            this.transactionId = transactionId;
        }

        private static Parsed reject(Quality why) {
            return new Parsed(why, 0L, 0L, -1, 0L, "");
        }

        public boolean isValid() {
            return status == Quality.VALID_EVENTS;
        }
    }

    private EventParser() {
    }

    /**
     * Pure parsing function (no Hadoop objects), so it can be tested on its own.
     *
     * @param byteOffset position of the line in the input file (the key TextInputFormat gives the mapper).
     *                   Only the line at offset 0 can be the header, so a split that starts in the middle of the
     *                   file never throws away a real data line.
     */
    public static Parsed parse(long byteOffset, String line) {
        if (byteOffset == 0 && line.trim().equals(HEADER)) {
            return Parsed.reject(Quality.HEADER_ROWS);
        }
        if (line.trim().isEmpty()) {
            return Parsed.reject(Quality.BLANK_ROWS);
        }
        String[] f = line.split(",", -1);
        if (f.length != 5) {
            return Parsed.reject(Quality.BAD_FIELD_COUNT);
        }
        long timestamp = parseLongOr(f[0], -1L);
        if (timestamp <= 0) {
            return Parsed.reject(Quality.BAD_TIMESTAMP);
        }
        long visitorId = parseLongOr(f[1], -1L);
        if (visitorId < 0) {
            return Parsed.reject(Quality.BAD_VISITOR_ID);
        }
        int type = eventCode(f[2].trim());
        if (type < 0) {
            return Parsed.reject(Quality.UNKNOWN_EVENT_TYPE);
        }
        long itemId = parseLongOr(f[3], -1L);
        if (itemId < 0) {
            return Parsed.reject(Quality.BAD_ITEM_ID);
        }
        String transactionId = f[4].trim();
        if (type != TRANSACTION) {
            transactionId = ""; // only purchases belong to a basket
        }
        return new Parsed(Quality.VALID_EVENTS, timestamp, visitorId, type, itemId, transactionId);
    }

    /**
     * Parses a line and updates the shared counters. Returns null when the line is not a valid event,
     * so a mapper can simply write: {@code if (e == null) return;}
     */
    public static Parsed parseAndCount(long byteOffset, String line, TaskInputOutputContext<?, ?, ?, ?> context) {
        context.getCounter(Quality.INPUT_LINES).increment(1);
        Parsed p = parse(byteOffset, line);
        context.getCounter(p.status).increment(1);
        if (!p.isValid()) {
            return null;
        }
        if (p.type == VIEW) {
            context.getCounter(Quality.VALID_VIEW).increment(1);
        } else if (p.type == ADD_TO_CART) {
            context.getCounter(Quality.VALID_ADDTOCART).increment(1);
        } else {
            context.getCounter(Quality.VALID_TRANSACTION).increment(1);
            if (p.transactionId.isEmpty()) {
                context.getCounter(Quality.TRANSACTION_WITHOUT_ID).increment(1);
            }
        }
        if (p.type != TRANSACTION && !line.split(",", -1)[4].trim().isEmpty()) {
            context.getCounter(Quality.NON_TRANSACTION_WITH_ID).increment(1);
        }
        return p;
    }

    public static int eventCode(String event) {
        switch (event) {
            case "view":
                return VIEW;
            case "addtocart":
                return ADD_TO_CART;
            case "transaction":
                return TRANSACTION;
            default:
                return -1;
        }
    }

    private static long parseLongOr(String text, long fallback) {
        try {
            return Long.parseLong(text.trim());
        } catch (NumberFormatException e) {
            return fallback;
        }
    }
}
