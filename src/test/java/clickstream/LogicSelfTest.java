package clickstream;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Small pure-function checks of the Java helper logic, run by scripts/build.sh after compiling.
 *
 * The tiny event lists below are hand-written UNIT-TEST INPUTS for individual rules (for example "exactly 30
 * minutes apart"). They are NOT project data and never appear in any reported result; all results come from the
 * real Retailrocket events.csv processed on Hadoop. No JUnit is needed: a failed check exits with status 1.
 */
public final class LogicSelfTest {

    private static int failures = 0;
    private static final long T = 1_433_000_000_000L;   // arbitrary base time for the unit cases
    private static final long MIN = 60_000L;
    private static final int V = EventParser.VIEW;
    private static final int C = EventParser.ADD_TO_CART;
    private static final int P = EventParser.TRANSACTION;

    public static void main(String[] args) {
        parserRules();
        sessionRules();
        pairRules();
        if (failures > 0) {
            System.out.println("LogicSelfTest: " + failures + " check(s) FAILED");
            System.exit(1);
        }
        System.out.println("LogicSelfTest: all checks passed");
    }

    private static void parserRules() {
        check("header skipped only at offset 0", EventParser.parse(0, EventParser.HEADER).status == EventParser.Quality.HEADER_ROWS);
        check("header text elsewhere is a bad row", EventParser.parse(500, EventParser.HEADER).status == EventParser.Quality.BAD_TIMESTAMP);
        EventParser.Parsed view = EventParser.parse(42, "1433221332117,257597,view,355908,");
        check("trailing empty transaction id kept", view.isValid() && view.transactionId.isEmpty() && view.itemId == 355908);
        EventParser.Parsed buy = EventParser.parse(42, "1433221332117,257597,transaction,355908,4000");
        check("transaction id read", buy.isValid() && buy.type == P && buy.transactionId.equals("4000"));
        check("transaction without id is still a valid event", EventParser.parse(42, "1433221332117,1,transaction,5,").isValid());
        check("blank row", EventParser.parse(42, "   ").status == EventParser.Quality.BLANK_ROWS);
        check("4 fields rejected", EventParser.parse(42, "1,2,view,3").status == EventParser.Quality.BAD_FIELD_COUNT);
        check("bad timestamp", EventParser.parse(42, "abc,2,view,3,").status == EventParser.Quality.BAD_TIMESTAMP);
        check("unknown event", EventParser.parse(42, "1433221332117,2,click,3,").status == EventParser.Quality.UNKNOWN_EVENT_TYPE);
        check("bad item id", EventParser.parse(42, "1433221332117,2,view,,").status == EventParser.Quality.BAD_ITEM_ID);
    }

    private static void sessionRules() {
        // Gap of exactly 30 minutes stays in one session; 30 minutes + 1 ms starts a new one.
        check("exactly 30 min = same session", sessions(ev(T, V, 1), ev(T + 30 * MIN, V, 1)).size() == 1);
        check("30 min + 1 ms = new session", sessions(ev(T, V, 1), ev(T + 30 * MIN + 1, V, 1)).size() == 2);

        // Values arrive unsorted from the shuffle; the reducer must sort them.
        SessionizationJob.SessionSummary s = one(ev(T + 2 * MIN, P, 7), ev(T, V, 7), ev(T + MIN, C, 7));
        check("ordered view->cart->purchase (unsorted input)", s.orderedViewCart && s.orderedViewCartPurchase
                && s.cartedItems == 1 && s.convertedCartedItems == 1);

        s = one(ev(T, V, 7), ev(T + MIN, C, 7), ev(T + 2 * MIN, P, 8));
        check("cart item 7, bought item 8 = unconverted, no funnel purchase", s.orderedViewCart
                && !s.orderedViewCartPurchase && s.cartedItems == 1 && s.convertedCartedItems == 0 && s.purchases == 1);

        s = one(ev(T, V, 7), ev(T, C, 7), ev(T + MIN, P, 7));
        check("view and cart at same ms: order not inferred", !s.orderedViewCart && !s.orderedViewCartPurchase
                && s.convertedCartedItems == 1);

        s = one(ev(T, V, 7), ev(T + MIN, C, 7), ev(T + MIN, P, 7));
        check("cart and purchase at same ms: not converted", s.orderedViewCart && !s.orderedViewCartPurchase
                && s.convertedCartedItems == 0);

        s = one(ev(T, P, 9));
        check("direct purchase counts as purchase but not funnel", s.purchases == 1 && !s.orderedViewCart
                && !s.orderedViewCartPurchase && s.cartedItems == 0);

        s = one(ev(T, V, 3), ev(T + MIN, C, 3), ev(T + 2 * MIN, C, 3), ev(T + 3 * MIN, C, 4));
        check("repeat cart of one item counts once per session", s.carts == 3 && s.cartedItems == 2);

        s = one(ev(T, C, 5), ev(T + MIN, V, 5), ev(T + 2 * MIN, C, 5), ev(T + 3 * MIN, P, 5));
        check("cart, view, cart again, purchase = ordered", s.orderedViewCart && s.orderedViewCartPurchase);

        List<SessionizationJob.SessionSummary> two = sessions(ev(T, C, 1), ev(T + 31 * MIN, P, 1));
        check("purchase in a later session does not convert the earlier cart",
                two.size() == 2 && two.get(0).convertedCartedItems == 0 && two.get(1).purchases == 1);

        s = one(ev(Date2015_05_03_235900, V, 1), ev(Date2015_05_03_235900 + 2 * MIN, V, 1));
        check("session crossing midnight keeps its start date", s.startDateUtc().equals("2015-05-03"));
    }

    private static final long Date2015_05_03_235900 = 1_430_697_540_000L; // 2015-05-03T23:59:00Z

    private static void pairRules() {
        List<long[]> p = TransactionPairJob.canonicalPairs(Arrays.asList(30L, 10L, 20L, 10L));
        check("k=3 distinct items -> 3 pairs, duplicates ignored", p.size() == 3);
        check("pairs canonical a<b and sorted", p.get(0)[0] == 10 && p.get(0)[1] == 20 && p.get(1)[1] == 30
                && p.get(2)[0] == 20 && p.get(2)[1] == 30);
        check("one-item basket -> no pairs", TransactionPairJob.canonicalPairs(Arrays.asList(5L, 5L)).isEmpty());
        List<Long> big = new ArrayList<>();
        for (long i = 1; i <= 31; i++) {
            big.add(i);
        }
        check("k=31 -> 31*30/2 = 465 pairs", TransactionPairJob.canonicalPairs(big).size() == 465);
    }

    // ---------------------------------------------------------------- helpers

    private static long[] ev(long time, int type, long item) {
        return new long[] {time, type, item};
    }

    private static List<SessionizationJob.SessionSummary> sessions(long[]... events) {
        return SessionizationJob.summarize(new ArrayList<>(Arrays.asList(events)));
    }

    private static SessionizationJob.SessionSummary one(long[]... events) {
        List<SessionizationJob.SessionSummary> list = sessions(events);
        check("expected exactly one session", list.size() == 1);
        return list.get(0);
    }

    private static void check(String name, boolean ok) {
        System.out.println((ok ? "  PASS  " : "  FAIL  ") + name);
        if (!ok) {
            failures++;
        }
    }
}
