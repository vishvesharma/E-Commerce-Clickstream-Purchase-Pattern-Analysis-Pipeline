# Validation Report

Generated 2026-12-26 17:33:34 UTC by `scripts/verify_results.py` for Hadoop run `20261225T110920Z`.

The verifier re-reads the real `events.csv` with Python's `csv` module and recomputes sessions, metrics and pairs with separately written logic. It is a checking tool only; all reported results come from Hadoop.

**Result: 47 of 47 checks passed.**

| # | Check | Result | Detail |
|---|---|---|---|
| 1 | Execution framework recorded as YARN | PASS |  |
| 2 | All 4 jobs SUCCEEDED with YARN application ids | PASS | application_1798196380245_0003, application_1798196380245_0004, application_1798196380245_0005, application_1798196380245_0006 |
| 3 | Source CSV SHA-256 matches recorded fingerprint | PASS |  |
| 4 | Header schema is timestamp,visitorid,event,itemid,transactionid | PASS |  |
| 5 | HDFS input size equals local file size | PASS | 94237913 |
| 6 | Raw rows rejected by independent reader = 0 | PASS | {} |
| 7 | VALID_EVENTS counter = independent row count | PASS | 2756101 |
| 8 | VALID_VIEW counter = independent view count | PASS | 2664312 |
| 9 | VALID_ADDTOCART counter = independent addtocart count | PASS | 69332 |
| 10 | VALID_TRANSACTION counter = independent transaction count | PASS | 22457 |
| 11 | Job 1 and Job 3 parsed identical valid rows | PASS |  |
| 12 | SESSION_EVENTS counter = VALID_EVENTS (every event in exactly one session) | PASS |  |
| 13 | Hadoop session lines = independent session count | PASS | 1761675 lines, 0 expected sessions missing |
| 14 | Every Hadoop session line identical to independent recomputation | PASS | 0 mismatches [] |
| 15 | TIED_TIMESTAMP_EVENTS counter = independent tie count | PASS | 3086 |
| 16 | Daily metrics identical to independent recomputation | PASS | 139 dates |
| 17 | Overall summary identical to independent recomputation | PASS |  |
| 18 | Sum of daily rows = overall total for every additive field | PASS |  |
| 19 | Event totals in summary = Job 1 counters | PASS |  |
| 20 | Job 2 read every Job 1 session record | PASS |  |
| 21 | Funnel order: ordered v->c->p <= ordered v->c <= view sessions <= all sessions (every row) | PASS |  |
| 22 | Purchase and cart sessions <= total sessions (every row) | PASS |  |
| 23 | converted + unconverted = carted item-sessions, all non-negative (every row) | PASS |  |
| 24 | Rates recomputed from summed counts, within 0-100 (N/A if denominator 0) | PASS | ordered_view_to_cart_rate_pct=1.9389; ordered_cart_to_purchase_rate_pct=30.5476; ordered_view_to_purchase_rate_pct=0.5923; purchasing_session_rate_pct=0.8116; observed_cart_abandonment_rate_pct=72.5255 |
| 25 | Days with zero carted item-sessions identified (shown as N/A, not 0%) | PASS | 0 such days |
| 26 | BASKETS counter = independent distinct (visitor, transaction) baskets | PASS | 17672 |
| 27 | MULTI_ITEM_BASKETS counter = independent count | PASS | 2643 |
| 28 | DUPLICATE_ITEM_ROWS counter = independent count | PASS |  |
| 29 | PAIRS_EMITTED = sum of k(k-1)/2 over baskets = Job 4 input records | PASS | 10757 |
| 30 | Job 3 output lines = PAIRS_EMITTED | PASS |  |
| 31 | Every exported pair count identical to independent recomputation | PASS | 9688 pairs |
| 32 | No duplicate pair rows in export | PASS |  |
| 33 | All pairs canonical (item_a < item_b), no self-pairs | PASS |  |
| 34 | All counts positive and <= number of multi-item baskets | PASS |  |
| 35 | Sum of pair counts = PAIRS_EMITTED | PASS |  |
| 36 | DISTINCT_PAIRS counter = exported rows | PASS |  |
| 37 | Affinity ranking: count desc, then item ids asc | PASS |  |
| 38 | Spot check A. Views only, no purchase (visitor 0) | PASS |  |
| 39 | Spot check B. View -> cart -> purchase of the same item (visitor 264) | PASS |  |
| 40 | Spot check C. Item carted, only a different item bought (visitor 11248) | PASS |  |
| 41 | Spot check D. Gap > 30 minutes splits the visitor into sessions (visitor 6) | PASS |  |
| 42 | Spot check E. Repeat cart of the same item counted once (visitor 539) | PASS |  |
| 43 | Spot check F. Events with identical timestamps (visitor 745) | PASS |  |
| 44 | Spot check G. Purchase with no recorded view/cart in the session (visitor 419) | PASS |  |
| 45 | Basket spot check visitor 172 transaction 9725 (2 items, 1 pairs) | PASS |  |
| 46 | Basket spot check visitor 3465 transaction 11600 (3 items, 3 pairs) | PASS |  |
| 47 | Basket spot check visitor 4101 transaction 5362 (4 items, 6 pairs) | PASS |  |

## Real visitor histories (spot checks)

### A. Views only, no purchase

Real visitor `0` (anonymised id from the dataset). Raw events:

| UTC time | event | item |
|---|---|---|
| 2015-09-11 20:49:49.439 | view | 285930 |
| 2015-09-11 20:52:39.591 | view | 357564 |
| 2015-09-11 20:55:17.175 | view | 67045 |

Hadoop Job 1 output for this visitor (key, date, start, end, views, carts, purchases, has_view, has_cart, has_purchase, ordered_vc, ordered_vcp, carted, converted, unconverted):

```
0-1	2015-09-11	1442004589439	1442004917175	3	0	0	1	0	0	0	0	0	0	0
```
Independent recomputation agrees: **YES**

### B. View -> cart -> purchase of the same item

Real visitor `264` (anonymised id from the dataset). Raw events:

| UTC time | event | item |
|---|---|---|
| 2015-09-07 17:09:12.830 | view | 161949 |
| 2015-09-07 17:27:29.375 | view | 161949 |
| 2015-09-07 17:31:02.509 | view | 459835 |
| 2015-09-07 17:31:04.088 | addtocart | 459835 |
| 2015-09-07 17:31:06.184 | addtocart | 161949 |
| 2015-09-07 17:34:45.614 | transaction | 459835 |
| 2015-09-07 17:34:45.708 | transaction | 161949 |

Hadoop Job 1 output for this visitor (key, date, start, end, views, carts, purchases, has_view, has_cart, has_purchase, ordered_vc, ordered_vcp, carted, converted, unconverted):

```
264-1	2015-09-07	1441645752830	1441647285708	3	2	2	1	1	1	1	1	2	2	0
```
Independent recomputation agrees: **YES**

### C. Item carted, only a different item bought

Real visitor `11248` (anonymised id from the dataset). Raw events:

| UTC time | event | item |
|---|---|---|
| 2015-05-26 17:27:24.278 | view | 29196 |
| 2015-05-26 17:28:49.421 | addtocart | 29196 |
| 2015-05-26 17:31:05.287 | transaction | 29196 |
| 2015-05-26 17:34:15.287 | view | 409804 |
| 2015-05-26 17:34:33.352 | addtocart | 409804 |
| 2015-05-26 17:36:40.148 | transaction | 409804 |
| 2015-05-26 17:40:54.779 | view | 409804 |
| 2015-05-26 18:21:33.725 | transaction | 409804 |
| 2015-05-26 18:22:43.017 | view | 258058 |
| 2015-05-26 18:23:44.184 | addtocart | 258058 |
| 2015-05-26 18:57:12.381 | view | 312728 |
| 2015-05-26 18:57:14.341 | addtocart | 312728 |
| 2015-05-26 18:57:46.659 | view | 312728 |

Hadoop Job 1 output for this visitor (key, date, start, end, views, carts, purchases, has_view, has_cart, has_purchase, ordered_vc, ordered_vcp, carted, converted, unconverted):

```
11248-1	2015-05-26	1432661244278	1432662054779	3	2	2	1	1	1	1	1	2	2	0
11248-2	2015-05-26	1432664493725	1432664624184	1	1	1	1	1	1	1	0	1	0	1
11248-3	2015-05-26	1432666632381	1432666666659	2	1	0	1	1	0	1	0	1	0	1
```
Independent recomputation agrees: **YES**

### D. Gap > 30 minutes splits the visitor into sessions

Real visitor `6` (anonymised id from the dataset). Raw events:

| UTC time | event | item |
|---|---|---|
| 2015-08-30 06:03:48.202 | addtocart | 65273 |
| 2015-08-30 06:39:38.318 | view | 253615 |
| 2015-08-30 06:40:23.805 | view | 344723 |
| 2015-08-30 06:54:09.385 | view | 344723 |
| 2015-08-30 06:56:33.838 | view | 344723 |
| 2015-08-31 03:21:25.697 | view | 344723 |

Hadoop Job 1 output for this visitor (key, date, start, end, views, carts, purchases, has_view, has_cart, has_purchase, ordered_vc, ordered_vcp, carted, converted, unconverted):

```
6-1	2015-08-30	1440914628202	1440914628202	0	1	0	0	1	0	0	0	1	0	1
6-2	2015-08-30	1440916778318	1440917793838	4	0	0	1	0	0	0	0	0	0	0
6-3	2015-08-31	1440991285697	1440991285697	1	0	0	1	0	0	0	0	0	0	0
```
Independent recomputation agrees: **YES**

### E. Repeat cart of the same item counted once

Real visitor `539` (anonymised id from the dataset). Raw events:

| UTC time | event | item |
|---|---|---|
| 2015-06-16 05:36:01.688 | view | 94371 |
| 2015-06-16 05:37:53.199 | view | 94371 |
| 2015-06-16 05:37:58.637 | addtocart | 94371 |
| 2015-06-16 05:39:38.673 | transaction | 94371 |
| 2015-06-16 05:41:55.269 | view | 94371 |
| 2015-06-16 05:42:04.128 | addtocart | 94371 |
| 2015-06-16 16:09:52.149 | view | 94371 |

Hadoop Job 1 output for this visitor (key, date, start, end, views, carts, purchases, has_view, has_cart, has_purchase, ordered_vc, ordered_vcp, carted, converted, unconverted):

```
539-1	2015-06-16	1434432961688	1434433324128	3	2	1	1	1	1	1	1	1	1	0
539-2	2015-06-16	1434470992149	1434470992149	1	0	0	1	0	0	0	0	0	0	0
```
Independent recomputation agrees: **YES**

### F. Events with identical timestamps

Real visitor `745` (anonymised id from the dataset). Raw events:

| UTC time | event | item |
|---|---|---|
| 2015-08-26 00:08:10.919 | view | 353512 |
| 2015-08-26 00:08:55.041 | addtocart | 246164 |
| 2015-08-26 00:08:55.041 | addtocart | 246164 |
| 2015-08-26 00:09:04.238 | view | 246164 |

Hadoop Job 1 output for this visitor (key, date, start, end, views, carts, purchases, has_view, has_cart, has_purchase, ordered_vc, ordered_vcp, carted, converted, unconverted):

```
745-1	2015-08-26	1440547690919	1440547744238	2	2	0	1	1	0	0	0	1	0	1
```
Independent recomputation agrees: **YES**

### G. Purchase with no recorded view/cart in the session

Real visitor `419` (anonymised id from the dataset). Raw events:

| UTC time | event | item |
|---|---|---|
| 2015-07-29 02:57:46.756 | view | 19278 |
| 2015-07-29 03:02:19.852 | view | 19278 |
| 2015-07-29 03:47:53.631 | addtocart | 19278 |
| 2015-07-29 03:51:39.407 | view | 46391 |
| 2015-07-29 04:03:49.136 | view | 426926 |
| 2015-07-29 05:03:12.695 | transaction | 19278 |

Hadoop Job 1 output for this visitor (key, date, start, end, views, carts, purchases, has_view, has_cart, has_purchase, ordered_vc, ordered_vcp, carted, converted, unconverted):

```
419-1	2015-07-29	1438138666756	1438138939852	2	0	0	1	0	0	0	0	0	0	0
419-2	2015-07-29	1438141673631	1438142629136	2	1	0	1	1	0	0	0	1	0	1
419-3	2015-07-29	1438146192695	1438146192695	0	0	1	0	0	1	0	0	0	0	0
```
Independent recomputation agrees: **YES**


## Real purchase baskets (spot checks)

* Visitor `172`, transaction `9725`: 2 transaction rows, distinct items [10034, 465522] -> 1 pairs: (10034, 465522) Hadoop count 1
* Visitor `3465`, transaction `11600`: 3 transaction rows, distinct items [8523, 114485, 434048] -> 3 pairs: (8523, 114485) Hadoop count 1, (8523, 434048) Hadoop count 1, (114485, 434048) Hadoop count 1
* Visitor `4101`, transaction `5362`: 4 transaction rows, distinct items [104752, 170353, 228066, 400859] -> 6 pairs: (104752, 170353) Hadoop count 1, (104752, 228066) Hadoop count 1, (104752, 400859) Hadoop count 2, (170353, 228066) Hadoop count 1, (170353, 400859) Hadoop count 1, (228066, 400859) Hadoop count 1
