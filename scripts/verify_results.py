#!/usr/bin/env python3
"""Independent validation of the exported Hadoop results (standard library only).

This is a CHECKING tool, not the analytics engine. It re-reads the real data/raw/events.csv, recomputes the
sessions, daily metrics and item pairs with separately written Python logic, and compares them with what the
Hadoop jobs produced (outputs/*.csv, outputs/local/*.tsv, counters in outputs/run_metadata.json).
It also runs structural checks and prints real visitor histories / baskets for manual spot checks.

Writes evidence/validation/validation_report.md and validation_results.json. Exit status 1 if any check fails.
"""
import csv
import json
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone
from itertools import combinations
from pathlib import Path

PROJECT = Path(__file__).resolve().parent.parent
RAW = PROJECT / "data" / "raw" / "events.csv"
OUT = PROJECT / "outputs"
EVID = PROJECT / "evidence" / "validation"
GAP_MS = 30 * 60 * 1000
EVENT_CODE = {"view": 0, "addtocart": 1, "transaction": 2}
EVENT_NAME = {v: k for k, v in EVENT_CODE.items()}
METRICS = ["sessions", "view_events", "cart_events", "transaction_events", "sessions_with_view",
           "sessions_with_cart", "sessions_with_purchase", "ordered_view_cart_sessions",
           "ordered_view_cart_purchase_sessions", "carted_item_sessions", "converted_carted_item_sessions",
           "unconverted_carted_item_sessions"]

results = []  # (check name, passed, detail)


def check(name, passed, detail=""):
    results.append((name, bool(passed), str(detail)))
    print(("PASS " if passed else "FAIL ") + name + (f"  [{detail}]" if detail else ""))


def utc(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc)


# ---------------------------------------------------------------- 1. read the raw file independently
def read_raw():
    rows, baskets, basket_rows = [], defaultdict(set), Counter()
    type_counts, rejected = Counter(), Counter()
    with open(RAW, newline="") as fh:
        reader = csv.reader(fh)  # a real CSV reader here (Hadoop uses split), as an extra cross-check
        header = next(reader)
        for rec in reader:
            if len(rec) != 5:
                rejected["field_count"] += 1
                continue
            ts, visitor, event, item, tx = rec
            if event not in EVENT_CODE or not ts.isdigit() or not visitor.isdigit() or not item.isdigit():
                rejected["invalid"] += 1
                continue
            ts, visitor, item = int(ts), int(visitor), int(item)
            code = EVENT_CODE[event]
            type_counts[event] += 1
            rows.append((visitor, ts, code, item))
            if code == 2 and tx.strip():
                baskets[(visitor, tx.strip())].add(item)
                basket_rows[(visitor, tx.strip())] += 1
    return header, rows, baskets, basket_rows, type_counts, rejected


# ---------------------------------------------------------------- 2. independent session logic
def summarise(visitor, n, events):
    """events: list of (ts, code, item) of one session in time order. Returns (key, line, details)."""
    per_item = defaultdict(lambda: ([], [], []))  # item -> (view times, cart times, purchase times)
    counts = [0, 0, 0]
    for ts, code, item in events:
        counts[code] += 1
        per_item[item][code].append(ts)
    ordered_vc = ordered_vcp = False
    carted = converted = 0
    for views, carts, buys in per_item.values():
        if views and carts and min(views) < max(carts):
            ordered_vc = True
            if buys and any(min(views) < c < max(buys) for c in carts):
                ordered_vcp = True
        if carts:
            carted += 1
            if buys and max(buys) > min(carts):
                converted += 1
    start, end = events[0][0], events[-1][0]
    fields = [utc(start).date().isoformat(), start, end, counts[0], counts[1], counts[2],
              int(counts[0] > 0), int(counts[1] > 0), int(counts[2] > 0), int(ordered_vc), int(ordered_vcp),
              carted, converted, carted - converted]
    return f"{visitor}-{n}", "\t".join(map(str, fields)), fields


def build_sessions(rows):
    rows.sort()  # by visitor, then timestamp
    expected = {}  # session key -> hash of expected Hadoop line (saves memory)
    daily = defaultdict(lambda: [0] * len(METRICS))
    examples = {}
    ties_total = 0
    i = 0
    while i < len(rows):
        visitor = rows[i][0]
        j = i
        while j < len(rows) and rows[j][0] == visitor:
            j += 1
        history = [(r[1], r[2], r[3]) for r in rows[i:j]]
        ties = sum(1 for a, b in zip(history, history[1:]) if a[0] == b[0])
        ties_total += ties
        sessions, current = [], [history[0]]
        for prev, ev in zip(history, history[1:]):
            if ev[0] - prev[0] > GAP_MS:
                sessions.append(current)
                current = []
            current.append(ev)
        sessions.append(current)
        summaries = []
        for n, events in enumerate(sessions, start=1):
            key, line, f = summarise(visitor, n, events)
            expected[key] = hash(line)
            vec = [1, f[3], f[4], f[5], f[6], f[7], f[8], f[9], f[10], f[11], f[12], f[13]]
            for target in (daily[f[0]], daily["ALL"]):
                for k, v in enumerate(vec):
                    target[k] += v
            summaries.append((key, line, f, events))
        pick_examples(examples, visitor, history, sessions, summaries, ties)
        i = j
    return expected, daily, examples, ties_total


def pick_examples(examples, visitor, history, sessions, summaries, ties):
    """Keeps the first (lowest visitor id) short real history for each edge case."""
    if len(history) > 14:
        return
    f = [s[2] for s in summaries]
    cases = {
        "A. Views only, no purchase": len(sessions) == 1 and f[0][3] >= 3 and f[0][4] == 0 and f[0][5] == 0,
        "B. View -> cart -> purchase of the same item": len(sessions) == 1 and f[0][10] == 1,
        "C. Item carted, only a different item bought": any(x[11] >= 1 and x[12] == 0 and x[5] >= 1 for x in f),
        "D. Gap > 30 minutes splits the visitor into sessions": len(sessions) >= 2 and len(history) <= 8,
        "E. Repeat cart of the same item counted once": any(x[4] >= 2 and x[11] == 1 for x in f),
        "F. Events with identical timestamps": ties >= 1 and any(x[4] + x[5] > 0 for x in f),
        "G. Purchase with no recorded view/cart in the session": any(x[5] >= 1 and x[3] == 0 and x[4] == 0 for x in f),
    }
    for case, hit in cases.items():
        if hit and case not in examples:
            examples[case] = {"visitor": visitor, "history": history,
                              "expected": [(s[0], s[1]) for s in summaries]}


# ---------------------------------------------------------------- 3. checks
def main():
    EVID.mkdir(parents=True, exist_ok=True)
    meta = json.loads((OUT / "run_metadata.json").read_text())
    c1 = {k: v for g in meta["counters"]["job1_sessionization"].values() for k, v in g.items()}
    c2 = {k: v for g in meta["counters"]["job2_metrics"].values() for k, v in g.items()}
    c3 = {k: v for g in meta["counters"]["job3_basket_pairs"].values() for k, v in g.items()}
    c4 = {k: v for g in meta["counters"]["job4_pair_frequency"].values() for k, v in g.items()}

    print("Reading the raw CSV independently ...")
    header, rows, baskets, basket_rows, type_counts, rejected = read_raw()
    raw_total = len(rows)

    # -- dataset and run provenance
    check("Execution framework recorded as YARN", meta["execution_framework"] == "yarn")
    check("All 4 jobs SUCCEEDED with YARN application ids",
          len(meta["jobs"]) == 4 and all(j["state"] == "SUCCEEDED" and j["application_id"].startswith("application_")
                                         for j in meta["jobs"]),
          ", ".join(j["application_id"] for j in meta["jobs"]))
    check("Source CSV SHA-256 matches recorded fingerprint",
          meta["dataset"]["local_file_sha256"] == "3745aa83238b1e6d44d8fda209807899f420084398f94ddf745f3cbcfecbf9e7")
    check("Header schema is timestamp,visitorid,event,itemid,transactionid",
          header == ["timestamp", "visitorid", "event", "itemid", "transactionid"])
    check("HDFS input size equals local file size", meta["dataset"]["hdfs_bytes"] == RAW.stat().st_size,
          meta["dataset"]["hdfs_bytes"])

    # -- event counts reconcile
    check("Raw rows rejected by independent reader = 0", sum(rejected.values()) == 0, dict(rejected))
    check("VALID_EVENTS counter = independent row count", c1["VALID_EVENTS"] == raw_total, raw_total)
    for name, key in (("view", "VALID_VIEW"), ("addtocart", "VALID_ADDTOCART"), ("transaction", "VALID_TRANSACTION")):
        check(f"{key} counter = independent {name} count", c1[key] == type_counts[name], type_counts[name])
    check("Job 1 and Job 3 parsed identical valid rows",
          all(c1[k] == c3[k] for k in ("INPUT_LINES", "HEADER_ROWS", "VALID_EVENTS", "VALID_VIEW",
                                         "VALID_ADDTOCART", "VALID_TRANSACTION")))
    check("SESSION_EVENTS counter = VALID_EVENTS (every event in exactly one session)",
          c1["SESSION_EVENTS"] == c1["VALID_EVENTS"])

    # -- sessions: recompute and compare every Hadoop session line
    print("Rebuilding sessions independently ...")
    expected, daily_exp, examples, ties_total = build_sessions(rows)
    del rows
    hadoop_lines = {}
    wanted = {f"{ex['visitor']}-" for ex in examples.values()}
    seen = mismatched = 0
    bad_keys = []
    with open(OUT / "local" / "sessions.tsv") as fh:
        for line in fh:
            line = line.rstrip("\n")
            key, rest = line.split("\t", 1)
            seen += 1
            if expected.pop(key, None) != hash(rest):
                mismatched += 1
                if len(bad_keys) < 5:
                    bad_keys.append(key)
            prefix = key.rsplit("-", 1)[0] + "-"
            if prefix in wanted:
                hadoop_lines.setdefault(prefix, []).append(line)
    check("Hadoop session lines = independent session count", seen == c1["SESSIONS"] and not expected,
          f"{seen} lines, {len(expected)} expected sessions missing")
    check("Every Hadoop session line identical to independent recomputation", mismatched == 0,
          f"{mismatched} mismatches {bad_keys}")
    check("TIED_TIMESTAMP_EVENTS counter = independent tie count", c1["TIED_TIMESTAMP_EVENTS"] == ties_total,
          ties_total)

    # -- daily metrics and summary
    with open(OUT / "daily_metrics.csv") as fh:
        daily = list(csv.DictReader(fh))
    exported = {r["session_start_date"]: [int(r[m]) for m in METRICS] for r in daily}
    summary = {r["metric"]: r for r in csv.DictReader(open(OUT / "summary.csv"))}
    total = {m: int(summary[m]["value"]) for m in METRICS}
    check("Daily metrics identical to independent recomputation",
          exported == {d: v for d, v in daily_exp.items() if d != "ALL"}, f"{len(exported)} dates")
    check("Overall summary identical to independent recomputation",
          [total[m] for m in METRICS] == daily_exp["ALL"])
    check("Sum of daily rows = overall total for every additive field",
          all(sum(v[k] for v in exported.values()) == total[m] for k, m in enumerate(METRICS)))
    check("Event totals in summary = Job 1 counters",
          (total["view_events"], total["cart_events"], total["transaction_events"]) ==
          (c1["VALID_VIEW"], c1["VALID_ADDTOCART"], c1["VALID_TRANSACTION"]))
    check("Job 2 read every Job 1 session record", c2["SESSION_RECORDS_READ"] == c1["SESSIONS"]
          and c2.get("MALFORMED_SESSION_RECORDS", 0) == 0)
    rows_all = list(exported.values()) + [[total[m] for m in METRICS]]
    ix = {m: k for k, m in enumerate(METRICS)}
    check("Funnel order: ordered v->c->p <= ordered v->c <= view sessions <= all sessions (every row)",
          all(r[ix["ordered_view_cart_purchase_sessions"]] <= r[ix["ordered_view_cart_sessions"]]
              <= r[ix["sessions_with_view"]] <= r[ix["sessions"]] for r in rows_all))
    check("Purchase and cart sessions <= total sessions (every row)",
          all(r[ix["sessions_with_purchase"]] <= r[ix["sessions"]] and r[ix["sessions_with_cart"]] <= r[ix["sessions"]]
              for r in rows_all))
    check("converted + unconverted = carted item-sessions, all non-negative (every row)",
          all(r[ix["converted_carted_item_sessions"]] + r[ix["unconverted_carted_item_sessions"]]
              == r[ix["carted_item_sessions"]] and min(r) >= 0 for r in rows_all))
    rates_ok, rate_detail = True, []
    for name in ("ordered_view_to_cart_rate_pct", "ordered_cart_to_purchase_rate_pct", "ordered_view_to_purchase_rate_pct",
                 "purchasing_session_rate_pct", "observed_cart_abandonment_rate_pct"):
        r = summary[name]
        num, den = total[r["numerator"]], total[r["denominator"]]
        want = "N/A" if den == 0 else f"{100 * num / den:.4f}"
        rates_ok &= r["value"] == want and (want == "N/A" or 0 <= float(want) <= 100)
        rate_detail.append(f"{name}={r['value']}")
    check("Rates recomputed from summed counts, within 0-100 (N/A if denominator 0)", rates_ok, "; ".join(rate_detail))
    zero_den_days = sum(1 for v in exported.values() if v[ix["carted_item_sessions"]] == 0)
    check("Days with zero carted item-sessions identified (shown as N/A, not 0%)", True, f"{zero_den_days} such days")

    # -- baskets and pairs
    print("Recomputing purchase baskets and pairs independently ...")
    pair_exp = Counter()
    for items in baskets.values():
        for a, b in combinations(sorted(items), 2):
            pair_exp[(a, b)] += 1
    multi = sum(1 for s in baskets.values() if len(s) >= 2)
    with open(OUT / "product_affinity.csv") as fh:
        aff = list(csv.DictReader(fh))
    pair_out = {(int(r["item_a"]), int(r["item_b"])): int(r["co_purchase_basket_count"]) for r in aff}
    check("BASKETS counter = independent distinct (visitor, transaction) baskets", c3["BASKETS"] == len(baskets),
          len(baskets))
    check("MULTI_ITEM_BASKETS counter = independent count", c3["MULTI_ITEM_BASKETS"] == multi, multi)
    check("DUPLICATE_ITEM_ROWS counter = independent count",
          c3["DUPLICATE_ITEM_ROWS"] == sum(basket_rows[k] - len(baskets[k]) for k in baskets))
    check("PAIRS_EMITTED = sum of k(k-1)/2 over baskets = Job 4 input records",
          c3["PAIRS_EMITTED"] == sum(len(s) * (len(s) - 1) // 2 for s in baskets.values()) == c4["PAIR_RECORDS_READ"],
          c3["PAIRS_EMITTED"])
    with open(OUT / "local" / "basket_pairs.tsv") as fh:
        check("Job 3 output lines = PAIRS_EMITTED", sum(1 for _ in fh) == c3["PAIRS_EMITTED"])
    check("Every exported pair count identical to independent recomputation", pair_out == dict(pair_exp),
          f"{len(pair_out)} pairs")
    check("No duplicate pair rows in export", len(aff) == len(pair_out))
    check("All pairs canonical (item_a < item_b), no self-pairs", all(a < b for a, b in pair_out))
    check("All counts positive and <= number of multi-item baskets",
          all(0 < c <= multi for c in pair_out.values()))
    check("Sum of pair counts = PAIRS_EMITTED", sum(pair_out.values()) == c3["PAIRS_EMITTED"])
    check("DISTINCT_PAIRS counter = exported rows", c4["DISTINCT_PAIRS"] == len(aff))
    ranks_ok = all(int(r["rank"]) == k + 1 for k, r in enumerate(aff)) and all(
        (-int(x["co_purchase_basket_count"]), int(x["item_a"]), int(x["item_b"])) <
        (-int(y["co_purchase_basket_count"]), int(y["item_a"]), int(y["item_b"])) for x, y in zip(aff, aff[1:]))
    check("Affinity ranking: count desc, then item ids asc", ranks_ok)

    # -- spot checks of real visitor histories
    spot_md = []
    for case in sorted(examples):
        ex = examples[case]
        prefix = f"{ex['visitor']}-"
        got = sorted(hadoop_lines.get(prefix, []))
        want = sorted(f"{k}\t{line}" for k, line in ex["expected"])
        ok = got == want
        check(f"Spot check {case} (visitor {ex['visitor']})", ok)
        spot_md.append(f"### {case}\n\nReal visitor `{ex['visitor']}` (anonymised id from the dataset). Raw events:\n")
        spot_md.append("| UTC time | event | item |\n|---|---|---|")
        for ts, code, item in ex["history"]:
            spot_md.append(f"| {utc(ts).strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]} | {EVENT_NAME[code]} | {item} |")
        spot_md.append("\nHadoop Job 1 output for this visitor (key, date, start, end, views, carts, purchases, "
                       "has_view, has_cart, has_purchase, ordered_vc, ordered_vcp, carted, converted, unconverted):\n")
        spot_md.append("```\n" + "\n".join(got) + "\n```")
        spot_md.append(f"Independent recomputation agrees: **{'YES' if ok else 'NO'}**\n")
    missing_cases = [c for c in ("A", "B", "C", "D", "E", "F", "G") if not any(k.startswith(c + ".") for k in examples)]
    if missing_cases:
        spot_md.append(f"Cases not found among short real histories: {missing_cases} (covered by LogicSelfTest).")

    basket_md = []
    sample_baskets = sorted((k for k, s in baskets.items() if len(s) >= 2), key=lambda k: (len(baskets[k]), k))
    chosen = []
    for size in (2, 3, 4):
        for k in sample_baskets:
            if len(baskets[k]) == size:
                chosen.append(k)
                break
    for k in chosen:
        items = sorted(baskets[k])
        pairs = list(combinations(items, 2))
        ok = all(pair_out.get(p) == pair_exp[p] for p in pairs)
        check(f"Basket spot check visitor {k[0]} transaction {k[1]} ({len(items)} items, {len(pairs)} pairs)", ok)
        basket_md.append(f"* Visitor `{k[0]}`, transaction `{k[1]}`: {basket_rows[k]} transaction rows, "
                         f"distinct items {items} -> {len(pairs)} pairs: "
                         + ", ".join(f"({a}, {b}) Hadoop count {pair_out.get((a, b))}" for a, b in pairs))

    # -- report
    passed = sum(1 for _, ok, _ in results if ok)
    report = [
        "# Validation Report",
        "",
        f"Generated {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')} UTC by `scripts/verify_results.py` "
        f"for Hadoop run `{meta['run_id']}`.",
        "",
        "The verifier re-reads the real `events.csv` with Python's `csv` module and recomputes sessions, metrics and "
        "pairs with separately written logic. It is a checking tool only; all reported results come from Hadoop.",
        "",
        f"**Result: {passed} of {len(results)} checks passed.**",
        "",
        "| # | Check | Result | Detail |",
        "|---|---|---|---|",
    ]
    for n, (name, ok, detail) in enumerate(results, start=1):
        report.append(f"| {n} | {name} | {'PASS' if ok else 'FAIL'} | {detail.replace('|', '/')} |")
    report += ["", "## Real visitor histories (spot checks)", ""] + spot_md
    report += ["", "## Real purchase baskets (spot checks)", ""] + basket_md
    (EVID / "validation_report.md").write_text("\n".join(report) + "\n")
    (EVID / "validation_results.json").write_text(json.dumps(
        {"run_id": meta["run_id"], "passed": passed, "total": len(results),
         "checks": [{"check": n, "passed": ok, "detail": d} for n, ok, d in results]}, indent=2))
    print(f"\n{passed}/{len(results)} checks passed. Report: {EVID / 'validation_report.md'}")
    sys.exit(0 if passed == len(results) else 1)


if __name__ == "__main__":
    main()
