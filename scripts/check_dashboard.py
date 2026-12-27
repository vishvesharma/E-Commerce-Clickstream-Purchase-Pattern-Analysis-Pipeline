#!/usr/bin/env python3
"""Headless check of the Streamlit dashboard with streamlit.testing.v1.AppTest (run with the project venv).

Every displayed number is compared with the exported Hadoop files in outputs/:
 1. Full date range: the 5 KPI cards, funnel, doughnut, daily trend (with its partial-day note) and top pairs.
 2. A filtered range (June 2015) and a single day: everything re-summed from the matching daily rows.
 3. Top-N slider: the pair chart shows exactly the first N rows of product_affinity.csv.
 4. Missing or malformed output files: an error and no numbers or charts.
 5. Zero denominators: on a TEMPORARY copy where one day's view and cart counts are set to 0 (a test fixture,
    never used as a result) the rates show N/A and nothing crashes.

Writes evidence/validation/dashboard_check.txt; exit status 1 on any failure.
"""
import csv
import json
import os
import shutil
import sys
import tempfile
from datetime import date
from pathlib import Path

import pyarrow as pa
from streamlit.testing.v1 import AppTest

PROJECT = Path(__file__).resolve().parent.parent
OUT = PROJECT / "outputs"
COUNTS = ["sessions", "view_events", "cart_events", "transaction_events", "sessions_with_view", "sessions_with_cart",
          "sessions_with_purchase", "ordered_view_cart_sessions", "ordered_view_cart_purchase_sessions",
          "carted_item_sessions", "converted_carted_item_sessions", "unconverted_carted_item_sessions"]
lines, failures = [], 0


def check(name, ok, detail=""):
    global failures
    failures += 0 if ok else 1
    lines.append(f"{'PASS' if ok else 'FAIL'} {name}" + (f"  [{detail}]" if detail else ""))
    print(lines[-1])


def run_app(output_dir=None, dates=None, top_n=None):
    if output_dir:
        os.environ["CLICKSTREAM_OUTPUT_DIR"] = str(output_dir)
    else:
        os.environ.pop("CLICKSTREAM_OUTPUT_DIR", None)
    at = AppTest.from_file(str(PROJECT / "app.py"), default_timeout=120)
    at.run()
    if dates is not None and not at.exception and at.date_input:
        at.date_input[0].set_value(dates).run()
    if top_n is not None and not at.exception and at.slider:
        at.slider[0].set_value(top_n).run()
    return at


def chart_tables(at):
    """Decodes the data behind every Altair chart, keyed by a column that identifies the chart."""
    found = {}
    for chart in at.get("arrow_vega_lite_chart"):
        for ds in chart.proto.datasets:
            df = pa.ipc.open_stream(ds.data.data).read_all().to_pandas()
            for key in ("stage", "outcome", "Product views", "co_purchase_basket_count"):
                if key in df.columns and key not in found:
                    found[key] = df
    return found


def pct(n, d):
    return "N/A" if d == 0 else f"{100 * n / d:.2f}%"


def totals(rows):
    return {k: sum(int(r[k]) for r in rows) for k in COUNTS}


def expected_kpis(t):
    return {
        "Events processed": f"{t['view_events'] + t['cart_events'] + t['transaction_events']:,}",
        "Visitor sessions": f"{t['sessions']:,}",
        "Purchasing sessions": pct(t["sessions_with_purchase"], t["sessions"]),
        "Ordered conversion": pct(t["ordered_view_cart_purchase_sessions"], t["sessions_with_view"]),
        "Cart abandonment": pct(t["unconverted_carted_item_sessions"], t["carted_item_sessions"]),
    }


def check_view(label, at, rows, pairs, top_n):
    """Checks KPIs and all four charts of one app state against the given daily rows."""
    t = totals(rows)
    shown = {m.label: m.value for m in at.metric}
    want = expected_kpis(t)
    check(f"{label}: app runs without exceptions", not at.exception, at.exception)
    check(f"{label}: 5 KPI cards = values from {len(rows)} daily rows", shown == want,
          {k: (shown.get(k), v) for k, v in want.items() if shown.get(k) != v} or ", ".join(shown.values()))
    tables = chart_tables(at)
    f = tables.get("stage")
    check(f"{label}: funnel bars = view / ordered view→cart / ordered view→cart→buy sessions",
          f is not None and list(f["sessions"]) == [t["sessions_with_view"], t["ordered_view_cart_sessions"],
                                                     t["ordered_view_cart_purchase_sessions"]])
    check(f"{label}: funnel labels show the stage percentages",
          f is not None and pct(t["ordered_view_cart_sessions"], t["sessions_with_view"]) in f["label"][1]
          and pct(t["ordered_view_cart_purchase_sessions"], t["ordered_view_cart_sessions"]) in f["label"][2])
    d = tables.get("outcome")
    if t["carted_item_sessions"]:
        check(f"{label}: doughnut = converted / unconverted carted item-sessions",
              d is not None and list(d["items"]) == [t["converted_carted_item_sessions"],
                                                     t["unconverted_carted_item_sessions"]])
    tr = tables.get("Product views")
    want_tr = [(r["session_start_date"], int(r["view_events"]), int(r["cart_events"]), int(r["transaction_events"]))
               for r in rows]
    got_tr = [] if tr is None else [(x.date().isoformat(), a, b, c) for x, a, b, c in
                                     zip(tr["date"], tr["Product views"], tr["Cart additions"], tr["Transactions"])]
    check(f"{label}: daily trend = {len(rows)} session-start dates with Hadoop event counts", got_tr == want_tr)
    p = tables.get("co_purchase_basket_count")
    want_p = [(int(r["rank"]), int(r["item_a"]), int(r["item_b"]), int(r["co_purchase_basket_count"]))
              for r in pairs[:top_n]]
    got_p = [] if p is None else list(zip(p["rank"], p["item_a"], p["item_b"], p["co_purchase_basket_count"]))
    check(f"{label}: pair chart = top {top_n} rows of product_affinity.csv", got_p == want_p)


def main():
    daily = list(csv.DictReader(open(OUT / "daily_metrics.csv")))
    pairs = list(csv.DictReader(open(OUT / "product_affinity.csv")))
    summary = {r["metric"]: r["value"] for r in csv.DictReader(open(OUT / "summary.csv"))}
    meta = json.loads((OUT / "run_metadata.json").read_text())

    # 1. full range
    at = run_app()
    check_view("Full range", at, daily, pairs, 10)
    captions = " ".join(c.value for c in at.caption)
    t0, t1 = meta["dataset"]["first_event_utc"][11:16], meta["dataset"]["last_event_utc"][11:16]
    check("Full range: daily-activity caption flags both partial edge days with log start/end times",
          f"Partial days: 03 May (log starts {t0} UTC) and 18 Sep (log ends {t1} UTC)." in captions)
    shown = {m.label: m.value for m in at.metric}
    check("Full-range KPIs agree with summary.csv",
          shown["Events processed"] == f"{int(summary['valid_event_rows']):,}"
          and shown["Visitor sessions"] == f"{int(summary['sessions']):,}"
          and shown["Purchasing sessions"] == f"{float(summary['purchasing_session_rate_pct']):.2f}%"
          and shown["Ordered conversion"] == f"{float(summary['ordered_view_to_purchase_rate_pct']):.2f}%"
          and shown["Cart abandonment"] == f"{float(summary['observed_cart_abandonment_rate_pct']):.2f}%")
    sidebar = " ".join(m.value for m in at.sidebar.markdown)
    check("Sidebar shows the run id and 4 SUCCEEDED jobs", meta["run_id"] in sidebar and "4 jobs SUCCEEDED" in sidebar)
    check("All 4 detail expanders exist and are collapsed by default",
          len(at.expander) == 4 and not any(e.proto.expanded for e in at.expander),
          [e.label for e in at.expander])

    # 2. filtered range and a single day
    at = run_app(dates=(date(2015, 6, 1), date(2015, 6, 30)))
    check_view("June 2015", at, [r for r in daily if "2015-06-01" <= r["session_start_date"] <= "2015-06-30"], pairs, 10)
    check("June 2015: no partial-day note (range has no edge date)",
          not any("Partial day" in c.value for c in at.caption))
    at = run_app(dates=(date(2015, 9, 1), date(2015, 9, 18)))
    check("1-18 Sep 2015: only the last date is flagged as partial",
          any(f"Partial day: 18 Sep (log ends {meta['dataset']['last_event_utc'][11:16]} UTC)." in c.value
              for c in at.caption) and not any("03 May" in c.value for c in at.caption))
    at = run_app(dates=(date(2015, 7, 26),))
    check_view("Single day 2015-07-26", at, [r for r in daily if r["session_start_date"] == "2015-07-26"], pairs, 10)

    # 3. top-N slider
    for n in (1, 25):
        at = run_app(top_n=n)
        got = chart_tables(at).get("co_purchase_basket_count")
        check(f"Top-N slider = {n}: chart shows the first {n} exported pairs",
              got is not None and list(got["rank"]) == list(range(1, n + 1))
              and list(got["co_purchase_basket_count"]) == [int(r["co_purchase_basket_count"]) for r in pairs[:n]])
    check("Slider maximum is limited to the exported pairs (30 or fewer)",
          run_app().slider[0].max == min(30, len(pairs)))

    # 4. missing and malformed files
    with tempfile.TemporaryDirectory() as empty:
        at = run_app(output_dir=empty)
        check("Missing outputs: one error, no KPI cards, no charts",
              len(at.error) == 1 and not at.metric and not at.get("arrow_vega_lite_chart"),
              at.error[0].value.split(".")[0] if at.error else "")
    with tempfile.TemporaryDirectory() as bad:
        for name in ("summary.csv", "product_affinity.csv", "run_metadata.json"):
            shutil.copy(OUT / name, bad)
        (Path(bad) / "daily_metrics.csv").write_text("session_start_date,sessions\n2015-05-03,1\n")
        at = run_app(output_dir=bad)
        check("Malformed daily_metrics.csv: error, no numbers", len(at.error) == 1 and not at.metric)

    # 5. zero denominators (temporary fixture only)
    with tempfile.TemporaryDirectory() as tmp:
        for name in ("summary.csv", "product_affinity.csv", "run_metadata.json"):
            shutil.copy(OUT / name, tmp)
        fixture = [dict(r) for r in daily]
        day = fixture[0]
        for k in ("sessions_with_view", "ordered_view_cart_sessions", "ordered_view_cart_purchase_sessions",
                  "carted_item_sessions", "converted_carted_item_sessions", "unconverted_carted_item_sessions"):
            day[k] = "0"
        with open(Path(tmp) / "daily_metrics.csv", "w", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=list(daily[0]))
            w.writeheader()
            w.writerows(fixture)
        d = date.fromisoformat(day["session_start_date"])
        at = run_app(output_dir=tmp, dates=(d, d))
        shown = {m.label: m.value for m in at.metric}
        funnel = chart_tables(at).get("stage")
        check("Zero denominators: ordered conversion and abandonment show N/A, no crash",
              not at.exception and shown.get("Ordered conversion") == "N/A" and shown.get("Cart abandonment") == "N/A",
              f"{shown.get('Ordered conversion')}, {shown.get('Cart abandonment')}")
        check("Zero denominators: doughnut replaced by an N/A note; funnel labels show N/A",
              any("N/A" in i.value for i in at.info) and "outcome" not in chart_tables(at)
              and funnel is not None and "N/A" in funnel["label"][1])

    os.environ.pop("CLICKSTREAM_OUTPUT_DIR", None)
    out = PROJECT / "evidence" / "validation" / "dashboard_check.txt"
    out.write_text("Dashboard check (streamlit.testing AppTest)\n" + "\n".join(lines) +
                   f"\n\n{len(lines) - failures}/{len(lines)} passed\n")
    print(f"{len(lines) - failures}/{len(lines)} passed -> {out}")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
