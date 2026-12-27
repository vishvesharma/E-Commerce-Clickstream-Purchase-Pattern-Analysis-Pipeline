"""E-Commerce Clickstream Purchase Pattern Analysis - single-page Streamlit dashboard.

Display layer only. It reads the CSV files exported from the Hadoop MapReduce run (outputs/), filters them by
session-start date, adds up Hadoop's daily counts and divides them for percentages. It never reads the raw data
and never recomputes the analytics.

Run:  python -m streamlit run app.py
"""
import json
import os
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

OUTPUT_DIR = Path(os.environ.get("CLICKSTREAM_OUTPUT_DIR", Path(__file__).resolve().parent / "outputs"))
SOURCE_URL = "https://www.kaggle.com/datasets/retailrocket/ecommerce-dataset"
COUNTS = [
    "sessions", "view_events", "cart_events", "transaction_events", "sessions_with_view", "sessions_with_cart",
    "sessions_with_purchase", "ordered_view_cart_sessions", "ordered_view_cart_purchase_sessions",
    "carted_item_sessions", "converted_carted_item_sessions", "unconverted_carted_item_sessions",
]
# One colour per meaning, used in every chart.
BLUE, PURPLE, GREEN, AMBER, GREY = "#2F6DB5", "#7E57C2", "#2E7D32", "#D9A441", "#8A94A6"

st.set_page_config(page_title="Clickstream Purchase Pattern Analysis", layout="wide")
# The only custom CSS: less empty space at the top, and KPI cards that fit five across on a 1280 px laptop screen.
st.markdown("<style>.block-container{padding:2.2rem 3rem 1rem}"
            "[data-testid=stMetricValue]{font-size:1.6rem}"
            "[data-testid=stMetricLabel] p{white-space:normal}</style>", unsafe_allow_html=True)


# ------------------------------------------------------------------ data loading (no fallback numbers)
class OutputError(Exception):
    pass


@st.cache_data
def load_outputs(folder: str):
    folder = Path(folder)
    needed = ["summary.csv", "daily_metrics.csv", "product_affinity.csv", "run_metadata.json"]
    missing = [n for n in needed if not (folder / n).is_file() or (folder / n).stat().st_size == 0]
    if missing:
        raise OutputError(f"missing or empty in {folder}: {', '.join(missing)}")
    daily = pd.read_csv(folder / "daily_metrics.csv", parse_dates=["session_start_date"])
    pairs = pd.read_csv(folder / "product_affinity.csv")
    summary = pd.read_csv(folder / "summary.csv", dtype={"value": str}).set_index("metric")
    meta = json.loads((folder / "run_metadata.json").read_text())
    if daily.empty or summary.empty:
        raise OutputError("daily_metrics.csv or summary.csv has no rows")
    if [c for c in COUNTS if c not in daily.columns]:
        raise OutputError("daily_metrics.csv does not have the expected columns")
    if not {"rank", "item_a", "item_b", "co_purchase_basket_count"} <= set(pairs.columns):
        raise OutputError("product_affinity.csv does not have the expected columns")
    return daily, pairs.sort_values("rank"), summary, meta


def pct(numerator, denominator):
    """Percentage of two summed counts; None (shown as N/A) when the denominator is 0."""
    return None if denominator == 0 else 100.0 * numerator / denominator


def fmt_pct(value):
    return "N/A" if value is None or pd.isna(value) else f"{value:.2f}%"


try:
    daily, pairs, summary, meta = load_outputs(str(OUTPUT_DIR))
except (OutputError, FileNotFoundError, ValueError, KeyError, json.JSONDecodeError) as exc:
    st.title("E-Commerce Clickstream Purchase Pattern Analysis")
    st.error(f"Hadoop result files could not be loaded ({exc}). Run `scripts/run_pipeline.sh` to produce and "
             "export them. No numbers are shown without real Hadoop output.")
    st.stop()

first_day = daily["session_start_date"].min().date()
last_day = daily["session_start_date"].max().date()
gap_min = meta["method"]["session_gap_ms"] // 60000

# ------------------------------------------------------------------ sidebar: controls and provenance
with st.sidebar:
    picked = st.date_input("Session start dates (UTC)", value=(first_day, last_day),
                           min_value=first_day, max_value=last_day)
    if isinstance(picked, (list, tuple)):
        start, end = (picked[0], picked[-1]) if picked else (first_day, last_day)
    else:
        start = end = picked
    if len(pairs) > 1:
        top_n = st.slider("Product pairs shown", min_value=1, max_value=min(30, len(pairs)),
                          value=min(10, len(pairs)))
    else:
        top_n = len(pairs)
    st.divider()
    st.markdown(f"**Dataset**  \n[Retailrocket events.csv (Kaggle)]({SOURCE_URL})  \n"
                f"{meta['dataset']['licence']} · {meta['dataset']['scope']}")
    st.markdown(f"**Hadoop run**  \n`{meta['run_id']}`  \n"
                f"{meta['environment']['hadoop_version']} · {len(meta['jobs'])} jobs "
                f"{'SUCCEEDED' if all(j['state'] == 'SUCCEEDED' for j in meta['jobs']) else 'NOT all succeeded'} "
                f"on {meta['execution_framework'].upper()}")

view = daily[(daily["session_start_date"].dt.date >= start) & (daily["session_start_date"].dt.date <= end)]
if view.empty:
    st.warning("No sessions start in the selected dates.")
    st.stop()
t = view[COUNTS].sum()  # summed Hadoop counts for the selected dates; every rate below is computed from these
events = t["view_events"] + t["cart_events"] + t["transaction_events"]

# ------------------------------------------------------------------ header
st.title("E-Commerce Clickstream Purchase Pattern Analysis")
st.caption(f"4 Java MapReduce jobs on Hadoop YARN · real Retailrocket clickstream · sessions starting "
           f"{start:%d %b %Y} – {end:%d %b %Y} (UTC)")

# ------------------------------------------------------------------ A. KPI cards
k = st.columns(5)
k[0].metric("Events processed", f"{events:,}", border=True,
            help="Valid view + add-to-cart + transaction event rows (log lines) in the selected sessions")
k[1].metric("Visitor sessions", f"{t['sessions']:,}", border=True,
            help=f"New session after more than {gap_min} minutes without activity (assumed rule)")
k[2].metric("Purchasing sessions", fmt_pct(pct(t["sessions_with_purchase"], t["sessions"])), border=True,
            help="Purchasing-session rate: sessions with at least one transaction ÷ all sessions")
k[3].metric("Ordered conversion", fmt_pct(pct(t["ordered_view_cart_purchase_sessions"], t["sessions_with_view"])),
            border=True, help="Sessions where one item was viewed, then carted, then bought (strictly in that "
                              "order) ÷ sessions with a view")
k[4].metric("Cart abandonment", fmt_pct(pct(t["unconverted_carted_item_sessions"], t["carted_item_sessions"])),
            border=True, help="Carted items not bought later in the same session ÷ all carted items "
                              "(each item counted once per session)")

left, right = st.columns([3, 2], gap="large")

# ------------------------------------------------------------------ B. purchase journey (ordered funnel)
with left:
    st.subheader("Purchase journey")
    stage = [t["sessions_with_view"], t["ordered_view_cart_sessions"], t["ordered_view_cart_purchase_sessions"]]
    funnel = pd.DataFrame({
        "stage": ["Viewed a product", "→ added it to cart", "→ then bought it"],
        "sessions": stage,
        "colour": [BLUE, PURPLE, GREEN],
        "label": [f"{stage[0]:,} sessions",
                  f"{stage[1]:,}  ·  {fmt_pct(pct(stage[1], stage[0]))} of viewers",
                  f"{stage[2]:,}  ·  {fmt_pct(pct(stage[2], stage[1]))} of carts  ·  "
                  f"{fmt_pct(pct(stage[2], stage[0]))} of viewers"],
    })
    y = alt.Y("stage:N", sort=None, title=None, axis=alt.Axis(labelFontSize=13, labelLimit=200))
    x = alt.X("sessions:Q", axis=None, scale=alt.Scale(domain=[0, max(stage[0], 1) * 1.02]))
    bars = alt.Chart(funnel).mark_bar(cornerRadiusEnd=3, height=40).encode(
        x=x, y=y, color=alt.Color("colour:N", scale=None), tooltip=["stage", alt.Tooltip("sessions:Q", format=",")])
    # Stage 1 fills the width, so its label sits inside the bar; the much smaller stages are labelled beside it.
    inside = alt.Chart(funnel.head(1)).mark_text(align="right", dx=-10, color="white", fontSize=13,
                                                 fontWeight="bold").encode(x=x, y=y, text="label")
    beside = alt.Chart(funnel.tail(2)).mark_text(align="left", dx=8, fontSize=13).encode(x=x, y=y, text="label")
    st.altair_chart((bars + inside + beside).properties(height=262), width="stretch")
    st.caption("Same item, strictly later timestamps, inside one session.")

# ------------------------------------------------------------------ C. cart abandonment (doughnut)
with right:
    st.subheader("Cart outcome")
    carted = t["carted_item_sessions"]
    if carted == 0:
        st.info("No carted items in the selected dates, so the abandonment rate is N/A.")
    else:
        parts = pd.DataFrame({
            "outcome": [f"Bought later in session ({t['converted_carted_item_sessions']:,})",
                        f"Not bought in session ({t['unconverted_carted_item_sessions']:,})"],
            "items": [t["converted_carted_item_sessions"], t["unconverted_carted_item_sessions"]],
            "order": [1, 2],
        })
        colour = alt.Color("outcome:N", sort=None, scale=alt.Scale(range=[GREEN, AMBER]),
                           legend=alt.Legend(orient="right", title=None, labelFontSize=12, labelLimit=260))
        ring = alt.Chart(parts).mark_arc(innerRadius=62, outerRadius=100).encode(
            theta=alt.Theta("items:Q", stack=True), color=colour, order="order:Q",
            tooltip=["outcome", alt.Tooltip("items:Q", format=",")])
        rate = fmt_pct(pct(t["unconverted_carted_item_sessions"], carted))
        big = alt.Chart(pd.DataFrame({"t": [rate]})).mark_text(dy=-6, fontSize=26, fontWeight="bold",
                                                               color="#1F2933").encode(text="t:N")
        small = alt.Chart(pd.DataFrame({"t": ["not bought"]})).mark_text(dy=18, fontSize=12,
                                                                         color="#52606D").encode(text="t:N")
        st.altair_chart((ring + big + small).properties(height=262), width="stretch")
    st.caption(f"{carted:,} carted item-sessions · within-session proxy, not proof of permanent abandonment.")

left, right = st.columns([3, 2], gap="large")

# ------------------------------------------------------------------ D. activity trend
with left:
    st.subheader("Daily activity")
    series = {"view_events": ("Product views", BLUE), "cart_events": ("Cart additions", PURPLE),
              "transaction_events": ("Transactions", GREEN)}
    wide = view[["session_start_date", *series]].rename(
        columns={"session_start_date": "date", **{k: v[0] for k, v in series.items()}})
    # One shared hover selection: pointing at a day highlights it in all three panels and shows all three values.
    hover = alt.selection_point(fields=["date"], nearest=True, on="pointerover", empty=False)
    tips = [alt.Tooltip("date:T", title="Session start", format="%a %d %b %Y")] + \
           [alt.Tooltip(f"{name}:Q", format=",") for name, _ in series.values()]
    panels = []
    for i, (name, colour) in enumerate(series.values()):
        last = i == len(series) - 1
        xd = alt.X("date:T", title=None, axis=alt.Axis(format="%d %b", labelAngle=0) if last else None)
        line = alt.Chart(wide).mark_line(color=colour, strokeWidth=1.8, point=len(wide) < 8).encode(
            x=xd, y=alt.Y(f"{name}:Q", title=name, axis=alt.Axis(titleColor=colour, format=",d", tickCount=3)))
        rule = alt.Chart(wide).mark_rule(color=GREY, strokeWidth=6).encode(
            x=xd, opacity=alt.condition(hover, alt.value(0.35), alt.value(0)), tooltip=tips).add_params(hover)
        panels.append(alt.layer(line, rule).properties(width="container", height=88 if not last else 104))
    st.altair_chart(alt.vconcat(*panels, spacing=6).resolve_scale(x="shared"), width="stretch")
    note = "Event rows per day, grouped by session start date (UTC). Each panel has its own scale."
    # The log begins and ends part-way through a day, so the edge dates have fewer events; say so when they are shown.
    edges = []
    if start == first_day:
        t0 = meta["dataset"].get("first_event_utc")
        edges.append(f"{first_day:%d %b}" + (f" (log starts {t0[11:16]} UTC)" if t0 else ""))
    if end == last_day:
        t1 = meta["dataset"].get("last_event_utc")
        edges.append(f"{last_day:%d %b}" + (f" (log ends {t1[11:16]} UTC)" if t1 else ""))
    if edges:
        note += f" Partial day{'s' if len(edges) > 1 else ''}: {' and '.join(edges)}."
    st.caption(note)

# ------------------------------------------------------------------ E. product affinity
with right:
    st.subheader("Co-purchased pairs")
    top = pairs.head(top_n).copy()
    if top.empty:
        st.info("No item pairs in the exported Hadoop output.")
    else:
        top["pair"] = top["item_a"].astype(str) + " + " + top["item_b"].astype(str)
        ya = alt.Y("pair:N", sort=list(top["pair"]), title=None, axis=alt.Axis(labelFontSize=12))
        xa = alt.X("co_purchase_basket_count:Q", axis=None,
                   scale=alt.Scale(domain=[0, top["co_purchase_basket_count"].max() * 1.12]))
        bars = alt.Chart(top).mark_bar(color=GREEN, cornerRadiusEnd=3).encode(
            x=xa, y=ya, tooltip=["rank", "item_a", "item_b",
                                 alt.Tooltip("co_purchase_basket_count:Q", title="shared baskets")])
        labels = bars.mark_text(align="left", dx=4, fontSize=12, color="#1F2933").encode(
            text="co_purchase_basket_count:Q")
        st.altair_chart((bars + labels).properties(height=max(330, 23 * len(top))), width="stretch")  # every pair labelled
    st.caption(f"Shared purchase baskets, all dates · top {len(top)} of {len(pairs):,} pairs · anonymised item "
               "IDs · co-occurrence, not causation.")

# ------------------------------------------------------------------ details on request (all collapsed)
st.divider()
c = st.columns(2) + st.columns(2)
with c[0].expander("How the pipeline works"):
    st.graphviz_chart("""digraph { rankdir=LR; node [shape=box, style="rounded,filled", fillcolor="#EEF3F8",
        fontname="Helvetica", fontsize=11]; edge [color="#8A94A6"];
        csv [label="events.csv → HDFS"]; j1 [label="Job 1\\nsessions"]; j2 [label="Job 2\\ndaily totals"];
        j3 [label="Job 3\\nbasket pairs"]; j4 [label="Job 4\\npair counts"]; out [label="CSV export → dashboard"];
        csv -> j1 -> j2 -> out; csv -> j3 -> j4 -> out; }""")
    st.caption("Java MapReduce on YARN. This page only displays the exported results.")
with c[1].expander("Metric definitions"):
    st.dataframe(pd.DataFrame({
        "Metric": ["Purchasing-session rate", "Ordered view → cart", "Ordered cart → purchase", "Ordered conversion",
                   "Cart abandonment"],
        "Formula": ["purchase sessions ÷ sessions", "view→cart sessions ÷ view sessions",
                    "view→cart→buy ÷ view→cart sessions", "view→cart→buy ÷ view sessions",
                    "not-bought carted items ÷ carted items"],
        "Value": [fmt_pct(pct(t["sessions_with_purchase"], t["sessions"])),
                  fmt_pct(pct(t["ordered_view_cart_sessions"], t["sessions_with_view"])),
                  fmt_pct(pct(t["ordered_view_cart_purchase_sessions"], t["ordered_view_cart_sessions"])),
                  fmt_pct(pct(t["ordered_view_cart_purchase_sessions"], t["sessions_with_view"])),
                  fmt_pct(pct(t["unconverted_carted_item_sessions"], t["carted_item_sessions"]))],
    }), hide_index=True)
    st.caption("Rates use summed counts for the selected dates (never averaged); a zero denominator gives N/A.")
with c[2].expander("Dataset information"):
    ds = meta["dataset"]
    st.markdown(f"[Retailrocket · Kaggle]({SOURCE_URL}) · {ds['licence']}  \n"
                f"{int(summary.loc['valid_event_rows', 'value']):,} event rows · {ds['scope']}  \n"
                f"Sessions starting {first_day} – {last_day} (UTC)  \n"
                f"SHA-256 `{ds['local_file_sha256'][:16]}…`")
    st.caption("Hashed IDs only: no prices or product names · sessions inferred with a "
               f"{gap_min}-minute rule · a transaction row is one item, not one order · descriptive, not causal.")
with c[3].expander("Hadoop execution details"):
    jobs = pd.DataFrame(meta["jobs"])
    st.dataframe(pd.DataFrame({"job": ["1 Sessions", "2 Daily totals", "3 Basket pairs", "4 Pair counts"],
                               "YARN application": jobs["application_id"], "state": jobs["state"],
                               "s": (jobs["elapsed_ms"] / 1000).round(1)}), hide_index=True)
    st.caption(f"Run `{meta['run_id']}` · exported {meta['exported_at_utc']} · counters in outputs/run_metadata.json")
    files = {"Summary CSV": "summary.csv", "Daily CSV": "daily_metrics.csv", "Pairs CSV": "product_affinity.csv"}
    for col, (label, name) in zip(st.columns(3), files.items()):
        col.download_button(label, (OUTPUT_DIR / name).read_bytes(), file_name=name, mime="text/csv")
