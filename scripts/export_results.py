#!/usr/bin/env python3
"""Export the Hadoop reducer outputs of one pipeline run into small local CSV files.

Reads ALL part-* files of each job from HDFS (through the `hdfs dfs` command), parses the documented schemas,
and writes:
    outputs/summary.csv           overall totals and rates (rates derived once from the summed integer counts)
    outputs/daily_metrics.csv     one row per session_start_date (UTC) with the additive counts
    outputs/product_affinity.csv  every co-purchased item pair with its basket count, ranked
    outputs/run_metadata.json     dataset fingerprint, versions, job/application ids, counters, checksums
    outputs/local/                Job 1 session lines + Job 3 pair lines (visitor-level, private, git-ignored)

No metric is calculated here except the percentage formulas; every count comes from Hadoop.
Standard library only.
"""
import argparse
import csv
import hashlib
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

PROJECT = Path(__file__).resolve().parent.parent
OUT = PROJECT / "outputs"
LOCAL = OUT / "local"
RAW_CSV = PROJECT / "data" / "raw" / "events.csv"

METRICS = [  # column order of Job 2 output after the date (MetricsAggregationJob.METRICS)
    "sessions", "view_events", "cart_events", "transaction_events",
    "sessions_with_view", "sessions_with_cart", "sessions_with_purchase",
    "ordered_view_cart_sessions", "ordered_view_cart_purchase_sessions",
    "carted_item_sessions", "converted_carted_item_sessions", "unconverted_carted_item_sessions",
]

# name, numerator, denominator, description
RATES = [
    ("ordered_view_to_cart_rate_pct", "ordered_view_cart_sessions", "sessions_with_view",
     "Sessions with a view followed later by an add-to-cart of the same item / sessions with any view x 100"),
    ("ordered_cart_to_purchase_rate_pct", "ordered_view_cart_purchase_sessions", "ordered_view_cart_sessions",
     "Sessions with view < cart < purchase of the same item / ordered view->cart sessions x 100"),
    ("ordered_view_to_purchase_rate_pct", "ordered_view_cart_purchase_sessions", "sessions_with_view",
     "Sessions with view < cart < purchase of the same item / sessions with any view x 100"),
    ("purchasing_session_rate_pct", "sessions_with_purchase", "sessions",
     "Sessions with at least one transaction event / all sessions x 100 (not part of the ordered funnel)"),
    ("observed_cart_abandonment_rate_pct", "unconverted_carted_item_sessions", "carted_item_sessions",
     "Distinct carted items NOT bought later in the same session / all distinct carted item-sessions x 100"),
]

COUNT_DESCRIPTIONS = {
    "valid_event_rows": "Valid input event rows analysed (Job 1 counter VALID_EVENTS)",
    "sessions": "Derived sessions (30-minute inactivity rule)",
    "view_events": "View event rows",
    "cart_events": "Add-to-cart event rows",
    "transaction_events": "Transaction event rows (purchased item lines, not orders)",
    "sessions_with_view": "Sessions with at least one view",
    "sessions_with_cart": "Sessions with at least one add-to-cart",
    "sessions_with_purchase": "Sessions with at least one transaction event",
    "ordered_view_cart_sessions": "Sessions where some item was viewed and later added to cart",
    "ordered_view_cart_purchase_sessions": "Sessions where some item was viewed, later carted, later bought",
    "carted_item_sessions": "Distinct items added to cart, counted once per session",
    "converted_carted_item_sessions": "Carted item-sessions whose item was bought later in the same session",
    "unconverted_carted_item_sessions": "Carted item-sessions with no later same-item purchase in the session",
    "valid_baskets": "Distinct (visitor, transaction id) purchase baskets (Job 3 counter BASKETS)",
    "multi_item_baskets": "Baskets with two or more distinct items (Job 3 counter MULTI_ITEM_BASKETS)",
    "distinct_item_pairs": "Distinct co-purchased item pairs (Job 4 output rows)",
}


def hdfs(*args, text=True):
    result = subprocess.run(["hdfs", "dfs", *args], capture_output=True, text=text)
    if result.returncode != 0:
        sys.exit(f"ERROR: hdfs dfs {' '.join(args)} failed:\n{result.stderr}")
    return result.stdout


def part_files(directory):
    listing = hdfs("-ls", "-C", directory).split()
    parts = sorted(p for p in listing if os.path.basename(p).startswith("part-"))
    if not parts:
        sys.exit(f"ERROR: no part-* files in {directory}")
    if not any(os.path.basename(p) == "_SUCCESS" for p in listing):
        sys.exit(f"ERROR: {directory} has no _SUCCESS marker; the job did not finish")
    return parts


def fetch_parts(directory):
    """Returns (list of lines from all part files, [{file, bytes, lines, sha256}])."""
    lines, info = [], []
    for part in part_files(directory):
        data = hdfs("-cat", part, text=False)
        info.append({"file": part, "bytes": len(data), "lines": data.count(b"\n"),
                     "sha256": hashlib.sha256(data).hexdigest()})
        lines.extend(data.decode("utf-8").splitlines())
    return lines, info


def copy_parts(directory, destination):
    """Streams all part files of a (large) job output into one local file. Returns per-part info."""
    info = []
    with open(destination, "wb") as out:
        for part in part_files(directory):
            h, size, lines = hashlib.sha256(), 0, 0
            proc = subprocess.Popen(["hdfs", "dfs", "-cat", part], stdout=subprocess.PIPE)
            for block in iter(lambda: proc.stdout.read(1 << 20), b""):
                h.update(block)
                size += len(block)
                lines += block.count(b"\n")
                out.write(block)
            if proc.wait() != 0:
                sys.exit(f"ERROR: could not read {part}")
            info.append({"file": part, "bytes": size, "lines": lines, "sha256": h.hexdigest()})
    return info


def rate(numerator, denominator):
    return None if denominator == 0 else 100.0 * numerator / denominator


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def command_output(cmd):
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        return (r.stdout + r.stderr).strip()
    except Exception as exc:  # recorded, not fatal
        return f"unavailable: {exc}"


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--run-dir", required=True, help="HDFS run directory, e.g. /user/<you>/int312-clickstream/runs/<id>")
    args = ap.parse_args()
    run_dir = args.run_dir.rstrip("/")
    OUT.mkdir(exist_ok=True)
    LOCAL.mkdir(exist_ok=True)

    # ---- job summary written by PipelineDriver
    summary_lines = hdfs("-cat", f"{run_dir}/_pipeline/job_summary.tsv").splitlines()
    run_info, jobs, counters = {}, [], {}
    for line in summary_lines:
        f = line.split("\t")
        if f[0] == "run":
            run_info[f[1]] = f[2]
        elif f[0] == "job":
            job_id = f[2]
            jobs.append({"name": f[1], "job_id": job_id, "application_id": job_id.replace("job_", "application_", 1),
                         "state": f[3], "tracking_url": f[4], "elapsed_ms": int(f[5])})
        elif f[0] == "counter":
            counters.setdefault(f[1], {}).setdefault(f[2], {})[f[3]] = int(f[4])
    if run_info.get("status") != "SUCCEEDED" or len(jobs) != 4 or any(j["state"] != "SUCCEEDED" for j in jobs):
        sys.exit("ERROR: the run did not finish with four SUCCEEDED jobs; nothing exported.")
    if run_info.get("framework") != "yarn":
        sys.exit("ERROR: run was not executed on YARN; nothing exported.")

    def counter(job, name):
        for group in counters[job].values():
            if name in group:
                return group[name]
        raise KeyError(f"{job}:{name}")

    # ---- Job 2: daily + ALL metrics
    metric_lines, metric_parts = fetch_parts(f"{run_dir}/job2_metrics")
    daily, total = [], None
    for line in metric_lines:
        f = line.split("\t")
        if len(f) != 1 + len(METRICS):
            sys.exit(f"ERROR: unexpected Job 2 line: {line!r}")
        row = dict(zip(METRICS, map(int, f[1:])))
        if f[0] == "ALL":
            if total is not None:
                sys.exit("ERROR: more than one ALL row in Job 2 output")
            total = row
        else:
            datetime.strptime(f[0], "%Y-%m-%d")  # validates the date key
            daily.append({"session_start_date": f[0], **row})
    if total is None:
        sys.exit("ERROR: Job 2 output has no ALL row")
    daily.sort(key=lambda r: r["session_start_date"])

    with open(OUT / "daily_metrics.csv", "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=["session_start_date", *METRICS])
        w.writeheader()
        w.writerows(daily)

    # ---- Job 4: pair counts (all pairs are small enough to export)
    pair_lines, pair_parts = fetch_parts(f"{run_dir}/job4_pair_counts")
    pairs = []
    for line in pair_lines:
        a, b, c = line.split("\t")
        pairs.append((int(a), int(b), int(c)))
    pairs.sort(key=lambda p: (-p[2], p[0], p[1]))  # count desc, then item ids asc: stable, documented ranking
    with open(OUT / "product_affinity.csv", "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["rank", "item_a", "item_b", "co_purchase_basket_count"])
        for rank, (a, b, c) in enumerate(pairs, start=1):
            w.writerow([rank, a, b, c])

    # ---- summary.csv: counts from Hadoop, rates from those summed integers
    extra = {
        "valid_event_rows": counter("job1_sessionization", "VALID_EVENTS"),
        "valid_baskets": counter("job3_basket_pairs", "BASKETS"),
        "multi_item_baskets": counter("job3_basket_pairs", "MULTI_ITEM_BASKETS"),
        "distinct_item_pairs": len(pairs),
    }
    with open(OUT / "summary.csv", "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["metric", "value", "numerator", "denominator", "description"])
        w.writerow(["valid_event_rows", extra["valid_event_rows"], "", "", COUNT_DESCRIPTIONS["valid_event_rows"]])
        for m in METRICS:
            w.writerow([m, total[m], "", "", COUNT_DESCRIPTIONS[m]])
        for m in ("valid_baskets", "multi_item_baskets", "distinct_item_pairs"):
            w.writerow([m, extra[m], "", "", COUNT_DESCRIPTIONS[m]])
        for name, num, den, desc in RATES:
            r = rate(total[num], total[den])
            w.writerow([name, "N/A" if r is None else f"{r:.4f}", num, den, desc])

    # ---- private local copies for verification and spot checks (git-ignored)
    session_parts = copy_parts(f"{run_dir}/job1_sessions", LOCAL / "sessions.tsv")
    # Exact time span of the log, from Job 1's session start/end columns (the first and last dates are partial days).
    first_ms = last_ms = None
    with open(LOCAL / "sessions.tsv") as fh:
        for line in fh:
            f = line.split("\t")
            first_ms = int(f[2]) if first_ms is None else min(first_ms, int(f[2]))
            last_ms = int(f[3]) if last_ms is None else max(last_ms, int(f[3]))
    basket_pair_parts = copy_parts(f"{run_dir}/job3_basket_pairs", LOCAL / "basket_pairs.tsv")

    # ---- run metadata
    hdfs_input = run_info["input"]
    stat = hdfs("-stat", "%b %o %r %y", hdfs_input).split()
    meta = {
        "project": "INT312 E-Commerce Clickstream Purchase Pattern Analysis Pipeline",
        "exported_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "run_id": os.path.basename(run_dir),
        "run_dir_hdfs": run_dir,
        "execution_framework": run_info["framework"],
        "dataset": {
            "name": "Retailrocket recommender system dataset (events.csv)",
            "source_url": "https://www.kaggle.com/datasets/retailrocket/ecommerce-dataset",
            "publisher": "Roman Zykov / retailrocket (Kaggle)",
            "licence": "CC BY-NC-SA 4.0",
            "scope": "full file (no sampling)",
            "local_file_sha256": sha256_file(RAW_CSV) if RAW_CSV.exists() else None,
            "hdfs_input": hdfs_input,
            "hdfs_bytes": int(stat[0]),
            "hdfs_block_size": int(stat[1]),
            "hdfs_replication": int(stat[2]),
            "first_session_date_utc": daily[0]["session_start_date"],
            "last_session_date_utc": daily[-1]["session_start_date"],
            "first_event_utc": datetime.fromtimestamp(first_ms / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "last_event_utc": datetime.fromtimestamp(last_ms / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        },
        "method": {
            "session_gap_ms": int(run_info["session_gap_ms"]),
            "session_rule": "new session when the gap to the previous event is > 30 minutes (exactly 30 min stays)",
            "date_rule": "session_start_date = UTC date of the first event of the session",
            "ordering_rule": "strictly later timestamps only; equal timestamps never establish order",
            "affinity_rule": "pairs of distinct items in the same (visitor, transaction id) basket, counted once per basket",
            "pair_export": f"all {len(pairs)} pairs exported, ranked by count desc then item_a, item_b asc",
        },
        "environment": {
            "hadoop_version": command_output(["hadoop", "version"]).splitlines()[0],
            "java_version": command_output(["java", "-version"]).splitlines()[0],
            "java_home": os.environ.get("JAVA_HOME", ""),
            "hadoop_conf_dir": os.environ.get("HADOOP_CONF_DIR", ""),
        },
        "jobs": jobs,
        "counters": counters,
        "hadoop_part_files": {
            "job1_sessions": session_parts, "job2_metrics": metric_parts,
            "job3_basket_pairs": basket_pair_parts, "job4_pair_counts": pair_parts,
        },
        "exported_files": {},
    }
    for name in ("summary.csv", "daily_metrics.csv", "product_affinity.csv"):
        meta["exported_files"][name] = {"sha256": sha256_file(OUT / name), "bytes": (OUT / name).stat().st_size}
    with open(OUT / "run_metadata.json", "w") as fh:
        json.dump(meta, fh, indent=2)

    print(f"Exported run {meta['run_id']}: {len(daily)} dates, {total['sessions']} sessions, {len(pairs)} pairs")
    for j in jobs:
        print(f"  {j['name']:22s} {j['application_id']}  {j['state']}  {j['elapsed_ms'] / 1000:.1f}s")
    print(f"Files in {OUT}: summary.csv, daily_metrics.csv, product_affinity.csv, run_metadata.json")


if __name__ == "__main__":
    main()
