# E-Commerce Clickstream Purchase Pattern Analysis Pipeline

INT312 Big Data Fundamentals: End Term Practical (ETP) project.
Student: Vishvesh · Reg. No. 12408126 · Roll No. 6 · Allocation code RK4EM002A06 · Lovely Professional University · Session 2026–27.

A batch pipeline that runs four **Java MapReduce jobs on YARN** over the real Retailrocket e-commerce
clickstream log stored in **HDFS**. It finds browsing-to-purchase patterns, observed cart abandonment and
product-pair affinity. A small **Streamlit** dashboard (a display layer only) shows the exported Hadoop results.

```
events.csv (Kaggle) ─► HDFS ─┬─► Job 1 Sessionization ─► Job 2 Daily + overall metrics ─┐
                             └─► Job 3 Basket pairs   ─► Job 4 Pair frequency ──────────┴─► HDFS outputs
                                                                    ─► export_results.py ─► outputs/*.csv ─► app.py
```

## Verified results of the current run

Run `20261225T110920Z` (25 Dec 2026), full file, all four jobs SUCCEEDED on YARN
(`application_1798196380245_0003` … `_0006`). Independent verification: 47/47 checks passed.
A second full run (`20261225T125010Z`, applications `_0015` … `_0018`) reproduced every exported file byte for byte
([`evidence/validation/reproducibility.md`](evidence/validation/reproducibility.md)).

| Measure | Value |
|---|---|
| Event rows analysed (view / addtocart / transaction) | 2,756,101 (2,664,312 / 69,332 / 22,457) |
| Visitors / derived sessions (30-min rule) | 1,407,580 / 1,761,675 |
| Sessions with a view → ordered view→cart → ordered view→cart→purchase (same item) | 1,755,781 → 34,042 → 10,399 |
| Ordered view→cart / cart→purchase / view→purchase rate | 1.9389 % / 30.5476 % / 0.5923 % |
| Sessions with any purchase | 14,297 (0.8116 % of sessions) |
| Carted item-sessions / bought later in session / not bought | 63,750 / 17,515 / 46,235 |
| Observed within-session cart abandonment | 72.5255 % |
| Purchase baskets / with ≥ 2 items / distinct co-purchased pairs | 17,672 / 2,643 / 9,688 |
| Most frequent pair | items 213834 + 445351 in 39 baskets |

These numbers come from `outputs/summary.csv`, produced by the Hadoop run. They are not typed in by hand.

## Requirements

| Component | Used here | Notes |
|---|---|---|
| OS | macOS 26 (Apple silicon) | Any Linux/macOS with bash works |
| Java | OpenJDK 17.0.20.1 (Homebrew `openjdk@17`) | Hadoop 3.5 does not support the laptop's default JDK 26 |
| Hadoop | Apache Hadoop 3.5.0 (Homebrew), pseudo-distributed | HDFS NameNode + DataNode, YARN RM + NM, JobHistory |
| Python | 3.13.5 | Standard library for export/verification; venv for the dashboard |
| Dashboard | Streamlit 1.51.0, pandas 2.3.3, Altair 5.5.0 (installed with Streamlit) | `requirements.txt` |

## Dataset

Retailrocket recommender system dataset, `events.csv` only: <https://www.kaggle.com/datasets/retailrocket/ecommerce-dataset>
(CC BY-NC-SA 4.0). Full provenance, SHA-256 and profile: [`data/DATASET_SOURCE.md`](data/DATASET_SOURCE.md).

```bash
mkdir -p data/raw
curl -L -o data/raw/events_download.zip \
  "https://www.kaggle.com/api/v1/datasets/download/retailrocket/ecommerce-dataset/events.csv"
unzip data/raw/events_download.zip events.csv -d data/raw/
shasum -a 256 data/raw/events.csv   # expect 3745aa83238b1e6d44d8fda209807899f420084398f94ddf745f3cbcfecbf9e7
```

If Kaggle asks you to sign in, download `events.csv` from the page above and place it at `data/raw/events.csv`.
Raw data is never committed (`.gitignore`).

## Project layout

```
app.py                       Streamlit dashboard (reads outputs/ only)
requirements.txt             Dashboard dependencies
conf/                        Project-local Hadoop client/daemon configuration (HADOOP_CONF_DIR)
src/main/java/clickstream/   EventParser, SessionizationJob, MetricsAggregationJob,
                             TransactionPairJob, PairFrequencyJob, PipelineDriver
src/test/java/clickstream/   LogicSelfTest (pure-function checks, no data)
scripts/                     env.sh, start_hadoop.sh, build.sh, run_pipeline.sh, capture_environment.sh,
                             export_results.py, verify_results.py, check_dashboard.py
data/DATASET_SOURCE.md       Provenance record; the real file is data/raw/events.csv
build/clickstream-pipeline.jar  Compiled MapReduce jobs (scripts/build.sh recreates it)
outputs/                     summary.csv, daily_metrics.csv, product_affinity.csv, run_metadata.json
outputs/local/               Session-level and basket-pair lines (private, git-ignored)
evidence/                    execution logs, validation reports, screenshots
presentation_evidence/       the genuine screenshot crops used in the final presentation (index.json lists every capture)
report_evidence/             test evidence cited in the report (LogicSelfTest output, TC21 output-folder guard)
documents/                   Project Report.pdf + .docx (final ETP report), Project Presentation.pptx + .pdf
                             (final ETP presentation with speaker notes), Source Code Appendix.pdf (complete source)
```

## How to run (verified commands)

All scripts source `scripts/env.sh`, which sets `HADOOP_CONF_DIR=conf` and `JAVA_HOME` to JDK 17.

```bash
# 1. Start HDFS, YARN and JobHistory if they are not running (never formats, never stops anything)
scripts/start_hadoop.sh

# 2. Compile against `hadoop classpath`, build build/clickstream-pipeline.jar, run LogicSelfTest
scripts/build.sh

# 3. Upload events.csv to HDFS once (32 MB blocks -> 3 blocks / 3 map tasks), run the 4 jobs on YARN in a new
#    timestamped run directory, export the reducer outputs, and verify them independently
scripts/run_pipeline.sh

# 4. Dashboard (Python virtual environment)
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m streamlit run app.py --server.port 8512 --server.address 127.0.0.1
# open http://127.0.0.1:8512  (8501 was already used by another app on this laptop)
```

Individual steps:

```bash
source scripts/env.sh
hdfs dfs -ls -h /user/$(whoami)/int312-clickstream/input
hadoop jar build/clickstream-pipeline.jar clickstream.PipelineDriver \
    /user/$(whoami)/int312-clickstream/input/events.csv /user/$(whoami)/int312-clickstream/runs/<new-run-id>
python3 scripts/export_results.py --run-dir /user/$(whoami)/int312-clickstream/runs/<run-id>
python3 scripts/verify_results.py                    # writes evidence/validation/validation_report.md
.venv/bin/python scripts/check_dashboard.py          # headless dashboard test
scripts/capture_environment.sh                       # versions, jps, dfsadmin report, fsck -> evidence/execution
yarn application -list -appStates FINISHED
```

Web UIs: NameNode <http://localhost:9870>, ResourceManager <http://localhost:8088>,
JobHistory <http://localhost:19888>.

## The four MapReduce jobs

| Job | Mapper (input → key, value) | Reducer output |
|---|---|---|
| 1 Sessionization | CSV line → (`visitorid`, `timestamp,eventCode,itemid,transactionid`) | one line per session (15 fields, below) |
| 2 Metrics | session line → (`session_start_date`, count vector) and (`ALL`, count vector) | date/ALL + 12 summed counts |
| 3 Basket pairs | transaction line with id → (`visitorid:transactionid`, `itemid`) | `item_a  item_b  1` for each distinct pair, a < b |
| 4 Pair frequency | pair line → (`item_a<TAB>item_b`, count) | `item_a  item_b  co_purchase_basket_count` |

Job 1 output schema (tab separated): `visitor_session_key, session_start_date, session_start_ms, session_end_ms,
view_events, cart_events, transaction_events, has_view, has_any_cart, has_any_purchase, has_ordered_view_cart,
has_ordered_view_cart_purchase, carted_item_sessions, converted_carted_item_sessions, unconverted_carted_item_sessions`.

Job 2 output columns after the key: `sessions, view_events, cart_events, transaction_events, sessions_with_view,
sessions_with_cart, sessions_with_purchase, ordered_view_cart_sessions, ordered_view_cart_purchase_sessions,
carted_item_sessions, converted_carted_item_sessions, unconverted_carted_item_sessions`.

## Rules and metric definitions

* **Session:** a visitor's events sorted by time; a new session starts when the gap is **more than 30 minutes**
  (exactly 30 minutes stays). The 30-minute rule is an assumption; the data has no session ID.
* **Session start date:** UTC date of the session's first event; daily figures group whole sessions by it.
* **Order:** only strictly later timestamps count as "later". Events in the same millisecond are never ordered.
* Ordered view-to-cart rate = ordered view→cart sessions ÷ sessions with a view × 100
* Ordered cart-to-purchase rate = ordered view→cart→purchase sessions ÷ ordered view→cart sessions × 100
* Ordered view-to-purchase rate = ordered view→cart→purchase sessions ÷ sessions with a view × 100
* Purchasing-session rate = sessions with any transaction ÷ all sessions × 100 (separate from the funnel)
* Observed cart abandonment = carted item-sessions not bought later in the same session ÷ all carted item-sessions × 100
* Carted item-session = one distinct item added to cart in one session (repeat cart actions count once).
* Co-purchase basket count = number of distinct (visitor, transaction id) baskets containing both items.
* Rates are computed once from summed integer counts (never by averaging daily rates); a zero denominator is N/A.

## Verification

`scripts/verify_results.py` re-reads the raw CSV with Python's `csv` module and recomputes every session, daily row
and pair count with separately written logic. It then compares them with Hadoop's output and counters (47 checks)
and prints real visitor histories for spot checks. Results: `evidence/validation/validation_report.md`.
`scripts/check_dashboard.py` checks every KPI card and the data behind every chart against the CSVs, for the full
range, a month and a single day, plus the partial-day note, the top-N slider, missing/malformed files and N/A cases (34 checks).

## Known errors and fixes

| Symptom | Cause / fix |
|---|---|
| `Unsupported class file major version` or Hadoop fails to start | Wrong JDK. Use JDK 17 (`scripts/env.sh` does). |
| Driver prints `mapreduce.framework.name is 'local'` | `HADOOP_CONF_DIR` is not `conf/`. Run through the scripts or `source scripts/env.sh`. |
| `Output directory ... already exists` | Every run uses a new timestamped directory; never reuse one. |
| `Connection refused localhost:9000` | HDFS not running. Run `scripts/start_hadoop.sh`. |
| YARN node UNHEALTHY / containers never start | Disk above the health threshold. `conf/yarn-site.xml` allows 98.5 %; free disk space. |
| Dashboard says files are missing | Run the pipeline/export first; the app never shows fallback numbers. |
| Port 8501 busy | Another Streamlit app; use `--server.port 8512` (or any free port). |

Never run `hdfs namenode -format` on this laptop: the HDFS storage is shared with other INT312 work.

## Data limitations

Hashed visitor/item IDs; no prices, revenue, names or abandonment reasons; sessions are inferred; a transaction
row is an item line, not an order; the log starts and ends part-way through a day; results are descriptive, not
causal or predictive.

## Later: GitHub and Streamlit Community Cloud (not done yet, needs the student's approval)

1. Review what is published: Java sources, scripts, `conf/`, `app.py`, `requirements.txt`, `.streamlit/`, README,
   `data/DATASET_SOURCE.md` and the small aggregate files in `outputs/`. `.gitignore` already excludes `data/raw/`,
   `outputs/local/`, `build/` and `.venv/`. Keep the report, viva notes and identity details private unless approved.
   `outputs/run_metadata.json` contains local paths (user name); remove or redact it if that is a concern.
2. Create an empty GitHub repository, then from the project folder:
   `git init && git add . && git commit -m "INT312 clickstream pipeline" && git branch -M main &&
   git remote add origin <your-repo-url> && git push -u origin main` (do not force-push over an existing remote).
3. At <https://share.streamlit.io>, choose **Create app** → the repository, branch `main`, file `app.py`
   ([guide](https://docs.streamlit.io/deploy/streamlit-community-cloud/deploy-your-app/deploy)).
4. The hosted app only displays the exported aggregates; it does not run Hadoop. For new results, run the
   pipeline locally, commit the new `outputs/*.csv`, and push.

The dataset licence (CC BY-NC-SA 4.0) permits non-commercial sharing of derived aggregates with attribution.
