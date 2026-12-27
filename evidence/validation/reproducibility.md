# Reproducibility Check

A second, fully independent end-to-end batch run was executed with the unchanged project scripts
(`scripts/run_pipeline.sh`, including export and verification) on 25 Dec 2026, about 1 h 40 min after the primary run.

| | Primary run (used in report, slides, dashboard) | Reproducibility run |
|---|---|---|
| HDFS run directory | `/user/vvsiscold/int312-clickstream/runs/20261225T110920Z` | `/user/vvsiscold/int312-clickstream/runs/20261225T125010Z` |
| YARN applications | `application_1798196380245_0003` … `_0006` | `application_1798196380245_0015` … `_0018` |
| Final state | 4 × SUCCEEDED | 4 × SUCCEEDED |
| Independent verification | 47/47 passed (`validation_report.md`) | 47/47 passed (`validation_report_repro_20261225T125010Z.md`) |
| Console log | `evidence/execution/pipeline_run_20261225T110920Z.log` | `evidence/execution/pipeline_run_20261225T125010Z.log` |

Result of comparing the two runs:

* `summary.csv`, `daily_metrics.csv` and `product_affinity.csv` are **byte-for-byte identical**
  (SHA-256 prefixes 1808f8e9bec28b1e, a2754602596db1a6, 22013cbe5eb0d72a).
* Both Job 1 reducer output files (`part-r-00000`: 879,301 lines; `part-r-00001`: 882,374 lines) have identical SHA-256.
* All custom Hadoop counters of all four jobs are identical.

Applications `_0007` … `_0014` between the two runs belong to other INT312 work on the shared cluster.
After the check, `outputs/` was re-exported from the primary run (`scripts/export_results.py --run-dir …110920Z`)
and verified again (47/47), so every deliverable refers to the same run.
