# QuickCart: Large-Scale Data Processing with PySpark

## Status
The data and `expected/` numbers were generated and checked with plain Python.
The PySpark code has NOT been executed yet. Run it first, fix anything it reports, and only
then quote results. Logs, Parquet folders, reports and timings are created by that run.

## Run
Easiest: open `QuickCart_Colab.ipynb` in Google Colab and run all cells.

Local (Linux/macOS, Java 17, Python 3.10-3.12):

    pip install -r requirements.txt
    python run_demo.py                      # clean run: batch_1, batch_2, reruns, perf lab
    python -m pytest -q                     # Spark results vs independent check
    python run_pipeline.py --batch batch_1  # one batch only

Windows needs Hadoop winutils to write Parquet; use Colab or WSL instead.
Paths and Spark settings are in `config.json`. To recreate data: `python scripts/generate_data.py`.

## Workflow

```mermaid
flowchart LR
  A[CSV batch] --> B[Ingest: explicit schema]
  B --> C{Quality rules}
  C -->|fail| R[rejected + reason]
  C -->|pass| D[Upsert accepted state by business key]
  D --> E[Joins: fact at order-line grain]
  E --> F[curated Parquet, partitioned by order_month]
  F --> G[Metrics and windows]
  F --> H[A6 quality rules]
  G --> I[SQL checks and reconciliation gates]
  H --> I
  I -->|all pass| J[Save batch state and watermark]
```

## Where each requirement is

| Requirement | File | Evidence after running |
|---|---|---|
| M1 ingestion | `quickcart/ingest.py` | `logs/` |
| M2 cleansing | `quickcart/quality.py` | `output/rejected/`, `data_quality_report.csv` |
| M3, M4 joins and metrics | `quickcart/transform.py` | `reports/<batch>/business/` |
| M5 windows | `quickcart/windows.py` | top, running and latest CSVs |
| M6 storage | `quickcart/pipeline.py` | `output/curated/` |
| M7 performance | `performance_lab.py` | `reports/performance/` |
| M8 reconciliation | `quickcart/pipeline.py` | `reconciliation_*.csv` |
| M9 repeatable pipeline | `run_pipeline.py`, `config.json` | logs, `output/state/` |
| SQL checks | `quickcart/sql_checks.py` | `reports/<batch>/sql/` |
| Extension A2 | `quickcart/incremental.py` | `idempotency_evidence.csv` |
| Extension A6 | `quickcart/advanced_dq.py` | `quality_issue_table.csv` |
| Troubleshooting T01, T02, T05, T07/T03 | `performance_lab.py` | `performance/summary.md` |
| T06 malformed values | `quickcart/quality.py` | rejected rows |
| T08 rerun duplicates | `incremental.py`, `pipeline.py` | `idempotency_evidence.csv` |

## Why an explicit schema matters
Inference reads the data an extra time and can change a column's type when one bad value
appears, so two batches could be typed differently. We declare column names, read raw values
as strings (so bad text is preserved), then cast each column explicitly to DATE, INT and
DECIMAL. A header that does not match the contract stops the run.

## Design choices
- **Business key of an order line:** `(order_id, product_id)`. Identical copies: keep one,
  reject the rest. Same key with different values in one batch: reject all. Same key in a
  later batch: treated as a correction.
- **Money:** DECIMAL, never float, so reconciliation compares exactly.
- **Unknown but well-formed customer or product id:** the sale is kept, flagged and listed
  in exceptions, because the revenue is real. Missing or badly formed ids are rejected.
- **Grain:** payments and deliveries are reduced to one row per order before joining.
- **Partitioning:** `order_month` (low cardinality, used in filters). `order_date` would
  create many small files.
- **Broadcast:** only the customer and product masters.
- **Caching:** only DataFrames reused by several actions.

## Assumptions
- Net sales = quantity x unit_price - discount, for all accepted lines, whatever the payment
  status. Payment status is reported separately.
- "Customers by city" uses the customer's home city from the master.
- A missing discount is invalid (it is not assumed to be zero).
- Bad registration dates and list prices in masters are nulled and flagged, not rejected.

## Limitations
- The accepted state and all outputs are rewritten each batch. At real scale use Delta Lake
  or Iceberg `MERGE` and recompute only the affected months.
- The folder swap assumes a local filesystem and one writer at a time.
- A batch that fails after the upsert should simply be rerun; upsert is safe to repeat.
- Deletes in the source are not handled.
- The watermark is used to report late or corrected rows. It does not filter them out,
  because a strict date filter would lose corrections.

## Scaling
Use a cluster (YARN, Kubernetes or Databricks) with object storage, raise
`shuffle_partitions` to suit data size, keep AQE on, broadcast only small dimensions, and
replace the CSV reports (which collect to the driver) with Parquet or table outputs.
