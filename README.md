# Databricks Medallion: Incremental Loads + SCD Type 1 & 2

![tests](https://github.com/darunnatarajan/databricks-medallion-scd-incremental/actions/workflows/tests.yml/badge.svg)
![Databricks](https://img.shields.io/badge/Databricks-Unity%20Catalog-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-MERGE-00ADD8)
![License](https://img.shields.io/badge/License-MIT-green)

The two questions every data engineering interview asks — **"how do you load only new data?"** and
**"how do you keep history of a changing dimension?"** — answered in one small, runnable Databricks project.

Three days of retail source exports land one at a time. Each day is built to hit a specific edge case
(duplicates, two edits in one batch, an unchanged resend, a late-arriving row), and the expected
result of every run is written down below, so you can check the pipeline instead of trusting it.

## Architecture

```mermaid
flowchart LR
    G[01 generate batch<br/>CSV per day] --> V[(UC Volume<br/>landing)]
    V -->|Auto Loader<br/>availableNow| B[Bronze<br/>customers_raw · orders_raw]
    B -->|watermark| S1[Silver orders<br/>SCD Type 1 MERGE]
    B -->|watermark| S2[Silver dim_customer<br/>SCD Type 2 MERGE]
    S1 --> F[Gold fact_orders<br/>point-in-time join]
    S2 --> F
    F --> R[Gold revenue_by_city]
    W[(ops.watermarks)] -.-> S1
    W -.-> S2
```

| Layer | Table | Pattern |
|---|---|---|
| Bronze | `customers_raw`, `orders_raw` | **Auto Loader** with a checkpoint: each run reads only files it hasn't seen. All columns kept as strings, plus `_ingested_at`, `_source_file`, `_rescued_data`. |
| Silver | `orders` | **Incremental + SCD Type 1**: read bronze rows after the stored watermark, dedupe, `MERGE` upsert. A guard on `updated_at` stops old rows overwriting new ones. |
| Silver | `dim_customer` | **SCD Type 2** in a single `MERGE`: surrogate key, row hash, `effective_from` / `effective_to` / `is_current`. |
| Gold | `fact_orders`, `revenue_by_city` | **Point-in-time join**: each order gets the customer version valid when it was placed. |
| Ops | `watermarks` | How far each silver load has read. Moved only after the MERGE succeeds. |

## The SCD Type 2 trick: one MERGE, changed rows staged twice

```
                         merge_key      MERGE result
new customer             customer_id    no match      -> INSERT (valid from 1900-01-01)
changed customer  (1)    customer_id    match, hash ≠ -> close current row
changed customer  (2)    NULL           no match      -> INSERT new version
unchanged / late row     —              dropped before the MERGE
```

The staging function `stage_scd2()` lives in [`src/scd_utils.py`](src/scd_utils.py), is plain PySpark,
and is covered by unit tests that run on every push.

## Repository layout

```
databricks-medallion-scd-incremental/
├── notebooks/
│   ├── 00_setup.py                  catalog, schemas, volume, target tables
│   ├── 01_generate_batch.py         land batch 1, 2 or 3 as CSV
│   ├── 02_bronze_autoloader.py      Auto Loader -> bronze
│   ├── 03_silver_orders_scd1.py     watermark + MERGE upsert
│   ├── 04_silver_customers_scd2.py  SCD Type 2 MERGE
│   ├── 05_gold_fact_orders.py       point-in-time join + aggregate
│   └── 06_validate.py               checks that must hold after every batch
├── src/
│   ├── scd_utils.py                 latest_per_key, add_row_hash, filter_new_since, stage_scd2
│   └── data_gen.py                  deterministic 3-day sample data
├── tests/                           pytest (local Spark, no Databricks needed)
└── .github/workflows/tests.yml      CI
```

## Run it on Databricks

1. **Workspace → Create → Git folder** and paste this repo's URL (works on Free Edition).
2. Run `00_setup` once. On Free Edition set the `catalog` widget to `workspace` in every notebook.
3. For **batch = 1, then 2, then 3**: run `01_generate_batch` with that batch, then `02` → `06` in order.

To start over: `DROP CATALOG retail_scd CASCADE` (or drop the four schemas) and run `00_setup` again.

## Expected results

| After batch | `dim_customer` rows | current customers | history rows | `silver.orders` | What to look at |
|---|---|---|---|---|---|
| 1 | 50 | 50 | 0 | 200 | every customer valid from 1900-01-01 |
| 2 | 60 | 55 | 5 | 230 | C003, C007, C012, C025, C040 now have 2 versions; orders O0001–O0020 are SHIPPED; duplicate O0205 loaded once |
| 3 | 62 | 55 | 7 | 260 | C012 gets **one** new version (the 15:00 edit, not 10:00); C003 new email; C007 resend changes nothing; C025's older row is ignored; O0015 CANCELLED, O0001–O0010 DELIVERED |

`06_validate` must print `All checks passed.` after every batch.

## Run the tests locally

```bash
pip install -r requirements-dev.txt   # needs Java 17
pytest -q tests
```

The end-to-end test runs all three batches through `stage_scd2` and a Python model of the MERGE, and
asserts the 62-row result in the table above.

## Production notes

- **Watermark vs Change Data Feed.** The watermark on `_ingested_at` is simple and works on any table.
  With Delta Change Data Feed enabled on bronze, `table_changes()` gives the same "only new rows" without a control table.
- **Lakeflow alternative.** `AUTO CDC ... STORED AS SCD TYPE 2` in a Lakeflow Declarative Pipeline does the
  same job declaratively. Writing the MERGE by hand, as here, is what interviews test and what you need on plain jobs.
- **Late data.** Rows older than a customer's current version are dropped. If late corrections must be
  inserted into history, the staging step needs to split the affected version instead.
- **Orchestration.** Notebooks 02–06 map one-to-one onto tasks of a Lakeflow Job; `06_validate` raises on
  failure, so a bad batch stops the job.

## License

MIT — see [LICENSE](LICENSE).

---

Built by **Darunz** · Databricks Certified Data Engineer Associate
