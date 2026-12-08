# Databricks Data Engineering Study Notes

Notes, SQL/PySpark practice, hands-on lakehouse labs, and progress tracking mapped to a 12-week Databricks Data Engineer Associate study plan alongside dbt and lakehouse work.

## Study Notes
- [Weeks 1–3 Simple Summary Notes](notes/week-1-to-3-summary.md)
- [Weeks 2–3 (Gap-Fill) & Week 4 Notes: SQL Joins, NULLs & Data Ingestion](notes/Weeks%202%E2%80%933%20(Gap-Fill)%20%26%20Week%204%20Notes%3A%20SQL%20Joins%20NULLs%20%26%20Data%20Ingestion.md)
- [Weeks 4–5 Ingestion & Declarative Pipelines Notes](notes/week-4-to-5-pipelines.md)
- [Weeks 5–6 Declarative Pipelines, Expectations & AUTO CDC Notes](notes/week-5-to-6-pipelines.md)

## Progress Tracker
- **Foundations & dbt:** Practiced SQL/Delta basics and built `staging` and `marts` models (`stg_w2_orders`, `mart_customer_orders`) using `{{ ref() }}`, `schema.yml` tests, and `dbt deps` / `dbt run` / `dbt test`.
- **Weeks 1–3 (Completed):**
  - Data lakehouse concepts, Delta Lake (ACID reliability, time travel, and transaction log), Unity Catalog (`catalog.schema.table`), and Volumes.
  - OLTP vs. OLAP workloads (transactional app databases vs. analytical SQL Warehouses).
  - SQL queries, CTEs (`WITH ... AS (...)`), joins, `NULL` handling (`COALESCE`, `IS NULL`), and window functions (`OVER (PARTITION BY ... ORDER BY ...)`).
  - PySpark DataFrames vs. `pandas` (lazy transformations vs. actions vs. eager single-machine execution).
- **Week 4 (Completed + Hands-On Verified):**
  - Batch vs. incremental ingestion and **Lakeflow Connect** for managed SaaS/OLTP ingestion into Unity Catalog.
  - **Auto Loader (`cloudFiles`)** with `schemaLocation`, `checkpointLocation`, `trigger(availableNow=True)`, and `_rescued_data` schema/type safety.
  - Hands-on Unity Catalog Volume test (`batch1.json` → `batch2.json` into `w4_bronze_orders`) and Bronze → Silver JSON string extraction (`customer:id`, `CAST(amount AS DOUBLE)` into `w4_silver_orders`).
- **Weeks 5–6 (Completed + Hands-On Verified):**
  - **Declarative Pipelines (DLT / Lakeflow Declarative Pipelines)** vs. normal notebooks/batch SQL, plus **Tables** (storage) vs. **Flows** (ingestion/CDC pipes).
  - **Streaming Tables** (`STREAM(...)` incremental ingestion/cleaning) vs. **Materialized Views** (precomputed, auto-refreshing Gold aggregations).
  - Data quality expectations (`EXPECT ... ON VIOLATION DROP ROW` vs. default `ALLOW` warning / `FAIL UPDATE`) and pipeline **event logs**.
  - **Change Data Capture (`AUTO CDC`)**, `KEYS`, `SEQUENCE BY`, `APPLY AS DELETE`, and **SCD Type 1** (overwrite current state) vs. **SCD Type 2** (historical versions).
  - Hands-on Declarative Pipeline lab (`w5_w6_customer_cdc_pipeline`) verified end-to-end (`w5_raw_customer_cdc` → `w5_silver_customer_events` → `w5_dim_customer_scd1` → `w5_gold_customers_by_country`).
- **Upcoming (Weeks 7–12):**
  - **Weeks 7–8:** `sources.yml`, incremental dbt models, multi-task Lakeflow Jobs, Git integration, and Databricks Asset Bundles.
  - **Weeks 9–12:** Governance, Optimization, Capstone, and Exam Prep.

## Exam Target
- **Databricks Certified Data Engineer Associate:** 90 minutes, 45 scored multiple-choice questions, proctored (no AI or external tools during the exam).
