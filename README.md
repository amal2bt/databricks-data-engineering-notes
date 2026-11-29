**# Databricks Data Engineering Study Notes

Notes, SQL/PySpark practice, and progress tracking mapped to a 12-week Databricks Data Engineer Associate study plan alongside hands-on dbt and lakehouse work.

## Study Notes
- [Weeks 1–3 Simple Summary Notes](notes/week-1-to-3-summary.md)

## Progress Tracker
- **Foundations & dbt:** Practiced SQL/Delta basics and built `staging` and `marts` models (`stg_w2_orders`, `mart_customer_orders`) using `{{ ref() }}`, `schema.yml` tests, and `dbt deps` / `dbt run` / `dbt test`.
- **Weeks 1–3 (Completed):**
  - Data lakehouse concepts, Delta Lake (ACID reliability and transaction log), Unity Catalog (`catalog.schema.table`), and Volumes.
  - OLTP vs. OLAP workloads (transactional databases vs. analytical SQL Warehouses).
  - SQL queries, CTEs (`WITH ... AS (...)`), joins, and window functions (`OVER (PARTITION BY ... ORDER BY ...)`).
  - PySpark DataFrames vs. `pandas` (lazy transformations vs. actions vs. eager single-machine execution).
- **Week 4 (Up Next):** Data ingestion—batch loads vs. incremental ingestion, Auto Loader (`cloudFiles`), and parsing/flattening semi-structured JSON.

## Exam Target
- **Databricks Certified Data Engineer Associate:** 90 minutes, 45 scored multiple-choice questions, proctored (no AI or external tools during the exam).**
