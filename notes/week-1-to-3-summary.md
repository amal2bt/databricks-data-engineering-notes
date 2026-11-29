# Databricks Learning Summary (Weeks 1–3 + Hands-On Progress)

## 1. Lakehouse, Delta Lake, Unity Catalog & Volumes
- **Data Lakehouse:** Combines cheap file storage with reliable database structure and analytics in one place.
- **Delta Lake:** Adds reliability (**ACID**—changes either finish cleanly or roll back if something fails) and a history log on top of table data so reads, writes, updates, and time travel stay safe.
- **Unity Catalog (`catalog.schema.table`):** Organizes tables and data neatly into three levels: catalog -> schema (database) -> table.
- **Volumes:** Folders inside Unity Catalog for storing raw files like JSON, CSV, or images (for example, `/Volumes/...`).

## 2. OLTP vs. OLAP
- **OLTP (Transactional):** Like a normal app database (such as PostgreSQL or MySQL). Handles fast, everyday single-row reads and writes (creating an order, updating a user).
- **OLAP (Analytical):** Built for heavy reporting and analysis across lots of data (sums, averages, grouping, big joins)—run on tools like a **SQL Warehouse** so heavy queries do not slow down live apps.

## 3. SQL Basics, CTEs & Window Functions
- Practiced filtering, grouping, and aggregations in SQL.
- **CTEs (`WITH ... AS (...)`):** Break big queries into clean, easy-to-read steps.
- **Window functions (`OVER (PARTITION BY ... ORDER BY ...)`):** Calculate running totals or rankings across rows without collapsing rows into one line per group.

## 4. PySpark DataFrames vs. pandas
- **`pandas`:** Runs on one machine in memory and executes lines **eagerly** (right away as you run them). Uses brackets like `df[df["col"] > ...]` and `df[["col1", "col2"]]`.
- **PySpark DataFrames:** Built for larger/distributed data and **lazy evaluation**:
  - **Transformations** (`.filter()`, `.select()`, `.withColumn()`, `.groupBy()`) build the step-by-step plan without running all data right away.
  - **Actions** (`.show()`, `.count()`, `.write`) trigger Spark to actually run the plan and show or save results.

## 5. Extra Hands-On Work Already Done
- **dbt models & tests:** Built staging and mart SQL models (`stg_w2_orders` -> `mart_customer_orders`), linked them with `{{ ref() }}`, added `schema.yml` tests, and ran `dbt deps`, `dbt run`, and `dbt test` in a Databricks Job.
- **Next step (Week 4):** Ingestion—batch loads, Auto Loader (`cloudFiles`), and reading/flattening semi-structured JSON.
