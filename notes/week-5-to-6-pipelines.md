# Weeks 5–6: Declarative Pipelines, Expectations, AUTO CDC & Medallion Flow

**12-Week Plan Alignment:** Weeks 5–6 (Apache Spark Declarative Pipelines / Lakeflow Declarative Pipelines) — **Completed & Hands-On Verified**

---

## 1. Declarative Pipelines vs. Normal Notebooks / Batch SQL
- **Imperative Batch Notebooks:** Manually orchestrate `CREATE OR REPLACE TABLE`, `MERGE INTO`, `WHERE` filters, and checkpoint paths step-by-step across separate scripts.
- **Declarative Pipelines (Lakeflow Declarative Pipelines / DLT):** Declare the desired target tables/views and queries inside **Jobs & Pipelines**; Databricks automatically builds the dependency graph (DAG), manages checkpoints, runs tasks in dependency order, and tracks data quality metrics.
- **Tables vs. Flows (Bucket vs. Pipe):**
  - **Table** (e.g., `w5_dim_customer_scd1`): The destination storage on disk that you query with `SELECT`.
  - **Flow** (e.g., `CREATE FLOW customer_scd1_flow AS AUTO CDC INTO ...`): The moving process/pipe writing data into that target table. Multiple flows can feed the same table and are monitored individually in the **Flows** tab.
- **Streaming Tables (`CREATE OR REFRESH STREAMING TABLE`):** Built for append-only, incremental row-by-row ingestion and cleaning (Bronze and Silver layers) via `STREAM(...)`.
- **Materialized Views (`CREATE OR REFRESH MATERIALIZED VIEW`):** Physically stores precomputed query results like a table for fast BI reads while automatically refreshing when upstream Silver tables change—ideal for Gold `GROUP BY` aggregations.

---

## 2. Declarative Data Quality Expectations & Event Logs
- **`EXPECT (<condition>)` (Action: `ALLOW` / Warn):** Default rule behavior—keeps rows that violate the condition while logging warnings and `Fail%` metrics in the pipeline UI and event log.
- **`EXPECT (<condition>) ON VIOLATION DROP ROW` (Action: `DROP`):** Automatically filters out invalid rows before writing to the target table without failing the pipeline, tracking exact `Written` vs. `Dropped` percentages.
- **`EXPECT (<condition>) ON VIOLATION FAIL UPDATE`:** Halts the pipeline immediately if a critical data contract rule is violated.

---

## 3. CDC, `AUTO CDC` & Slowly Changing Dimensions (`SCD Type 1` vs. `SCD Type 2`)
- **CDC (Change Data Capture — The Input Stream):** The raw log of row-level change events (`UPSERT`, `INSERT`, `UPDATE`, `DELETE`) emitted by a source system with an ordering timestamp (`updated_at`).
- **`AUTO CDC` (The Databricks Engine):** Declarative pipeline command (`AUTO CDC INTO <target> FROM STREAM(<source>)`) that matches incoming CDC events by primary key (`KEYS`), orders late/out-of-sequence events with `SEQUENCE BY`, deletes records via `APPLY AS DELETE WHEN op = 'DELETE'`, and applies changes without manual `MERGE INTO` boilerplate.
- **SCD Type 1 vs. SCD Type 2 (How Target History Is Stored):**
  - **`STORED AS SCD TYPE 1`:** Overwrites existing rows in place so the target table holds only the latest current state (one row per key).
  - **`STORED AS SCD TYPE 2`:** Closes out old versions (`__START_AT` / `__END_AT`) and inserts new active rows to preserve full historical changes over time.

---

## 4. Hands-On Lab Summary (`w5_w6_customer_cdc_pipeline`)
1. **Source CDC Table (`workspace.default.w5_raw_customer_cdc`):** Created 6 simulated events (`C-1` moving from `LB` at `10:00` to `AE` at `14:00`, `C-2` inserted at `10:05` and deleted at `15:00`, `BadID` with `NULL` `customer_id`, and `C-3` Sara with `NULL` `country`).
2. **Silver Streaming Table (`w5_silver_customer_events`):**
   - `83.3% (5)` rows written; `16.7% (1)` row dropped (`BadID` blocked by `valid_customer_id` `DROP ROW`).
   - `1` warning (`ALLOW`) logged on `known_country` for `C-3` (`country IS NULL`).
3. **Target SCD Type 1 Table (`w5_dim_customer_scd1`):**
   - Final active rows: `(C-1, Nadia, AE)` and `(C-3, Sara, null)`.
   - `C-1` was updated in place from `LB` to `AE` via `SEQUENCE BY updated_at`; `C-2` (`Tariq`) was removed by `op = 'DELETE'`.
4. **Gold Materialized View (`w5_gold_customers_by_country`):**
   - Final summary counts using `COALESCE(country, 'UNKNOWN')`: `AE = 1`, `UNKNOWN = 1`.

```sql
CREATE OR REFRESH STREAMING TABLE w5_silver_customer_events (
  CONSTRAINT valid_customer_id EXPECT (customer_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT known_country EXPECT (country IS NOT NULL)
)
AS
SELECT
  TRIM(customer_id) AS customer_id,
  TRIM(name) AS name,
  UPPER(TRIM(country)) AS country,
  op,
  updated_at
FROM STREAM(workspace.default.w5_raw_customer_cdc);

CREATE OR REFRESH STREAMING TABLE w5_dim_customer_scd1;

CREATE FLOW customer_scd1_flow AS
AUTO CDC INTO w5_dim_customer_scd1
FROM STREAM(w5_silver_customer_events)
KEYS (customer_id)
APPLY AS DELETE WHEN op = 'DELETE'
SEQUENCE BY updated_at
COLUMNS * EXCEPT (op, updated_at)
STORED AS SCD TYPE 1;

CREATE OR REFRESH MATERIALIZED VIEW w5_gold_customers_by_country AS
SELECT
  COALESCE(country, 'UNKNOWN') AS country,
  COUNT(*) AS customer_count
FROM w5_dim_customer_scd1
GROUP BY COALESCE(country, 'UNKNOWN');
