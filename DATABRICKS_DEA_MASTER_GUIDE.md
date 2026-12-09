# 📘 Databricks Certified Data Engineer Associate — Master Exam Guide (Dec 12)

> **100% Plain English | Updated for the 2026 7-Domain Syllabus (45 Questions, 90 Mins)**  
> Every scary term has an everyday analogy, exact SQL/PySpark syntax, and **⭐ EXAM TRAP** warnings.

---

## 📖 Quick Word Bank: Old Names vs. New 2026 Exam Names
Databricks recently renamed several tools—the exam may use the new **Lakeflow** names!

| Old Name | **New 2026 Exam Name** | Plain-English Meaning |
| :--- | :--- | :--- |
| Workflows / Jobs | **Lakeflow Jobs** | The alarm clock & assembly line that runs your notebooks automatically on a schedule. |
| Delta Live Tables (DLT) | **Lakeflow Declarative Pipelines** | You declare *what* the final table should look like, and Databricks handles retries, checkpoints, and order automatically. |
| Repos | **Git Folders** | Connecting your Databricks notebooks to GitHub/GitLab so teams don't overwrite each other's code. |
| DABs | **Databricks Asset Bundles** | Packaging your notebooks + jobs into one `databricks.yml` folder so you can deploy from Dev ➔ Prod with 1 CLI command. |

---

## Domain 1: Databricks Intelligence Platform (6%)

### 1. What is a "Lakehouse"?
* **Data Lake** (e.g., Azure ADLS, AWS S3): Cheap storage for any file (CSV, JSON, Video), *but* slow and easy to corrupt.
* **Data Warehouse** (e.g., Snowflake): Super fast SQL + ACID safety, *but* expensive and only holds neat tables.
* **Lakehouse (Databricks):** Combines **both**! Cheap cloud storage + fast SQL + ACID transactions using **Delta Lake**.

### 2. All-Purpose Compute vs. Job Compute vs. Serverless (⭐ GUARANTEED EXAM QUESTION)
| Compute Type | Plain-English Meaning | Cost | When to Use |
| :--- | :--- | :--- | :--- |
| **All-Purpose Compute** | Your **personal car**. Interactive, stays running while you write and debug code in notebooks. | 💰 **More Expensive** | Writing & testing code in Notebooks. |
| **Job Compute** | A **rental delivery truck**. Spins up ONLY when a scheduled Lakeflow Job starts, and destroys itself when finished. | 💵 **Much Cheaper** | Running automated production Jobs! |
| **Serverless Compute** | An **Uber**. Zero cluster setup—Databricks starts it in ~2 seconds and handles scaling automatically. | Pay-per-use | Fast interactive work & instant SQL/Jobs. |

> ⭐ **EXAM TRAP:** Never run scheduled production Lakeflow Jobs on an **All-Purpose** cluster—always switch them to **Job Compute** (or Serverless) to save cost!

---

## Domain 2: Data Ingestion and Loading (21%)

### 1. Auto Loader (`cloudFiles`) vs. `COPY INTO` (⭐ #1 Ingestion Question!)
Both load files from cloud storage (S3 / Azure Blob / Volumes) **without loading the same file twice (idempotent)**!

| Feature | **`COPY INTO` (SQL)** | **Auto Loader (`cloudFiles` in Python)** |
| :--- | :--- | :--- |
| **Best for file count** | **Small batches** (thousands of files) | **Huge / continuous growth** (millions of files!) |
| **How it tracks new files** | Scans folder history directly | Uses **Structured Streaming + RocksDB checkpoint** (super fast!) |
| **Code syntax** | SQL command (`COPY INTO my_tbl FROM ...`) | `spark.readStream.format("cloudFiles")` |

### Exact Auto Loader Code (Memorize These 3 Options!):
```python
(
    spark.readStream
    .format("cloudFiles")                                  # Tells Spark: Use Auto Loader!
    .option("cloudFiles.format", "json")                   # Source file type (json, csv, parquet)
    .option("cloudFiles.schemaLocation", "/path/schema")   # REQUIRED: saves detected column types
    .load("/Volumes/raw/orders/")
    .writeStream
    .option("checkpointLocation", "/path/checkpoint")      # REQUIRED: remembers which files are done!
    .table("workspace.default.bronze_orders")
)
```

> ⭐ **EXAM TRAP 1:** If a question asks *"How do you ingest **millions** of new JSON files arriving continuously into cloud storage?"* ➔ Answer is ALWAYS **Auto Loader (`cloudFiles`)**, NOT `COPY INTO`.  
> ⭐ **EXAM TRAP 2 (`_rescued_data`):** What happens when a messy JSON file has an unexpected extra column or bad data type (e.g., `"abc"` in an integer column)? Auto Loader **automatically puts bad/extra data into a special column called `_rescued_data`** instead of crashing!  
> ⭐ **EXAM TRAP 3 (`cloudFiles.schemaEvolutionMode`):** By default, when a new column appears in JSON/CSV, Auto Loader fails once to warn you and updates the saved schema (or use `addNewColumns` / `rescue`).  
> ⭐ **EXAM TRAP 4 (Text/CSV Sampling):** Without a manual schema, Auto Loader infers CSV/JSON columns as `STRING` by default (`inferColumnTypes = true` enables type inference).

### 2. `COPY INTO` Syntax (Idempotent SQL Batch Load)
```sql
COPY INTO bronze_orders
FROM '/Volumes/raw/orders/'
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true')
COPY_OPTIONS ('mergeSchema' = 'true');
```
* **Plain English:** Run this 10 times, and each file is still loaded **only once**! (Use `'force' = 'true'` ONLY if you intentionally want to reload already-loaded files.)

---

## Domain 3: Data Transformation & Modeling (22% — Biggest Domain!)

### 1. Delta Lake Internals (`_delta_log`, Time Travel, `VACUUM`, `OPTIMIZE`)
* **Inside a Delta Table:** **Parquet files** (actual rows) + **`_delta_log/`** (JSON transaction log recording every commit, giving **ACID guarantees**).
* **Time Travel & Undo:**
  * `DESCRIBE HISTORY my_table` ➔ Lists all versions (`0, 1, 2...`).
  * `SELECT * FROM my_table VERSION AS OF 1` *(or `TIMESTAMP AS OF '2026-12-01'`)*.
  * `RESTORE TABLE my_table TO VERSION AS OF 1` ➔ Rewinds the table back to version 1!
* **`VACUUM` (Garbage Cleanup):**
  * `VACUUM my_table` deletes old unused Parquet files older than the **default 7 days (168 hours)**.
  * ⭐ **EXAM TRAP:** Running `VACUUM my_table RETAIN 0 HOURS` permanently deletes old files **immediately**—which **BREAKS Time Travel** to older versions! (Requires disabling `spark.databricks.delta.retentionDurationCheck.enabled = false`).
* **Performance Layout:**
  * `OPTIMIZE my_table` ➔ **Compaction** (merges thousands of tiny files into ~1 GB files).
  * `OPTIMIZE my_table ZORDER BY (customer_id)` ➔ Groups similar values physically together for fast **Data Skipping** on `WHERE customer_id = ...`.
  * **Liquid Clustering** (`CREATE TABLE t (...) CLUSTER BY (customer_id)`): The modern replacement for `PARTITION BY` + `ZORDER` (automatically adjusts layout as data grows without rewriting the whole table).

### 2. Managed vs. External Tables (⭐ 100% Exam Guarantee!)
* **Managed Table** (`CREATE TABLE t (...)` — no `LOCATION`): Databricks owns both metadata + data files. **`DROP TABLE t` DELETES BOTH metadata AND data files!** 💀
* **External Table** (`CREATE TABLE t (...) LOCATION '/path'`): You own the files in cloud storage. **`DROP TABLE t` deletes ONLY metadata—the files stay safe!** 🛡️
* Check which one a table is: `DESCRIBE EXTENDED my_table`.

### 3. Views vs. Temporary Views vs. Global Temp Views vs. CTEs (⭐ HUGE TRAP!)

| Object | Stored in Catalog? | Visible Across Notebooks? | Survives Cluster Restart? | Syntax |
| :--- | :--- | :--- | :--- | :--- |
| **Standard View** | ✅ **Yes** | ✅ **Yes** (any user with access) | ✅ **Yes** | `CREATE VIEW v AS SELECT...` |
| **Temp View** | ❌ No | ❌ **No** (Only *current* notebook/SparkSession) | ❌ No | `CREATE TEMP VIEW v AS ...` |
| **Global Temp View** | ❌ No | ✅ Across notebooks on the **same cluster** | ❌ No | `CREATE GLOBAL TEMP VIEW v AS ...` *(Query via **`global_temp.v`**!)* |
| **CTE (`WITH`)** | ❌ No | ❌ Only inside **that single SQL query** | ❌ No | `WITH cte AS (SELECT...) SELECT * FROM cte` |

> ⭐ **EXAM TRAP:** To query a **Global Temp View** named `orders_gtv`, you **MUST** write `SELECT * FROM global_temp.orders_gtv`! Without `global_temp.`, Spark says *"Table or view not found"*!

### 4. `MERGE INTO` (Upsert & Change Data Capture / CDC)
Used to **Update** existing rows, **Insert** new rows, or **Delete** removed rows in **one atomic step** (Silver layer!).
```sql
MERGE INTO silver_customers AS target
USING bronze_updates AS source
ON target.customer_id = source.customer_id
WHEN MATCHED AND source.op = 'DELETE' THEN DELETE
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```
> ⭐ **EXAM TRAP:** If `source` has **two rows** with the **same `customer_id`** matching one row in `target`, `MERGE INTO` fails with an error! Always **deduplicate `source` first**.

### 5. Complex Data Types & Python UDFs
* **JSON Strings inside a column:** Parse using `from_json(col, schema)` or query directly in SQL with colon syntax `raw_json:customer.name`!
* **Exploding Arrays:** `explode(items_array)` turns 1 row containing `[A, B, C]` into **3 separate rows** (`A`, `B`, `C`). *(If an array is empty/null, `explode` drops the row; **`explode_outer`** keeps it as `null`!)*
* **UDFs (User-Defined Functions):**
  * Standard Python UDFs are **slow** (row-by-row serialization between JVM and Python).
  * **Pandas UDFs (`@pandas_udf`)** are much faster because they use **Apache Arrow** (vectorized batches).
  * SQL UDFs (`CREATE FUNCTION f(...) RETURNS ... RETURN ...`) run natively in Spark without Python overhead!

### 6. Lakeflow Declarative Pipelines (Formerly Delta Live Tables / DLT)
You write *declarative* tables and Databricks manages dependencies automatically:
* **Streaming Table (`CREATE OR REFRESH STREAMING TABLE`)**: Reads new data once (append-only, great for Bronze via Auto Loader `STREAM read_files(...)`).
* **Materialized View (`CREATE OR REFRESH MATERIALIZED VIEW`)**: Pre-computed result kept up to date automatically (great for Gold aggregations!).
* **Data Quality Expectations (⭐ EXAM TRAP!):**
  * `CONSTRAINT valid_price EXPECT (price > 0)` ➔ **Keep** bad rows, just log warning in metrics!
  * `CONSTRAINT valid_price EXPECT (price > 0) ON VIOLATION DROP ROW` ➔ **Drop** bad rows silently and record count!
  * `CONSTRAINT valid_price EXPECT (price > 0) ON VIOLATION FAIL UPDATE` ➔ **Crash/Stop** the pipeline immediately!
* **CDC in Lakeflow:** Uses `AUTO CDC INTO` (formerly `APPLY CHANGES INTO`) with `KEYS` and `SEQUENCE BY` (for out-of-order updates) + `STORED AS SCD TYPE 1` (overwrite) or `TYPE 2` (keep full history with `__START_AT` / `__END_AT`).
* **Execution Modes:** **Triggered** (runs once and shuts down — cheaper!) vs **Continuous** (stays running 24/7 — low latency, expensive!).

---

## Domain 4: Working with Lakeflow Jobs (16%)

*(Formerly Workflows — orchestrating multi-step production pipelines)*

### Key Exam Rules for Lakeflow Jobs:
1. **Task Dependencies (DAG):** Task B & Task C can run in **parallel** after Task A finishes. If Task A fails, downstream tasks **skip** (unless configured with *"Run if: At least one failed / All done"* for cleanup/alerting!).
2. **Passing Parameters & Values:**
   * **Job Parameters / Widgets:** `dbutils.widgets.text("env", "dev")` and `dbutils.widgets.get("env")` pass inputs (like environment or run date) into notebooks.
   * **Sharing outputs between tasks:** Task A saves a value via `dbutils.jobs.taskValues.set(key="row_count", value=100)`, and Task B reads it via `dbutils.jobs.taskValues.get(taskKey="Task_A", key="row_count")`.
3. **Repair & Rerun:** If Step 3 of a 5-step job fails, **Repair Run** re-runs **ONLY** Step 3 and downstream Steps 4–5—saving time and money without re-running Steps 1–2!
4. **Retries, Timeouts & Alerts:** Configure email/Slack/webhook alerts on **Start, Success, Failure, or Duration threshold**.
5. **Triggers:** **Scheduled** (cron timer), **File Arrival Trigger** (runs automatically when new files drop in a Volume/S3/ADLS), or **Continuous**.

---

## Domain 5: Implementing CI/CD (10%)

### 1. Databricks Git Folders (Formerly Repos)
* Connect notebooks to GitHub/Azure DevOps/GitLab.
* **Best Practice:** Each developer works on their **own feature branch** inside their user Git Folder, pushes a Pull Request (PR), gets code reviewed, and merges into **`main`**! Never edit production folders directly.

### 2. Databricks Asset Bundles (DABs) — ⭐ Key 2026 Exam Topic!
* **What it is:** Defining your entire project (notebooks, Lakeflow Jobs, Pipelines, permissions, Dev/Prod targets) inside a single **`databricks.yml`** file stored in Git.
* **Essential CLI Commands (Know this sequence!):**
  1. `databricks bundle init` ➔ Creates a starter bundle template.
  2. **`databricks bundle validate`** ➔ Checks `databricks.yml` for syntax/config errors *before* deploying!
  3. **`databricks bundle deploy -t dev`** (or `-t prod`) ➔ Uploads code and updates Jobs/Pipelines in the target workspace.
  4. **`databricks bundle run <job_name> -t prod`** ➔ Runs the deployed job!
* **Why Dev vs. Prod targets?** In `databricks.yml`, `dev` automatically prefixes resources (like `[dev kiran]`) and pauses triggers so developers never collide or spam production!

---

## Domain 6: Troubleshooting, Monitoring & Optimization (10%)

### 1. Reading the Spark UI & Query Profile
* **Spark Hierarchy:** **Job ➔ Stage ➔ Task**.
  * A **new Stage** starts whenever Spark hits a **Wide Transformation / Shuffle** (like `groupBy`, `join`, `orderBy`, `distinct`), where data moves across the network between worker computers!
  * **Narrow Transformations** (`filter`, `select`, `withColumn`) stay inside the same stage (no shuffle = super fast!).
* **Diagnosing Slowness (⭐ EXAM TRAPS):**
  1. **Data Skew:** One single task takes 45 minutes while 199 other tasks finish in 2 seconds! (One `customer_id` or `NULL` key has 90% of the data).
  2. **Spill (Memory ➔ Disk):** Workers ran out of RAM and had to write temporary data to slow hard disk (`Spill (Memory)` / `Spill (Disk)` in Spark UI).
  3. **Small File Problem:** Thousands of tasks reading tiny 10 KB files (Fix: `OPTIMIZE`).

### 2. Essential Optimization Fixes:
* **Broadcast Join (`F.broadcast(small_df)`):** When joining a giant 100 GB table with a tiny 5 MB lookup table, **broadcast** sends a full copy of the tiny table to every worker—eliminating the expensive Shuffle! *(Automatic via **AQE — Adaptive Query Execution**, enabled by default in Databricks).*
* **Caching (`.cache()` / `.persist()`):** Saves a reused DataFrame in worker memory so it doesn't recompute multiple times. *(Remember `.unpersist()` when done!)*
* **`spark.sql.shuffle.partitions`:** Controls partitions after a shuffle (default `200`, though **AQE** automatically coalesces tiny shuffle partitions at runtime!).
* **Repairing a Failed Job:** Check the **Task run error log / Stack trace** or **Driver logs (`stdout`/`stderr`)** inside the failed task in Lakeflow Jobs UI.

---

## Domain 7: Governance and Security (15%)

### 1. Unity Catalog (3-Level Namespace)
* Format: **`catalog.schema.table`** (Example you already used: `workspace.default.silver_superstore_clean`!).
* **Metastore:** Top-level container holding catalogs, users, and permissions for your region.
* **Volumes:** Non-tabular storage inside Unity Catalog (`catalog.schema.volume`) for raw CSVs, PDFs, ML models (`/Volumes/workspace/default/test-data/...`).
* **External Locations & Storage Credentials:** Securely connect Unity Catalog to cloud storage buckets (Azure ADLS / AWS S3) using Managed Identities / IAM roles—**zero hardcoded passwords!**

### 2. Permissions (`GRANT` & `REVOKE`) — ⭐ EXAM TRAP!
* **Least Privilege:** Users start with **ZERO access** until explicitly granted.
* **To query a table (`catalog.schema.table`), a user needs THREE privileges (The Cascade Rule!):**
  1. `USE CATALOG` on the catalog
  2. `USE SCHEMA` on the schema
  3. `SELECT` on the table *(All 3 are required—having `SELECT` alone fails!)*
* **Example SQL:**
  ```sql
  GRANT USE CATALOG ON CATALOG prod_cat TO `analysts`;
  GRANT USE SCHEMA ON SCHEMA prod_cat.gold TO `analysts`;
  GRANT SELECT ON TABLE prod_cat.gold.sales TO `analysts`;
  ```

### 3. Row Filtering, Column Masking & Dynamic Views
* **Protecting PII (Emails, SSNs, Salaries):**
  * **Column Mask (`SET MASK ...`)** or **Dynamic View** using **`is_account_group_member('hr_admins')`** + `CASE WHEN`:
    ```sql
    CREATE VIEW safe_employees AS
    SELECT name,
           CASE WHEN is_account_group_member('hr_admins') THEN salary ELSE '***' END AS salary
    FROM employees;
    ```
  * **Row Filter (`SET ROW FILTER ...`):** Hides entire rows (e.g., India managers only see `region = 'India'`).

### 4. Delta Sharing & Data Lineage
* **Delta Sharing:** Open protocol to **securely share live Delta tables** with external companies or different clouds **without copying files**!
* **Data Lineage:** Automatically built into Unity Catalog! Shows upstream/downstream graphs down to the **column level** (where every column came from across notebooks, jobs, and dashboards).

---

## ⚡ 60-Second Last-Minute Memory Card (Read Right Before Exam!)
1. **Drop Managed Table** = deletes data + metadata. **Drop External Table** = metadata only!
2. **`VACUUM ... RETAIN 0 HOURS`** = breaks Time Travel (default safety is **7 days / 168 hours**).
3. **`AUTO LOADER (cloudFiles)`** = millions of incremental files + `_rescued_data` + requires `schemaLocation` & `checkpointLocation`.
4. **`COPY INTO`** = SQL idempotent batch load for thousands of files.
5. **Global Temp View** = must query with **`global_temp.view_name`**.
6. **DLT / Lakeflow Expectations:** No `ON VIOLATION` = keep & log; `DROP ROW` = remove bad rows; `FAIL UPDATE` = stop pipeline!
7. **Job Compute** = way cheaper than **All-Purpose Compute** for scheduled jobs.
8. **Unity Catalog Permissions:** Must grant **`USE CATALOG`** + **`USE SCHEMA`** + **`SELECT`**.
9. **DABs CLI:** **`databricks bundle validate`** ➔ **`databricks bundle deploy -t prod`**.
10. **Shuffle / Wide Transformations** (`groupBy`, `join`) create new **Stages**; fix small-table shuffles with **`broadcast()`**!
