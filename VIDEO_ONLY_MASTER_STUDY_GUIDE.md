# 📘 Databricks Certified Data Engineer Associate — Complete Video-Only Master Guide

> **100% Sourced from the 12-Hour Video Course (Verified for May 2026 Syllabus)**  
> **Plain-English Edition:** Every concept explained simply first, followed by exact commands, numbers/defaults, and **⭐ EXAM TRAPS**.

---

## 🧭 Quick Table of Contents (7 Exam Domains)
1. [Domain 1: Databricks Intelligence Platform (6%) — Modules 1–2](#domain-1-databricks-intelligence-platform-6--modules-12)
2. [Domain 2: Data Ingestion and Loading (21%) — Modules 3–8](#domain-2-data-ingestion-and-loading-21--modules-38)
3. [Domain 3: Data Transformation and Modeling (22%) — Modules 9–15](#domain-3-data-transformation-and-modeling-22--modules-915)
4. [Domain 4: Working with Lakeflow Jobs (16%) — Modules 16–19](#domain-4-working-with-lakeflow-jobs-16--modules-1619)
5. [Domain 5: Implementing CI/CD (10%) — Modules 20–22](#domain-5-implementing-cicd-10--modules-2022)
6. [Domain 6: Troubleshooting, Monitoring & Optimization (10%) — Modules 23–26](#domain-6-troubleshooting-monitoring--optimization-10--modules-2326)
7. [Domain 7: Governance and Security (15%) — Modules 27–30](#domain-7-governance-and-security-15--modules-2730)
8. [Exam Technique & Deciding-Clue Decoder — Modules 31–33](#exam-technique--deciding-clue-decoder--modules-3133)

---

## Domain 1: Databricks Intelligence Platform (6%) — Modules 1–2

### Module 1: The Lakehouse, Two Planes & Delta Lake
* **Lakehouse (Simple Idea):** Keeps cheap open cloud storage (Parquet files) *and* adds Data Warehouse safety (ACID transactions + fast SQL) so BI and AI read one single copy.
* **The Two Planes (Where Things Live vs. Where Things Run):**
  * **Control Plane** *(Databricks manages it — "knows what you asked for")*: Web UI, **notebook source code**, job/pipeline definitions, cluster manager, REST API.
  * **Compute Plane** *("where data is processed")*: Clusters, SQL Warehouses, Spark driver/executors, and table data.
    * **Classic Compute:** Runs inside *your* cloud account (VMs must boot up). Uses **Secure Cluster Connectivity (SCC)** by default (0 open inbound ports, 0 public IPs; cluster opens outbound HTTPS tunnel).
    * **Serverless Compute:** Runs inside *Databricks' cloud account* in the **same region** as your workspace (still a Compute Plane, **NOT** the Control Plane!). Starts in **seconds**.
* **Delta Lake:** Parquet files + `_delta_log/` folder (numbered JSON commits + Parquet checkpoints every **10 commits**).
  * **4 Guarantees:** Atomic commits (failed writes never appear), Time Travel (`VERSION AS OF` / `TIMESTAMP AS OF`), Audit history (`DESCRIBE HISTORY`), Data skipping (min/max stats per file).
  * **Fastest Undo:** `RESTORE TABLE my_tbl TO VERSION AS OF <v>` rewrites only the log pointer in seconds (no data copied!).
* **Unity Catalog Object Model & DBFS Warning:**
  * **Metastore** (top container; never typed in SQL) holds **Storage Credentials, External Locations, Connections, Shares, Recipients, Providers**.
  * **3-Level Namespace:** `catalog.schema.object` (Schemas hold tables, views, volumes, functions, models).
  * **`hive_metastore` (Legacy):** Single-workspace only — **cannot share across workspaces**; managed tables land on DBFS root.
  * **DBFS Root & Mounts (DEPRECATED):** DBFS root is readable by **every user in the workspace** (data leak risk!); mounts bypass Unity Catalog. Use **UC Volumes** instead!

### Module 2: Compute Types, Costs & Access Modes
* **Dual Billing:** You pay **Databricks DBUs** (processing per second) + **Cloud Provider** (VMs, storage, network).
* **All-Purpose vs. Jobs Compute vs. Serverless:**
  * **All-Purpose:** For interactive human work. Bills **2–3x higher DBU rate** and stays alive until inactive (default auto-terminate **120 mins**).
  * **Jobs Compute:** Created for automated jobs and **destroyed immediately when the run ends** (much cheaper!).
  * **Serverless:** Starts in **seconds**, zero idle billing. Best for many short (~2 min) jobs where classic ~4-minute VM startup wastes time!
* **3 SQL Warehouses:**
  * All 3 have **Photon** (vectorized C++ engine — speeds up big scans/joins, does *not* help Python UDFs or 1s queries).
  * **Classic** & **Pro** take **~4 minutes** to cold start; **Serverless** starts in **seconds** (default auto-stop **10 mins**).
  * **Predictive IO:** Pro & Serverless only. **IWM (rapid auto-scaling):** Serverless only.
  * **Size** (`2X-Small` up) = speeds up **one heavy query**; **Max Clusters (Scaling)** = handles **many simultaneous users (concurrency)**.
* **3 Access Modes:**
  * **Standard** *(formerly Shared)*: Default multi-user mode with Unity Catalog enforced.
  * **Dedicated** *(formerly Single User / Assigned)*: Assigned to 1 user or **1 group** (DBR 15.4+). Required for **ML Runtime, GPUs, RDD API, and R**.
  * **No isolation shared:** Legacy — **NO Unity Catalog governance!**
* **Spot Instances & Cluster Policies:**
  * **Executors** are replaceable ➔ safe on cheap Spot instances. **Driver** is irreplaceable ➔ **NEVER put Driver on Spot!**
  * **Instance Pools:** Warm VMs for fast startup (**0 DBUs** while idle; pay cloud VM cost only).
  * **Cluster Policies:** Admin guardrails forcing tags, max nodes, auto-termination, or Standard mode.

---

## Domain 2: Data Ingestion and Loading (21%) — Modules 3–8

### Module 3: Ingestion Patterns & Medallion Rules
* **Core Domain 2 Question:** *How does the tool remember what it already processed?*
  * Plain `spark.read` = **no memory** (reprocesses everything every night!).
  * `COPY INTO` = loaded-files record.
  * Auto Loader = streaming checkpoint.
* **Medallion Architecture** *(convention only — there is NO `CREATE BRONZE TABLE` SQL syntax!)*:
  * **Bronze:** **Append-only** raw history + audit columns (`source_file`, `load_timestamp`). ⭐ **TRAP:** Never filter nulls, drop columns, or cast/drop rows entering Bronze!
  * **Silver:** Cleaned, typed, deduplicated, joined (record-level source of truth).
  * **Gold:** Business aggregates / dimensional marts tailored per consumer.
* **Formats & Schema Rules:** Parquet/ORC = columnar (fast column pruning); CSV/JSON = row text; Avro = row binary with schema. Skipping schema + skipping `inferSchema` loads **everything as `STRING`**.
* **Tiny Static Reference Files (e.g., 40 rows):** Store in a **UC Volume** or Upload UI (never DBFS root!).

### Module 4: `COPY INTO` (SQL Incremental Batch)
* **What it is:** Single idempotent SQL command loading cloud object storage files (S3, ADLS, GCS, UC Volumes) into an existing **Delta table**. Supports 8 formats (`CSV`, `JSON`, `XML`, `Avro`, `ORC`, `Parquet`, `TEXT`, `BINARYFILE`).
* **Best scale:** **Thousands** of files (uses **directory listing only**, so it slows down at millions of files).
* **⭐ #1 `COPY INTO` TRAP (Same Filename):** Tracks files **by file identity/name**, NOT file contents or timestamps! If a partner fixes a broken file and uploads it under the **exact same name**, `COPY INTO` **skips it**! Fix: `COPY_OPTIONS ('force' = 'true')` + `FILES = (...)`.
* **Two `mergeSchema` Places:**
  * `FORMAT_OPTIONS ('mergeSchema' = 'true')` ➔ reconciles different source files in one batch.
  * `COPY_OPTIONS ('mergeSchema' = 'true')` ➔ adds new columns to the **target Delta table**!
* **Mutually Exclusive Limits:** Cannot use `FILES` and `PATTERN` together. `FILES` max = **1,000 files**.
* **Dry Run & Position:** `VALIDATE` (or `VALIDATE 15 ROWS`, previews up to **50 rows**) checks without writing. `BY POSITION` works **ONLY on headerless CSV** (`header = false`)!

### Module 5: Auto Loader (`cloudFiles`)
* **What it is:** Streaming source (`spark.readStream.format("cloudFiles")`) built for **millions+ files/hour** and schema drift.
* **Exact Code & Required Options:**
  ```python
  (spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", "/Volumes/.../schema")   # Stores inferred schema
    .load("/Volumes/.../raw/")
    .writeStream
    .option("checkpointLocation", "/Volumes/.../checkpoint")      # Remembers processed files
    .trigger(availableNow=True)                                   # Batch cost + streaming state!
    .table("catalog.schema.bronze_events"))
  ```
* **⭐ CRITICAL RULES:**
  * **Never share one `checkpointLocation`** across two streams writing to the same Bronze table—they overwrite each other's memory and silently skip files!
  * **File Discovery:** **Directory listing** (default; `incrementalListing` deprecated & `false` from **DBR 17.3 LTS**) vs. **Classic File Notifications** (`useNotifications=true` + `backfillInterval`) vs. **Managed File Events** (`useManagedFileEvents=true` — **recommended**, must run at least once every **7 days**).
  * **JSON/CSV Inference Default:** `cloudFiles.inferColumnTypes` defaults to **`false`** (every inferred JSON/CSV column becomes **`STRING`** unless you enable it or supply `schemaHints`!).
  * **5 Schema Evolution Modes (`cloudFiles.schemaEvolutionMode`):**
    1. `addNewColumns` *(Default when NO schema given)*: Updates schema in `schemaLocation`, then **stops once with `UnknownFieldException`** — just restart (auto-retry in Lakeflow Jobs)!
    2. `rescue`: **Never fails, never evolves schema** — saves extra/bad fields in **`_rescued_data`** JSON column!
    3. `failOnNewColumns`: Fails immediately without updating schema.
    4. `none` *(Default when schema IS given)*: Ignores new columns silently.
    5. `addNewColumnsWithTypeWidening` *(DBR 16.4+)*: Allows safe widening (`INT` ➔ `LONG`).
  * `includeExistingFiles` (`true` default) is checked **ONLY on stream start #1**; `allowOverwrites` defaults to `false`.

### Modules 6–8: Lakeflow Connect, JDBC/REST, Nested Data & Choosing Ingestion
* **3-Layer Golden Rule:** **Start at the most managed layer** (Managed Connector ➔ Lakeflow Pipelines ➔ Custom Notebook Code). Drop down **only** when a stated requirement forces you!
* **Lakeflow Connect:** Databricks' umbrella ingestion suite (Managed SaaS, Query DB, DB CDC, Streaming, File Connectors + Auto Loader).
  * **DB CDC Connectors** require **2 extra pieces**: a continuously running **Ingestion Gateway** (separate job—explains why 4x/day CDC still bills continuous gateway compute!) + **Staging storage** (captures deletes!). Query-based connectors have no gateway, *cannot* see deletes.
  * **Lakehouse Federation:** Registers an external DB as a **Foreign Catalog** to query **in place without copying data** (use when compliance **forbids copying**!).
  * **Partner Connect:** Use validated partner connectors (e.g., Fivetran) before hand-coding niche SaaS APIs!
* **JDBC/ODBC & REST Notebooks:**
  * Never hardcode passwords—use `dbutils.secrets.get(...)` or UC Connections.
  * **JDBC Parallelism Trap:** Default = **1 single connection**! To run parallel reads, you MUST supply **ALL 4**: `partitionColumn`, `lowerBound`, `upperBound`, `numPartitions`.
  * ⭐ **TRAP:** `lowerBound` / `upperBound` control partition **stride ONLY—they do NOT filter rows!** Use a `WHERE` clause inside `query` to filter!
  * **REST APIs:** Python runs on **Driver only**—save raw API responses to a **UC Volume** first (Bronze), then parse with Spark!
* **Nested Data Cheatsheet:**
  * **`STRUCT`** ➔ dot notation (`customer.address.city`)
  * **`ARRAY`** ➔ `explode()` (drops empty/null arrays) vs. **`explode_outer()`** (keeps empty/null rows!)
  * **`JSON string`** ➔ colon (`payload:user.name`) or `from_json()`
  * **`VARIANT` (DBR 15.3+)** ➔ flexible semi-structured column (**case-sensitive** paths; **CANNOT** be used as clustering/partition/Z-order keys—extract hot fields into normal columns alongside it!).
* **Quick Picker:** Millions of files ➔ **Auto Loader**; Thousands / one-off / same-file reload ➔ **`COPY INTO`**; Kafka ➔ **Structured Streaming** (never Auto Loader!); Salesforce / SQL Server CDC ➔ **Lakeflow Connect**; Don't copy data ➔ **Lakehouse Federation**.

---

## Domain 3: Data Transformation and Modeling (22%) — Modules 9–15

### Module 9: PySpark, Spark SQL, Views & Write Traps
* **Same Engine:** PySpark DataFrames and Spark SQL use the exact same Catalyst optimizer — neither is faster.
* **Lazy Evaluation:** Transformations (`select`, `filter`, `withColumn`, `join`, `groupBy`) only plan; **Actions** (`display`, `show`, `count`, `collect`, `saveAsTable`) actually run. *"Cell took <1s and target table is empty"* = forgot an Action!
* **Narrow vs. Wide:** Narrow (`filter`, `select`, `withColumn`) = 1 partition in ➔ 1 out (no shuffle). Wide (`groupBy`, `join`, `distinct`, `orderBy`) = **Shuffle** (creates new Stage!).
* **`lit()` Trap:** `.withColumn("flag", "active")` looks for a column named `"active"`; use `F.lit("active")`.
* **⭐ Write Mode Default:** Default `.saveAsTable()` mode is **`error` (`errorifexists`)**, NOT `append`! (`ignore` = skip silently if table exists).
* **⭐ `saveAsTable` vs. `insertInto` (Silent Swap Trap!):**
  * `saveAsTable` matches columns **BY NAME**.
  * `insertInto` matches **BY POSITION** — if two `STRING` columns are swapped in order, `insertInto` **silently writes data into the wrong columns with zero error!**
* **DDL vs. DML:** `CREATE OR REPLACE TABLE` = DDL (replaces schema; CTAS inherits types from query silently). `INSERT OVERWRITE` = DML (keeps existing schema; rejects mismatches).
* **3 Views + CTE:**
  * **Temp View:** Current SparkSession/notebook only; dies on restart.
  * **Global Temp View:** Cross-notebook on same cluster; query via **`global_temp.view_name`**; dies when cluster stops.
  * **Standard View:** Saved in Unity Catalog; survives restarts; recomputes on every query.
  * **CTE (`WITH`):** Exists for 1 query only (not cached!).

### Module 10: Cleaning Bronze to Silver & ANSI Mode
* **⭐ BREAKING 2026 CHANGE — ANSI Mode ON by default (DBR 17.0+ / Spark 4.0):**
  * `CAST('abc' AS INT)` now **THROWS `CAST_INVALID_INPUT`** (and overflow throws `CAST_OVERFLOW`) instead of quietly returning `NULL`!
  * Use **`TRY_CAST(col AS INT)`** whenever invalid text should safely become `NULL`. Do NOT permanently turn off ANSI mode!
* **Null Math:** `NULL` means unknown (`WHERE col = NULL` returns **0 rows** — use `IS NULL`). Averages skip nulls (`AVG(10, 20, NULL) = 15`), so `fillna(0)` drags averages down!
* **Money:** Use `DECIMAL(p, s)` — never `DOUBLE`.
* **`dropna()` Default:** Drops rows if **ANY** column is null (`how="any"`). Always specify `subset=["id", ...]`!
* **Read Modes (`CSV`/`JSON`):** `PERMISSIVE` (default: bad fields become `NULL`; save via `columnNameOfCorruptRecord` or `badRecordsPath`), `DROPMALFORMED`, `FAILFAST`.
* **Silver Idempotency:** **`Append` is NOT idempotent** (Delta atomicity is *per write*, not *per job*—a crash + retry duplicates partial batches!). Use **`MERGE INTO`** on a business key or **`Overwrite`**.

### Module 11: Joins & Set Operations
* **Default Join:** `how="inner"` (silently drops unmatched rows and `NULL` keys since `NULL != NULL`).
* **7 Types:** `inner`, `left`, `right`, `full`, `left_semi` (keeps left rows that match, no right columns, no fan-out), **`left_anti`** (keeps left rows with **NO match** — best for *"customers with 0 orders"*!), `crossJoin`.
* **Fan-Out Trap:** If an `inner` join increases row count, a lookup table has **duplicate keys**! (Always check `COUNT(*)` vs `COUNT(DISTINCT key)`).
* **Join Strategies:**
  * **Broadcast Hash Join:** Sends small table (default `< 10 MB` static, `< 30 MB` AQE; hard max **`8 GB`**; unsupported on `full_outer`) to **Driver**, then to executors — eliminates big shuffle! *(Over-broadcasting causes **Driver OOM**!)*
  * **Sort-Merge Join:** Shuffles both sides (used when lookup grows past 10 MB!).
* **⭐ `UNION` Trap:** SQL **`UNION`** deduplicates! PySpark **`df1.union(df2)`** and **`unionAll()`** do **NOT** deduplicate (and match by position!). Use **`.unionByName(..., allowMissingColumns=True)`** to match by name, and **`.distinct()`** to deduplicate!
* **`EXCEPT` vs. `left_anti`:** `EXCEPT` compares **entire rows** (fails when tables have different schemas!); `left_anti` compares join keys!

### Module 12: Reshaping, Deduplication & Aggregation
* **Deduplication Traps:**
  * `distinct()` compares **all columns** (defeated if rows have different `ingestion_timestamp` / `source_file`!).
  * `dropDuplicates(["order_id"])` picks an **arbitrary, random row** (even after `.orderBy()`!).
  * **Deterministic Dedup:** `Window.partitionBy("order_id").orderBy(col("updated_at").desc())` + `F.row_number()` + `.filter(col("rn") == 1)`.
  * Streaming `dropDuplicates` needs a **Watermark** (bounds state).
* **Before vs. After `groupBy`:** `WHERE` filters rows *before* aggregation (changes totals); `HAVING` filters groups *after* aggregation.
* **Window Functions:** Calculate group aggregates while keeping row-level grain.
* **Exact vs. Approx Distinct:** `approx_count_distinct` default `rsd = 0.05` (5%). If accuracy **< `0.01`** is required, use exact `countDistinct`!
* **`.describe()` vs. `.summary()`:** `.summary()` adds **25%, 50% (median), 75% quartiles** revealing data skew!

### Modules 13–14: Gold Objects & Data Quality (Lakeflow Pipelines)
* **4 Gold Objects:**
  * **Plain Table:** Full write control (`MERGE`, `OVERWRITE`), identity/surrogate keys.
  * **View:** Zero storage, always fresh, slow for 200 concurrent analysts (recomputes every query).
  * **Materialized View (MV):** Pre-computed & fast, can be stale until refreshed. **Exam Rule:** Never put an MV directly over a read-once source like **Kafka** or **Auto Loader** (first full recompute loses history past retention!). Also: **Incremental MV refresh** on a Delta table requires **Row Tracking enabled** — without it, Spark silently falls back to full recompute! (Requires Pro or Serverless SQL WH).
  * **Streaming Table:** Append-only, read-once source (`@dp.table` creates Streaming Table; `@dp.materialized_view` creates MV!).
* **Delta Table Constraints (`NOT NULL`, `CHECK`):** Bound on the table itself — enforced against **every writer** (even notebooks bypassing pipelines!). `ADD CONSTRAINT` checks existing rows first. (Delta has NO enforced foreign keys — check orphans with `left_anti` join!).
* **Lakeflow Pipeline Expectations (`from pyspark import pipelines as dp` / SQL `EXPECT`):**
  1. **No `ON VIOLATION` (or `@dp.expect`) ➔ `WARN` (DEFAULT!):** **Writes invalid rows to target** and logs failing count!
  2. **`ON VIOLATION DROP ROW` (`@dp.expect_or_drop`) ➔ `DROP`:** Discards bad rows, keeps pipeline running, logs dropped count!
  3. **`ON VIOLATION FAIL UPDATE` (`@dp.expect_or_fail`) ➔ `FAIL`:** Stops that flow immediately and rolls back — **records NO metrics** in Data Quality tab!
  * *Need to review/fix bad rows?* Split with a boolean flag column into valid Silver + a **Quarantine table**!

### Module 15: Spark Tuning Parameters
* **Tune Last Rule:** Read less data, fix compute type, fix fan-out joins, and fix missing row tracking *before* editing Spark configs. Measure baseline ➔ change **1** knob ➔ remeasure in a fresh session!
* **4 Exam Parameters:**
  1. **`spark.sql.shuffle.partitions`** (default **`200`**): Controls partitions after wide transforms. **AQE coalesces downwards ONLY** — err slightly high (or `"auto"`).
  2. **`spark.default.parallelism`**: RDDs **only** (cannot override on Databricks; does NOT affect DataFrames/SQL!).
  3. **`spark.executor.memory` vs. `spark.driver.memory`:** Spill / Executor OOM = partitions too big (raise shuffle partitions *first*, then memory). Driver OOM = `.collect()`, `.toPandas()`, big `display()`, or oversized `broadcast()`.
  4. **`spark.sql.autoBroadcastJoinThreshold`** (default **`10 MB`**, `-1` disables; AQE runtime default **`30 MB`**): Too high = **Driver OOM**!

---

## Domain 4: Working with Lakeflow Jobs (16%) — Modules 16–19

* **Job DAG Rules:** Unconnected tasks run in **parallel**! 4 core task types: **Notebook**, **SQL** (Serverless/Pro WH — *NO Classic WH!*), **Dashboard**, **Pipeline** (**Triggered pipelines ONLY** — continuous pipelines NOT supported!). *(JAR/Spark Submit = Classic compute only, no Serverless!)*
* **`taskValues` vs. Tables:** Tables pass data; **`dbutils.jobs.taskValues.set()` / `.get()`** pass small decisions (e.g., row count).
* **Control Flow:**
  * **`Run if` (6 outcome rules):** Tests upstream **success/fail** (`All succeeded` default, `At least one succeeded`, `None failed`, `All done` [runs even on cancel!], `At least one failed`, `All failed`).
    * Unmet success rule = **`Upstream failed`** (fails job); unmet failure rule = **`Excluded`** (counts as **successful**!).
    * **⭐ Leaf-Task Trap:** Job overall status comes from **leaf tasks**! If Task 2 fails and a leaf cleanup task (`At least one failed`) succeeds, the Job reports **`Succeeded` (`Succeeded with failures`)** and job-level failure alerts WON'T fire — always put failure alerts **on tasks too**!
  * **`If/else` Task:** Branches on a **value** (`taskValues == 0`), NOT outcome! (Needed when loading 0 rows still "succeeds"!).
  * **`For each`:** Loops a nested task concurrently (DAGs cannot have cycles!).
  * **`Disabled` task:** 3rd terminal state — `All succeeded` skips, `All done` runs, failure rules skip; disabled provider breaks `If/else` or `For each`.
* **Retries vs. Repair Run:**
  * **Retry:** Automatic retry of 1 failed task *inside* the same run (for transient blips). Don't set retries in Continuous mode.
  * **Repair Run:** Rerun failed + downstream tasks later from the beginning (you can edit code/config first!). **Warning:** Jobs do NOT make tasks idempotent—repairing partial appends duplicates rows!
* **5 Triggers:** `Schedule` (always set **Time Zone** so DST doesn't shift!), **`File arrival`** (UC external location/volume, **NO wildcards `*`**, dedicate a **Volume** to avoid subpath timeouts; cannot alert if NO file arrives!), **`Table update`** (**max 10 tables**, views expand to underlying table counts!), `Continuous` (Serverless continuous supports bounded streaming like `availableNow` only), `None`.
  * **Cooldown** (`Min time between triggers`) = cost cap (max 1 run per interval). **Debouncing** (`Wait after last change`) = correctness (waits for file burst quiet; cooldown runs *first*, then debounce!).
  * **Max Concurrent Runs:** Default **`1`**.
* **Production Security & Parameters:**
  * **Permissions:** `Can view`, `Can manage run` (can trigger/repair AND **override parameters** — defaults are NOT security!), `Can manage`, `Is owner` (max 1 owner).
  * **`Run as`:** Must be a **Service Principal** (continuity + least privilege!).
  * **Parameters:** Push automatically into **Notebook** widgets; **Python Script / JAR** array tasks require explicit dynamic value references (`{{job.parameters...}}`). Use **scheduled start time** (not `current_date()`) so repair runs process the original date!
  * **`No isolation shared` compute does NOT support Unity Catalog!**

---

## Domain 5: Implementing CI/CD (10%) — Modules 20–22

* **Git Folders *(formerly Repos)*:** Development tool ONLY (not production deploy!).
  * **1 folder per user** on own feature branch; Pull Requests happen on GitHub/GitLab (not inside Databricks!). **No SSH** (uses user PAT/credentials).
  * **Source format (`.py`/`.sql`)** = clean Git diffs (loses charts); **`.ipynb`** = keeps charts/visualizations (noisy JSON diffs).
  * **Secrets in Git:** Deleting a secret in commit #2 does NOT hide it—**rotate/revoke the secret immediately!**
  * **Size Limits:** **1 GB** branch / ~2 GB RAM / ~4 GB disk — avoid monorepos! Use **Sparse Checkout (cone patterns)** for large repos (new directories outside the cone fail at commit!). Legacy dashboards, alerts, MLflow experiments, Genie spaces fail at commit time.
* **Declarative Automation Bundles (DABs):** `databricks.yml` holds `bundle`, `include`, `variables`, `resources`, `targets`, `workspace`, `artifacts`, `run_as`.
  * **Variable Precedence:** **CLI `--var` > Target override > Top-level default**.
  * **Modes:** `development` prefixes names (`[dev user]`), tags `dev`, sets `development: true`. `production` requires `development: false`, validates matching Git branch (`main`), enforces Service Principal `run_as`.
  * **Lifecycle CLI:** `init` ➔ **`validate`** *(no workspace touched)* ➔ **`deploy -t prod`** ➔ `run` ➔ `destroy` (dev/test teardown only!).
  * **UI Edits Disappear:** Git repo is source of truth — manual UI hotfixes get wiped on next `bundle deploy`!
* **CLI & Auth:** Store profiles in `.databrickscfg` (`--profile`), though **CI environment variables override config files**.
  * **Auth:** **OAuth U2M** = human interactive (`databricks auth login`, `<1 hr` token). **OAuth M2M** = **Service Principal (`client_id` + `client_secret`) for CI/CD (Recommended!)**. **PAT** = Legacy!
  * **CI Flow:** PR runs `bundle validate` + unit tests + dev integration (`deploy` ➔ `run` ➔ assert ➔ `destroy`) ➔ merge PR ➔ prod deploy from `main` without `--force`!

---

## Domain 6: Troubleshooting, Monitoring & Optimization (10%) — Modules 23–26

* **Monitoring Jobs:**
  * **Matrix View Colors:** Green = ok, Red = failed, Pink = skipped (upstream failed), Yellow = waiting retry, Gray = canceled/timeout. Height = duration.
  * **6 Outcomes:** `Succeeded`, **`Succeeded with failures`** (hidden by "Failed" filter!), `Failed`, `Skipped` (max concurrent runs hit), `Timed out`, `Canceled`.
  * **Retention:** **60 days** in UI; query **`system.lakeflow`** for >60 days or billing joins. Trace DAG backwards to **first failure**!
* **Spark UI Diagnostic Sequence:**
  1. **Stages tab** ➔ Sort Duration DESC ➔ open longest stage.
  2. Check **Spill** at top: `Shuffle spill (memory)` = deserialized (much larger) vs `Shuffle spill (disk)` = serialized (smaller) — either non-zero means execution memory overflowed to disk! Fix: filter earlier ➔ **raise `shuffle.partitions`** ➔ larger memory node.
  3. **Summary Metrics (Skew Check):** Compare **Max task duration vs. 75th percentile**. If Max is **> 50% higher** (e.g., 19s vs 26 min) = **Data Skew** (confirm AQE skew join, filter hot keys/nulls, salt, or broadcast small side — do *NOT* add workers!). If **all tasks evenly slow** (e.g., 12m vs 12.5m) = **Under-resourced / under-parallelism** (add capacity/partitions!).
* **Liquid Clustering (`CLUSTER BY` / `CLUSTER BY AUTO`) & Predictive Optimization:**
  * Liquid Clustering replaces `PARTITION BY` and `ZORDER BY` — change keys anytime without full rewrite (run `OPTIMIZE` to reorganize). `CLUSTER BY AUTO` requires metadata from **DBR 15.4 LTS+** and UC Managed tables.
  * **Predictive Optimization** auto-runs **`OPTIMIZE`**, **`VACUUM`**, and **`ANALYZE`** on **UC Managed tables only** (Delta & Iceberg; **NOT** External tables, **NOT** Streaming Tables, **NOT** Materialized Views; **ignores Z-ordered files!**). Set `deletedFileRetentionDuration` (default **7 days**) *before* enabling! Disable duplicate manual `OPTIMIZE` jobs!
* **Cluster Failure Moments:**
  1. **Before VMs launch (`Cloud provider failure`):** Quota exceeded, stockout, or **no free public IPs** (Azure). Fix in cloud/fallback instance types, not Spark config.
  2. **During startup:** **Init script failure** (runs on driver + all workers; 1 node fails = whole cluster dies!), **700-second VM bootstrap timeout**, or **pip/binary mismatch** (`numpy`/`pandas` override causing misleading *"could not reach driver"*!).
  3. **Standard Access Mode Library Trap:** Libraries/init scripts must be on **UC Allow List** (`MANAGE ALLOW LIST`), and JDBC/custom sources need **`ANY FILE`** privilege!

---

## Domain 7: Governance and Security (15%) — Modules 27–30

* **Managed vs. External Tables & Conversion:**
  * Managed (default): UC owns files (`DROP` deletes files + data; `UNDROP` is time-limited rescue). External (`LOCATION`): `DROP` removes metadata only.
  * **Convert External ➔ Managed:** `ALTER TABLE tbl SET MANAGED` (needs **DBR 17.0+** or **Serverless**; preserves history/grants/views). Roll back via `UNSET MANAGED`.
  * **Timers:** **14 days** to delete old external files after conversion (when PO enabled); **7 days** to delete managed data after `UNSET MANAGED` rollback. Never `DROP` a converted table without `UNSET MANAGED` if you want to keep files!
* **Access Control (`GRANT` / `REVOKE` / No `DENY`):**
  * Default = **0 access**. Querying a table needs **`USE CATALOG` + `USE SCHEMA` + `SELECT`**.
  * Catalog grants **inherit downward** (even to future objects); **Metastore grants do NOT inherit**.
  * **`ALL PRIVILEGES`** **excludes `MANAGE`, `EXTERNAL USE SCHEMA`, and `EXTERNAL USE LOCATION`**.
  * **`OWNERSHIP`** = full control (drop/transfer); **`MANAGE`** = grant/revoke permissions without owning.
  * **⭐ EXAM TRAP:** **Unity Catalog does NOT support `DENY`** (only legacy Hive Metastore did!). Ungranted = denied! Grant to **account-level groups**.
* **Dynamic Views, Row Filters & Column Masks:**
  * `is_account_group_member('group')`, `current_user()`, `session_user()`.
  * **Dynamic View:** Hides base tables (`SELECT` on view only), but hard to audit and vulnerable to side-effect probing.
  * **Row Filter (`ALTER TABLE ... SET ROW FILTER`):** Function returns **`BOOLEAN`**.
  * **Column Mask (`ALTER TABLE ... ALTER COLUMN ... SET MASK`):** Function returns **column's own type** (keeps row counts!).
  * **4 Limits:** No direct path-based reads; `MERGE` restricted on complex policies; no `UPDATE`/`DELETE`/`MERGE` on partition-column policies below DBR 17.2; **no circular table references** (lookup table cannot itself have filters/masks!).
* **ABAC, Governed Tags & Automated Classification (GA May 13, 2026!):**
  * Account-level **Governed Tags** (`pii:ssn`) + **Data Classification** (auto-tags GDPR/HIPAA PII) + **1 Catalog/Schema Policy** (`CREATE POLICY ...`) auto-secures hundreds of tables (even future ones!).
  * **⭐ CRITICAL TRAP:** Tags inherit Catalog ➔ Schema ➔ Table, **EXCEPT COLUMN TAGS DO NOT INHERIT FROM PARENT TABLES** — tag columns directly!
  * Condition supports **ONLY `has_tag()`** and **`has_tag_value()`**. `WHEN` matches tables; `MATCH COLUMNS` matches columns. Needs **DBR 16.4+ or Serverless**.
  * **Conflict Rule (Fail-Closed):** Table-level mask + ABAC policy with **different functions** ➔ **BLOCKED with error** (even if output text is identical!).

---

## Exam Technique & Deciding-Clue Decoder — Modules 31–33

* **Format:** **45 Questions, 90 Minutes, 4 Options (A–D)**, **$200**, 2-year validity. **(Any 5-option question online is from an old exam!)**. Checkpoint: **Q22–23 at 45 mins**. Never leave a blank!
* **Priority:** Domains **2 (21%) + 3 (22%) = 43%** (~19 questions!).
* **4 Wrong-Option Shapes:** (1) Other member of a pair, (2) Pair stated backwards, (3) Invented limit/rule (*"not supported above 100 GB"*), (4) **True statement that doesn't answer the question asked**!
* **Deciding-Phrase Cheat Decoder:**
  * *"Worked for 2 years, failed after DBR 17 upgrade (`CAST_INVALID_INPUT`)"* ➔ **ANSI mode on by default; use `try_cast`**.
  * *"No error raised, data looks swapped weeks later"* ➔ **Positional mismatch (`insertInto` or `.union()`)**.
  * *"Inner join increased row count"* ➔ **Duplicate keys (fan-out)**.
  * *"19s 75th percentile vs 26 min max"* ➔ **Data skew** (all tasks ~12m = **under-resourced**).
  * *"Both tables in Unity Catalog"* ➔ **`DENY` is impossible**.
  * *"Must not stop, bad rows excluded, must count failures"* ➔ **`ON VIOLATION DROP ROW`**.
  * *"Two options both work"* ➔ Pick **simplest, cheapest, most automatic** (platform feature beats custom scripts!).
