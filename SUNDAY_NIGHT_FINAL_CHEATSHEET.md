# 🏆 Sunday Night Final Exam Cheatsheet (Read ONLY This One File!)

> **Zero Overwhelm | 20-Minute Read | Covers 100% of Potential Exam Topics (All 7 Domains, 2026 Syllabus)**  
> Read this slowly once this afternoon, take a break, and skim it once more 30 minutes before your exam tonight.

---

## Domain 1: Platform, Delta Lake & Compute (6%)

1. **Control Plane vs. Compute Plane**
   * **Control Plane** *(Databricks manages)*: Notebook **source code**, Lakeflow Job/pipeline definitions, UI, REST APIs.
   * **Compute Plane** *(where data processes)*: **Classic Compute** runs in *your* cloud account (Secure Cluster Connectivity = 0 inbound ports/public IPs). **Serverless Compute** runs in *Databricks'* cloud account in the **same region** (never inside the Control Plane!).

2. **Delta Lake Basics (`_delta_log`, `RESTORE`, `VACUUM`)**
   * Delta = **Parquet files** + **`_delta_log/`** (JSON commits + Parquet checkpoint every **10 commits** = **ACID transactions**).
   * **Time Travel & Undo:** `DESCRIBE HISTORY t`, `VERSION AS OF 1`, **`RESTORE TABLE t TO VERSION AS OF 1`** (rewrites log pointer in seconds).
   * **`VACUUM`:** Deletes unused old files older than **7 days (168 hours)** by default. Running `VACUUM t RETAIN 0 HOURS` **breaks Time Travel**!

3. **Compute Types & Costs**
   * **Jobs Compute:** Destroys itself when job ends (**2–3x cheaper** than All-Purpose — ALWAYS use for scheduled production jobs!).
   * **All-Purpose:** Interactive human coding only (auto-terminates after default **120 mins**).
   * **Serverless:** Starts in **seconds** (best for short ~2-min jobs so you don't pay ~4 mins startup).
   * **Spot Instances Trap:** Put **Executors** on Spot (safe to lose); **NEVER put the Driver on Spot** (keep Driver On-Demand!).

4. **SQL Warehouses (Classic vs. Pro vs. Serverless)**
   * All 3 have **Photon** (C++ engine for big SQL/joins, doesn't help UDFs). **Predictive IO** = Pro + Serverless. **IWM** = Serverless only.
   * Classic/Pro cold-start in **~4 minutes**; **Serverless** starts in **seconds** (10-min default auto-stop).
   * **1 slow heavy query** ➔ Increase **Size** (`Large`). **20 users queuing** ➔ Increase **Max Clusters (Scaling)** / Serverless.

5. **Compute Access Modes**
   * **Standard** *(Shared)*: Multi-user + Unity Catalog enforced. **Blocks ML Runtime, GPUs, RDDs, and R.**
   * **Dedicated** *(Single User)*: Required for **ML Runtime, GPUs, RDD API, R**. Can be assigned to a **Group** (DBR 15.4+) so teammates share with UC + group ownership!
   * **No isolation shared:** Legacy Hive Metastore ONLY (**NO Unity Catalog!**).

---

## Domain 2: Data Ingestion & Loading (21% — HUGE!)

6. **Medallion Architecture**
   * **Bronze:** Raw **append-only** data + audit metadata (`source_file`, `load_timestamp`). Never drop nulls or clean entering Bronze!
   * **Silver:** Cleaned, typed, deduplicated, joined record-level truth.
   * **Gold:** Aggregated BI tables, Materialized Views, and metrics.

7. **Batch vs. Incremental vs. Streaming vs. CDC**
   * **Batch:** `spark.read` + `.write.mode("overwrite")` (reads 100% every run—gets slower!).
   * **Incremental:** `COPY INTO` OR `spark.readStream` + `checkpointLocation` + **`trigger(availableNow=True)`** (reads new data only, then stops!).
   * **Streaming:** `spark.readStream` + `writeStream` without `availableNow` (runs 24/7).
   * **CDC:** Captures inserts, updates, AND deletes (`readChangeFeed=true`, `AUTO CDC INTO`, or Lakeflow Connect DB CDC).

8. **Batch JSON/CSV Read Modes (`spark.read.option("mode", ...)`)**
   * **`PERMISSIVE` *(Default!)***: Keeps row, sets bad fields to `NULL`, puts raw bad text in **`_corrupt_record`**!
   * **`DROPMALFORMED`**: Silently deletes bad rows. **`FAILFAST`**: Crashes on first bad row.
   * ⚠️ **TRAP:** There is **NO `"RESCUE"` mode** in `spark.read.option("mode", ...)` (`rescue` is Auto Loader only!).

9. **`COPY INTO` (SQL — Best for Thousands of Files / One-Off)**
   * Idempotent by **filename/identity** (NOT contents or timestamp!). Re-uploading a fixed file with the **EXACT SAME NAME** is skipped unless you run **`COPY_OPTIONS ('force' = 'true')`** + **`FILES = (...)`** (max **1,000** files; `FILES` and `PATTERN` cannot be used together).
   * `FORMAT_OPTIONS ('mergeSchema' = 'true')` = merges differing source files; **`COPY_OPTIONS ('mergeSchema' = 'true')`** = evolves **target Delta table**!
   * `BY POSITION` works **ONLY on headerless CSV** (never JSON/Parquet). `VALIDATE` previews up to 50 rows without writing.

10. **Auto Loader (`cloudFiles` — Best for Millions of Files & Drift)**
    * Syntax: `spark.readStream.format("cloudFiles").option("cloudFiles.format", "json").option("cloudFiles.schemaLocation", ...)`, write with `checkpointLocation`. Never share 1 checkpoint across 2 source streams!
    * **File Discovery:** **File Events (`useManagedFileEvents=true`)** recommended for millions/hour (must run at least once every **7 days**). `incrementalListing` is deprecated (`false` in DBR 17.3).
    * **JSON/CSV Type Trap:** Without explicit schema, `schemaHints`, or `cloudFiles.inferColumnTypes = true`, Auto Loader infers **all JSON/CSV columns as `STRING`**!
    * **Evolution Modes:**
      * `addNewColumns` *(default if no schema)*: updates `schemaLocation`, raises `UnknownFieldException` **once** — just **restart**!
      * **`rescue`**: **Never crashes, never evolves** — saves new/bad columns in **`_rescued_data`**!
      * `failOnNewColumns`: crashes without updating. `none`: ignores silently.

11. **Lakeflow Connect & Lakehouse Federation**
    * **Golden Rule:** Start at the **most managed layer** (`Managed Connector` ➔ `Lakeflow Pipelines` ➔ `Custom Code`), drop down only when forced!
    * **DB CDC Connector (vs. Query-based):** Snapshot once ➔ switches to **Incremental CDC** with binlog/WAL bookmark (`CDC offset`) so **updates & deletes** are captured! Uses a continuously running **Ingestion Gateway** + staging.
    * **Lakehouse Federation:** Registers Postgres/SQL Server as a **Foreign Catalog** to **query IN PLACE without copying data**!
    * **Kafka:** Use **Structured Streaming** (Auto Loader CANNOT read Kafka!).

12. **JDBC / REST & Nested Data (`STRUCT`, `ARRAY`, `VARIANT`)**
    * **JDBC Parallelism:** Needs **ALL 4** (`partitionColumn`, `lowerBound`, `upperBound`, `numPartitions`). `spark.read.jdbc(..., properties=props)` works identically to `.option()`.
    * ⚠️ **JDBC Bounds Trap:** `lowerBound`/`upperBound` set chunk borders ONLY—**they NEVER filter rows!** Use `WHERE` inside `query` to filter!
    * **Secrets:** Always `dbutils.secrets.get(...)` or UC Connection (never hardcode passwords!).
    * **Nested Data:** `STRUCT` = dot (`a.b`); `ARRAY` = `explode()` (drops empty `[]`) vs. **`explode_outer()`** (keeps empty/null rows!); JSON string = `from_json()` or `:`; **`VARIANT`** = flexible JSON, **case-sensitive**, **CANNOT** be a clustering/partition key (extract hot fields to typed columns!).

---

## Domain 3: Data Transformation & Modeling (22% — BIGGEST!)

13. **PySpark Foundations, Lazy Eval & Writes (`saveAsTable` vs. `insertInto`)**
    * **PySpark = Spark SQL speed** (same Catalyst optimizer). Transformations are lazy; Actions (`count`, `display`, `saveAsTable`) run them.
    * Constants in expressions need **`F.lit("active")`**. Default write mode is **`error` (`errorifexists`)**, not `append`!
    * **`saveAsTable` vs. `insertInto`:** `saveAsTable` matches **BY NAME**; `insertInto` matches **BY POSITION** (swaps two `STRING` columns silently with zero error!).
    * `CREATE OR REPLACE TABLE` (DDL, can change schema silently in CTAS) vs. `INSERT OVERWRITE` (DML, keeps existing schema & rejects type mismatches).

14. **Views (`TEMP` vs. `GLOBAL TEMP` vs. `VIEW` vs. `CTE`)**
    * **Temp View:** Current notebook/session only (`SELECT * FROM v`).
    * **Global Temp View (`createOrReplaceGlobalTempView("v")`):** Same cluster across notebooks — MUST query via **`SELECT * FROM global_temp.v`**! *(Never in `workspace.default`!)* Dies when cluster stops.
    * **Standard View (`CREATE VIEW cat.sch.v`):** Saved in UC, survives restarts, recomputes every query. **CTE (`WITH`):** Single statement only.

15. **Cleaning, ANSI Mode (DBR 17+) & Null Math**
    * **⭐ DBR 17+ ANSI Mode is ON by default:** `CAST('abc' AS INT)` **CRASHES** (`CAST_INVALID_INPUT`)! Use **`TRY_CAST(col AS INT)`** to get `NULL`!
    * **`NULL` Math:** `WHERE col = NULL` returns **0 rows** (`IS NULL` required). `COUNT(*)` counts all rows (`3`); `COUNT(col)` (`2`) and **`AVG(col)` SKIP `NULL`s** (`AVG(10, 20, NULL) = 15`, NOT `10`!).
    * **`dropna()` default:** Drops rows if *any* column is null (`how="any"`) — always use `subset=[...]`. **`Append` is NOT idempotent** — use **`MERGE INTO`** in Silver (deduplicate `source` first so 2 source rows don't match 1 target row!).

16. **Joins, Unions & Deduplication**
    * Default join = **`inner`** (drops `NULL` keys!). **`left_anti`** = left rows with **NO match** (no right columns, no fan-out — *"customers with 0 orders"*!). **`left_semi`** = left rows that DO match (no right cols). `inner` growing row count = **fan-out** (duplicate keys).
    * **⭐ `.union()` Trap:** **SQL `UNION` deduplicates**; **PySpark `df1.union(df2)` & `unionAll()` DO NOT deduplicate** and match by position! Use **`.unionByName(df2).distinct()`** to align by name and deduplicate. `EXCEPT` compares whole rows (`left_anti` checks keys).
    * **Deduplication:** `distinct()` compares ALL columns (`ingestion_timestamp` breaks it). `dropDuplicates(["id"])` picks an **arbitrary** row. Use **`Window.partitionBy("id").orderBy(col("ts").desc())` + `row_number() == 1`** for newest! Streaming `dropDuplicates` requires **`.withWatermark(...)`**.
    * **`WHERE` vs. `HAVING`:** `WHERE` filters *before* `GROUP BY` (omits loyal customers whose individual orders are small!); `HAVING` filters *after* `GROUP BY`!
    * **`approx_count_distinct`:** Default RSD = `0.05`. If accuracy **`< 0.01`** required, use exact `countDistinct`! `.summary()` adds **25/50/75% quartiles** vs `.describe()`.

17. **Gold Layer Objects & Data Quality**
    * **View:** Always fresh, recomputes every query. **Materialized View (MV):** Stored & fast, stale between refreshes; needs **Row Tracking** on Delta sources for incremental refresh (otherwise silent full recompute!). **Never put MV directly over Kafka** (full recompute loses data past Kafka's 7-day retention!).
    * **Streaming Table:** Append-only, read-once (for Kafka / Auto Loader). `@dp.table` = Streaming Table; `@dp.materialized_view` = Materialized View!
    * **Table Constraints (`NOT NULL`, `CHECK`):** Enforce on **all writers**; `ALTER TABLE ADD CONSTRAINT` checks existing rows immediately & fails if violated.
    * **Pipeline Expectations (`from pyspark import pipelines as dp`):**
      * No `ON VIOLATION` (`@dp.expect`) = **`WARN` (DEFAULT)** ➔ **WRITES bad rows to target** + logs count!
      * **`ON VIOLATION DROP ROW`** (`@dp.expect_or_drop`) ➔ Drops bad rows, keeps running, logs count!
      * **`ON VIOLATION FAIL UPDATE`** (`@dp.expect_or_fail`) ➔ Stops flow immediately, records **NO metrics**!

18. **Spark Tuning Parameters**
    * **`spark.sql.shuffle.partitions`** (default **`200`**, or **`"auto"`** on Databricks): DataFrame/SQL shuffles. **AQE** (ON by default) only shrinks partitions **downwards**.
    * **`spark.default.parallelism`**: **Old RDDs ONLY** — never DataFrames/SQL!
    * **`spark.sql.autoBroadcastJoinThreshold`** (default **`10 MB`**, `-1` disables; AQE **`30 MB`**): Sends small table to **Driver**, then workers (no big shuffle!). Table growing >10 MB silently falls back to Sort-Merge Shuffle. Oversized broadcast crashes the **Driver (`Driver OOM`)**! (`full` outer joins cannot broadcast!).

---

## Domain 4: Working with Lakeflow Jobs (16%)

19. **DAGs, Tasks & `taskValues`**
    * Unconnected tasks run in **parallel**! SQL tasks need **Serverless/Pro** SQL WH (no Classic); Pipeline tasks must be **Triggered** (no Continuous!); JAR/Spark Submit = **Classic only** (no Serverless!).
    * Pass numbers/decisions (`row_count`) with **`dbutils.jobs.taskValues.set()` / `.get()`**.

20. **Control Flow, Status & Repair**
    * **`Run if`** (checks **outcome**): `All succeeded` (default), `At least one succeeded`, `None failed`, `All done` (runs even on cancel!), `At least one failed`, `All failed`. Unmet success rule = `Upstream failed`; unmet failure rule = **`Excluded`** (counts as **successful**!).
    * **`If/else` Task:** Branches on a **value** (`row_count > 0` via `taskValues`) when loading 0 rows still "succeeds"! **`For each`:** Loops concurrently (DAGs can't cycle). **`Disabled`** breaks downstream `If/else` & `For each`!
    * **Leaf-Task Status Trap:** Job status follows **leaf tasks**! If middle task fails and leaf cleanup (`At least one failed`) succeeds, Job status = **`Succeeded with failures`**, job failure email WON'T fire, and `Failed` UI filter hides it! Put alerts on **tasks** too!
    * **Retries vs. Repair Run:** Retry = automatic inside same run for transient blips (not needed in Continuous). **Repair Run** = reruns failed + downstream tasks from the beginning. **Jobs are NOT idempotent**—repairing a partial append duplicates rows!
    * **Parameters:** Push automatically into **Notebook** widgets (`dbutils.widgets.get`), NOT into **Python script / JAR** array args (must pass `{{job.parameters...}}`). Defaults are **NOT security** (`Can manage run` can override!). Use scheduled start time (`{{job.start_time...}}`) instead of `current_date()` so Repair runs keep the original date! Production `Run as` = **Service Principal**.

21. **Triggers (Time vs. Data-Driven)**
    * `Schedule`: Set **Time Zone** explicitly (DST!). `Table update`: **max 10 tables** (views expand to count all base tables!).
    * `File arrival`: Use a dedicated **UC Volume** (no wildcards `*`). Cannot detect **missing** files (*absence is not an event* — add a separate scheduled check job!).
    * **Cooldown (`Min time between triggers` = `120s`)** vs. **Debouncing (`Wait after last change` = `60s`)**: Cooldown is a **hard floor** (runs first—cannot start at `80s` if cooldown is `120s`!); debouncing waits for file bursts to stop! Max concurrent runs = **`1`** default.

---

## Domain 5: Implementing CI/CD (10%)

22. **Git Folders *(Repos)***
    * Development tool only (**1 folder per user**, personal feature branch; PRs happen on GitHub/GitLab; no SSH, use PAT).
    * **`.py` source format** = clean diffs; **`.ipynb`** = keeps chart/visualization outputs.
    * **Secrets in Git:** Deleting in commit #2 does NOT hide it—**rotate/revoke the key immediately!**
    * Branch limit **1 GB** (no monorepos; use **Sparse Checkout** cone patterns—new folders outside cone fail commit!). Legacy dashboards/alerts/MLflow fail at commit.

23. **Declarative Automation Bundles (DABs) & CLI**
    * `databricks.yml` holds `bundle`, `include`, `variables`, `resources`, `targets`, `run_as`.
    * **Override Precedence:** **1. CLI `--var` > 2. Target (`prod:`) > 3. Top-level `default:`**!
    * `mode: development` adds `[dev user]` prefixes & `dev` tags; `mode: production` checks Git branch (`main`), `development: false`, Service Principal `run_as`. **Git is truth**—UI hotfixes get overwritten on next deploy!
    * **CLI:** `bundle validate` (checks YAML without touching workspace) ➔ `bundle plan` (dry-run preview) ➔ `bundle deploy -t prod` ➔ `bundle run` ➔ `bundle destroy -t dev` (NEVER on prod!).
    * **CI/CD Auth:** **OAuth M2M (Service Principal `client_id` + `client_secret` via env vars)** — NEVER **OAuth U2M** (`databricks auth login`, needs human browser!), NEVER legacy PATs!

---

## Domain 6: Troubleshooting, Monitoring & Optimization (10%)

24. **Job Monitoring & Spark UI (Skew vs. Under-Resourced vs. Spill vs. 1 Task)**
    * UI keeps **60 days**; query **`system.lakeflow`** for longer history + billing joins. Matrix colors: Red = failed, Pink = skipped upstream, Yellow = retry wait.
    * **Diagnostic Order:** Stages tab ➔ sort Duration DESC ➔ check **Spill** (`memory` deserialized is larger than `disk` serialized — normal!) ➔ compare **Max vs. 75th percentile**:
      * **1 task > 50% higher than 75th percentile** (e.g., 20s vs 30 min) = **Data Skew** (verify AQE skew join / salt / filter NULLs — adding nodes doesn't help!).
      * **All tasks evenly slow** (14m vs 15m, no skew) = **Under-resourced / Under-parallelism** (add nodes or shuffle partitions!).
      * **Only 1 Task running:** `Window` without `PARTITION BY`, `repartition(1)`/`coalesce(1)`, big `.gzip` file (not splittable ➔ load to Delta!), `multiLine=True` on 1-line JSON, slow UDF on 1-partition data!

25. **Liquid Clustering & Predictive Optimization**
    * **`CLUSTER BY (col)`** replaces `PARTITIONED BY` and `ZORDER BY` (never combine them!). Change keys anytime with **no full rewrite**; handles high-cardinality columns! `CLUSTER BY AUTO` lets Databricks pick keys on UC Managed tables.
    * **Predictive Optimization:** Auto-runs **`OPTIMIZE`**, **`VACUUM`**, and **`ANALYZE`** on **UC Managed tables ONLY** (Delta/Iceberg)! **Excludes External tables, Streaming Tables, and Materialized Views; ignores Z-ordered files!** Set `VACUUM` retention *before* turning on PO, and turn off manual `OPTIMIZE` jobs!

26. **Cluster Failures & Memory (Driver OOM vs. Executor OOM)**
    * **Before VMs boot:** Cloud quota, AZ stockout, or **no free public IPs** (Azure). **During startup:** Init script failed on 1 node (kills whole cluster!), **700s timeout**, or `numpy`/`pandas` pip override binary mismatch (*"could not reach driver"*).
    * **Works on Dedicated, fails on Standard:** Missing from **UC Allow List** (`MANAGE ALLOW LIST`) or missing **`ANY FILE`** privilege!
    * **Driver OOM:** `.collect()`, `.toPandas()`, giant `display()`, or oversized **`broadcast()`** (adding workers does NOT fix Driver OOM!).
    * **Executor OOM:** Partitions too large (preceded by **Spill**!), Data Skew, or giant ML model in UDF (raise `shuffle.partitions` / fix skew first!).

---

## Domain 7: Governance & Security (15%)

27. **Managed vs. External Tables & Conversion**
    * **Managed** *(no `LOCATION`)*: `DROP TABLE` **deletes metadata + data files**! **External** *(`LOCATION`)*: `DROP TABLE` deletes **metadata ONLY**! Check with `DESCRIBE EXTENDED`.
    * **`ALTER TABLE t SET MANAGED`** (needs DBR 17+ or Serverless): Converts External ➔ Managed preserving history & grants (**14 days** to delete old external files when PO is on; rollback via `UNSET MANAGED` deletes managed files after **7 days**).

28. **Unity Catalog Hierarchy & `GRANT` / No `DENY`!**
    * Hierarchy: Metastore ➔ `catalog.schema.object` (Schemas hold Tables, Views, Volumes, Functions/Models). External Locations & Storage Credentials sit directly under **Metastore**.
    * **Querying requires ALL 3:** **`USE CATALOG` + `USE SCHEMA` + `SELECT`**! Catalog grants inherit downward to future objects; Metastore grants do NOT inherit!
    * **`ALL PRIVILEGES`** **excludes `MANAGE`, `EXTERNAL USE SCHEMA`, and `EXTERNAL USE LOCATION`**. **`OWNERSHIP`** = full power (drop/transfer); **`MANAGE`** = grant/revoke without owning. **`BROWSE`** = view metadata/catalog listings without reading data rows!
    * **⭐ NO `DENY` IN UNITY CATALOG:** Unity Catalog does **NOT** support `DENY` (ungranted = denied!). `DENY` only existed in legacy Hive Metastore!

29. **Dynamic Views, Row Filters, Column Masks & ABAC (May 2026!)**
    * **Group check in SQL:** **`is_account_group_member('group')`** (Dynamic Views, Row Filters, Column Masks). Dynamic views isolate base tables, yet lack central policy auditing.
    * **Row Filter** UDF returns **`BOOLEAN`**; **Column Mask** UDF returns **column's own type** (`DECIMAL`, `STRING`). Neither works via direct file paths or circular table references!
    * **ABAC (Governed Tags + Classification + Catalog/Schema Policy):** Requires **DBR 16.4+ or Serverless**. Policy conditions support **ONLY `has_tag()`** and **`has_tag_value()`** (`WHEN` matches tables; `MATCH COLUMNS` matches columns).
    * **⭐ CRITICAL INHERITANCE TRAP:** Tags inherit Catalog ➔ Schema ➔ Table, **EXCEPT COLUMN TAGS DO NOT INHERIT FROM PARENT TABLES** — tag columns directly (or via Automated Data Classification)!
    * **Conflict Rule (Fail-Closed):** Both `ALTER TABLE` mask + ABAC policy with **different functions** ➔ **BLOCKED with error**, even if both return `'***'`!

30. **Delta Sharing & Data Lineage**
    * **Delta Sharing:** Share *your* live Delta tables **OUT** to external partners/BI with zero copy. **Data Lineage:** Built-in column-level dependency tracking across tables, notebooks, jobs, and dashboards.
