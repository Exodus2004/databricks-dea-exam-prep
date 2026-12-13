# ☕ Cert Espresso 3-Hour Video — All 22 Lesson Recaps (Clean 5-Min Read)

> **Extracted directly from the `"Let's recap"` ending of every single lesson (Lessons 1–22)** of the Nov 2026 Cert Espresso 3-hour course (`kuDF1R0suF8`), cleaned of speech-to-text typos.

---

## Sections 1 & 2: Platform & Ingestion (Lessons 1–7)

### Lesson 1: The Platform
* The **Control Plane** runs Databricks services; the **Compute Plane** processes data (Serverless or Classic), and the **data stays in your cloud object storage**.
* **Delta Lake** adds a transaction log (`_delta_log`) to Parquet files with **ACID** transactions and is the **default format**.
* Every write creates a version: `DESCRIBE HISTORY`, Time Travel, and `RESTORE` work within retention.
* Medallion layers flow **Bronze ➔ Silver ➔ Gold**.
* **Unity Catalog** governs everything with a 3-level name: **`catalog.schema.object`**.

### Lesson 2: Compute and Its Costs
* **Serverless compute** starts in **seconds** with no setup, *but* has limits: **no R, no RDD API, ANSI mode always on, no Spark UI**, and streams use the `availableNow` trigger.
* **All-Purpose compute** is for interactive work (with auto-termination); **Job compute** is created per run at a **lower rate** (~2–3x cheaper).
* **Standard** access mode is shared; **Dedicated** access mode belongs to **one user or one group**.
* **SQL Warehouses** run SQL & BI (**Serverless** is the usual choice). Costs = **DBUs per second** + cloud VMs (for classic compute).

### Lesson 3: Ingestion Patterns & Methods
* **Batch** loads bounded data on a schedule; **Streaming** runs continuously; **Incremental** loads only what is new.
* **Managed Connectors (Lakeflow Connect)** handle databases & SaaS apps with CDC and schema evolution.
* **Standard connectors** are SQL/Spark APIs: **Auto Loader**, **`COPY INTO`**, Kafka, etc.
* Local small files use the **Add Data UI** (up to **5 GB** per file) or a **Unity Catalog Volume**.
* Choose by **volume, frequency, data types, and governance** — starting with the **most managed layer**!

### Lesson 4: `COPY INTO`
* Loads files from cloud storage or a Volume into a Delta table using `FILEFORMAT` and `FORMAT_OPTIONS`.
* **Idempotent by default:** already-loaded files are skipped, so reruns are safe.
* `COPY_OPTIONS ('mergeSchema' = 'true')` lets the target table evolve; an empty placeholder table gets its schema on the first load.
* **`force = 'true'`** reloads every matching file; `PATTERN` and `FILES` pick specific files (mutually exclusive!); **`VALIDATE`** checks data without loading it.
* For new SQL pipelines, **Streaming Tables** are the modern alternative.

### Lesson 5: Auto Loader (`cloudFiles`)
* Streaming source using **`format("cloudFiles")`**, a **`checkpointLocation`**, and **exactly-once** processing.
* **`trigger(availableNow=True)`** runs Auto Loader as an incremental batch and shuts down cleanly.
* **Directory listing** is the default; **File Notification mode with File Events** scales much better.
* Without a schema, Auto Loader infers from the first **50 GB or 1,000 files** and saves it in **`schemaLocation`**.
* **`schemaEvolutionMode`** decides what new columns do: **Add them (`addNewColumns`), Rescue them (`rescue`), Fail (`failOnNewColumns`), or Ignore them (`none`)**.
* **`_rescued_data`** keeps whatever didn't match the schema.

### Lesson 6: Lakeflow Connect, JDBC, ODBC & REST
* A **Managed Connector** has: (1) a **Connection** in Unity Catalog, (2) an ingestion pipeline on **Serverless compute**, and (3) **Streaming Tables** as destinations.
* **Database CDC connectors** add an **Ingestion Gateway** + **Staging storage** for CDC.
* Schedules create Jobs; failures retry with **exponential backoff**; cursor positions keep data from being missed.
* With no connector, read DBs via **JDBC** using **`dbutils.secrets`** and read in parallel with a **`partitionColumn`**.
* Call web **REST APIs** from a notebook with keys in secrets, landing raw results in a **Volume** or table on a Lakeflow Job schedule.

### Lesson 7: Semi-Structured & Unstructured Data
* Semi-structured JSON carries nested objects (`Struct`) and `Array`s; unstructured data (PDFs, images) has no columns.
* `from_json` parses a JSON string with a schema; **dot notation (`.`)** reads nested fields; **`explode`** turns arrays into rows (`explode_outer` keeps empty arrays!).
* **`VARIANT`** stores JSON with no fixed schema—query with `variant_get` or colon (`:`) syntax (Databricks recommends `VARIANT` over plain JSON strings!).
* Unstructured files land in **Volumes**, and **`binaryFile`** loads each file as one row—governed by **Unity Catalog**.

---

## Section 3: Data Transformation & Modeling (Lessons 8–12)

### Lesson 8: From Bronze to Silver
* Bronze keeps raw data intact; a cleaning job reads it and writes a clean Silver table.
* **`CAST`** converts types and **fails on bad values in ANSI mode**, while **`TRY_CAST`** returns **`NULL`**.
* `dropna` removes null rows (`how`, `thresh`, `subset`); `fillna` replaces nulls by column if needed.
* `trim`, `lower`, and a consistent date format standardize values; `saveAsTable` writes Silver using `overwrite` (full rebuild), `append` (new rows only), or **`MERGE INTO`** (changes/updates).

### Lesson 9: Joins & Unions
* `join()` takes the right table, key(s), and join type — **`inner` is the default**, while `left` keeps every row from the left side (`left_anti` keeps unmatched left rows!).
* A list of key columns matches on all of them; `crossJoin` pairs every row with every row.
* Small tables are **broadcast** automatically under the threshold (`10 MB`) or manually via `broadcast()`.
* PySpark **`.union()`** stacks rows **by position**; **`.unionAll()`** is identical; **NEITHER removes duplicate rows!**
* **`.unionByName()`** matches **by column name**. In SQL, **`UNION` removes duplicates**, whereas **`UNION ALL` keeps duplicates**.

### Lesson 10: Columns, Rows & Aggregates
* `withColumn` adds or replaces a column; `drop` and `withColumnRenamed` remove/rename; `split` + `getItem` slices strings.
* `filter` keeps rows; `explode` turns arrays into rows while **`explode_outer`** keeps empty arrays.
* `distinct()` compares whole rows; `dropDuplicates(subset=[...])` compares named columns only (arbitrarily—use `row_number()` window for deterministic newest!).
* `groupBy().agg()` computes `count`, `sum`, `mean`; **`approx_count_distinct`** computes fast estimates.
* `describe()` and **`summary()`** (adds quartiles!) give an initial statistical profile.

### Lesson 11: Tuning Spark
* **`spark.sql.shuffle.partitions`** sets shuffle partitions (**`200`** in Apache Spark; **`"auto"`** on Databricks lets Spark choose).
* **`spark.default.parallelism`** applies to **old RDD operations ONLY**, NOT DataFrame shuffles!
* **Broadcast threshold** defaults to **`10 MB`**; `spark.driver.maxResultSize` guards against oversized `.collect()` calls.
* Executor & driver memory come from **instance types** on Databricks (**Serverless hides/manages them automatically**).
* Tuning is a loop: **Measure ➔ change ONE setting ➔ measure again**.

### Lesson 12: Gold Objects & Data Quality
* **View:** stores only its SQL query (always current, computes on read).
* **Materialized View:** stores pre-computed results refreshed on a schedule or `TRIGGER ON UPDATE`.
* **Streaming Table:** handles each input row once. **Plain Table:** written by your own code.
* **Pipeline Expectations:** **`WARN`** *(default)* keeps & counts bad rows; **`DROP`** removes & counts; **`FAIL`** stops the update! (`WARN` & `DROP` metrics show in Pipeline UI & Event Log; `FAIL` logs no metrics!).
* **`NOT NULL` & `CHECK` Constraints** enforce on **every write** to a Delta table (while primary/foreign **key constraints are informational only**!).
* A **Quarantine Table** preserves bad rows for review instead of losing them.

---

## Sections 4 & 5: Lakeflow Jobs & CI/CD (Lessons 13–16)

### Lesson 13: Lakeflow Jobs Tasks & Dependencies
* Core task types: **Notebook**, **Pipeline** (triggered only!), **SQL** (queries/alerts), and **Dashboard** refreshes.
* Tasks form a **DAG** — tasks without dependencies between them run in **parallel**.
* `Run if` defaults to `All succeeded`; **`All done`** runs regardless of upstream failure/cancellation.
* **`If/else`** branches on job parameters or **`taskValues`**; **`For each`** loops over a JSON array (**1 iteration at a time sequentially by default** unless concurrency is raised!).
* Tasks do **NOT retry by default**—add retries for transient failures (**timeout applies per retry attempt!**).

### Lesson 14: Schedules & Triggers
* **Scheduled trigger:** time-based (simple interval or Quartz Cron **with an explicit Time Zone**).
* **File Arrival trigger:** checks a UC Volume or External Location roughly every minute (`Auto Loader` processes new files).
* **Table Update trigger:** fires when `ANY` or `ALL` watched tables update (**`Run as` principal needs `SELECT` on them!**).
* **`Minimum time between triggers`** = **Cooldown** (rate limit); **`Wait after last change`** = **Debouncing** (waits for batch to finish landing).
* Pick **Time-based** for fixed deadlines, **Data-driven** for irregular data, and **Continuous** for always-on streaming.

### Lesson 15: Git Folders *(Formerly Repos)*
* Clone remote Git repos into workspace with Git credentials (`CAN MANAGE` on parent folder needed to create).
* Switch/create branches in Git dialog (**warning:** switching branches can delete uncommitted/untracked files missing from the new branch!).
* **Commit & Push** requires a message and pushes your branch to remote.
* **Pull Requests & reviews** happen inside your **Git provider** (GitHub/GitLab/Azure DevOps) before merging to `main`.
* Give **each engineer their own Git folder**, because switching branches in a shared folder switches it for everyone!

### Lesson 16: Declarative Automation Bundles (DABs) & CLI
* A bundle is 1 Git repo with **`databricks.yml`** defining `resources` and `targets` (`dev`, `test`, `prod`).
* Settings & variables inside a target **override** top-level values.
* **Variable precedence (highest wins):** **`--var` CLI flag** ➔ `BUNDLE_VAR_` environment variables ➔ overrides file ➔ target variables ➔ top-level `default`.
* **Development mode** adds `[dev user]` prefixes & pauses schedules; **Production mode** enforces checks and should run as a **Service Principal**.
* CLI lifecycle: **`validate` ➔ `plan` ➔ `deploy` ➔ `run` ➔ `summary` ➔ `destroy`**.

---

## Sections 6 & 7: Monitoring, Spark UI & Governance (Lessons 17–22)

### Lesson 17: Monitoring Lakeflow Jobs
* Runs tab keeps **60 days** of history with a color/height **Matrix view** (color = status, bar height = duration).
* **`Succeeded with failures`:** a middle task failed, *but* every **leaf task** succeeded (overall `Failed` filter hides it; inspect DAG & use **task-level** alerts!).
* Fix root failure ➔ **Repair Run** reruns **only unsuccessful tasks and their dependents**.
* Compare against baselines using expected duration warnings, and query **`system.lakeflow` system tables** for >60-day history or failure rates.

### Lesson 18: Bottlenecks in the Spark UI
* Start at Job timeline ➔ open **longest stage** ➔ check **Shuffle, Spill, and Summary Metrics**.
* **Spill** = Spark ran out of execution RAM and wrote to disk (fix: set `shuffle.partitions = "auto"`, filter earlier, or add memory).
* **Skew** = a few slow tasks where **Max duration >= 50% above 75th percentile** (fix: salt keys, cluster table, AQE skew join).
* **Single-task stage** usually comes from code: **`Window` without `PARTITION BY`**, **`coalesce(1)` / `repartition(1)`**, large `.gzip`, or `multiLine=True`.
* Long empty gaps between jobs with a busy Driver ➔ **bigger Driver** or **less concurrency**.

### Lesson 19: Liquid Clustering & Compute Failures
* **Liquid Clustering (`CLUSTER BY`)** replaces partitioning + `ZORDER` with **up to 4 keys** changeable with **no data rewrite** (`CLUSTER BY AUTO` lets Databricks pick keys!).
* **Predictive Optimization** auto-runs **`OPTIMIZE`, `VACUUM`, `ANALYZE`** on **UC Managed tables** (enabled by default, inherited from account).
* When clusters fail to start: check termination code in Event Log ➔ then Init Script logs.
* Prefer **notebook-scoped `%pip install`** over cluster libraries (and **restart Python** after `%pip install`!).
* Fix **Driver OOM** by keeping data in Spark instead of calling **`.collect()`** on huge DataFrames.

### Lesson 20: Managed vs. External Tables
* **Managed tables** *(default & recommended)*: UC manages files + PO optimization; **`UNDROP`** recovers a dropped managed table for **7 days** by default!
* **External tables** (`LOCATION`): UC governs metadata, **NOT files** (requires `CREATE EXTERNAL TABLE` privilege). `DROP TABLE` deletes metadata only—files stay in storage!
* **`ALTER TABLE t SET MANAGED`** converts External ➔ Managed preserving name, permissions, views, and history (**`UNSET MANAGED` rolls back within 14 days!**).
* To go from **Managed ➔ External**, create an external table (`LOCATION`) via CTAS from the managed table!

### Lesson 21: Privileges in Unity Catalog
* **Principals:** Users, Groups (account-level!), Service Principals. Grants on Catalog/Schema **inherit downward** to everything inside.
* Reading a table requires **`SELECT` on table + `USE SCHEMA` + `USE CATALOG`**!
* `GRANT` gives privileges, `REVOKE` removes them, **`SHOW GRANTS`** (or Permissions tab) lists them.
* **⭐ `DENY` SQL applies ONLY to Hive Metastore!** Unity Catalog grants nothing by default (note: ABAC deny policies are in beta/not standard UC SQL `DENY`).
* **Owners** hold every privilege; **`MANAGE`** lets someone administer grants on an object **without having `SELECT` to read the data itself!**

### Lesson 22: Row Filters, Column Masks & ABAC
* **Row Filter (`SET ROW FILTER`):** returns **`TRUE`/`FALSE` (`BOOLEAN`)** — max **1 row filter per table**.
* **Column Mask (`SET MASK`):** returns original or masked value (**same data type**) — max **1 column mask per column**.
* Inside both UDFs, **`is_account_group_member('group')`** controls who sees what.
* **ABAC policies** attach to a Catalog, Schema, or Table and auto-apply filters/masks across every table & column matching **Governed Tags** (new future tables included!).
* **Crucial reminder:** Neither Row Filters, Column Masks, nor ABAC ever *grant* `SELECT`—they only restrict what users who already have privileges can see!
