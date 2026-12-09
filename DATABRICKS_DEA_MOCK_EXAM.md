# 📝 Databricks Certified Data Engineer Associate — 45-Question Official Mock Exam

> **Format:** 45 Multiple-Choice Questions (matching the real 90-minute exam & exact 2026 7-domain weights)  
> **How to Use:** Try answering each block of 5–10 questions first before checking the green **✅ Answer & Explanation** right below!

---

## Domain 1: Databricks Intelligence Platform (Questions 1–3)

### Q1. An automated pipeline runs every night at 2:00 AM via Lakeflow Jobs. Currently it runs on an existing interactive All-Purpose cluster. How should the team reduce compute costs without rewriting any code?
- A) Convert all Python cells to SQL cells
- ✅ **B) Switch the job task to run on a dedicated Job Compute cluster (or Serverless)**
- C) Increase `spark.sql.shuffle.partitions` to 1000
- D) Save tables as CSV instead of Delta

> 💡 **Explanation:** Job Compute spins up only when the job starts and shuts down immediately after, costing significantly less per DBU than interactive All-Purpose clusters.

---

### Q2. What is the key architectural advantage of the Databricks Lakehouse compared to a traditional separate Data Lake + Data Warehouse?
- A) It stores all data only in local laptop memory
- B) It requires no cloud storage account
- ✅ **C) It brings Data Warehouse ACID transactions, governance, and fast SQL directly onto low-cost cloud Data Lake storage using Delta Lake**
- D) It removes the need for schemas or data types

> 💡 **Explanation:** A Lakehouse eliminates the need to copy data between a cheap raw Data Lake and an expensive Data Warehouse by adding a transactional Delta Lake metadata layer (`_delta_log`) on top of object storage.

---

### Q3. Which compute option provides near-instant startup with zero manual cluster sizing or driver/worker configuration?
- A) Standard All-Purpose Cluster
- B) Single-Node Classic Cluster
- ✅ **C) Serverless Compute**
- D) Local Spark Mode

> 💡 **Explanation:** Serverless Compute is managed entirely by Databricks, auto-scaling and starting within seconds without manual VM configuration.

---

## Domain 2: Data Ingestion and Loading (Questions 4–12)

### Q4. Millions of small JSON files arrive continuously every hour in an Azure ADLS container. Which ingestion method is built to track new files incrementally at massive scale?
- A) `spark.read.json()` inside a batch notebook
- B) `COPY INTO`
- ✅ **C) Auto Loader (`spark.readStream.format("cloudFiles")`)**
- D) `CREATE VIEW`

> 💡 **Explanation:** Auto Loader (`cloudFiles`) uses Structured Streaming and RocksDB state checkpoints (plus optional cloud file-notification events) to scale cleanly to millions of files, whereas `COPY INTO` is best for smaller batches (thousands of files).

---

### Q5. Look at the Auto Loader code below. Why will it fail when executed?
```python
(spark.readStream
  .format("cloudFiles")
  .option("cloudFiles.format", "json")
  .load("/Volumes/prod/raw/events/")
  .writeStream
  .option("checkpointLocation", "/Volumes/prod/checkpoints/events/")
  .table("prod.bronze.events"))
```
- A) Auto Loader cannot write to Unity Catalog tables
- ✅ **B) Missing `.option("cloudFiles.schemaLocation", ...)` when reading JSON without an explicit schema**
- C) `checkpointLocation` must be removed for streaming
- D) `cloudFiles.format` must be uppercase

> 💡 **Explanation:** When Auto Loader infers schemas automatically for JSON or CSV, you MUST provide `cloudFiles.schemaLocation` so it can store and evolve the inferred schema across restarts.

---

### Q6. A supplier unexpectedly adds a new column `loyalty_tier` inside today's incoming JSON files. What does Auto Loader do to prevent unexpected data loss by default?
- A) Drops the entire file from cloud storage
- ✅ **B) Captures unexpected or unparseable fields inside a special `_rescued_data` JSON column (and/or triggers schema evolution)**
- C) Deletes the existing Delta table
- D) Converts all rows to NULL

> 💡 **Explanation:** Auto Loader rescues unexpected columns or mismatched data types into `_rescued_data` so data is never silently lost.

---

### Q7. A Data Engineer runs this SQL statement twice in a row on Monday and Tuesday without adding any new files to `/Volumes/raw/daily_csv/`:
```sql
COPY INTO bronze_sales FROM '/Volumes/raw/daily_csv/' FILEFORMAT = CSV;
```
What happens on Tuesday?
- A) All rows from Monday are duplicated in `bronze_sales`
- B) The command throws a "Files already processed" error
- ✅ **C) Zero new rows are loaded because `COPY INTO` is idempotent and skips previously loaded files**
- D) Only the header row is reloaded

> 💡 **Explanation:** `COPY INTO` tracks already-ingested files by filename/path, making repeated runs safe and idempotent.

---

### Q8. In Auto Loader, why might an engineer explicitly set `.option("cloudFiles.inferColumnTypes", "true")` when loading CSV files?
- A) To delete NULL columns automatically
- ✅ **B) Because without it, Auto Loader defaults inferred CSV/JSON columns to `STRING` instead of integers, doubles, or booleans**
- C) To compress files into Parquet before reading
- D) To disable schema evolution

> 💡 **Explanation:** Auto Loader treats CSV/JSON fields as `STRING` by default to prevent type errors unless `cloudFiles.inferColumnTypes` is enabled or an explicit schema is supplied.

---

### Q9. Which trigger option on a Structured Streaming / Auto Loader write processes all currently available files in batches and then shuts the compute down cleanly?
- A) `.trigger(continuous="1 second")`
- B) `.trigger(processingTime="5 seconds")`
- ✅ **C) `.trigger(availableNow=True)`**
- D) `.trigger(alwaysOn=True)`

> 💡 **Explanation:** `availableNow=True` gives you incremental streaming checkpoint tracking while behaving like a cost-effective scheduled batch job that stops once caught up.

---

### Q10. When reading CSV files where product names contain commas inside double quotes (e.g., `"Apple, Red"`), which Spark reader option prevents columns from shifting?
- A) `.option("delimiter", ";")`
- B) `.option("mode", "DROPMALFORMED")`
- ✅ **C) `.option("escape", '"')` (or ensuring proper quote handling)**
- D) `.option("inferSchema", "false")`

> 💡 **Explanation:** Specifying proper quote/escape handling ensures embedded commas inside quoted strings stay inside the single field rather than splitting into extra columns.

---

### Q11. An engineer wants `COPY INTO` to intentionally re-ingest files that were already loaded earlier after fixing a table issue. Which option overrides idempotency?
- A) `COPY_OPTIONS ('overwrite' = 'true')`
- ✅ **B) `COPY_OPTIONS ('force' = 'true')`**
- C) `FORMAT_OPTIONS ('reload' = 'true')`
- D) `COPY_OPTIONS ('mergeSchema' = 'true')`

> 💡 **Explanation:** `'force' = 'true'` instructs `COPY INTO` to ignore its file-tracking log and reload all files at the source path.

---

### Q12. Which Databricks capability provides built-in, no-code connectors to ingest SaaS databases and enterprise sources (such as Salesforce, Workday, or SQL Server) into Unity Catalog?
- A) Delta Sharing
- ✅ **B) Lakeflow Connect**
- C) Databricks Asset Bundles
- D) Z-Ordering

> 💡 **Explanation:** Lakeflow Connect is Databricks' managed ingestion suite for SaaS apps and enterprise databases directly into Lakehouse tables.

---

## Domain 3: Data Transformation & Modeling (Questions 13–22)

### Q13. An engineer runs `DROP TABLE prod.silver.customers;`. Afterward, the underlying Parquet files in Azure Data Lake are still intact. Why?
- A) `DROP TABLE` never deletes files in Databricks
- B) Delta Lake blocked the deletion due to Time Travel
- ✅ **C) `customers` was created as an External table (with `LOCATION`), so `DROP TABLE` removed only the metadata**
- D) The table was a Temporary View

> 💡 **Explanation:** Dropping a **Managed** table deletes both metadata and files; dropping an **External** table deletes only the metadata pointer while keeping cloud files untouched.

---

### Q14. Which file inside a Delta table directory guarantees ACID transactions and tracks every valid Parquet file version?
- A) `_SUCCESS`
- B) `.parquet.crc`
- ✅ **C) `_delta_log/` transaction log**
- D) `schema.json`

> 💡 **Explanation:** The `_delta_log/` directory stores ordered JSON commit logs and checkpoints, enabling ACID atomicity, isolation, and Time Travel.

---

### Q15. An engineer accidentally ran `DELETE FROM prod.gold.orders` without a `WHERE` clause at version 14. How can they quickly recover the table back to version 13?
- A) Run `VACUUM prod.gold.orders RETAIN 0 HOURS`
- ✅ **B) Run `RESTORE TABLE prod.gold.orders TO VERSION AS OF 13`**
- C) Run `OPTIMIZE prod.gold.orders`
- D) Recreate the cluster

> 💡 **Explanation:** `RESTORE TABLE ... TO VERSION AS OF <n>` cleanly creates a new version pointing back to the state at version `n`.

---

### Q16. What is the consequence of disabling the retention check and running `VACUUM my_table RETAIN 0 HOURS`?
- A) The table becomes read-only
- B) All current active rows in the table are erased
- ✅ **C) All historical unreferenced files are deleted immediately, breaking Time Travel to older versions**
- D) Column names revert to uppercase

> 💡 **Explanation:** `VACUUM` removes old data files no longer referenced by the latest table state (default retention: 7 days / 168 hours). Setting 0 hours removes files needed for Time Travel.

---

### Q17. Notebook A runs `df.createOrReplaceGlobalTempView("daily_kpi")`. How must Notebook B (attached to the same cluster) query it?
- A) `SELECT * FROM daily_kpi`
- B) `SELECT * FROM temp.daily_kpi`
- ✅ **C) `SELECT * FROM global_temp.daily_kpi`**
- D) `SELECT * FROM workspace.default.daily_kpi`

> 💡 **Explanation:** Global Temporary Views live inside the special `global_temp` namespace and must always be queried with the `global_temp.` prefix.

---

### Q18. When running `MERGE INTO target USING source ON target.id = source.id`, what happens if `source` contains two rows with `id = 101`?
- A) Delta merges the first row and silently drops the second
- B) Delta averages the two rows automatically
- ✅ **C) The `MERGE` fails with an ambiguity error because multiple source rows matched a single target row**
- D) `target` creates duplicate rows automatically

> 💡 **Explanation:** Delta `MERGE INTO` cannot deterministically choose which source update to apply when multiple source rows match the same target key—always deduplicate `source` before merging!

---

### Q19. A table column `items` contains an array `["Milk", "Bread", "Eggs"]` in one row. Which SQL/PySpark function produces 3 separate rows—one for each item?
- A) `split(items)`
- ✅ **B) `explode(items)`**
- C) `collect_list(items)`
- D) `flatten(items)`

> 💡 **Explanation:** `explode()` turns each element of an array into its own row (`explode_outer()` keeps rows whose arrays are null/empty).

---

### Q20. In a Lakeflow Declarative Pipeline (formerly DLT), an engineer writes:
```sql
CONSTRAINT positive_qty EXPECT (quantity > 0) ON VIOLATION DROP ROW
```
What happens when a row arrives with `quantity = -2`?
- A) The entire pipeline stops with an error
- B) The row is inserted into the table and logged as a warning
- ✅ **C) The bad row is silently discarded (dropped) and recorded in data quality metrics**
- D) The quantity is automatically changed to `0`

> 💡 **Explanation:** `ON VIOLATION DROP ROW` filters out invalid records while allowing valid records to proceed; `ON VIOLATION FAIL UPDATE` halts the pipeline; omitting `ON VIOLATION` keeps the bad row and logs metrics.

---

### Q21. Which modern Delta Lake layout option replaces `PARTITION BY` and `ZORDER` by automatically adapting data clustering over time without full table rewrites?
- A) Shallow Cloning
- B) `CACHE TABLE`
- ✅ **C) Liquid Clustering (`CLUSTER BY`)**
- D) `VACUUM`

> 💡 **Explanation:** Liquid Clustering (`CREATE TABLE t (...) CLUSTER BY (col)`) simplifies layout tuning and avoids the over-partitioning / small-file pitfalls of Hive-style `PARTITION BY`.

---

### Q22. Why do Pandas UDFs (`@pandas_udf`) outperform standard Python UDFs in PySpark?
- A) They bypass Spark executors and run on the browser
- ✅ **B) They process vectorized batches using Apache Arrow instead of row-by-row JVM/Python serialization**
- C) They automatically create Delta indexes
- D) They only work on SQL tables

> 💡 **Explanation:** Standard Python UDFs serialize data one row at a time between the JVM and Python; `@pandas_udf` exchanges columnar batches via Apache Arrow.

---

## Domain 4: Working with Lakeflow Jobs (Questions 23–29)

### Q23. In a 4-task Lakeflow Job (`Extract ➔ Clean ➔ Aggregate ➔ Notify`), `Aggregate` fails due to a temporary API error. After fixing the issue, how should the engineer rerun ONLY `Aggregate` and `Notify`?
- A) Click "Run now" from the start
- ✅ **B) Use "Repair run" on the failed job run**
- C) Delete the job and create a 2-task job
- D) Run `VACUUM` on the Gold table

> 💡 **Explanation:** **Repair run** re-executes only failed tasks and their downstream dependents while reusing successful upstream outputs (`Extract` and `Clean`).

---

### Q24. How can `Task_A` pass an integer variable (`processed_count = 500`) dynamically to downstream `Task_B` inside the same Lakeflow Job?
- A) Print it with `print(processed_count)`
- B) Store it in a Local Temp View
- ✅ **C) Use `dbutils.jobs.taskValues.set(...)` in `Task_A` and `dbutils.jobs.taskValues.get(...)` in `Task_B`**
- D) Pass it via `_delta_log`

> 💡 **Explanation:** `dbutils.jobs.taskValues` is specifically designed to pass small metadata values between tasks in a Lakeflow Job DAG.

---

### Q25. You want an error-notification task to run ONLY when at least one upstream task fails. Which Lakeflow task dependency option should you set?
- A) Run if dependencies: `All succeeded`
- ✅ **B) Run if dependencies: `At least one failed`**
- C) Run if dependencies: `None failed`
- D) Trigger: `File arrival`

> 💡 **Explanation:** Setting `At least one failed` ensures cleanup or alerting tasks trigger when upstream tasks fail instead of being skipped.

---

### Q26. Which Lakeflow Job trigger starts a pipeline automatically as soon as new CSV files are dropped into a Unity Catalog Volume?
- A) Cron expression trigger
- ✅ **B) File arrival trigger**
- C) Continuous trigger
- D) Manual trigger

> 💡 **Explanation:** A File arrival trigger polls or receives notifications on an external location/Volume and launches the job only when new files land.

---

### Q27. Why should you configure `dbutils.widgets.get("env")` inside a notebook used in a Lakeflow Job?
- A) To draw interactive charts inside `display()`
- B) To encrypt passwords inside the notebook
- ✅ **C) To accept dynamic job parameters (such as `dev` vs `prod` or `run_date`) passed at runtime by the Job**
- D) To stop the Spark cluster

> 💡 **Explanation:** Job parameters map directly to notebook widgets (`dbutils.widgets`), letting the exact same notebook run cleanly across Dev, Staging, and Prod.

---

### Q28. Which Lakeflow Declarative Pipeline mode is cheaper for tables that only need to be refreshed once every 6 hours?
- A) Continuous mode
- ✅ **B) Triggered mode**
- C) All-Purpose Interactive mode
- D) Streaming Forever mode

> 💡 **Explanation:** Triggered mode processes all pending updates, shuts down compute cleanly, and costs far less than keeping Continuous compute running 24/7.

---

### Q29. Where can a Data Engineer quickly inspect why Task 2 of a scheduled Lakeflow Job crashed last night?
- A) Inside `DESCRIBE EXTENDED`
- ✅ **B) In the Lakeflow Jobs UI under Run History ➔ click the failed Run ➔ inspect the failed task's output & error/stack trace**
- C) Inside `databricks.yml`
- D) Using `SELECT * FROM global_temp`

> 💡 **Explanation:** Each Job Run records per-task status, execution timeline, notebook cell output, and driver/executor logs inside the Jobs Run view.

---

## Domain 5: Implementing CI/CD (Questions 30–34)

### Q30. Before deploying a Databricks Asset Bundle (DAB) to the production workspace, which CLI command checks `databricks.yml` for syntax and configuration errors?
- A) `databricks bundle test`
- ✅ **B) `databricks bundle validate`**
- C) `databricks bundle check`
- D) `databricks bundle push`

> 💡 **Explanation:** `databricks bundle validate` validates `databricks.yml` structure, target settings, and variable substitutions prior to deployment.

---

### Q31. What is the primary purpose of Databricks Asset Bundles (DABs)?
- A) Compressing Parquet files to save disk space
- ✅ **B) Defining notebooks, Lakeflow Jobs, pipelines, and target environments (`dev`/`prod`) as code in `databricks.yml` for repeatable CI/CD deployments**
- C) Automatically generating SQL queries with AI
- D) Replacing Unity Catalog permissions

> 💡 **Explanation:** DABs bring Infrastructure-as-Code (IaC) to Databricks projects so teams can version, validate, and deploy entire pipelines across environments via Git + CLI.

---

### Q32. Which command deploys a validated bundle to the production target defined in `databricks.yml`?
- A) `databricks bundle init -t prod`
- ✅ **B) `databricks bundle deploy -t prod`**
- C) `databricks git commit prod`
- D) `databricks sync prod`

> 💡 **Explanation:** `databricks bundle deploy -t <target>` uploads workspace artifacts and creates/updates the Jobs and Pipelines in that target environment.

---

### Q33. A team of 4 engineers shares code using Databricks Git Folders. What is the recommended workflow to avoid overwriting each other's changes?
- A) Everyone edits directly inside the shared `Production` folder on `main`
- B) Email `.ipynb` files to each other daily
- ✅ **C) Each engineer clones to their own user Git Folder, develops on a separate feature branch, and merges via Pull Requests**
- D) Turn off Git tracking during sprints

> 💡 **Explanation:** User-scoped Git Folders with feature branches and PR reviews prevent conflicts and isolate dev experiments from production.

---

### Q34. What happens automatically when you deploy a bundle using the `dev` target mode in Databricks Asset Bundles?
- A) It permanently deletes production tables
- ✅ **B) Resource names get a `[dev <username>]` prefix and schedules/triggers are paused by default so engineers don't conflict or run unscheduled prod jobs**
- C) It downgrades Delta tables to CSV
- D) It disables Unity Catalog

> 💡 **Explanation:** DAB `development` mode isolates per-developer copies with prefixes and disables automated triggers safely.

---

## Domain 6: Troubleshooting, Monitoring & Optimization (Questions 35–38)

### Q35. Looking at the Spark UI for a slow job, 199 tasks finish in 3 seconds, while 1 single task runs for 40 minutes and spills gigabytes to disk. What is the likely cause?
- A) Too many `.cache()` calls
- ✅ **B) Data skew (one join/groupBy key holds a massive share of the rows, or many NULL keys)**
- C) The cluster has too much RAM
- D) Auto Loader is turned off

> 💡 **Explanation:** One straggler task taking far longer than all other tasks in the same stage is the classic signature of **data skew**.

---

### Q36. You are joining a 500 GB `orders` table with a 2 MB `countries` lookup table, and the join triggers a massive network shuffle. What is the fastest fix?
- A) `REPARTITION(1)` on the 500 GB table
- ✅ **B) Broadcast the tiny `countries` table (`F.broadcast(countries_df)`)**
- C) Convert both tables to JSON
- D) Run `VACUUM` before the join

> 💡 **Explanation:** Broadcasting sends a full copy of the small lookup table to every executor so each worker joins locally with zero shuffle of the 500 GB table.

---

### Q37. Which PySpark operations trigger a **Shuffle** (creating a new Stage boundary in the Spark UI)?
- A) `select()` and `filter()`
- B) `withColumn()` and `drop()`
- ✅ **C) `groupBy()`, `join()`, and `orderBy()`**
- D) `limit(5)` alone

> 💡 **Explanation:** **Wide transformations** (`groupBy`, `join`, `orderBy`, `distinct`) require moving matching keys across worker nodes (Shuffle), starting a new Stage. **Narrow transformations** (`filter`, `select`, `withColumn`) stay in the same stage.

---

### Q38. An engineer runs `.cache()` on a 50 GB intermediate DataFrame that is only used **once** at the end of a pipeline. Why is this counterproductive?
- A) `.cache()` deletes the table after reading
- ✅ **B) Caching consumes executor memory and adds overhead without saving any repeated computation**
- C) `.cache()` forces data to download to the user's browser
- D) `.cache()` disables Delta ACID logs

> 💡 **Explanation:** Only `.cache()` / `.persist()` DataFrames that are reused multiple times across actions—and `.unpersist()` when finished.

---

## Domain 7: Governance and Security (Questions 39–45)

### Q39. In Unity Catalog, what is the full 3-level namespace format?
- A) `workspace.database.column`
- B) `cluster.schema.table`
- ✅ **C) `catalog.schema.table`**
- D) `metastore.volume.file`

> 💡 **Explanation:** Unity Catalog organizes all structured data assets strictly under the 3-level hierarchy `catalog.schema.table`.

---

### Q40. An admin runs `GRANT SELECT ON TABLE sales_cat.gold.revenue TO data_analysts;`. When an analyst queries `SELECT * FROM sales_cat.gold.revenue`, they still get an insufficient privileges error. Why?
- A) Analysts must also have `ALL PRIVILEGES`
- ✅ **B) The group also needs `USE CATALOG` on `sales_cat` and `USE SCHEMA` on `sales_cat.gold`**
- C) `SELECT` grants take 24 hours to activate
- D) Only `ACCOUNTADMIN` can query Gold tables

> 💡 **Explanation:** Unity Catalog enforces strict hierarchical traversal: querying a table requires `USE CATALOG` + `USE SCHEMA` + `SELECT`.

---

### Q41. Which Unity Catalog object stores non-tabular raw files (like PDFs, images, and raw CSV drops) under unified governance?
- A) External View
- ✅ **B) Volume (`/Volumes/catalog/schema/volume_name/`)**
- C) Materialized Table
- D) Global Temp View

> 💡 **Explanation:** Unity Catalog **Volumes** govern non-tabular files in cloud object storage using the same `GRANT` permissions and path structure.

---

### Q42. How can a Data Engineer allow HR managers to see full `salary` values while masking `salary` as `'***'` for all other analysts querying the same view?
- A) Create two completely separate copies of the Delta table daily
- ✅ **B) Create a Dynamic View (or Column Mask) using `is_account_group_member('hr_managers')`**
- C) Run `VACUUM` on the salary column
- D) Put salaries inside `_rescued_data`

> 💡 **Explanation:** Dynamic Views (`CASE WHEN is_account_group_member(...)`) and Unity Catalog Column Masks enforce column-level security dynamically without duplicating data.

---

### Q43. A partner company (not using Databricks) needs real-time read access to a curated Delta table in your Unity Catalog without duplicating petabytes of files. Which feature solves this?
- A) `COPY INTO`
- B) Shallow Clone
- ✅ **C) Delta Sharing**
- D) Lakeflow Connect

> 💡 **Explanation:** **Delta Sharing** is an open protocol enabling secure, zero-copy live data sharing across organizations, platforms, and clouds.

---

### Q44. What is the difference between a **Storage Credential** and an **External Location** in Unity Catalog?
- A) They are identical names for the same object
- ✅ **B) A Storage Credential holds the cloud IAM role/Managed Identity auth, while an External Location pairs a specific cloud path (e.g., `abfss://...`) with that Storage Credential**
- C) Storage Credentials hold CSV files while External Locations hold SQL queries
- D) External Locations store user passwords in plain text

> 💡 **Explanation:** Separating authentication (`Storage Credential`) from the storage URL (`External Location`) keeps cloud access centralized and secure.

---

### Q45. A compliance auditor asks: *"Which upstream notebook and column produced the `net_margin` column in our executive Gold table?"* Which built-in Unity Catalog feature answers this automatically?
- A) Databricks Asset Bundles
- B) `OPTIMIZE ZORDER`
- ✅ **C) Unity Catalog Data Lineage**
- D) Auto Loader Checkpoints

> 💡 **Explanation:** Unity Catalog automatically captures **column-level Data Lineage** across notebooks, Lakeflow Jobs, Pipelines, and Databricks SQL dashboards.
