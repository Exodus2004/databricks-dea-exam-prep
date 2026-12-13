# 🚨 My Personal Exam Mistakes & Golden Rules Log

> **Every question you missed during practice—with the FULL question, what you picked ❌, the ✅ right answer, and the 1-line Golden Rule to remember forever!**  
> Read this file 20 minutes before your Sunday night exam!

---

## ❌ Mistake #1 *(Round 1, Q6)*: Pipeline Expectation Default (`WARN` vs. `DROP ROW`)
**Question:** A Lakeflow Spark Declarative Pipeline processes IoT temperature readings from Bronze to Silver feeding a live operations dashboard. Sensor glitches occasionally send impossible values (`temp_c < -100`). Management requires three things:
1. Bad readings **must NOT** appear in Silver.
2. The pipeline **must keep running** without stopping.
3. Engineers **must see a count** of failed rows in the Data Quality tab.

Which expectation configuration meets all three rules?
* ❌ **A) `CONSTRAINT valid_temp EXPECT (temp_c >= -100)` *(no `ON VIOLATION` clause)* ⬅️ You picked**
* ✅ **B) `CONSTRAINT valid_temp EXPECT (temp_c >= -100) ON VIOLATION DROP ROW`**
* C) `CONSTRAINT valid_temp EXPECT (temp_c >= -100) ON VIOLATION FAIL UPDATE`
* D) `ALTER TABLE silver_iot ADD CONSTRAINT valid_temp CHECK (temp_c >= -100)`

> **✅ GOLDEN RULE:** No `ON VIOLATION` (`@dp.expect`) = **`WARN` (Default)**, which **WRITES bad rows into Silver**! To reject bad rows + keep running + count failures, always use **`ON VIOLATION DROP ROW`** (`@dp.expect_or_drop`)!

---

## ❌ Mistake #2 *(Round 1, Q10)*: CI/CD Auth (`OAuth U2M` vs. `OAuth M2M`)
**Question:** A team deploys Lakeflow Jobs via **Declarative Automation Bundles** (`databricks.yml`) using GitHub Actions. On every **Pull Request**, they want to verify YAML syntax, variable resolution, and production rules **without changing anything inside the production workspace**. When deploying to production after merging to `main`, how should GitHub Actions authenticate?
* A) Run `databricks bundle deploy -t prod --dry-run` using a Personal Access Token (PAT)
* ✅ **B) Run `databricks bundle validate -t prod` on PRs; authenticate production deploys via a Service Principal using OAuth Machine-to-Machine (M2M) credentials in CI environment variables**
* ❌ **C) Run `databricks bundle validate -t prod` on PRs; authenticate production deploys via `databricks auth login` (OAuth U2M) inside GitHub Actions ⬅️ You picked**
* D) Run `databricks bundle destroy -t prod` before deploying so old settings don't conflict

> **✅ GOLDEN RULE:** **U2M = User-to-Machine** (`databricks auth login` opens a human web browser—**impossible in CI/CD!**). Always use **Service Principal + OAuth M2M (Machine-to-Machine)** in automated pipelines!

---

## ❌ Mistake #3 *(Round 2, Q5)*: JDBC `lowerBound` & `upperBound` Do NOT Filter!
**Question:** A Data Engineer reads a 50-million-row PostgreSQL table over JDBC using:
```python
spark.read.format("jdbc") \
  .option("url", jdbc_url) \
  .option("dbtable", "transactions") \
  .option("partitionColumn", "tx_id") \
  .option("lowerBound", "1000") \
  .option("upperBound", "2000") \
  .option("numPartitions", "10") \
  .load()
```
The table actually contains `tx_id` values from `1` up to `50,000,000`. What happens when this executes?
* A) Spark reads **only** rows where `tx_id` is between `1000` and `2000` across 10 balanced partitions
* ✅ **B) Spark still returns ALL 50,000,000 rows (because `lowerBound`/`upperBound` only set partition boundaries, NOT a `WHERE` filter), dumping nearly all 50M rows into the final partition (`>= 2000`)!**
* ❌ **C) Spark ignores `numPartitions` and runs on 1 single core because `query` wasn't specified ⬅️ You picked**
* D) Spark throws an `InvalidBoundsException` because rows outside `1000..2000` exist

> **✅ GOLDEN RULE:** All 4 JDBC options (`partitionColumn`, `lowerBound`, `upperBound`, `numPartitions`) ARE required for parallelism (`dbtable` works fine, no `query` needed for parallel reads!). **`lowerBound`/`upperBound` NEVER filter rows**—they only set chunk edges, dumping >2000 into the last partition! Use `WHERE` inside `query` to filter.

---

## ❌ Mistake #4 *(Round 3, Q2)*: Compute Access Mode (`Dedicated` vs. `Standard`)
**Question:** Four data scientists need to share **one single cluster** that uses **Databricks Runtime ML with GPUs** while staying compliant with **Unity Catalog governance**. They also want any Delta tables created on that cluster to be owned by their team group (`ds_team`) rather than an individual user. Which compute configuration meets all requirements?
* ❌ **A) Standard access mode (formerly Shared) with cluster policy tags ⬅️ You picked**
* B) `No isolation shared` access mode assigned to `ds_team`
* ✅ **C) Dedicated access mode (formerly Single User) assigned to the `ds_team` group (DBR 15.4+)**
* D) Serverless SQL Warehouse

> **✅ GOLDEN RULE:** **ML Runtime, GPUs, RDD API, and R REQUIRE `Dedicated` Access Mode!** From DBR 15.4+, assigning Dedicated mode to a **group** lets teammates share one cluster safely under Unity Catalog with group ownership!

---

## ❌ Mistake #5 *(Round 4, Q1)*: PySpark `.union()` Does NOT Deduplicate!
**Question:** `df1` contains 2 distinct rows: `("C1", "NY")`, `("C2", "LA")`. `df2` contains 2 distinct rows: `("C2", "LA")`, `("C3", "SF")`. An engineer runs:
```python
result = df1.union(df2)
print(result.count())
```
What is printed?
* A) `2`
* ❌ **B) `3` ⬅️ You picked**
* ✅ **C) `4`**
* D) An `AnalysisException` error

> **✅ GOLDEN RULE:** **SQL `UNION` deduplicates** (`3`), whereas **PySpark `df1.union(df2)` does NOT deduplicate** (`2 + 2 = 4`, identical to `unionAll`!) and matches by position! Add `.distinct()` to deduplicate in PySpark, and `.unionByName()` to match by column name.

---

## ❌ Mistake #6 *(Round 4, Q2)*: SQL `AVG(col)` Skips `NULL`s!
**Question:** Table `items` has a column `rating` with 3 rows: `10`, `20`, `NULL`. An analyst runs:
```sql
SELECT COUNT(*), COUNT(rating), AVG(rating) FROM items;
```
What does the query return?
* ✅ **A) `3, 2, 15`**
* B) `3, 3, 10`
* ❌ **C) `3, 2, 10` ⬅️ You picked**
* D) `2, 2, 15`

> **✅ GOLDEN RULE:** `COUNT(*)` counts **ALL rows (`3`)**, while `COUNT(col)` (`2`) and **`AVG(col)` IGNORE `NULL`s** (`(10 + 20) / 2 = 15`)! `NULL` is NEVER treated as `0` unless you run `.fillna(0)`!

---

## ❌ Mistake #7 *(Round 4, Q3)*: `WHERE` Runs BEFORE `GROUP BY`!
**Question:** An engineer needs every `customer_id` whose **total lifetime `amount` exceeds `1000`**:
```sql
SELECT customer_id, SUM(amount) AS total_spend
FROM prod.silver.orders
WHERE amount > 1000
GROUP BY customer_id;
```
What is wrong with the output?
* A) Nothing; it returns every customer with lifetime spend over `1000`
* ✅ **B) Customers who placed ten `200` orders (`total = 2000`) are omitted, lowering both customer count and totals**
* C) The query fails because `WHERE` cannot run before `GROUP BY`
* ❌ **D) Customers whose individual orders total under `1000` are still included if they have > 5 orders ⬅️ You picked**

> **✅ GOLDEN RULE:** `WHERE` filters individual rows **BEFORE** `GROUP BY` sums them! Ten `200` orders all fail `200 > 1000` before `SUM()` ever runs—use **`HAVING SUM(amount) > 1000`** instead!

---

## ❌ Mistake #8 *(Round 4, Q5)*: DABs Variable Override Priority (`--var` > Target > Default)
**Question:** A bundle's `databricks.yml` has:
```yaml
variables:
  catalog:
    default: dev_cat
targets:
  prod:
    mode: production
    variables:
      catalog: prod_cat
```
An engineer runs: `databricks bundle deploy -t prod --var="catalog=hotfix_cat"`. Which catalog value is deployed?
* ❌ **A) `dev_cat` ⬅️ You picked**
* B) `prod_cat`
* ✅ **C) `hotfix_cat`**
* D) `dev_prod_cat`

> **✅ GOLDEN RULE:** Highest priority always wins: **1. CLI `--var="..."`** ➔ beats **2. Target (`prod:`)** ➔ beats **3. Top-level `default:`**!

---

## ❌ Mistake #9 *(Round 4, Q6)*: `Table update` Trigger Limit = Max 10 Source Tables!
**Question:** An engineer tries to create a **Table update trigger** on a downstream Gold Lakeflow Job by selecting two views: `silver.view_orders` (joins 6 underlying tables) and `silver.view_customers` (joins 6 underlying tables). Databricks rejects the trigger configuration. Why?
* A) Table update triggers cannot monitor views at all
* ✅ **B) Monitoring multiple tables expands to 12 underlying source tables, exceeding the 10-table limit per trigger**
* C) Table update triggers require Continuous mode
* ❌ **D) Only `ACCOUNTADMIN` can attach triggers to views ⬅️ You picked**

> **✅ GOLDEN RULE:** A `Table update` trigger allows **max 10 underlying tables total**, and **views expand to count all their base tables** (`6 + 6 = 12 > 10` ➔ rejected)!

---

## ❌ Mistake #10 *(Round 4, Q10)*: Delta Sharing vs. Lakehouse Federation
**Question:** An organization has two separate data-access needs:
1. **Need 1:** An external partner company (not using Databricks) needs live, zero-copy read access to `prod.gold.market_rates`.
2. **Need 2:** Internal analysts must run occasional SQL queries directly against an on-premises PostgreSQL database without copying its tables into Delta Lake.

Which two Databricks capabilities match Need 1 and Need 2?
* A) Need 1: `COPY INTO`; Need 2: Auto Loader
* ✅ **B) Need 1: Delta Sharing; Need 2: Lakehouse Federation**
* C) Need 1: Lakehouse Federation; Need 2: Delta Sharing
* ❌ **D) Need 1: Lakeflow Connect; Need 2: `hive_metastore` ⬅️ You picked**

> **✅ GOLDEN RULE:** Sharing your Delta tables **OUT** with zero copy = **Delta Sharing**; querying external DBs **IN** place without copying = **Lakehouse Federation**! *(Lakeflow Connect copies data into Delta).*

---

## ❌ Mistake #11 *(Round 5, Q2)*: Global Temp Views Live in `global_temp.`!
**Question:** Notebook 1 runs:
```python
summary_df.createOrReplaceGlobalTempView("daily_sales")
```
An engineer opens **Notebook 2** attached to the **same cluster**. Which SQL query succeeds?
* A) `SELECT * FROM daily_sales;`
* B) `SELECT * FROM temp.daily_sales;`
* ✅ **C) `SELECT * FROM global_temp.daily_sales;`**
* ❌ **D) `SELECT * FROM workspace.default.daily_sales;` ⬅️ You picked**

> **✅ GOLDEN RULE:** Global Temporary Views NEVER live in Unity Catalog (`workspace.default`)—they ALWAYS live inside **`global_temp.<view_name>`**!

---

## ❌ Mistake #12 *(Round 5, Q4)*: Auto Loader JSON/CSV Default Type is `STRING`!
**Question:** An Auto Loader stream reads JSON files containing `"price": 49` and `"qty": 3` using:
```python
(spark.readStream
  .format("cloudFiles")
  .option("cloudFiles.format", "json")
  .option("cloudFiles.schemaLocation", "/Volumes/raw/schema/")
  .load("/Volumes/raw/events/"))
```
No `schema` or `schemaHints` are provided. What data type do `price` and `qty` receive in the inferred Bronze schema?
* A) `DOUBLE` and `BIGINT`
* ❌ **B) `INT` and `INT` ⬅️ You picked**
* ✅ **C) `STRING` and `STRING`**
* D) `VARIANT` and `VARIANT`

> **✅ GOLDEN RULE:** Without `schemaHints`, an explicit schema, or `cloudFiles.inferColumnTypes = true`, Auto Loader infers **ALL JSON/CSV columns as `STRING` by default**!

---

## ❌ Mistake #13 *(Round 5, Q7)*: Trigger Cooldown Is a Hard Floor!
**Question:** A `File arrival` trigger is configured with **both**:
* `Minimum time between triggers` (cooldown) = **`120 seconds`**
* `Wait after last change` (debouncing) = **`60 seconds`**

Suppose the job just finished at `t = 0s`, then new files arrive at `t = 10s` and `t = 20s`, followed by complete silence. Ignoring polling delay, what is the earliest time the next run can start?
* A) `t = 60s`
* ❌ **B) `t = 80s` ⬅️ You picked**
* ✅ **C) `t = 120s`**
* D) `t = 180s`

> **✅ GOLDEN RULE:** **Cooldown (`120s`) applies FIRST** as a hard floor! Even though debouncing (`20s + 60s = 80s`) is already quiet at `80s`, nothing can launch until **`120s`** has passed!

---

## ❌ Mistake #14 *(Round 5, Q9)*: Never Put a Materialized View Directly Over Kafka!
**Question:** An Apache Kafka topic retains events for **7 days** only. A team creates a Gold **Materialized View** reading directly from that Kafka stream to compute cumulative lifetime event counts per user. Everything works for the first week. On Day 10, a full recompute runs. What happens?
* ✅ **A) Events older than 7 days disappear from the Materialized View because it re-reads from Kafka's 7-day retention window**
* B) Kafka automatically extends its retention to match the Materialized View
* C) The Materialized View automatically switches into a Streaming Table
* ❌ **D) Nothing changes because Materialized Views can never overwrite existing rows ⬅️ You picked**

> **✅ GOLDEN RULE:** A **Materialized View** CAN recompute from scratch and **lose history** if the source only holds 7 days! Read-once / expiring sources (Kafka, Auto Loader) MUST go into a **Streaming Table** first!

---

## ❌ Mistake #15 *(Round 5, Q10)*: `is_account_group_member` (Dynamic View) vs. `has_tag_value` (ABAC)
**Question:** A Data Engineer writes a Unity Catalog dynamic view so only members of the account-level group `hr_payroll` see real salaries:
```sql
CREATE VIEW prod.hr.v_employees AS
SELECT emp_id,
       CASE WHEN ________________('hr_payroll') THEN salary ELSE NULL END AS salary
FROM prod.hr.employees;
```
Which function belongs in the blank?
* A) `current_user`
* ❌ **B) `has_tag_value` ⬅️ You picked**
* ✅ **C) `is_account_group_member`**
* D) `session_user`

> **✅ GOLDEN RULE:** Checking **WHO** is querying (Dynamic Views, Row Filters, Column Masks) = **`is_account_group_member('group')`**! Checking **TAG metadata** inside ABAC `CREATE POLICY` ONLY = **`has_tag('key')`** / **`has_tag_value('key', 'value')`**!

---

## ❌ Mistake #16 *(Sunday Quiz)*: `PERMISSIVE` vs. `RESCUE` (`spark.read` vs. Auto Loader)
**Question:** A data engineer reads a JSON file and wants to capture malformed records without failing the job. Which read mode should they use?
```python
df = spark.read.format("json").option("mode", ???).load("/data/raw")
```
* ❌ **A) `RESCUE` ⬅️ You picked**
* B) `DROPMALFORMED`
* C) `FAILFAST`
* ✅ **D) `PERMISSIVE`**

> **✅ GOLDEN RULE:** Standard `spark.read.option("mode", ...)` ONLY has **`PERMISSIVE` (default, captures bad rows in `_corrupt_record`)**, `DROPMALFORMED`, and `FAILFAST`! **`RESCUE` (`_rescued_data`) exists ONLY in Auto Loader (`cloudFiles.schemaEvolutionMode`), NOT in `.option("mode", ...)`!**

---

## ❌ Mistake #17 *(Sunday Quiz)*: Lakeflow Connect Snapshot ➔ Incremental CDC Log
**Question:** A data engineer observes in a Lakeflow Connect pipeline log:
```text
[INFO] Initial snapshot complete: 5,200,000 rows loaded.
[INFO] Switching to incremental CDC mode.
[INFO] CDC offset: binlog position mysql-bin.000123:4567890
```
What does this sequence indicate?
* A) The pipeline failed during the snapshot and fell back to reading the binary log from the beginning.
* B) The CDC offset was manually set by the engineer to skip historical records.
* ❌ **C) The pipeline is running in full refresh mode and will restart from this offset on the next run. ⬅️ You picked**
* ✅ **D) The pipeline completed the initial full load and is now tracking changes from the MySQL binary log.**

> **✅ GOLDEN RULE:** Lakeflow Connect DB CDC always does: **1. Initial full snapshot once** ➔ **2. Switch to Incremental CDC** ➔ **3. Save binlog/WAL bookmark (`CDC offset`)** so future runs read ONLY changes after that offset! ("Full refresh" erases history and reloads everything—never uses CDC offsets!)

---

## ❌ Mistake #18 *(Domain 1, Q10)*: Unity Catalog Object Hierarchy (`Metastore` vs. `Schema`)
**Question:** In the Unity Catalog securable object hierarchy, where do **External Locations** and **Storage Credentials** sit?
* ❌ **A) Inside a Schema alongside tables, views, and volumes (`catalog.schema.external_location`) ⬅️ You picked**
* ✅ **B) Directly under the Metastore (above Catalogs)**
* C) Inside the `workspace.default` Catalog as hidden Delta tables
* D) Inside the Control Plane Git Folder configuration (`databricks.yml`)

> **✅ GOLDEN RULE:**
> * Directly under **Metastore (above Catalogs):** **Catalogs, Storage Credentials, External Locations, Connections, Shares, Recipients, Providers** *(metastore-level admin objects—notice they NEVER have 3-part names!)*
> * Inside a **Schema (`catalog.schema.object`)**: **Tables, Views, Volumes, Functions, Registered Models** ONLY!

---

## ❌ Mistake #19 *(Domain 2, Q5)*: Auto Loader Cost Fix = `Managed File Events` (NOT `incrementalListing`!)
**Question:** An Auto Loader job ingests 3 million small JSON files per hour using directory listing. Today, cloud storage **LIST API billing** has become the largest item on the cloud invoice. What is the **best fix**?
* ✅ **A) Enable `cloudFiles.useManagedFileEvents = true` (or File Notifications) on the external location**
* ❌ **B) Enable `cloudFiles.incrementalListing = true` because directory listing incrementally skips old folders on DBR 17.3+ ⬅️ You picked**
* C) Set `cloudFiles.includeExistingFiles = false` on the running stream
* D) Switch from Auto Loader to `COPY INTO` on a Serverless SQL Warehouse

> **✅ GOLDEN RULE:** `cloudFiles.incrementalListing` is **DEPRECATED** (defaults to `false` from DBR 17.3 LTS)! Whenever a question says **"millions of files + high LIST API costs"**, the fix is ALWAYS **File Notifications / `useManagedFileEvents = true`**! *(Note: `includeExistingFiles` is evaluated ONLY on stream start #1—changing it later does nothing!)*

---

## ❌ Mistake #20 *(Domain 2, Q6)*: Auto Loader `none` vs. `rescue` Mode!
**Question:** An Auto Loader stream reads JSON using an **explicit fixed schema** supplied via `.schema(fixed_schema)` and sets `cloudFiles.schemaEvolutionMode = "none"`. Today a vendor adds an extra JSON key `"discount_tag": "SUMMER"` to new files. What happens?
* A) The stream stops immediately with `UnknownFieldException` and refuses to restart
* B) The target table automatically gains a new `discount_tag` column on the next micro-batch
* ✅ **C) The stream ignores the new `discount_tag` column completely without crashing and without altering the target schema**
* ❌ **D) All values of `discount_tag` are automatically written into a `_rescued_data` column ⬅️ You picked**

> **✅ GOLDEN RULE:** Compare the two "don't fail, don't evolve" modes:
> * **`none`** *(default when fixed `.schema(...)` is supplied)* ➔ **IGNORES** new columns silently (NO `_rescued_data` unless `rescuedDataColumn` is separately configured!).
> * **`rescue`** ➔ **SAVES** new/bad columns inside **`_rescued_data`**!

---

## ⚠️ REPEAT ALERT on Mistake #3 *(Domain 2, Q10 & Round B Q5 — 3rd Miss!)*:
* **STOP AND LOCK THIS IN FOREVER:** Whenever a JDBC question mentions `lowerBound` / `upperBound`:
  * **`lowerBound` and `upperBound` NEVER FILTER ANY ROWS!!**
  * Even if you set `lowerBound = 9200001`, Spark STILL pulls rows `1` through `9,200,000` (dumping them all into Partition 1)!
  * Want **ONLY** 2026 rows? You **MUST** write **`WHERE order_date >= '2026-01-01'`** inside **`query = "..."`**!

---

## ❌ Mistake #21 *(Domain 2B, Q2)*: Auto Loader Managed File Events (`7-Day Expiry`)
**Question:** An Auto Loader stream using **Managed File Events** (`cloudFiles.useManagedFileEvents = true`) is paused for **12 days**. Why does Databricks say Managed File Events streams should run **at least once every 7 days**?
* ❌ **A) Because Delta Lake deletes the entire `schemaLocation` folder automatically after 7 days of inactivity ⬅️ You picked**
* ✅ **B) Because the Managed File Events read position/cursor expires after 7 days**
* C) Because `checkpointLocation` commits automatically expire and empty after 7 days
* D) Because cloud providers automatically convert external locations to `hive_metastore` after 7 days

> **✅ GOLDEN RULE:** Delta Lake NEVER deletes `schemaLocation` or `checkpointLocation` after 7 days! (`7 days` = **`VACUUM` default retention** AND **Managed File Events cursor expiry**!).

---

## ❌ Mistake #22 *(Domain 2B, Q3)*: Auto Loader Numbers Loaded as `STRING` Fix = `inferColumnTypes`!
**Question:** An Auto Loader pipeline reads JSON files containing `"unit_price": 125` and `"in_stock": true` using `cloudFiles.schemaLocation`, without an explicit schema. Both arrived as **`STRING`**. Which option changes Auto Loader so it detects numeric/boolean types during inference?
* ❌ **A) `.option("cloudFiles.schemaEvolutionMode", "addNewColumns")` ⬅️ You picked**
* ✅ **B) `.option("cloudFiles.inferColumnTypes", "true")`**
* C) `.option("cloudFiles.allowOverwrites", "true")`
* D) `.option("cloudFiles.useManagedFileEvents", "true")`

> **✅ GOLDEN RULE:** `schemaEvolutionMode` (`addNewColumns` / `rescue`) ONLY handles *future extra columns*! To make Auto Loader infer `INT`/`BOOLEAN` instead of `STRING` on JSON/CSV, set **`.option("cloudFiles.inferColumnTypes", "true")`** (or supply `schemaHints`)!

---

## ❌ Mistake #23 *(Domain 2B, Q8)*: Kafka = Structured Streaming (NEVER Lakehouse Federation!)
**Question:** An Apache Kafka topic streams `50,000` JSON events per second and downstream fraud analytics requires `< 30 second` latency into Bronze. Which ingestion mechanism should be used?
* A) Auto Loader (`cloudFiles`) with `cloudFiles.format = "kafka"`
* ✅ **B) Structured Streaming (`spark.readStream.format("kafka")`) writing to Delta Lake**
* C) `COPY INTO` scheduled every 30 seconds via a Lakeflow Job
* ❌ **D) Lakehouse Federation registering the Kafka cluster as a Foreign Catalog ⬅️ You picked**

> **✅ GOLDEN RULE:**
> * **Kafka / Event Hubs / PubSub** ➔ ALWAYS **Structured Streaming (`format("kafka")`)**! (NEVER Auto Loader, NEVER `COPY INTO`, NEVER Lakehouse Federation!).
> * **Lakehouse Federation** = Querying **SQL databases** (Postgres, MySQL, Snowflake) **in place without copying**!

---

## ❌ Mistake #24 *(Detective Q4)*: Never Pick "Executor Memory" When Spark UI Says **"Zero Spill"**!
**Question:** A job slows from 8 minutes to 55 minutes. In the Spark UI longest stage: **Zero spill (memory or disk)** is reported, **no task failed**, most tasks finish in **12 seconds**, and **1 task runs for 54 minutes**. What is the best action?
* ❌ **A) Double `spark.executor.memory` on every worker node so spilled data fits in RAM ⬅️ You picked**
* B) Inspect task failure retry logs in stderr to see why Spark restarted failed tasks
* ✅ **C) Verify Adaptive Query Execution (AQE) skew join handling is enabled (or filter/salt hot keys)**
* D) Double the number of worker nodes so evenly slow tasks complete in half the time

> **✅ GOLDEN RULE:** Read the negative clue first! **"Zero spill"** = instantly cross out `executor.memory`! And **`12 seconds` vs `54 minutes`** (1 slow straggler) = **Data Skew** (`C`), NOT adding workers (`D`)!

---

## ❌ Mistake #25 *(Final Detective Q2)*: Watch Out for Fake `cluster_size` Limits vs. Real `COPY INTO` Rules!
**Question:** Which platform constraint actually applies to SQL **`COPY INTO`**?
* A) `COPY INTO` deletes files automatically from cloud storage 90 days after ingestion
* ✅ **B) `FILES` cannot be combined with `PATTERN`, and `FILES` accepts at most `1,000` files**
* C) `COPY INTO` works only on files larger than `10 MB` and requires `ALL PRIVILEGES` on the metastore
* ❌ **D) `COPY INTO` ignores all files if `cluster_size` is smaller than `Medium` ⬅️ You picked**

> **✅ GOLDEN RULE:** Databricks **NEVER** silently ignores files based on cluster size (`Small` / `Medium` / `Large`)! Spot `"only works on >= Medium"` as a **FAKE INVENTED LIMIT**! Real `COPY INTO` limits: **`FILES` max `1,000`**, and **`FILES` & `PATTERN` are mutually exclusive**!

---

## ❌ Mistake #26 *(Final Detective Q3)*: `UNSET MANAGED` (NOT `VACUUM`!) Protects Converted Tables From `DROP TABLE`!
**Question:** An external Delta table was converted via `SET MANAGED` on DBR 17.3 with Predictive Optimization enabled. **20 days later**, an engineer wants to run `DROP TABLE` **without losing the underlying data files**. What must they do first?
* A) Nothing—running `DROP TABLE` leaves the original `abfss://old/inv` files safely untouched
* ✅ **B) Run `ALTER TABLE finance.silver.invoices UNSET MANAGED` first (otherwise `DROP TABLE` deletes the managed files, and old external files were already deleted after 14 days)**
* ❌ **C) Run `VACUUM finance.silver.invoices RETAIN 0 HOURS` before running `DROP TABLE` ⬅️ You picked**
* D) Set `cloudFiles.allowOverwrites = true` on the workspace metastore

> **✅ GOLDEN RULE:** **`VACUUM` deletes old files**—it NEVER saves data from `DROP TABLE`! To run `DROP TABLE` without deleting files after `SET MANAGED`, you MUST convert it back to External via **`ALTER TABLE ... UNSET MANAGED`**! *(Remember timers: **14 days** deletes old external files after `SET MANAGED`; **7 days** deletes managed files after `UNSET MANAGED`!)*






