# 🎯 Video Course Distillation: May 2026 Exam Traps, All 59 Confusion Pairs & Technique

> **Distilled from the complete 12-Hour Video Course (`sthithapragna` / verified up to Sept 2026)**  
> Built specifically for **fast, stress-free revision**—read this the day before and morning of your **Dec 12 exam**!

---

## 🚨 Part 1: The 6 "Dangerous" Changes (Where Old Guides Are WRONG!)

Most 2023–2025 Databricks blogs and question banks are outdated. Memorize these **6 exact May 2026 changes**:

1. **ANSI Mode is ON by default (DBR 17+):**  
   * **Old behavior:** `CAST('abc' AS INT)` quietly returned `NULL`.  
   * **NEW behavior:** `CAST('abc' AS INT)` **CRASHES / THROWS AN ERROR** (`CAST_INVALID_INPUT`)!  
   * **Fix:** Use **`TRY_CAST(col AS INT)`** whenever bad text should become `NULL`.

2. **`@dp.table` / `@table` Decorator Changed Meaning in Pipelines:**  
   * **Old:** `@dlt.table` created a Materialized View.  
   * **NEW:** `@dp.table` creates a **Streaming Table** (append-only)! To create a Materialized View, you MUST use **`@dp.materialized_view`**!  
   * *(Code renames: `import dlt` ➔ `from pyspark import pipelines as dp`, `@dlt.expect` ➔ `@dp.expect`, `APPLY CHANGES INTO` ➔ `AUTO CDC INTO`.)*

3. **DBFS Root (`/dbfs/...`) and Mounts (`/mnt/...`) Are DEPRECATED:**  
   * New workspaces provision without DBFS root access. Always use **Unity Catalog Volumes** (`/Volumes/catalog/schema/volume/`) and **External Locations**.

4. **Personal Access Tokens (PATs) Are Legacy:**  
   * For automated CI/CD and Lakeflow Jobs, always pick **OAuth M2M (Machine-to-Machine with a Service Principal)**—never PATs!

5. **Predictive Optimization + Liquid Clustering:**  
   * **Liquid Clustering (`CLUSTER BY`)** replaces `PARTITION BY` and `ZORDER BY` (you can change cluster keys without rewriting the whole table!).  
   * **Predictive Optimization** automatically runs **`OPTIMIZE`**, **`VACUUM`**, and **`ANALYZE`**—**ONLY on Unity Catalog Managed Tables** (NOT Streaming Tables, NOT Materialized Views, and ignores `ZORDER` files!).

6. **Unity Catalog Does NOT Support `DENY`:**  
   * Even though the exam outline mentions `DENY`, **Unity Catalog has NO `DENY` command** (only legacy Hive Metastore had `DENY`). In Unity Catalog, ungranted = denied by default!

---

## 🔄 Part 2: Naming Migration (Old Name ➔ New May 2026 Name)

| Old Name | **New 2026 Name** | Still Works? |
| :--- | :--- | :--- |
| Databricks Asset Bundles (DABs) | **Declarative Automation Bundles (DABs)** | ✅ Yes (`databricks bundle ...` CLI unchanged!) |
| Databricks Repos | **Git Folders** | ✅ Yes |
| Delta Live Tables (DLT) | **Lakeflow Spark Declarative Pipelines** | ✅ Yes (`@table` behavior changed!) |
| Workflows / Jobs | **Lakeflow Jobs** | ✅ Yes |
| Single User Access Mode | **Dedicated Access Mode** | ✅ Yes (needed for ML Runtime, GPU, RDD API, R) |
| Shared Access Mode | **Standard Access Mode** | ✅ Yes |

---

## ⚖️ Part 3: The Master Confusion Pairs Table (1 Word Separates Them!)

Exam questions almost always put **two members of a pair** as Option A and Option B. Don't memorize long paragraphs—just hold the **1 separating clue**!

### A. Platform & Ingestion Pairs
| Pair | **The 1 Separating Clue (In Plain English)** |
| :--- | :--- |
| **Jobs Compute vs. All-Purpose** | **Jobs Compute** ends when the job finishes (2–3x cheaper); **All-Purpose** stays running for humans. |
| **Dedicated vs. Standard Compute** | **Dedicated** (Single User) is required for ML Runtime, GPUs, RDD API, and R. |
| **Classic/Pro SQL WH vs. Serverless** | Classic/Pro takes **~4 mins** cold start; Serverless starts in **seconds**. |
| **Control Plane vs. Compute Plane** | **Control Plane** holds notebooks, job configs, query definitions. **Compute Plane** processes data (Serverless runs in Databricks' region-matched account). |
| **`COPY INTO` vs. Auto Loader** | **Thousands** of files / one-off bounded load = `COPY INTO`; **Millions** / continuous arrival = Auto Loader (`cloudFiles`). |
| **`COPY INTO` `FORMAT_OPTIONS` vs. `COPY_OPTIONS` (`mergeSchema`)** | `FORMAT_OPTIONS('mergeSchema'='true')` reconciles different source files; `COPY_OPTIONS('mergeSchema'='true')` evolves the target Delta table! |
| **`COPY INTO` same filename trap** | `COPY INTO` tracks files by **file identity/name**, NOT content! Re-uploading a fixed file with the **exact same name** is skipped unless you add **`COPY_OPTIONS ('force' = 'true')`**! |
| **`FILES` vs. `PATTERN` (`COPY INTO`)** | Mutually exclusive; `FILES` accepts max **1,000** file names. |
| **Auto Loader Evolution Modes** | `addNewColumns`: fails stream **once**, updates schema, resumes on restart. `rescue`: **never fails, never evolves** (puts extra cols in `_rescued_data`). `failOnNewColumns`: fails & blocks restart. `none`: ignores new cols. |
| **Directory Listing vs. File Events** | **File Events** is recommended at scale (`incrementalListing` deprecated in DBR 17.3 LTS). |
| **Lakeflow Connect vs. Lakehouse Federation vs. Auto Loader** | **Start at the most managed layer!** SaaS/DB ingestion ➔ **Lakeflow Connect**; query external DB *without moving data* ➔ **Lakehouse Federation**; cloud storage files ➔ **Auto Loader**. |
| **Nested JSON Shapes** | **Struct** ➔ dot (`a.b`); **Array** ➔ `explode()` (`explode_outer()` keeps empty arrays); **JSON string** ➔ colon (`col:key`) or `from_json()`; **Unpredictable schema** ➔ `VARIANT`. |

### B. Transformation, Writing & Deduplication Pairs
| Pair | **The 1 Separating Clue (In Plain English)** |
| :--- | :--- |
| **`saveAsTable` vs. `insertInto`** | `saveAsTable` matches columns **by NAME**; `insertInto` matches **by POSITION** (can silently swap two `STRING` columns with no error!). |
| **`CREATE OR REPLACE TABLE` vs. `INSERT OVERWRITE`** | First is **DDL** (can replace schema); second is **DML** (keeps existing schema). |
| **Write Modes (`mode`)** | Default mode is **`error`** (NOT `append`!). |
| **SQL `UNION` vs. DataFrame `.union()`** | SQL `UNION` **deduplicates**; DataFrame `.union()` and `UNION ALL` **do NOT deduplicate**! |
| **`.union()` vs. `.unionByName()`** | `.union()` matches **by position**; `.unionByName()` matches **by column name**. |
| **`distinct()` vs. `dropDuplicates(['id'])` vs. `row_number()`** | `distinct()` checks **whole rows** (defeated by `ingestion_timestamp`!); `dropDuplicates(['id'])` picks an **arbitrary** row; **`row_number()` window** picks the **exact newest** row deterministically! |
| **`EXCEPT` vs. `LEFT ANTI JOIN`** | `EXCEPT` compares **whole rows** (useless if two tables have different schemas!); `LEFT ANTI JOIN` checks **join keys** (*"customers with no orders"*). |
| **`COUNT(*)` vs. `COUNT(col)`** | `COUNT(*)` counts **all rows**; `COUNT(col)` skips **`NULL`s**. |
| **Exact vs. Approx `COUNT(DISTINCT)`** | Approx default RSD = `0.05`. If scenario requires accuracy **< `0.01`**, use exact! |
| **`.describe()` vs. `.summary()`** | `.summary()` adds **quartiles (`25%`, `50%`, `75%`)** which reveal skew! |
| **Filter BEFORE vs. AFTER `groupBy` (`WHERE` vs. `HAVING`)** | `WHERE` (before) changes the **numbers** inside each group; `HAVING` (after) hides **entire groups**. |
| **`groupBy` vs. Window Function (`OVER`)** | `groupBy` **collapses** rows into 1 row per group; Window keeps **all original rows**. |
| **`Broadcast` Join vs. `Sort-Merge` Join** | `Broadcast` moves tiny lookup table to workers (no big shuffle); `Sort-Merge` shuffles both big tables. |

### C. Gold Objects & Data Quality Pairs
| Pair | **The 1 Separating Clue (In Plain English)** |
| :--- | :--- |
| **View vs. Materialized View (MV)** | **View**: never stored, always fresh, recomputes every query (slow for 200 analysts). **MV**: stored & fast, can be stale until refreshed. *(Incremental refresh from Delta needs **Row Tracking** enabled!)* |
| **Materialized View vs. Streaming Table** | If source must be read **only once** (Kafka, Auto Loader), use **Streaming Table** (append-only). If source is **overwritten nightly**, use **Materialized View**! |
| **Table `CONSTRAINT` vs. Pipeline `EXPECT`** | Table constraint applies to **every writer**; Pipeline expectation applies **only inside that pipeline**. |
| **3 Expectation Actions** | **Default (no `ON VIOLATION`) = WARN** (writes bad rows to target & logs count!). **`DROP ROW`** = skips bad rows & logs count. **`FAIL UPDATE`** = crashes pipeline & records **NO metrics**! |

### D. Lakeflow Jobs & CI/CD Pairs
| Pair | **The 1 Separating Clue (In Plain English)** |
| :--- | :--- |
| **`Run if` vs. `If/else` Task** | **`Run if`** checks task **outcome** (success/fail—loading 0 rows is still *success*!); **`If/else`** checks a **value** (`dbutils.jobs.taskValues`). |
| **`Upstream failed` vs. `Excluded`** | On success-rules, unmet dep = `Upstream failed`; on failure-rules, skipped = `Excluded` (counts as successful). |
| **`Succeeded` vs. `Succeeded with failures`** | Job status comes from leaf tasks; filtering UI by "Failed" hides `Succeeded with failures`! |
| **`Retry` vs. `Repair Run`** | **Retry** reruns 1 task automatically *inside* the same run; **Repair** lets a human rerun only unsuccessful + downstream tasks later. |
| **Cooldown vs. Debouncing (Triggers)** | **Cooldown** limits *how often* runs start; **Debouncing** waits for a batch of files to *finish arriving* before starting! |
| **File Arrival Trigger Limit** | Cannot alert when **NO file arrives** (*absence is not an event*—use a separate scheduled check job!). |
| **Triggered vs. Continuous Pipeline** | **Only a Triggered pipeline** can run as a task inside a Lakeflow Job! |
| **Git Folders vs. Bundles (DABs)** | **Git Folders** = *development* (each developer gets own folder + branch); **Bundles** = *deployment* (`databricks.yml` CI/CD). |
| **`dev` vs. `prod` Bundle Modes** | **`dev`** prefixes resources (`[dev user]`) & pauses schedules; **`prod`** validates clean Git branch & non-dev pipelines. |
| **`validate` vs. `deploy` CLI** | `databricks bundle validate` checks syntax without touching the workspace. |
| **Notebook `.py` vs. `.ipynb` in Git** | `.py` source format gives **clean Git diffs**; `.ipynb` preserves **chart outputs**. |

### E. Optimization & Governance Pairs
| Pair | **The 1 Separating Clue (In Plain English)** |
| :--- | :--- |
| **Skew vs. Under-Resourced (Spark UI)** | **1 slow task (>50% above 75th percentile)** = **Skew** (verify AQE skew join, don't add nodes!). **All tasks slow & even** = **Under-resourced** (add capacity!). |
| **Spill Memory vs. Spill Disk** | Memory figure is **deserialized** (much larger) vs Disk **serialized**—that size gap is normal! |
| **Driver OOM vs. Executor OOM** | **Driver OOM** = `.collect()`, `.toPandas()`, or giant `broadcast()`; **Executor OOM** = oversized partitions or skew. |
| **`shuffle.partitions` vs. `defaultParallelism`** | `shuffle.partitions` = Spark SQL/DataFrames (AQE shrinks it); `defaultParallelism` = RDDs only. |
| **Managed vs. External Table** | **`DROP` Managed** = deletes metadata + **data files** 💀; **`DROP` External** = metadata only 🛡️. *(Convert via `ALTER TABLE ... SET MANAGED` on DBR 17+/Serverless).* |
| **`SELECT` vs. Traversal Privileges** | Must grant **`USE CATALOG`** + **`USE SCHEMA`** + **`SELECT`**! (`SELECT` alone fails!). |
| **`OWNERSHIP` vs. `MANAGE` vs. `ALL PRIVILEGES`** | **`MANAGE`** lets you grant permissions without owning; **`ALL PRIVILEGES`** excludes `MANAGE` and `EXTERNAL USE`! |
| **Row Filter vs. Column Mask** | **Row Filter** returns **`BOOLEAN`** (hide rows); **Column Mask** returns **the column's own data type** (redact values). |

---

## 🛡️ Part 4: Newest Exam Topic — ABAC, Governed Tags & Classification (May 13, 2026)

Instead of writing masks on 400 separate tables (`ALTER TABLE`), you tag data and write **1 policy** on a Catalog or Schema:
1. **Governed Tags:** Account-level controlled `key:value` labels (e.g. `pii:ssn`) with permissions controlling who can apply them. Never put real sensitive values inside tag names!
2. **⚠️ CRITICAL INHERITANCE TRAP:**  
   Tags inherit from Catalog ➔ Schema ➔ Table automatically, **EXCEPT COLUMN TAGS DO NOT INHERIT FROM PARENT TABLES!**  
   You must tag columns directly (or let **Automated Data Classification** scan for GDPR/HIPAA PII and tag columns automatically!).
3. **ABAC Policy Clauses (`DBR 16.4+` or `Serverless` required!):**
   * `WHEN` ➔ matches **tables/securables** (e.g. `has_tag_value('sensitivity', 'high')`).
   * `MATCH COLUMNS` ➔ matches **columns** (only supports **`has_tag()`** and **`has_tag_value()`**!).
4. **Conflict Rule (Fail-Closed):** If BOTH a table-level `ALTER TABLE` mask and an ABAC policy apply **different functions** to the same column, Databricks **BLOCKS access with an error** even if both functions return `'***'`!

---

## 🧠 Part 5: 4 Exam Technique Rules (Worth 3–5 Free Marks!)

1. **Read ALL sentences—Spot the Deciding Clue:**  
   * *"Never failed"* ➔ don't pick Spark UI red errors.  
   * *"Both tables in Unity Catalog"* ➔ `DENY` is impossible.  
   * *"No error was raised, weeks later data looks swapped"* ➔ same-type positional mismatch (`insertInto` / `.union()`).  
   * *"Must not stop AND must count bad rows"* ➔ `ON VIOLATION DROP ROW` (not `FAIL UPDATE`, not default `WARN`).
2. **Every wrong option fails ONE requirement:** A good distractor satisfies 2 out of 3 requirements—check every option against **every single sentence**!
3. **"Best vs. Correct":** When two options both work, pick the one that is **most automatic, simplest, and cheapest** (e.g., AQE over manual salting; Predictive Optimization over manual `OPTIMIZE` job; Lakeflow Connect over custom Python API code).
4. **Never leave a blank!** No negative marking—45 questions in 90 mins (aim to be near **Question 22–23 at 45 minutes**!).
