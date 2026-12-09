# 📝 Official Video Course Question Bank — All 75 Practice Questions (May 2026 Syllabus)

> **Extracted directly from the 12-Hour Video Course (`certcloudprojects.com` / Practice Exams 1, 2 & 3)**  
> Every question includes the **🎯 Deciding Clue** from the question text, the **✅ Correct Answer**, and **why every wrong option is wrong**!

---

## 📘 Practice Exam 1 (25 Questions)

### Practice Exam 1 — Q1 `[D1: Databricks Intelligence Platform]`
A security review asks where notebook source and job configuration are physically held, and where data is actually processed.  
The workspace uses serverless compute for all its jobs.  
**Which statement is correct?**

- A) Everything including data processing runs in the control plane
- ✅ **<span style="color: #2e7d32;">B) The control plane holds notebook source and job configuration; serverless compute runs in a Databricks-managed layer in the same region</span>**
- C) Serverless compute may run in any region, which is what makes it cheaper
- D) Notebook source and data processing both sit in the customer's cloud account

> 🎯 **Deciding Clue:** Two planes, two questions. Where the definitions live, and where the processing happens.  
> 💡 **Answer:** **B**
> - **❌ Option A:** The control plane does not process data. That is the compute plane, classic or serverless.
> - **✅ Option B:** Correct. The control plane holds notebooks, query definitions and job configuration. Serverless compute is Databricks-managed and regionally co-located.
> - **❌ Option C:** Serverless runs in the same cloud region as the workspace's classic compute plane.
> - **❌ Option D:** Serverless compute runs in a Databricks-managed layer, not the customer's account.

---

### Practice Exam 1 — Q2 `[D1: Databricks Intelligence Platform]`
A team runs fourteen scheduled production jobs, all of them on an existing all-purpose cluster that they also use interactively during the working day.  
Finance queries why compute spend is high relative to the amount of processing being done.  
**What is the principal cause?**

- A) Scheduled jobs cannot autoscale on all-purpose compute
- B) Fourteen jobs on one cluster causes contention that raises DBU consumption
- C) All-purpose clusters cannot use spot instances for workers
- ✅ **<span style="color: #2e7d32;">D) All-purpose compute bills at a higher DBU rate and does not terminate when a job ends</span>**

> 🎯 **Deciding Clue:** Databricks documents four reasons against running jobs on all-purpose compute. Rate and termination are the two that show up on a bill.  
> 💡 **Answer:** **D**
> - **❌ Option A:** Autoscaling is available. The cost difference is the billing rate and the termination behaviour.
> - **❌ Option B:** Contention affects runtime, not the DBU rate. Each job would still be billed at the higher rate.
> - **❌ Option C:** Spot is available for workers on all-purpose compute, so this is not the cause.
> - **✅ Option D:** Correct. The rate difference is roughly two to three times, and the cluster terminates on inactivity rather than on job completion.

---

### Practice Exam 1 — Q3 `[D2: Data Ingestion and Loading]`
A supplier re-sends a corrected file under exactly the same name as one delivered yesterday, overwriting it in the landing location. The ingestion job uses COPY INTO.  
The following morning the corrections have not appeared in the bronze table, and the job reported success.  
**Why?**

- A) The file arrived after the job started, so it will be picked up on the next run
- ✅ **<span style="color: #2e7d32;">B) COPY INTO tracks files by identity, not by content or timestamp, so the file was skipped as already loaded</span>**
- C) COPY INTO only loads files matching the PATTERN clause, and the name changed
- D) COPY INTO requires FORMAT_OPTIONS('mergeSchema'='true') to reload a changed file

> 🎯 **Deciding Clue:** 'Exactly the same name is the deciding phrase. COPY_OPTIONS('force'='true') is what reloads it.  
> 💡 **Answer:** **B**
> - **❌ Option A:** It would then be loaded the following night. The scenario states the corrections never appeared.
> - **✅ Option B:** Correct. Idempotency is by file identity. A modified file with the same name is still considered loaded.
> - **❌ Option C:** The name is stated as identical, and no pattern change is mentioned.
> - **❌ Option D:** mergeSchema reconciles differing schemas. It has nothing to do with whether a file is reloaded.

---

### Practice Exam 1 — Q4 `[D2: Data Ingestion and Loading]`
An Auto Loader stream ingests JSON from a partner who adds new optional fields without notice, several times a month. The stream feeds an operational dashboard that must not go down.  
The team wants any unexpected fields preserved for later inspection rather than lost, and they do not want to be woken up.  
**Which schema evolution mode fits?**

- A) failOnNewColumns
- B) none
- ✅ **<span style="color: #2e7d32;">C) rescue</span>**
- D) addNewColumns

> 🎯 **Deciding Clue:** Two requirements: never fail, and never lose the data. Only rescue satisfies both.  
> 💡 **Answer:** **C**
> - **❌ Option A:** Fails and will not restart until the schema is updated or the file removed. The worst option for uptime.
> - **❌ Option B:** Ignores new columns entirely, so the data is neither surfaced nor preserved.
> - **✅ Option C:** Correct. The schema never evolves and the stream never fails; unexpected fields land in _rescued_data for inspection.
> - **❌ Option D:** The default when no schema is provided. It fails the stream on anew column and resumes on restart, so the dashboard goes down each time.

---

### Practice Exam 1 — Q5 `[D2: Data Ingestion and Loading]`
A team must ingest from Salesforce into bronze. They have no unusual transformation requirements, and they want the least operational burden.  
An engineer proposes writing a Structured Streaming job against the Salesforce REST API, because it gives full control.  
**What should they do instead?**

- A) Write the Structured Streaming job as proposed, since it offers the most control
- B) Use Lakehouse Federation to query Salesforce in place
- C) Use Auto Loader against the Salesforce API
- ✅ **<span style="color: #2e7d32;">D) Use the managed Salesforce connector in Lakeflow Connect</span>**

> 🎯 **Deciding Clue:** Three layers, most managed to least. The rule is to start at the top and drop down only when forced.  
> 💡 **Answer:** **D**
> - **❌ Option A:** Most control and most maintenance: auth, CDC, edge cases, API changes and retries all become yours.
> - **❌ Option B:** Federation queries without copying. The requirement is to ingest into bronze.
> - **❌ Option C:** Auto Loader reads files in cloud object storage. An API is the wrong source type for it.
> - **✅ Option D:** Correct. Start at the most managed layer and drop down only when a requirement forces it. Salesforce has a managed connector.

---

### Practice Exam 1 — Q6 `[D2: Data Ingestion and Loading]`
A JDBC read from an Oracle database is configured with partitionColumn set to order_id, lowerBound 1000, upperBound 5000 and numPartitions 8. The source table holds order_ids from 1 to 900,000.  
An engineer expects roughly 4,000 rows to be returned and is surprised when all 900,000 arrive.  
**Why?**

- ✅ **<span style="color: #2e7d32;">A) lowerBound and upperBound set the partitioning stride only; they do not filter rows</span>**
- B) The bounds are ignored unless fetchSize is also set
- C) Oracle does not support partitioned JDBC reads, so the bounds were discarded
- D) numPartitions must equal 1 for bounds to be applied

> 🎯 **Deciding Clue:** A very common misreading. To filter, use a WHERE clause in the query or dbtable option.  
> 💡 **Answer:** **A**
> - **✅ Option A:** Correct. They determine how Spark splits the range across partitions. Every row is still returned.
> - **❌ Option B:** fetchSize controls how many rows are retrieved per round trip. It does not filter.
> - **❌ Option C:** Partitioned reads work against Oracle. The behaviour described is the documented one.
> - **❌ Option D:** Invented rule. numPartitions controls parallelism, not filtering.

---

### Practice Exam 1 — Q7 `[D2: Data Ingestion and Loading]`
A one-off migration must load 1,400 Parquet files from an archive location into a new bronze table. The schema is fixed and well known, the files will never change, and the team works mostly in SQL.  
An engineer proposes configuring an Auto Loader stream with a checkpoint and a schema location.  
**What is the better choice?**

- A) Auto Loader as proposed, because it is always the recommended ingestion method
- B) A Lakeflow Connect managed connector
- C) Lakehouse Federation over the archive location
- ✅ **<span style="color: #2e7d32;">D) COPY INTO, which suits thousands of files with a known schema and needs no checkpoint or schema location</span>**

> 🎯 **Deciding Clue:** Thousands of files, fixed schema, runs once. Auto Loader's machinery is for data that keeps arriving.  
> 💡 **Answer:** **D**
> - **❌ Option A:** Auto Loader suits continuous arrival at scale. Here it adds a checkpoint and schema location to maintain for a load that runs once.
> - **❌ Option B:** Managed connectors cover specific SaaS and database sources. This is a file load from object storage.
> - **❌ Option C:** Federation queries external databases in place. It is not a file ingestion mechanism.
> - **✅ Option D:** Correct. This is a bounded, one-off load. COPY INTO is idempotent by default and adds no ongoing state.

---

### Practice Exam 1 — Q8 `[D3: Data Transformation and Modeling]`
A silver build has run nightly for three years. It reads a text column called quantity and casts it to INT. Last week the platform team upgraded the job cluster from Databricks Runtime 15.4 LTS to 17.3 LTS.  
The job now fails with CAST_INVALID_INPUT. The upstream data has not changed.  
**What is the correct response?**

- ✅ **<span style="color: #2e7d32;">A) Recognise that those rows were previously becoming nulls silently, and use try_cast where null is the correct meaning</span>**
- B) Pin the job to Databricks Runtime 15.4 LTS permanently
- C) Set spark.sql.ansi.enabled to false permanently, restoring the previous behaviour
- D) Change the target column to DOUBLE, which accepts a wider range of values

> 🎯 **Deciding Clue:** 'The upstream data has not changed is the tell. The data was always like this; the default changed.  
> 💡 **Answer:** **A**
> - **✅ Option A:** Correct. ANSI mode is on by default from DBR 17. The errors are new information about data that was always bad.
> - **❌ Option B:** Freezes the platform to preserve a bug, forfeiting later improvements and security fixes.
> - **❌ Option C:** Restores the silent corruption that was happening for three years. Defensible as a temporary unblock, wrong as the fix.
> - **❌ Option D:** CAST_INVALID_INPUT means the text is not numeric at all. A wider numeric type parses it no better.

---

### Practice Exam 1 — Q9 `[D3: Data Transformation and Modeling]`
A silver orders table with 4.1 million rows is joined to a product_variants table on product_id using an inner join, to attach a variant description.  
The result has 6.8 million rows, and total order value calculated from it is around 66% higher than from orders alone.  
**What is the cause?**

- A) The join should have been a left join to preserve the correct count
- ✅ **<span style="color: #2e7d32;">B) Some products have several variants, so those orders are duplicated by the join</span>**
- C) Order value is being summed from both tables
- D) Null product_ids matched multiple variant rows

> 🎯 **Deciding Clue:** An inner join that grows the row count is the signature of fan-out. Inner joins normally shrink data.  
> 💡 **Answer:** **B**
> - **❌ Option A:** A left join keeps unmatched rows, which would produce even more rows. This is growth, not shrinkage.
> - **✅ Option B:** Correct. Fan-out. An inner join discards unmatched rows, so growth can only come from duplication on one side.
> - **❌ Option C:** A variants table would not carry order value, and a duplicated column raises an ambiguous reference rather than inflating a sum.
> - **❌ Option D:** Backwards. Null keys never match anything, so they would reduce the row count.

---

### Practice Exam 1 — Q10 `[D3: Data Transformation and Modeling]`
A silver customer table is built by deduplicating bronze on customer_id using dropDuplicates. Bronze holds several versions of some customers, because corrections arrive  
as new rows.  
Analysts report that a customer's marketing consent flag sometimes flips between runs, with no upstream change.  
**What is happening?**

- A) distinct should be used instead, as it is deterministic
- B) dropDuplicates keeps the first row encountered, so bronze must be sorted first
- ✅ **<span style="color: #2e7d32;">C) dropDuplicates on a subset keeps an arbitrary row per key, so a different version wins on different runs</span>**
- D) The consent flag is being rescued into _rescued_data on some runs

> 🎯 **Deciding Clue:** Same input, different output, is non-determinism. Something is choosing arbitrarily.  
> 💡 **Answer:** **C**
> - **❌ Option A:** distinct compares whole rows, so differing versions of a customer are all kept. It does not deduplicate on the key.
> - **❌ Option B:** There is no first-row guarantee, and sorting beforehand does not create one.
> - **✅ Option C:** Correct. There is no guarantee of first, newest or most complete. Use row_number over a window ordered by the update timestamp.
> - **❌ Option D:** Rescued data applies to schema evolution in Auto Loader, not to deduplication.

---

### Practice Exam 1 — Q11 `[D3: Data Transformation and Modeling]`
A materialised view aggregates a large managed silver table and refreshes hourly. Only about 0.2% of source rows change each hour, but each refresh consumes roughly the compute of a full rebuild.  
Task durations across the refresh are even, and no errors are reported.  
**What is the most likely cause?**

- A) Materialised views always fully recompute
- B) Hourly is too frequent; the refresh should be daily
- C) The refresh is being run with the FULL keyword by the scheduler
- ✅ **<span style="color: #2e7d32;">D) Row tracking is not enabled on the source table, so incremental refresh is not possible</span>**

> 🎯 **Deciding Clue:** The fallback is silent. An MV that cannot refresh incrementally does not fail — it recomputes and sends the bill.  
> 💡 **Answer:** **D**
> - **❌ Option A:** Incremental refresh is a documented materialised view feature. It simply has requirements.
> - **❌ Option B:** Changes how often you pay, not what each refresh costs, and it makes the data staler.
> - **❌ Option C:** Possible, and a SCHEDULE clause does not add FULL by default. Someone would have had to write it deliberately.
> - **✅ Option D:** Correct. Incremental refresh from Delta tables requires row tracking. Without it Spark falls back to a full recompute, silently.

---

### Practice Exam 1 — Q12 `[D3: Data Transformation and Modeling]`
A pipeline defines an expectation on a streaming table: CONSTRAINT positive_qty EXPECT (quantity > 0). It was deployed a month ago and the pipeline has run cleanly since.  
A downstream analyst reports negative quantities in the silver table. The pipeline's Data quality tab shows several hundred failing records per day.  
**What is happening?**

- ✅ **<span style="color: #2e7d32;">A) With no ON VIOLATION clause the action is warn, so invalid records are written to the target and only counted</span>**
- B) Expectations only apply to records that arrive after deployment
- C) The expectation syntax is invalid and is being ignored
- D) ON VIOLATION DROP ROW is the default and is failing to drop

> 🎯 **Deciding Clue:** The failing count in the UI is evidence the expectation works. Warn means observe, not enforce.  
> 💡 **Answer:** **A**
> - **✅ Option A:** Correct. Retaining invalid records is the documented default. The expectation is measuring, not enforcing.
> - **❌ Option B:** Would not explain several hundred currently failing records being written each day.
> - **❌ Option C:** The Data quality tab is reporting failing counts, which means it is being evaluated correctly.
> - **❌ Option D:** Drop is not the default. Warn is, and warn writes the record.

---

### Practice Exam 1 — Q13 `[D3: Data Transformation and Modeling]`
A job runs on a cluster with 320 total cores. Its longest stage shows exactly 200 tasks, and most executors sit idle throughout it. Task durations within that stage are even.  
An engineer sets spark.default.parallelism to 640 and re-runs. Nothing changes.  
**Why, and what should be changed?**

- A) AQE overrode the setting and coalesced back to 200
- B) The value must be a power of two, so 640 was rejected
- ✅ **<span style="color: #2e7d32;">C) spark.default.parallelism applies to RDD operations only; set spark.sql.shuffle.partitions instead</span>**
- D) The cluster needs more workers before extra parallelism can be used

> 🎯 **Deciding Clue:** Exactly 200 is a default showing through. A round, unchanging number in the Spark UI rarely means coincidence.  
> 💡 **Answer:** **C**
> - **❌ Option A:** AQE coalesces downwards from the configured value. It did not raise anything here, and 200 is the untouched default.
> - **❌ Option B:** Invented rule. Spark accepts arbitrary values.
> - **✅ Option C:** Correct. A DataFrame or SQL shuffle takes its partition count from spark.sql.shuffle.partitions. Exactly 200 tasks is that default showing through.
> - **❌ Option D:** 320 cores are already available and idle. Capacity is not the constraint.

---

### Practice Exam 1 — Q14 `[D4: Working with Lakeflow Jobs]`
A job has four tasks. Task A truncates and reloads a staging table. Tasks B and C read that staging table and write two different silver tables. Task D reads both silver tables.  
B declares a dependency on A. C declares none. D depends on B and C. Roughly once a fortnight, one silver table is short of rows.  
**What is wrong?**

- ✅ **<span style="color: #2e7d32;">A) C has no dependency on A, so it may read the staging table while A is still loading it</span>**
- B) D should depend only on B, since B already depends on A
- C) Task C needs a retry policy to handle the intermittent shortfall
- D) The staging table should be a view rather than a table

> 🎯 **Deciding Clue:** 'Roughly once a fortnight is the tell. A missing dependency fails on timing, not consistently.  
> 💡 **Answer:** **A**
> - **✅ Option A:** Correct. Undeclared means parallel. C starts alongside A and sometimes wins the race.
> - **❌ Option B:** Would let D run before C finishes, making things worse and more often.
> - **❌ Option C:** C is not failing. It succeeds with incomplete input, which retries cannot detect.
> - **❌ Option D:** Does not adaress the ordering. A view over data still being written has the same problem.

---

### Practice Exam 1 — Q15 `[D4: Working with Lakeflow Jobs]`
A job creates a temporary compute-heavy staging dataset, runs four analyses against it, then deletes it. The delete task depends on all four analyses.  
When any analysis fails, the staging dataset is left behind. Wnen somebody cancels the run, it is also left behind.  
**Which Run if condition should the delete task use?**

- A) All succeeded
- B) None failed
- ✅ **<span style="color: #2e7d32;">C) All done</span>**
- D) At least one failed

> 🎯 **Deciding Clue:** Cleanup should not depend on the outcome of the work it is cleaning up after. All done also covers cancellation.  
> 💡 **Answer:** **C**
> - **❌ Option A:** The current behaviour and the cause of the problem. When an analysis fails, the condition is unmet and the delete never runs.
> - **❌ Option B:** Still requires that nothing failed, so it behaves like the current setting in exactly the case that matters.
> - **✅ Option C:** Correct. It runs once every dependency has finished, whatever the outcome, and cancellation is covered too.
> - **❌ Option D:** Inverts the problem: the dataset would be deleted only when something failed, and left behind on every successful run.

---

### Practice Exam 1 — Q16 `[D4: Working with Lakeflow Jobs]`
An ingestion job writes a silver table and normally finishes by 03:40. A downstream aggregation job is scheduled at 04:15. Once or twice a month the ingestion overruns and the aggregation reads yesterday's data, producing wrong figures with no error.  
Both tables are Unity Catalog managed tables in the same catalog.  
**What is the best fix?**

- A) Move the aggregation schedule to 05:30 for more margin
- ✅ **<span style="color: #2e7d32;">B) Use a table update trigger on the silver table so the aggregation starts when it is written</span>**
- C) Add a retry policy to the aggregation job
- D) Set maximum concurrent runs on the aggregation job tol

> 🎯 **Deciding Clue:** A dependency encoded as two cron expressions is a dependency expressed as a hope.  
> 💡 **Answer:** **B**
> - **❌ Option A:** A bigger guess is still a guess. It delays the data every day to protect against a monthly event, and will eventually overrun again.
> - **✅ Option B:** Correct. The dependency becomes explicit rather than being encoded as two cron times 35 minutes apart.
> - **❌ Option C:** The aggregation is not failing. It succeeds and produces wrong figures, which retries cannot detect.
> - **❌ Option D:** Governs overlapping runs of the same job. It says nothing about whether upstream data is ready.

---

### Practice Exam 1 — Q17 `[D4: Working with Lakeflow Jobs]`
A job takes a parameter called environment, defaulting to dev. The team relies on that default so that only their deployment pipeline, which passes prod explicitly, can write to production.  
An analyst who needs to re-run failed jobs has been granted CAN MANAGE RUN.  
**What risk does this create?**

- A) None; the analyst cannot change parameters with CAN MANAGE RUN
- B) The analyst becomes the run-as identity, gaining the job's data access
- C) The analyst could change the job's schedule and cause unexpected runs
- ✅ **<span style="color: #2e7d32;">D) The analyst can override the parameter on a manual run; a default parameter value is not a security control</span>**

> 🎯 **Deciding Clue:** The team built a security control out of a convenience feature. Defaults exist so a job runs sensibly, not to stop anyone changing them.  
> 💡 **Answer:** **D**
> - **❌ Option A:** CAN MANAGE RUN or higher can override parameter values for a manual run, which is documented behaviour.
> - **❌ Option B:** The run-as identity is a separate setting and is not changed by who triggers a run.
> - **❌ Option C:** Changing configuration requires CAN MANAGE. CAN MANAGE RUN allows triggering, stopping and restarting.
> - **✅ Option D:** Correct. The only protection is restricting who holds CAN MANAGE RUN on the job.

---

### Practice Exam 1 — Q18 `[D5: Implementing CI/CD]`
A team keeps all pipeline notebooks in a Git folder. They promote to production by pointing a production-workspace Git folder at main, and syncing after each merge.  
They now need production jobs to use a different catalog, larger clusters and a nightly schedule that development does not have.  
**What should they move to?**

- A) Environment-detection logic inside each notebook
- B) A separate Git repository per environment
- C) A separate branch per environment, each with its own hard-coded settings
- ✅ **<span style="color: #2e7d32;">D) Declarative Automation Bundles, which package jobs and configuration with the code and support per-target variables</span>**

> 🎯 **Deciding Clue:** Git folders are a development tool, not a deployment mechanism. They version code and nothing around it.  
> 💡 **Answer:** **D**
> - **❌ Option A:** Scatters configuration across notebooks, and cannot set cluster size or a job schedule, which live outside the notebook.
> - **❌ Option B:** The same divergence problem with more ceremony. The code is identical; only the configuration differs.
> - **❌ Option C:** Guarantees divergence. Branches never merged arift apart, and every fix must be cherry-picked into each.
> - **✅ Option D:** Correct. Bundles version the project rather than only the code, with targets and overrides for each environment.

---

### Practice Exam 1 — Q19 `[D5: Implementing CI/CD]`
A release engineer runs databricks bundle deploy -t prod from a hotfix branch. The deployment fails, reporting that the current Git branch does not match the branch specified in the target.  
A colleague suggests adding --force to the pipeline's production deploy step so this can never block a release again.  
**What should the team do?**

- A) Remove the git property from the production target
- ✅ **<span style="color: #2e7d32;">B) Merge the hotfix to main and deploy from there, keeping the branch validation</span>**
- C) Add --force permanently, since urgent fixes should never be blocked
- D) Point the production target's branch at the hotfix branch

> 🎯 **Deciding Clue:** Urgency is the argument every safety check eventually faces. The question is whether the check was wrong, and here it was right.  
> 💡 **Answer:** **B**
> - **❌ Option A:** Removes the check silently rather than overriding it, which is worse because nobody notices afterwards.
> - **✅ Option B:** Correct. The check exists to stop production being deployed from a branch that has not been reviewed or merged.
> - **❌ Option C:** Turns a safety check into decoration. It still runs, still reports, and can no longer stop anything.
> - **❌ Option D:** Production would then track a temporary branch, whose deletion leaves production's declared source non-existent.

---

### Practice Exam 1 — Q20 `[D5: Implementing CI/CD]`
A GitHub Actions workflow deploys a bundle to production. It authenticates using a personal access token generated from the lead engineer's account and stored as a repository secret.  
The team asks whether this is the right long-term arrangement.  
**What should they change it to?**

- A) Store the token in a Databricks secret scope instead of a repository secret
- B) OAuth U2M, so the workflow logs in interactively at deploy time
- ✅ **<span style="color: #2e7d32;">C) OAuth M2M with a dedicated service principal, supplied to the workflow as environment variables</span>**
- D) Nothing; a PAT in a repository secret is the current recommendation

> 🎯 **Deciding Clue:** Two problems, not one: the method is now labelled legacy, and the identity is an individual.  
> 💡 **Answer:** **C**
> - **❌ Option A:** The runner needs credentials before it can reach Databricks, so the scope cannot be read yet. It also keeps the person-owned token.
> - **❌ Option B:** U2M requires a browser sign-in. There is nobody in a CI runner to complete it.
> - **✅ Option C:** Correct. No interactive sign-in, short-lived tokens, and production deployment belongs to a service principal rather than a person.
> - **❌ Option D:** It works, and it ties production deployment to one person's account and uses the method Databricks now label: legacy.

---

### Practice Exam 1 — Q21 `[D6: Troubleshooting, Monitoring and Optimisation]`
A job's longest stage takes 52 minutes across 400 tasks. Summary Metrics show a median task duration of 31 seconds, a 75th percentile of 38 seconds, and a maximum of 47 minutes.  
No spill statistics appear on the stage page.  
**What is the bottleneck, and what should be tried first?**

- A) Insufficient memory; move to a memory-optimised node type
- ✅ **<span style="color: #2e7d32;">B) Data skew; confirm AQE skew join handling is active before writing any salting logic</span>**
- C) Under-parallelism; raise spark.sql.shuffle.partitions
- D) The cluster is undersized; add executors so the slow task finishes faster

> 🎯 **Deciding Clue:** Databricks' own threshold: if Max duration is 50% more than the 75th percentile, suspect skew. Here it is roughly 74 times.  
> 💡 **Answer:** **B**
> - **❌ Option A:** The scenario states no spill, which is the symptom memory pressure produces.
> - **✅ Option B:** Correct. 47 minutes against a 38-second 75th percentile is vastly past the 50% threshold. AQE splits skewed partitions at runtime and is on by default.
> - **❌ Option C:** 400 tasks with 399 finishing in seconds is not an under-parallelism problem, and more partitions do not split one hot key.
> - **❌ Option D:** Executors are idle, not struggling. One task holds the stage open while the rest have nothing to do.

---

### Practice Exam 1 — Q22 `[D6: Troubleshooting, Monitoring and Optimisation]`
A nightly job fails with an out-of-memory error. The team doubles worker memory twice, at considerable cost, and it still fails. Reading the stack trace properly, they find it names the driver.  
The job ends by collecting the result to build a formatted report.  
**What should they do?**

- ✅ **<span style="color: #2e7d32;">A) The failure is on the driver; aggregate to report size before collecting, or write the file without collecting</span>**
- B) Continue increasing worker memory until it succeeds
- C) Enable AQE to handle the skew causing the failure
- D) Raise spark.sql.shuffle.partitions to reduce partition size

> 🎯 **Deciding Clue:** Two failed doublings were already the answer. If more executor memory does not help, the executors were never the problem.  
> 💡 **Answer:** **A**
> - **✅ Option A:** Correct. collect and toPandas pull the whole result to a single machine. The driver does not process partitions.
> - **❌ Option B:** Two doublings have already failed, which is the evidence that workers are not the constraint.
> - **❌ Option C:** AQE optimises distributed execution. It has no effect on a single-machine collection to the driver.
> - **❌ Option D:** Shuffle partitions govern executor-side partition size. The driver does not process partitions.

---

### Practice Exam 1 — Q23 `[D7: Governance and Security]`
A team drops nine tables during a schema clean-up. Two turn out to be needed. One is restored in minutes by running CREATE TABLE against its original storage path. The other cannot be restored that way.  
Both were created by the same engineer, in the same schema, on the same day.  
**What is the difference between them?**

- ✅ **<span style="color: #2e7d32;">A) The restorable one was external, so DROP removed only its metadata; the other was managed and its files were deleted</span>**
- B) DROP behaves differently depending on how recently a table was queried
- C) The restorable one had been backed up and the other had not
- D) The unrestorable one had predictive optimisation enabled, which vacuumed its files

> 🎯 **Deciding Clue:** The recovery method is the evidence. Pointing CREATE TABLE at a path only works if the files survived the DROP.  
> 💡 **Answer:** **A**
> - **✅ Option A:** Correct. Pointing CREATE TABLE at the original path only works if the files are still there, which is external behaviour.
> - **❌ Option B:** Invented behaviour. DROP does not consider query history.
> - **❌ Option C:** The described recovery was recreating a table over an existing path, not restoring from a backup.
> - **❌ Option D:** VACUUM removes files not referenced by any table version, on an existing table. DROP deleted these.

---

### Practice Exam 1 — Q24 `[D7: Governance and Security]`
A new analyst is added to the reporting group, which holds SELECT on twelve tables in the finance catalog. SHOW GRANTS confirms the grants and names her group correctly.  
Every query she runs fails with a permissions error. Colleagues in the same group query the same tables without difficulty.  
**What is the most likely explanation?**

- ✅ **<span style="color: #2e7d32;">A) She lacks USE CATALOG on finance or USE SCHEMA on the schema, which her colleagues hold via another group</span>**
- B) She needs ALL PRIVILEGES on the tables rather than SELECT
- C) Grants take up to 24 hours to propagate to new group members
- D) A DENY on the catalog is overriding her SELECT

> 🎯 **Deciding Clue:** Same group, same grant, different outcome. The difference must come from a privilege held outside that group.  
> 💡 **Answer:** **A**
> - **✅ Option A:** Correct. Reaching a table requires traversal privileges as well as SELECT. Same group, same grant, different outcome means something held elsewhere.
> - **❌ Option B:** SELECT is the correct privilege for reading. ALL PRIVILEGES is far broader and still would not supply traversal on its own
> - **❌ Option C:** Invented delay, and it would not explain colleagues succeeding right now.
> - **❌ Option D:** Unity Catalog does not support DENY. Its model is least privilege: ungranted is implicitly denied.

---

### Practice Exam 1 — Q25 `[D7: Governance and Security]`
A governance team tags every table in a catalog with pii:true, then creates an ABAC column mask policy on that catalog using MATCH COLUMNS has_tag_value('pii','true').  
The policy is created without error and SHOW POLICIES confirms it. Nothing is masked for anyone.  
**Why?**

- A) A WHEN clause is required for a column mask policy to take effect
- B) The policy must be attached to each table individually
- ✅ **<span style="color: #2e7d32;">C) The tags were applied to tables; column tags do not inherit from the parent table and must be applied directly</span>**
- D) has_tag_value is not supported inside MATCH COLUMNS

> 🎯 **Deciding Clue:** The policy is correct and matches nothing. MATCH COLUMNS looks at column tags, and only tables were tagged.  
> 💡 **Answer:** **C**
> - **❌ Option A:** WHEN is optional. It narrows which securables match; omitting it considers all of them.
> - **❌ Option B:** Catalog-level attachment is normal and intended. Scope is not the problem.
> - **✅ Option C:** Correct. Tag inheritance can be overridden at every level except columns. MATCH COLUMNS finds no column tags, so nothing matches.
> - **❌ Option D:** has_tag and has_tag_value are the only two functions supported in policy conditions, and both work there.

---

## 📘 Practice Exam 2 (25 Questions)

### Practice Exam 2 — Q1 `[D1: Databricks Intelligence Platform]`
A data science team needs a cluster running Databricks Runtime for Machine Learning, with GPU instances, to train a model. They also want Unity Catalog governance on the data they read.  
A platform engineer configures the cluster with standard access mode and the team reports that it will not start with the ML runtime.  
**What is required?**

- A) Standard access mode with the ML libraries installed manually
- ✅ **<span style="color: #2e7d32;">B) Dedicated access mode, which is required for Runtime ML, GPU workloads, the RDD API and R</span>**
- C) A serverless SQL warehouse, which supports GPU workloads
- D) No isolation shared access mode, which supports all runtimes

> 🎯 **Deciding Clue:** Four workloads need dedicated: Runtime ML, GPU, the RDD API and R. Dedicated still supports Unity Catalog.  
> 💡 **Answer:** **B**
> - **❌ Option A:** The requirement is the ML runtime itself, not a set of libraries. Access mode is what blocks it.
> - **✅ Option B:** Correct. Dedicated was formerly called single user, and it is the mode those workloads require.
> - **❌ Option C:** SQL warehouses run SQL. They do not run training workloads or GPU instances.
> - **❌ Option D:** It bypasses Unity Catalog entirely, so the governance requirement is lost. It is also legacy.

---

### Practice Exam 2 — Q2 `[D2: Data Ingestion and Loading]`
A COPY INTO job loads CSV files from a supplier. Some files carry an extra column that others do not. The load fails on schema mismatch between the source files themselves.  
An engineer adds mergeSchema to COPY_OPTIONS. The same failure occurs.  
**What is wrong?**

- A) mergeSchema is not supported by COPY INTO at all
- B) COPY INTO cannot load CSV files with differing schemas under any configuration
- C) The FILES clause must be used instead of PATTERN when schemas differ
- ✅ **<span style="color: #2e7d32;">D) mergeSchema in COPY_OPTIONS evolves the target table; reconciling differing source files needs it in FORMAT_OPTIONS</span>**

> 🎯 **Deciding Clue:** One option name, two blocks, two jobs. FORMAT_OPTIONS reconciles source files; COPY_OPTIONS evolves the target.  
> 💡 **Answer:** **D**
> - **❌ Option A:** folme}II It is supported, in both option blocks. Which block you put it in determines what it reconciles.
> - **❌ Option B:** It can, with FORMAT_OPTIONS mergeSchema, which is exactly the fix.
> - **❌ Option C:** FILES and PATTERN control which files are selected, not how their schemas are reconciled.
> - **✅ Option D:** Correct. The same option name appears in both blocks and does two different jobs.

---

### Practice Exam 2 — Q3 `[D2: Data Ingestion and Loading]`
A team runs two Auto Loader streams, one over an orders directory and one over a payments directory. To simplify configuration they point both at the same checkpoint location.  
Both streams run without error. Weeks later, reconciliation shows that a substantial number of files from both sources were never processed.  
**What happened?**

- A) Auto Loader cannot read two directories in the same workspace concurrently
- ✅ **<span style="color: #2e7d32;">B) Each source location requires its own checkpoint; sharing one causes silent data loss</span>**
- C) The schema location must also be shared for the checkpoint to work
- D) The streams need cloudFiles.includeExistingFiles set to true

> 🎯 **Deciding Clue:** No error is raised, which is what makes it dangerous. The checkpoint is progress state, and it is per stream.  
> 💡 **Answer:** **B**
> - **❌ Option A:** It can. Many concurrent streams are normal; each simply needs its own checkpoint.
> - **✅ Option B:** Correct. The checkpoint records processing progress, so two streams sharing it overwrite each other's position.
> - **❌ Option C:** Sharing more state makes the problem worse. Both must be per stream.
> - **❌ Option D:** That option controls whether pre-existing files are processed on first start. It does not fix a shared checkpoint.

---

### Practice Exam 2 — Q4 `[D2: Data Ingestion and Loading]`
A regulated ingestion stream must never write a record whose schema it does not fully understand. If an unexpected column appears, processing must stop and stay stopped until an engineer has reviewed and approved the change.  
The team is choosing an Auto Loader schema evolution mode.  
**Which mode fits?**

- A) rescue, which captures unexpected columns without failing
- B) none, which ignores new columns entirely
- ✅ **<span style="color: #2e7d32;">C) failOnNewColumns, which fails and will not restart until the schema is updated or the file removed</span>**
- D) addNewColumns, which fails the stream and then resumes on restart

> 🎯 **Deciding Clue:** 'Stop and stay stopped' is the deciding phrase. addNewColumns stops and then starts again by itself.  
> 💡 **Answer:** **C**
> - **❌ Option A:** The stream never stops, so records with unreviewed schemas are written. Wrong for this requirement.
> - **❌ Option B:** Processing continues and the new column is silently discarded. The opposite of what is required.
> - **✅ Option C:** Correct. It is the only mode that stops and stays stopped, which is what the review requirement demands.
> - **❌ Option D:** It resumes automatically on restart, so processing continues without anybody approving the change.

---

### Practice Exam 2 — Q5 `[D2: Data Ingestion and Loading]`
A team lands deeply nested JSON in a VARIANT column, which works well. They then try to improve query performance by adding the VARIANT column as a clustering key on the table.  
The statement is rejected.  
**Why, and what should they do?**

- A) VARIANT requires liquid clustering to be disabled on the table
- B) Clustering keys must be declared at table creation and cannot be added later
- C) The VARIANT column must be cast to STRING before clustering
- ✅ **<span style="color: #2e7d32;">D) VARIANT columns cannot be clustering keys, partition columns or Z-order keys; extract frequently queried fields into typed columns</span>**

> 🎯 **Deciding Clue:** VARIANT also cannot be used for comparisons, grouping, ordering or set operations. Extract what you query often.  
> 💡 **Answer:** **D**
> - **❌ Option A:** Liquid clustering works on the table. The restriction is on VARIANT columns being used as keys.
> - **❌ Option B:** Liquid clustering keys can be changed without rewriting the table. That is one of its main advantages.
> - **❌ Option C:** That discards the structure VARIANT exists to preserve, and reintroduces JSON string parsing.
> - **✅ Option D:** Correct. The documented pattern is to extract hot fields alongside the VARIANT, keeping both.

---

### Practice Exam 2 — Q6 `[D2: Data Ingestion and Loading]`
A silver build explodes an order_lines array from a bronze orders table, producing one row per line item. Reconciliation shows the line item count is correct, but 3% of orders have disappeared entirely.  
Those orders are ones placed with no line items, where the array is empty.  
**What should be changed?**

- ✅ **<span style="color: #2e7d32;">A) Use explode_outer, which keeps rows whose array is empty or null</span>**
- B) Filter out empty arrays before exploding so the count reconciles
- C) Use a left join back to bronze after exploding
- D) Use posexplode, which returns the position as well as the value

> 🎯 **Deciding Clue:** Explode changes the grain and silently drops empty arrays. That is a documented behaviour, not a bug.  
> 💡 **Answer:** **A**
> - **✅ Option A:** Correct. explode silently drops those rows; explode_outer keeps them with null in the exploded column.
> - **❌ Option B:** That removes the rows deliberately, which is the current behaviour. The requirement is to keep them.
> - **❌ Option C:** It would restore the rows and is far more work than changing one function name.
> - **❌ Option D:** posexplode adds position information. It drops empty arrays just as explode does.

---

### Practice Exam 2 — Q7 `[D2: Data Ingestion and Loading]`
A team is designing bronze. To save storage they propose deduplicating, dropping malformed records and standardising timestamps as the data is written into bronze.  
A colleague objects.  
**What is the strongest objection?**

- A) Deduplication is computationally expensive and would slow ingestion
- B) Bronze tables cannot have transformations applied to them
- C) Storage is cheap, so the saving is not worth pursuing
- ✅ **<span style="color: #2e7d32;">D) Bronze should be append-only and hold data as it arrived, so that silver can be rebuilt when the cleaning logic is found to be wrong</span>**

> 🎯 **Deciding Clue:** Every cleaning decision is a decision that might be wrong. Bronze is what lets you make it again.  
> 💡 **Answer:** **D**
> - **❌ Option A:** It costs something, and cost is not the reason. The reason is losing the ability to reprocess.
> - **❌ Option B:** There is no such restriction. It is a design convention, and a well-motivated one.
> - **❌ Option C:** True and beside the point. The objection is about reprocessing, not economics.
> - **✅ Option D:** Correct. Cleaning on the way in destroys the original, and the original is what makes reprocessing possible.

---

### Practice Exam 2 — Q8 `[D3: Data Transformation and Modeling]`
A DataFrame with columns (txn_id, merchant_ref, terminal_ref) is written into an existing table whose columns are (txn_id, terminal_ref, merchant_ref). All three columns are strings.  
The write succeeds with no error. Two months later, fraud analysis is producing nonsense because merchant and terminal references are transposed.  
**What was used, and what should have been?**

- ✅ **<span style="color: #2e7d32;">A) insertiInto was used; saveAsTable matches by name and would have aligned them</span>**
- B) append mode was used; overwrite would have corrected the ordering
- C) saveAsTable was used; insertinto matches by name
- D) The table schema must be altered to match the DataFrame's column order

> 🎯 **Deciding Clue:** 'All three are strings' is doing the work. A type mismatch would have failed the write immediately.  
> 💡 **Answer:** **A**
> - **✅ Option A:** Correct. insertInto matches by position, and three string columns meant no type error surfaced.
> - **❌ Option B:** Write mode governs what happens to existing rows, not how columns are matched.
> - **❌ Option C:** The pair stated backwards. saveAsTable matches by name; insertinto matches by position.
> - **❌ Option D:** Reordering a table to suit one writer is fragile. Matching by name solves it properly.

---

### Practice Exam 2 — Q9 `[D3: Data Transformation and Modeling]`
A team migrates a SQL pipeline to PySpark. The original combined four regional tables with UNION. The engineer translates it as df_a.union(df_b).union(df_c).union(df_d).  
The PySpark output has more rows than the SQL version. A small number of customers trade in two regions and appear in two source tables.  
**What is the fix?**

- A) Use unionByName(), which removes duplicate rows
- ✅ **<span style="color: #2e7d32;">B) DataFrame union() does not deduplicate; append.distinct() to match SQL UNION</span>**
- C) Deduplicate each regional table before combining them
- D) Use unionAll(), which deduplicates correctly

> 🎯 **Deciding Clue:** SQL UNION deduplicates. The DataFrame method does not, and neither does unionAll.  
> 💡 **Answer:** **B**
> - **❌ Option A:** unionByName changes how columns are matched, from position to name. It says nothing about duplicates.
> - **✅ Option B:** Correct. The docs state it performs the union with no automatic deduplication.
> - **❌ Option C:** The duplicates are across sources, not within them. Each table is internally correct.
> - **❌ Option D:** unionAll is an alias for union. Identical behaviour, so this changes nothing at all.

---

### Practice Exam 2 — Q10 `[D3: Data Transformation and Modeling]`
A report should list every customer whose total spend across the year exceeds fifty thousand. An engineer filters where amount is greater than fifty thousand, then groups by customer, then sums.  
The report returns very few customers, and their totals are far below their real annual spend  
**What is wrong?**

- A) The comparison should be greater than or equal to
- B) sum ignores nulls, so some amounts were excluded
- ✅ **<span style="color: #2e7d32;">C) The filter runs before the grouping, so only individual transactions over fifty thousand survive to be summed</span>**
- D) The grouping should have been a window function

> 🎯 **Deciding Clue:** Two symptoms together: too few customers AND wrong totals. Filtering after grouping would change only the first.  
> 💡 **Answer:** **C**
> - **❌ Option A:** A boundary difference would change the result by a handful of customers, not produce systematically low totals.
> - **❌ Option B:** True of sum, and it would not produce this pattern, nor explain the missing customers.
> - **✅ Option C:** Correct. Filtering first changes which rows are aggregated, so both the customer list and the totals are wrong.
> - **❌ Option D:** A window keeps every row, which is not what a customer-level report wants. The filter's position is the problem.

---

### Practice Exam 2 — Q11 `[D3: Data Transformation and Modeling]`
A team ingests events from a Kafka topic that retains messages for three days. They want a gold object holding a running total per product, covering the last eighteen months.  
An engineer proposes a materialised view defined directly over the Kafka source, refreshed every fifteen minutes.  
**What is wrong with the proposal?**

- A) Materialised views cannot compute running totals
- B) Materialised views cannot be refreshed more often than hourly
- C) Fifteen minutes is too slow for clickstream data; it needs continuous processing
- ✅ **<span style="color: #2e7d32;">D) A materialised view may recompute from source, and Kafka retains only three days, so older history would be lost</span>**

> 🎯 **Deciding Clue:** It would appear to work for three days, then silently lose everything older on the first full recompute.  
> 💡 **Answer:** **D**
> - **❌ Option A:** Aggregation is one of the main reasons to use one.
> - **❌ Option B:** Invented limit. The refresh schedule is configurable.
> - **❌ Option C:** Latency was never stated as a requirement. The problem is data loss, not freshness.
> - **✅ Option D:** Correct. Databricks documents this: do not define a materialised view against a source where records should only be processed once.

---

### Practice Exam 2 — Q12 `[D3: Data Transformation and Modeling]`
A regulated silver table must never contain a row with a null policy_number. It is currently written by one Lakeflow pipeline that has an expectation with ON VIOLATION FAIL UPDATE.  
The platform team is concerned that another team may later write to this table from a notebook, bypassing the pipeline.  
**What should they add?**

- ✅ **<span style="color: #2e7d32;">A) A NOT NULL constraint on the table, which Delta enforces against every writer</span>**
- B) A scheduled query that checks for nulls and alerts the team
- C) A second expectation with ON VIOLATION DROP ROW as a fallback
- D) Revoke MODIFY on the table from everyone except the pipeline's service principal

> 🎯 **Deciding Clue:** 'Regardless of the writer' points at the table, not at any pipeline filling it.  
> 💡 **Answer:** **A**
> - **✅ Option A:** Correct. A constraint is a property of the table, enforced at write time regardless of which tool performs the write.
> - **❌ Option B:** Detection after the fact. The requirement is that the row must never exist.
> - **❌ Option C:** Expectations only run inside the pipeline. Two of them protect the same single path.
> - **❌ Option D:** Reasonable defence in depth, and it does not prevent the pipeline''s own identity writing a null.

---

### Practice Exam 2 — Q13 `[D4: Working with Lakeflow Jobs]`
A platform team reviews the previous week's job runs by filtering the Runs tab to Failed. Nothing appears and they report a clean week.  
An analyst separately reports that a reconciliation table has been missing two regions since Tuesday. The loading job shows Succeeded with failures on every run since then.  
**What is happening?**

- A) The analyst is looking at a different job from the one the team reviewed
- B) The job status is incorrect and should be raised with support
- ✅ **<span style="color: #2e7d32;">C) Succeeded with failures means some tasks failed but all leaf tasks succeeded; a Failed filter does not show it</span>**
- D) The runs are older than the 60-day retention window and have been removed

> 🎯 **Deciding Clue:** The filter created the blind spot, not the platform. Job status is determined by leaf tasks.  
> 💡 **Answer:** **C**
> - **❌ Option A:** The scenario states the loading job's status directly.
> - **❌ Option B:** It is exactly correct. Job outcome comes from leaf tasks, and the leaf tasks succeeded.
> - **✅ Option C:** Correct. It is a distinct outcome, and filtering by Failed hides every handled failure in the estate.
> - **❌ Option D:** They are from this week, and their status is visible, so they are plainly still in history.

---

### Practice Exam 2 — Q14 `[D4: Working with Lakeflow Jobs]`
A job's fourth task appends the day's records to a fact table. One night it fails part way through, having written roughly 70% of the batch. An engineer uses Repair run, which succeeds.  
The next morning the fact table holds about 170% of the expected rows for that date.  
**What happened?**

- ✅ **<span style="color: #2e7d32;">A) Repair re-runs each unsuccessful task from the beginning, and because the task appends, the partial output was duplicated</span>**
- B) Repair re-ran every task in the job, including the successful ones
- C) A retry policy fired concurrently with the repair, running the task twice
- D) Delta failed to roll back the partial write, which is a known defect

> 🎯 **Deciding Clue:** 70% written, then 100% written again, gives 170%. The arithmetic identifies the cause.  
> 💡 **Answer:** **A**
> - **✅ Option A:** Correct. Lakeflow Jobs does not make tasks idempotent, so a partial append is added to twice.
> - **❌ Option B:** The opposite of what repair does. Successful tasks and their dependents are deliberately not re-run.
> - **❌ Option C:** Invents a concurrent execution. 170% matches one partial write plus one full write.
> - **❌ Option D:** Delta writes are atomic per write. Batches that committed before the failure are correctly committed.

---

### Practice Exam 2 — Q15 `[D4: Working with Lakeflow Jobs]`
A partner delivers around 300 small files in a burst lasting about five minutes, three times a day. A file arrival trigger is configured on the volume with no advanced options set.  
The job runs close to 300 times per delivery, mostly against partial data, and compute cost has become the team's largest line item.  
**What should be configured?**

- A) Minimum time between triggers, set to a few minutes
- B) Switch to a scheduled trigger three times a day
- ✅ **<span style="color: #2e7d32;">C) Wait after last change, set longer than the gap between files within a burst</span>**
- D) Maximum concurrent runs, set to 1

> 🎯 **Deciding Clue:** Two symptoms: too many runs, and partial data. A cooldown addresses the first only; debouncing addresses both.  
> 💡 **Answer:** **C**
> - **❌ Option A:** A cooldown caps how often runs start, which helps cost. Runs would still fire against partial data.
> - **❌ Option B:** Abandons the data-driven approach and reintroduces the margin problem, assuming punctual deliveries.
> - **✅ Option C:** Correct. Debouncing waits for quiet, and each new file resets the timer, so one run fires after the whole burst lands.
> - **❌ Option D:** Already the default. It prevents overlapping runs, not repeated ones, so 300 runs would simply queue.

---

### Practice Exam 2 — Q16 `[D4: Working with Lakeflow Jobs]`
A Lakeflow declarative pipeline runs in continuous mode, ingesting from a message bus. A team wants a notebook task to run after the pipeline finishes processing each batch.  
They configure a job with a pipeline task pointing at that pipeline, then a notebook task depending on it.  
**What is the problem?**

- A) A notebook task cannot depend on a pipeline task
- ✅ **<span style="color: #2e7d32;">B) Continuous pipelines are not supported as job tasks; the pipeline must be triggered</span>**
- C) The pipeline task must be the last task in the job
- D) The notebook task needs Run if set to All done

> 🎯 **Deciding Clue:** A continuous pipeline never completes, so there is no completion event for a downstream task to wait on.  
> 💡 **Answer:** **B**
> - **❌ Option A:** It can. Any task may depend on any other; that is what the DAG is for.
> - **✅ Option B:** Correct. A continuous pipeline is already running, so there is nothing to trigger and no completion to wait on.
> - **❌ Option C:** Invented ordering rule. Task order comes entirely from declared dependencies.
> - **❌ Option D:** Run if governs behaviour once dependencies finish. A continuous pipeline never finishes.

---

### Practice Exam 2 — Q17 `[D5: Implementing CI/CD]`
An engineer hard-codes a storage account key into a notebook while debugging and pushes it to the team's repository. She notices an hour later.  
She removes the key, commits again with the message 'remove key', pushes, and reports the issue resolved.  
**Is it resolved?**

- A) Yes; the current version of the file no longer contains the key
- B) Yes, provided the repository is private
- C) No; she should delete the notebook from the repository instead
- ✅ **<span style="color: #2e7d32;">D) No; the key remains in the commit history and must be rotated. Rewriting history is a separate question.</span>**

> 🎯 **Deciding Clue:** Git stores history, not just current state. Rotate first; history rewriting is legitimate and secondary.  
> 💡 **Answer:** **D**
> - **❌ Option A:** Git stores history. The previous commit still contains the key and is readable by anyone with access.
> - **❌ Option B:** Private limits who can read it and does not un-expose it. Everyone with access, now or later, can read that commit.
> - **❌ Option C:** Deleting a file removes it from the current version and not from history. Same mistake, more disruption.
> - **✅ Option D:** Correct. The credential is compromised the moment it is pushed, and rotation is the only action that invalidates it.

---

### Practice Exam 2 — Q18 `[D5: Implementing CI/CD]`
Five engineers share a development workspace and each deploys the same bundle from their own branch to test changes. The target is configured with mode: production, chosen because it sounded more rigorous.  
They keep overwriting each other's jobs, and whoever deployed most recently owns every job in the workspace.  
**What should they change?**

- A) Give each engineer their own workspace
- B) Have one engineer deploy on behalf of the others
- C) Add a variable for the job name and have each engineer override it
- ✅ **<span style="color: #2e7d32;">D) Set mode: development on that target, which prefixes resource names with the deploying user</span>**

> 🎯 **Deciding Clue:** Modes are not a quality dial. They select behaviours suited to a purpose, and prefixing is development mode's.  
> 💡 **Answer:** **D**
> - **❌ Option A:** Would work, at considerable cost and administration, when a feature exists that solves it without either.
> - **❌ Option B:** Solves collisions by removing the ability to test independently, which is what a dev environment is for.
> - **❌ Option C:** Reimplements development mode by hand, and depends on every engineer setting it correctly every time.
> - **✅ Option D:** Correct. Development mode prefixes resources not deployed as files or notebooks, so five engineers get five sets of jobs.

---

### Practice Exam 2 — Q19 `[D5: Implementing CI/CD]`
A bundle deploys correctly from an engineer's laptop with databricks bundle deploy -t dev. The same command in a CI job fails immediately, reporting that the CLI is not configured.  
The CI secret store holds a valid service principal client id and client secret.  
**What is missing?**

- A) The CI runner needs the Databricks CLI reinstalled
- ✅ **<span style="color: #2e7d32;">B) The credentials are in the secret store but are not exposed as environment variables for the step</span>**
- C) The bundle needs a profile name added to the target definition
- D) The service principal has not been granted CAN MANAGE on the bundle

> 🎯 **Deciding Clue:** 'Works on my laptop' is the clue. The laptop has a.databrickscfg; a container created 30 seconds ago has nothing.  
> 💡 **Answer:** **B**
> - **❌ Option A:** The CLI ran and produced a configuration error, so it is installed and executing.
> - **✅ Option B:** Correct. A fresh CI container has no.databrickscfg, and environment variables take precedence for OAuth M2M.
> - **❌ Option C:** A profile name refers to an entry in.databrickscfg, and the runner has no such file.
> - **❌ Option D:** A permissions problem produces an authorisation error, not 'not configured

---

### Practice Exam 2 — Q20 `[D6: Troubleshooting, Monitoring and Optimisation]`
A stage takes 38 minutes across 200 tasks. Summary Metrics show a median task duration of 10.2 minutes, a 75th percentile of 10.9 minutes, and a maximum of 11.4 minutes.  
The cluster has 24 cores. No spill is reported.  
**What is the bottleneck?**

- A) Too many shuffle partitions, creating scheduling overhead
- B) Memory pressure, indicated by the long task durations
- ✅ **<span style="color: #2e7d32;">C) Not skew; the distribution is even and 200 tasks on 24 cores means the cluster is under-resourced for the work</span>**
- D) Data skew, since the maximum exceeds the median

> 🎯 **Deciding Clue:** A few slow tasks is skew. All tasks slow is not, and the fixes point in opposite directions.  
> 💡 **Answer:** **C**
> - **❌ Option A:** Excessive partitions produce many tiny tasks. These take over ten minutes each, the opposite symptom.
> - **❌ Option B:** Memory pressure shows as spill or GC time, and the scenario states there is no spill.
> - **✅ Option C:** Correct. Every task is slow, evenly, which is the signature of capacity rather than skew.
> - **❌ Option D:** 11.4 against 10.9 minutes is about 5% above the 75th percentile, far below the 50% threshold.

---

### Practice Exam 2 — Q21 `[D6: Troubleshooting, Monitoring and Optimisation]`
A stage reports shuffle spill of 52 GB in memory and 8 GB on disk. Task durations are fairly even, with the maximum about 15% above the 75th percentile.  
An engineer proposes moving to a node type with four times the memory.  
**What should be tried first?**

- A) The four-times-memory node type, since spill means insufficient memory
- ✅ **<span style="color: #2e7d32;">B) Increase spark.sql.shuffle.partitions so each partition is smaller and fits the memory available</span>**
- C) Nothing; 52 GB against 8 GB shows the metrics are inconsistent
- D) Enable AQE to split the skewed partitions

> 🎯 **Deciding Clue:** Memory spill much larger than disk spill is normal. Deserialised data is bigger than serialised.  
> 💡 **Answer:** **B**
> - **❌ Option A:** It would help, at four times the cost, permanently. Spill is as often partitions being too large.
> - **✅ Option B:** Correct. Smaller partitions remove the spill without changing the cluster, and it is the cheaper fix.
> - **❌ Option C:** They are consistent. Memory spill measures deserialised data; disk spill measures the serialised form.
> - **❌ Option D:** There is no skew. 15% above the 75th percentile is under the 50% threshold.

---

### Practice Exam 2 — Q22 `[D6: Troubleshooting, Monitoring and Optimisation]`
An engineer adds a cluster-scoped init script that installs a package from an internal repository. On his two-node development cluster it works every time.  
On the sixty-node production cluster the launch fails with INIT_SCRIPT_FAILURE, but not always — roughly one launch in four succeeds.  
**What is the most likely explanation?**

- ✅ **<span style="color: #2e7d32;">A) Init scripts run on every node, so a transient failure reaching the repository on any one of sixty nodes terminates the cluster</span>**
- B) The production cluster has an incompatible runtime version
- C) The script should be converted to a global init script
- D) Init scripts are not supported on clusters above a certain size

> 🎯 **Deciding Clue:** Two nodes and sixty nodes are not the same test. Thirty times the nodes is thirty times the chances of one failing.  
> 💡 **Answer:** **A**
> - **✅ Option A:** Correct. A per-node success rate that is fine on two nodes becomes unreliable on sixty, because all sixty must succeed.
> - **❌ Option B:** A version incompatibility fails consistently, not one launch in four. Intermittency points at something probabilistic.
> - **❌ Option C:** Changes who manages it and applies it workspace-wide. It does not change the per-node execution that is failing
> - **❌ Option D:** Invented limit. Init scripts run on clusters of any size.

---

### Practice Exam 2 — Q23 `[D7: Governance and Security]`
A platform team owns every catalog and has become a bottleneck for access requests. They want team leads to grant access to their own team's tables, without being able to drop those tables or transfer ownership.  
An engineer proposes granting ALL PRIVILEGES on the relevant schemas.  
**What should they grant instead?**

- ✅ **<span style="color: #2e7d32;">A) MANAGE on the relevant schemas</span>**
- B) Metastore admin, so they can administer their own data
- C) ALL PRIVILEGES as proposed
- D) Ownership of each schema, transferred to the relevant team lead

> 🎯 **Deciding Clue:** ALL PRIVILEGES sounds like more than MANAGE and specifically excludes it, to prevent privilege escalation.  
> 💡 **Answer:** **A**
> - **✅ Option A:** Correct. MANAGE confers exactly the ability to grant and revoke privileges, without ownership's other capabilities.
> - **❌ Option B:** Grants administrative reach over the entire metastore to solve a per-schema problem.
> - **❌ Option C:** ALL PRIVILEGES deliberately excludes MANAGE, so it would not let them grant to others — the one thing they need.
> - **❌ Option D:** Owners can also drop the object and transfer ownership onward, which the requirement excludes.

---

### Practice Exam 2 — Q24 `[D7: Governance and Security]`
A sales table is queried by fourteen regional teams. Each team must see only rows for its own region, and a global team must see every row. Every team must be able to query the same table by name.  
Row counts per team will naturally differ, and that is expected.  
**What should be applied?**

- ✅ **<span style="color: #2e7d32;">A) A row filter on the table, using a function that returns a boolean based on group membership</span>**
- B) Revoke SELECT and grant it per region on separate copies of the table
- C) Fourteen dynamic views, one per region
- D) A column mask on the region column

> 🎯 **Deciding Clue:** Hide rows: row filter, returns boolean. Hide a value but keep the row: column mask, returns the column's type.  
> 💡 **Answer:** **A**
> - **✅ Option A:** Correct. A row filter returns a boolean and removes rows the user should not see, evaluated per row at query time.
> - **❌ Option B:** Fourteen copies to keep in sync, which is what query-time filtering exists to avoid.
> - **❌ Option C:** Would work, and teams must then query different objects, which the requirement forbids.
> - **❌ Option D:** A mask transforms a value and keeps every row. It would hide the region name while still returning all rows.

---

### Practice Exam 2 — Q25 `[D7: Governance and Security]`
A team is migrating from table-level column masks to ABAC policies. On one table they add an ABAC column mask policy while the existing ALTER TABLE mask is still in place. The two use different functions, though both redact to the same fixed string.  
Queries against that table now fail with an error rather than returning masked data.  
**What is happening?**

- A) ABAC requires the table-level mask to be dropped before the policy is created
- B) The two masks are applied in sequence, double-masking the value
- ✅ **<span style="color: #2e7d32;">C) When both mechanisms apply different functions, access is blocked — even if the output would be identical</span>**
- D) ABAC policies cannot be applied to tables that already have masks, so the policy was never created

> 🎯 **Deciding Clue:** 'Both redact to the same fixed string' is placed to tempt you. The system compares functions, not outputs.  
> 💡 **Answer:** **C**
> - **❌ Option A:** Creation succeeds either way. The conflict surfaces at query time, not at creation.
> - **❌ Option B:** The system does not chain them. It refuses rather than composing two protections it cannot reconcile.
> - **✅ Option C:** Correct. The same function on both sides is allowed; different functions are refused, and the system does not compare outputs.
> - **❌ Option D:** Both can coexist. The same function on both sides is explicitly allowed, so creation is not what failed.

---

## 📘 Practice Exam 3 (25 Questions)

### Practice Exam 3 — Q1 `[D1: Databricks Intelligence Platform]`
A Bl team's dashboards are queried in short bursts through the morning, with long idle gaps between them. They currently use a classic SQL warehouse, which is stopped overnight to save cost.  
Analysts complain that the first query each morning takes several minutes before returning anything.  
**What should the team change?**

- A) Increase the classic warehouse''s cluster size
- ✅ **<span style="color: #2e7d32;">B) Move to a serverless SQL warehouse, which starts in seconds rather than minutes</span>**
- C) Enable Photon on the classic warehouse
- D) Leave the classic warehouse running overnight so it is always warm

> 🎯 **Deciding Clue:** 'The first query each morning is a startup symptom, not a query performance one.  
> 💡 **Answer:** **B**
> - **❌ Option A:** A bigger warehouse takes just as long to start. Size governs query throughput, not startup.
> - **✅ Option B:** Correct. Classic and pro warehouses cold-start in around four minutes; serverless starts in seconds.
> - **❌ Option C:** Photon accelerates query execution. It does nothing to the cold-start delay before the warehouse exists.
> - **❌ Option D:** Removes the delay by paying for idle compute all night, which is the cost they were avoiding.

---

### Practice Exam 3 — Q2 `[D2: Data Ingestion and Loading]`
A COPY INTO statement is written with both a FILES clause listing 40 specific files and a PATTERN clause matching a glob. The intention is to load only files matching the pattern from within that list.  
The statement is rejected.  
**Why?**

- A) FILES is limited to 40 entries, and the limit was exceeded
- B) PATTERN may only be used with Parquet sources
- C) VALIDATE must be run before a statement using PATTERN
- ✅ **<span style="color: #2e7d32;">D) FILES and PATTERN are mutually exclusive; only one may be specified</span>**

> 🎯 **Deciding Clue:** Two ways to select files, not two filters to intersect. FILES caps at 1000.  
> 💡 **Answer:** **D**
> - **❌ Option A:** The FILES limit is 1000, and 40 is well inside it.
> - **❌ Option B:** PATTERN works across the supported formats. It is not format-restricted.
> - **❌ Option C:** VALIDATE is an optional dry run. It is not a prerequisite.
> - **✅ Option D:** Correct. They are alternative ways of selecting files, not filters that combine.

---

### Practice Exam 3 — Q3 `[D2: Data Ingestion and Loading]`
An Auto Loader stream reads JSON with schema inference enabled. Downstream, a comparison of order_total against a numeric threshold returns no rows, even though large orders plainly exist in the source.  
Inspecting the silver table shows order_total holds values such as 1499.99 as expected.  
**What is the most likely cause?**

- A) JSON cannot represent decimal values accurately, so comparisons fail
- ✅ **<span style="color: #2e7d32;">B) Auto Loader infers JSON and CSV columns as STRING by default; the comparison is comparing strings</span>**
- C) The threshold must be cast to STRING to match the column
- D) The values were rescued into _rescued_data and are not really in the column

> 🎯 **Deciding Clue:** The values look right because they are right — as strings. String comparison orders '9' above 1499.99'.  
> 💡 **Answer:** **B**
> - **❌ Option A:** JSON numbers parse fine. The issue is what type Auto Loader assigned on inference.
> - **✅ Option B:** Correct. cloudFiles.inferColumnTypes is false by default. Use schema hints, or enable inference of types.
> - **❌ Option C:** That would make the comparison lexicographic and still wrong. Fix the column's type instead.
> - **❌ Option D:** The scenario states the column holds the expected values, so they were not rescued.

---

### Practice Exam 3 — Q4 `[D2: Data Ingestion and Loading]`
A team is automating the creation of Lakeflow Connect ingestion pipelines through their CI system. Connections for their database sources are created successfully by the pipeline.  
The connection for a SaaS source that authenticates with browser-based OAuth cannot be created the same way.  
**Why?**

- A) Connections cannot be created programmatically at all; only through Catalog Explorer
- B) The CI principal needs CREATE CONNECTION on the metastore
- ✅ **<span style="color: #2e7d32;">C) OAuth U2M connectors require an interactive browser sign-in, so they cannot be created programmatically</span>**
- D) Saas connectors must be created by a metastore admin, and the CI principal is not one

> 🎯 **Deciding Clue:** The same constraint as CI authentication: nobody is present to complete a browser flow.  
> 💡 **Answer:** **C**
> - **❌ Option A:** They can, using the CLI or the API. The exception is browser-based OAuth.
> - **❌ Option B:** A sensible prerequisite, and it would not enable an interactive sign-in either.
> - **✅ Option C:** Correct. Somebody must complete the sign-in, which no CI system can do.
> - **❌ Option D:** Admin rights would not supply an interactive browser session, which is what is missing.

---

### Practice Exam 3 — Q5 `[D2: Data Ingestion and Loading]`
A bronze table holds a payload column containing JSON strings of varying shape. An analyst needs to read a single field from within the payload for an exploratory query, and does not want to define a schema.  
The payload structure changes occasionally, and defining a schema would need faateliaixeliaiiaren  
**What should they use?**

- A) from_json with a schema derived by schema_of_json
- B) Cast the payload column to STRUCT
- C) explode on the payload column
- ✅ **<span style="color: #2e7d32;">D) The colon operator, which extracts a field from a JSON string without requiring a schema</span>**

> 🎯 **Deciding Clue:** 'Does not want to define a schema' rules out from_json and STRUCT alike. VARIANT is the durable answer at scale.  
> 💡 **Answer:** **D**
> - **❌ Option A:** Works, and it fixes a schema that then needs maintaining, which the requirement rules out.
> - **❌ Option B:** Casting to STRUCT requires stating the struct's fields, which is defining a schema
> - **❌ Option C:** explode operates on arrays. The column holds a JSON string.
> - **✅ Option D:** Correct. It is the lightest option for exploratory access and tolerates shape changes.

---

### Practice Exam 3 — Q6 `[D2: Data Ingestion and Loading]`
A team must ingest from a niche vertical SaaS product used only in their industry. There is no managed connector for it in Lakeflow Connect.  
An engineer proposes writing and maintaining a custom Structured Streaming source against the vendor's API.  
**What should they check first?**

- ✅ **<span style="color: #2e7d32;">A) Whether a partner connector exists, since partners cover sources Databricks has no managed connector for</span>**
- B) Whether Lakehouse Federation can query the Saas product in place
- C) Nothing; a custom source is the only option when no managed connector exists
- D) Whether the vendor's API supports Auto Loader

> 🎯 **Deciding Clue:** The layer people forget. Between a managed connector and building it yourself sits the partner ecosystem.  
> 💡 **Answer:** **A**
> - **✅ Option A:** Correct. Checking Partner Connect costs minutes and can remove the whole maintenance burden.
> - **❌ Option B:** Federation covers supported database sources. It is also not an ingestion mechanism.
> - **❌ Option C:** Skips the layer between managed connectors and building your own, which is exactly where partners sit.
> - **❌ Option D:** Auto Loader reads files in cloud object storage. An API is the wrong source type for it.

---

### Practice Exam 3 — Q7 `[D3: Data Transformation and Modeling]`
A satisfaction_score column is populated only when a customer chooses to leave a rating. About half the rows are null. A dashboard has reported an average of 4.1 for two years. An engineer adds fillna(O) across all numeric columns while tidying the pipeline. The dashboard now shows 2.0.  
**What happened?**

- A) fillna overwrote real scores with zero
- B) The dashboard is caching an old value and needs refreshing
- C) fillna changed the column type, causing an incorrect calculation
- ✅ **<span style="color: #2e7d32;">D) Averages skip nulls, so those rows were previously excluded; filling them with 0 made them count as scores of zero</span>**

> 🎯 **Deciding Clue:** Filling a null always changes a meaning. Here it changed the meaning of half the data.  
> 💡 **Answer:** **D**
> - **❌ Option A:** fillna only replaces nulls. Existing scores are untouched.
> - **❌ Option B:** A cache would show the old number, not a new and lower one.
> - **❌ Option C:** Filling an integer column with 0 does not change its type, and a type change would not give a plausible but wrong mean.
> - **✅ Option D:** Correct. A null means 'did not rate'. A zero means 'rated it zero'. Half the data changed meaning.

---

### Practice Exam 3 — Q8 `[D3: Data Transformation and Modeling]`
A customer table has 52 columns. Fifteen are genuinely optional: a second address line, a middle name, a mobile number and similar. Two are essential: customer_id and email. A cleaning step calls df.dropna() with no arguments. The silver table ends up with about 4% of the expected rows.  
**What should the call be?**

- ✅ **<span style="color: #2e7d32;">A) df.dropna(subset=['customer_id', email')</span>**
- B) df.dropna(thresh=52)
- C) df.dropna(how="all')
- D) dffillna(") followed by df.dropna()

> 🎯 **Deciding Clue:** The default is how='any' across all 52 columns. With fifteen optional fields, almost every real customer has a null.  
> 💡 **Answer:** **A**
> - **✅ Option A:** Correct. It drops rows missing something essential and ignores nulls in the fifteen optional columns.
> - **❌ Option B:** Requires all 52 columns to be non-null, which is stricter than the default and keeps even fewer rows
> - **❌ Option C:** Drops only rows where all 52 columns are null, so records missing a customer_id survive.
> - **❌ Option D:** Keeps every row by turning optional nulls into empty strings, and disguises missing customer_ids as empty strings.

---

### Practice Exam 3 — Q9 `[D3: Data Transformation and Modeling]`
A gold table must be fully replaced each night from a silver source whose column set occasionally changes. The team wants the gold table's schema to follow the source automatically.  
An engineer currently uses INSERT OVERWRITE and finds that new source columns never appear in gold.  
**What should be used instead?**

- A) TRUNCATE followed by INSERT INTO
- ✅ **<span style="color: #2e7d32;">B) CREATE OR REPLACE TABLE, which is DDL and replaces the schema as well as the data</span>**
- C) DROP TABLE followed by CREATE TABLE AS SELECT
- D) INSERT OVERWRITE with mergeSchema enabled on the write

> 🎯 **Deciding Clue:** DDL replaces the schema. DML keeps it. That single distinction answers the question.  
> 💡 **Answer:** **B**
> - **❌ Option A:** Truncate removes rows and leaves the schema, which is the same limitation as INSERT OVERWRITE.
> - **✅ Option B:** Correct. INSERT OVERWRITE is DML and preserves the existing schema; CREATE OR REPLACE TABLE redefines it.
> - **❌ Option C:** Achieves the same result and discards grants, table history and any downstream references in between
> - **❌ Option D:** Closer, and the requirement is for the schema to follow the source exactly, including removals, which replacement gives.

---

### Practice Exam 3 — Q10 `[D3: Data Transformation and Modeling]`
A dashboard shows daily unique devices across 600 million events. It uses count_distinct on device_id grouped by day, takes fourteen minutes, and times out.  
The dashboard exists to spot week-on-week trends. A separate regulatory return also counts unique devices and must be exact.  
**What should the team do?**

- A) Keep count_distinct for both and increase the warehouse size
- B) Use approx_count_distinct for both, since it is far faster
- ✅ **<span style="color: #2e7d32;">C) Use approx_count_distinct for the dashboard and keep count_distinct for the regulatory return</span>**
- D) Use approx_count_distinct with rsd set to 0.001 for both

> 🎯 **Deciding Clue:** Nothing says one query must serve both consumers. The exam rewards noticing when it need not.  
> 💡 **Answer:** **C**
> - **❌ Option A:** Buys time at permanent cost, and the exact count still scales badly as events grow.
> - **❌ Option B:** Makes the regulatory figure an estimate. 'Must be exact' is a stated requirement.
> - **✅ Option C:** Correct. Two consumers with different requirements, so two different answers.
> - **❌ Option D:** Below rsd 0.01 it is more efficient to use count_distinct, so this pays for precision and loses the speed.

---

### Practice Exam 3 — Q11 `[D3: Data Transformation and Modeling]`
A nightly join between a 1.2 TB fact table and a currency_rates lookup has completed in twelve minutes for over a year. In the last fortnight it has slowed to nearly ninety minutes.  
No code has changed. The Spark UI now shows a large shuffle on both sides where previously there was none.  
**What is the most likely explanation?**

- A) Nulls appeared in the join key, forcing a different strategy
- B) The fact table has grown, so the shuffle takes longer
- C) Adaptive query execution was disabled by a platform change
- ✅ **<span style="color: #2e7d32;">D) The lookup grew past the broadcast threshold, so Spark switched to a sort-merge join</span>**

> 🎯 **Deciding Clue:** 'A shuffle where previously there was none is a strategy change, not a volume change.  
> 💡 **Answer:** **D**
> - **❌ Option A:** Nulls affect which rows match, not which strategy is chosen. They would change the row count.
> - **❌ Option B:** Gradual growth does not create a shuffle that was not there before. The shuffle is new.
> - **❌ Option C:** Possible, and it would not by itself stop a broadcast if the lookup were still small enough at plan time.
> - **✅ Option D:** Correct. Below 10 MB it was broadcast with no shuffle. Once past it, broadcasting stops and both sides shuffle.

---

### Practice Exam 3 — Q12 `[D4: Working with Lakeflow Jobs]`
A job's first task loads new records and must tell later tasks how many arrived. An expensive rebuild can then be skipped when nothing new came in.  
An engineer proposes writing the count into a small Delta table that the downstream task reads.  
**What is the more idiomatic approach?**

- ✅ **<span style="color: #2e7d32;">A) Set a task value with dbutils.jobs.taskValues, and branch on it with an If/else task</span>**
- B) A job parameter, set by the first task at runtime
- C) The Delta table approach, since it is the only way to share state between tasks
- D) Combine both tasks into one notebook so the count stays in memory

> 🎯 **Deciding Clue:** Tables pass data. Task values pass a decision. A single row count is a decision.  
> 💡 **Answer:** **A**
> - **✅ Option A:** Correct. Task values exist to return a result into the job environment, and If/else conditions test them directly.
> - **❌ Option B:** Job parameters are supplied when the run starts, not written by a task mid-run.
> - **❌ Option C:** It works, and 'only way' is wrong. It also leaves a table whose sole purpose is carrying one number.
> - **❌ Option D:** Removes the ability to skip the expensive work as a separate task, which was the requirement.

---

### Practice Exam 3 — Q13 `[D4: Working with Lakeflow Jobs]`
A production job has run nightly for two years. It was created by an engineer who left the company last month, and her account was deprovisioned yesterday.  
The job now fails immediately with a permissions error on its source tables. The on-call engineer can query those tables without difficulty.  
**What is the cause and the fix?**

- A) Re-grant SELECT on the source tables to the departed engineer's account
- B) Grant the on-call engineer CAN MANAGE on the sole)
- ✅ **<span style="color: #2e7d32;">C) The job runs as the departed engineer; change the run-as identity to a service principal</span>**
- D) The tables were moved when the account was deprovisioned

> 🎯 **Deciding Clue:** The on-call engineer's own access is a deliberate red herring. His permissions are unrelated to the job's.  
> 💡 **Answer:** **C**
> - **❌ Option A:** Reviving a deprovisioned account to keep production running is the opposite of correct governance.
> - **❌ Option B:** Job privileges are a separate system from run-as. His access changes who can edit the job, not what it can read.
> - **✅ Option C:** Correct. The run-as identity determines data access, and deprovisioning removed the job's ability to read.
> - **❌ Option D:** Deprovisioning an account does not move tables. It invents a cause when the timing already points at the account.

---

### Practice Exam 3 — Q14 `[D4: Working with Lakeflow Jobs]`
A job's first task is a notebook that reads a job parameter called batch_date and works correctly. Its second task is a Python script task that needs the same value.  
The script receives nothing and fails on a missing argument. The job parameter is definitely set, as the notebook task proves.  
**Why, and what is needed?**

- ✅ **<span style="color: #2e7d32;">A) A Python script task receives an ordered JSON array, so it must reference the job parameter explicitly with a dynamic value reference</span>**
- B) Job parameters apply only to the first task in a job
- C) The parameter must be redefined as a task parameter on every task that needs it
- D) The script must call dbutils.widgets.get, as the notebook does

> 🎯 **Deciding Clue:** The difference is the task type, not the parameter. Key-value tasks get the push-down; array tasks must ask.  
> 💡 **Answer:** **A**
> - **✅ Option A:** Correct. Job parameters are pushed down to key-value tasks. Array tasks must ask for the value by name.
> - **❌ Option B:** ilele) Invented rule. They are pushed to every task that uses key-value parameters, regardless of position.
> - **❌ Option C:** Would work, and it duplicates the value everywhere, defeating the point of defining it once.
> - **❌ Option D:** Widgets are the notebook interface for reading a delivered value. They do not deliver anything to a script.

---

### Practice Exam 3 — Q15 `[D4: Working with Lakeflow Jobs]`
A job is scheduled every twenty minutes. Reviewing the Runs tab, an engineer sees that around a third of runs show a status of Skipped, coloured pink. The runs that do execute succeed normally.  
Recent successful runs have been taking between 24 and 31 minutes.  
**What is happening?**

- A) The job is failing intermittently and failures are reported as Skipped
- B) The schedule's time zone is misconfigured
- ✅ **<span style="color: #2e7d32;">C) Runs are being skipped because a previous run is still in flight and maximum concurrent runs is 1</span>**
- D) The cluster fails to start on those runs

> 🎯 **Deciding Clue:** The arithmetic gives it away: a job taking 24-31 minutes cannot run every 20. It has outgrown its schedule.  
> 💡 **Answer:** **C**
> - **❌ Option A:** Skipped means the run never executed. A failure would be red and would carry an error.
> - **❌ Option B:** A time zone offset shifts when runs happen. It does not stop a third of them happening at all.
> - **✅ Option C:** Correct. Runs take longer than the interval, so triggers land mid-run and the default of 1 causes them to be skipped.
> - **❌ Option D:** That produces a cluster error and a failed run, not a skipped one. The run would have started.

---

### Practice Exam 3 — Q16 `[D5: Implementing CI/CD]`
A team's pipeline deploys to production whenever main is updated. There is no validate step A pull request renames a variable in databricks.yml but misses one reference elsewhere in the file.  
The change is reviewed, approved and merged. The production deployment fails part way, leaving some resources updated and others not.  
**What would have prevented this?**

- A) A more thorough code review
- ✅ **<span style="color: #2e7d32;">B) A databricks bundle validate step on the pull request, failing the check before merge</span>**
- C) Deploying to production with --force
- D) Running databricks bundle destroy before each deployment

> 🎯 **Deciding Clue:** The exam objective names validate before deploy and manage. This is what that ordering is for.  
> 💡 **Answer:** **B**
> - **❌ Option A:** A dangling reference in a long YAML file is what humans skim past and machines catch instantly. Asking people to be careful is not a control.
> - **✅ Option B:** Correct. Validate resolves the configuration without touching a workspace, so an unresolved reference fails the check.
> - **❌ Option C:** Overrides validations, making the pipeline more willing to deploy broken configuration.
> - **❌ Option D:** Tears down production before deploying to it, converting a partial failure into a total outage.

---

### Practice Exam 3 — Q17 `[D5: Implementing CI/CD]`
A platform team keeps all code in one repository covering fourteen projects and several thousand files. Engineers report that creating a Git folder takes a very long time, and some Git operations fail outright.  
Each engineer works on only one or two of the fourteen projects.  
**What should they do?**

- A) Add the unused projects to.gitignore
- B) Have all engineers share one Git folder to avoid cloning it repeatedly
- C) Increase the Git folder size limit in workspace settings
- ✅ **<span style="color: #2e7d32;">D) Use sparse checkout with cone patterns so each engineer clones only the projects they work on</span>**

> 🎯 **Deciding Clue:** Databricks recommends against monorepo-backed Git folders. Soarse checkout is the mitigation; splitting is the cure.  
> 💡 **Answer:** **D**
> - **❌ Option A:** Prevents new files being tracked. It does not remove committed content or reduce what is cloned.
> - **❌ Option B:** Solves the cloning cost by creating a worse problem: one working copy, so a colleague switching branch switches it for everybody.
> - **❌ Option C:** The limits are platform limits, not a workspace setting you can raise.
> - **✅ Option D:** Correct. It is the documented answer for monorepos. Splitting the repository is the other legitimate option.

---

### Practice Exam 3 — Q18 `[D6: Troubleshooting, Monitoring and Optimisation]`
A platform team enables predictive optimisation across the account. A month later they audit results. Most tables are being optimised and vacuumed automatically.  
Three groups receive nothing: tables in a partner-shared external location, their Databricks SQL materialized views, and the streaming tables in their ingestion pipelines.  
**Why?**

- A) Those tables are too small to benefit, so the heuristics skipped them
- B) The account rollout has not yet reached those tables
- C) Predictive optimisation must also be enabled per table
- ✅ **<span style="color: #2e7d32;">D) It runs only on Unity Catalog managed tables, and does not run on streaming tables or materialized views</span>**

> 🎯 **Deciding Clue:** When affected objects share a type rather than a size, look for a categorical rule rather than a heuristic.  
> 💡 **Answer:** **D**
> - **❌ Option A:** The heuristics do skip tables, and that would not correlate so neatly with three distinct object types.
> - **❌ Option B:** The rollout is per account, not per table. Everything else in the account is working.
> - **❌ Option C:** Does not explain why exactly these three categories were affected while everything else worked.
> - **✅ Option D:** Correct. Two documented exclusions cover all three groups.

---

### Practice Exam 3 — Q19 `[D6: Troubleshooting, Monitoring and Optimisation]`
For years, a finance team has queried a regulatory table as it stood on any day in the previous quarter, using Delta time travel. Nobody has ever run VACUUM on it.  
Predictive optimisation is enabled on the account. Six weeks later an auditor requests the table as at 40 days ago, and the query fails.  
**What happened, and what should have been done?**

- A) OPTIMIZE rewrote the files, which invalidates all previous versions
- ✅ **<span style="color: #2e7d32;">B) VACUUM ran at the default 7-day retention; delta.deletedFileRetentionDuration should have been set before enabling</span>**
- C) Time travel is not supported once predictive optimisation is enabled
- D) The table should have been converted to Iceberg to retain long-range time travel

> 🎯 **Deciding Clue:** Nobody ever ran VACUUM, so long time travel worked by accident. Enabling PO removed the accident.  
> 💡 **Answer:** **B**
> - **❌ Option A:** OPTIMIZE rewrites files and the old ones stay referenced by earlier versions until VACUUM removes them.
> - **✅ Option B:** Correct. Databricks flags this as a warning, because vacuumed files are gone and no setting brings them back.
> - **❌ Option C:** Time travel still works. What changed is how far back the files exist.
> - **❌ Option D:** PO covers managed Delta and Iceberg alike, with the same VACUUM retention behaviour.

---

### Practice Exam 3 — Q20 `[D6: Troubleshooting, Monitoring and Optimisation]`
A nightly job has begun missing its 07:00 deadline about twice a week. Nobody can say when it started. It has never failed, so no notification has ever fired.  
An engineer opens the job's Runs tab and looks at the matrix view for the last month.  
**What will the matrix view show her most directly?**

- A) Nothing useful; she needs the system tables instead
- B) The cost of each run, so she can find the expensive one
- ✅ **<span style="color: #2e7d32;">C) Whether the runtime has been increasing, because bar height indicates duration</span>**
- D) Which task is failing, indicated in red

> 🎯 **Deciding Clue:** 'It has never failed' rules out looking for red. The information is in the height of the bars, not their colour.  
> 💡 **Answer:** **C**
> - **❌ Option A:** System tables suit a longer window or many jobs. For one job over one month the matrix answers it immediately.
> - **❌ Option B:** The matrix shows duration and status, not cost. Cost attribution comes from the billing system tables.
> - **✅ Option C:** Correct. A rising staircase across the columns is a visible trend, per task and for the run overall.
> - **❌ Option D:** Nothing is failing. The scenario says so, which is why no notification fired.

---

### Practice Exam 3 — Q21 `[D7: Governance and Security]`
A team has thirty external Delta tables they want to convert to Unity Catalog managed tables, to gain predictive optimisation. They must keep table history, keep existing grants and views working, and minimise downtime for streaming writers.  
An engineer proposes CREATE TABLE AS SELECT into new managed tables, then renaming.  
**What should they use instead?**

- A) The CTAS approach as proposed, which is the documented method
- ✅ **<span style="color: #2e7d32;">B) ALTER TABLE... SET MANAGED, which retains history, name, settings, permissions and views</span>**
- C) DEEP CLONE into a managed table, then drop the originals
- D) Move the files into the managed storage location manually

> 🎯 **Deciding Clue:** The team's three requirements match the three documented benefits of SET MANAGED one for one.  
> 💡 **Answer:** **B**
> - **❌ Option A:** It works, and it loses table history, creates a new object needing grants reapplied, and requires downtime.
> - **✅ Option B:** Correct. Databricks recommends it over CTAS precisely for these reasons, and it minimises downtime.
> - **❌ Option C:** A real option Databricks names, and SET MANAGED minimises or eliminates downtime compared with it.
> - **❌ Option D:** Unity Catalog manages the storage layout of managed tables. Hand-moving files leaves metastore and storage disagreeing.

---

### Practice Exam 3 — Q22 `[D7: Governance and Security]`
Three weeks after converting a large external table with SET MANAGED, a data science team reports that a Python script has broken. It reads the table by its old storage path rather than by name.  
The cluster runs Databricks Runtime 16.4 LTS. Predictive optimisation is enabled.  
**What happened?**

- ✅ **<span style="color: #2e7d32;">A) With predictive optimisation on, the old external data is deleted 14 days after conversion; the script needs name-based access</span>**
- B) The conversion failed silently and should be re-run
- C) Path-based reads always fail against managed tables from the moment of conversion
- D) The table was rolled back with UNSET MANAGED by someone else

> 🎯 **Deciding Clue:** The delay is the clue. Nothing broke at conversion and something broke three weeks later, which points at a timer.  
> 💡 **Answer:** **A**
> - **✅ Option A:** Correct. Three weeks is past 14 days, and path-based redirect requires DBR 18.1 or above.
> - **❌ Option B:** It plainly succeeded — the table worked by name for three weeks. Only the old path stopped working.
> - **❌ Option C:** They worked for roughly two weeks after conversion, which is why the failure was delayed.
> - **❌ Option D:** A rollback deletes the managed data after 7 days, a different symptom on a different timer.

---

### Practice Exam 3 — Q23 `[D7: Governance and Security]`
A team must share a curated dataset with an external analyst group. It joins four tables, renames columns, and exposes only aggregated figures. The analysts must not be able to reach any of the four base tables.  
A colleague suggests applying row filters and column masks to all four tables instead.  
**Which approach fits?**

- ✅ **<span style="color: #2e7d32;">A) A dynamic view over the four tables, with SELECT granted on the view only</span>**
- B) Grant the analysts BROWSE on the four tables
- C) Row filters and column masks on the four base tables, then grant SELECT on them
- D) Copy the joined result into a new table on a schedule

> 🎯 **Deciding Clue:** 'Must not reach the base tables' plus 'joins four tables' is the dynamic view signature.  
> 💡 **Answer:** **A**
> - **✅ Option A:** Correct. Views span multiple tables, reshape and aggregate, and users need no access to the base tables.
> - **❌ Option B:** BROWSE shows metadata without data. The analysts need the data, in a specific shape.
> - **❌ Option C:** Requires granting SELECT on all four, which the requirement forbids. It also cannot join or aggregate.
> - **❌ Option D:** Works, and creates a second copy to maintain and secure, plus staleness between refreshes.

---

### Practice Exam 3 — Q24 `[D7: Governance and Security]`
A catalog holds sixty schemas. A group has been granted SELECT at catalog level, which they need for fifty-nine of them. One schema holds compensation data this group must not see.  
An engineer proposes DENY SELECT on that one schema so the catalog-level grant can stay.  
**What should they do instead?**

- ✅ **<span style="color: #2e7d32;">A) Unity Catalog has no DENY; revoke the catalog grant and grant on the 59 schemas instead</span>**
- B) Grant ALL PRIVILEGES on the catalog and rely on ownership to exclude the schema
- C) Move the compensation schema into the hive_metastore catalog so DENY can be used
- D) Use DENY as proposed, which is the standard way to carve out an exception

> 🎯 **Deciding Clue:** Unity Catalog is least privilege: ungranted is implicitly denied, so there is nothing to deny.  
> 💡 **Answer:** **A**
> - **✅ Option A:** Correct. Inheritance flows downward with no way to interrupt it, so the grant must start below the exclusion.
> - **❌ Option B:** Makes the exposure broader, not narrower. Ownership does not exclude anyone from an inherited grant.
> - **❌ Option C:** Moves the most sensitive data into a legacy model Databricks recommends migrating away from.
> - **❌ Option D:** Standard in many database systems, and Unity Catalog does not support it. The proposal would simply fail.

---

### Practice Exam 3 — Q25 `[D7: Governance and Security]`
A governance team is designing a governed tag vocabulary. To make classification searchable, an engineer proposes tags whose values carry an example of the data, such as a sample national identifier from each column.  
A colleague objects.  
**What is the objection?**

- A) ABAC policy conditions cannot read tag values, only tag keys
- B) Tags cannot be applied to columns, only to tables and schemas
- ✅ **<span style="color: #2e7d32;">C) Tag data can be replicated globally, so tag names and values must never contain personal or sensitive information</span>**
- D) Governed tags support keys only, not values

> 🎯 **Deciding Clue:** A tag describes the data. It is not the data. pii:ssn is correct; a tag holding an actual identifier is not.  
> 💡 **Answer:** **C**
> - **❌ Option A:** has_tag_value reads values. It is one of the two functions supported in policy conditions.
> - **❌ Option B:** Tags apply to catalogs, schemas, tables, columns, models and volumes.
> - **✅ Option C:** Correct. Databricks flags this explicitly. A tag describes the data; it must not contain any of it.
> - **❌ Option D:** They are key-value pairs. Values are supported and widely used, such as piissn.

---
