# 06 — 50 ADF technical interview questions and model answers

**Target:** Senior Azure Data Engineer / C2C. Questions progress from basic to production architecture. These are selected for coverage and practical relevance, not a statistically measured frequency ranking.

## How to practice
Read each question, answer aloud without looking, then expand the model answer. Aim for 30–60 seconds per answer; for scenarios state the symptom, evidence, root cause, fix and validation. Score yourself 0 (cannot answer), 1 (partial), 2 (clear and correct). Total /100.

## Foundations (beginner)

### 1. Explain ADF architecture using a SQL-to-ADLS example.

<details>
<summary>Model answer</summary>

A trigger starts a pipeline. Copy Activity references source and sink datasets. Linked services specify connections and an IR supplies execution infrastructure. Monitor records the activity and pipeline outcomes.

</details>

### 2. Pipeline versus activity versus pipeline run?

<details>
<summary>Model answer</summary>

A pipeline is a workflow definition; an activity is a unit of work; a run is one execution with a unique run ID and status.

</details>

### 3. Linked service versus dataset?

<details>
<summary>Model answer</summary>

Linked service describes connectivity and authentication. Dataset describes the specific table, file or data structure. Reuse the connection across datasets.

</details>

### 4. What are the three IR types?

<details>
<summary>Model answer</summary>

Azure IR for supported cloud movement and activity dispatch or mapping data flows; SHIR for reachable private or on-premises stores; Azure-SSIS IR for SSIS packages.

</details>

### 5. How would you reach an on-premises SQL Server?

<details>
<summary>Model answer</summary>

Install SHIR on an approved Windows host with network access to SQL and required Azure connectivity. Configure the linked service to use SHIR. Test DNS, port and authentication.

</details>

### 6. Can Azure IR access private Azure resources?

<details>
<summary>Model answer</summary>

Yes, use managed virtual network IR and approved managed private endpoints for supported resources. Check connector support, endpoint approval and authentication.

</details>

### 7. Copy Activity versus Mapping Data Flow versus Databricks?

<details>
<summary>Model answer</summary>

Copy moves and maps data. Mapping Data Flow performs visual transformations on managed Spark. Databricks handles custom code, Spark and Delta workflows. Choose based on complexity, cost and operational needs.

</details>

### 8. Debug versus Publish versus Trigger Now?

<details>
<summary>Model answer</summary>

Debug runs unpublished changes for testing. Publish updates live factory definitions. Trigger Now starts a run of the live pipeline. Debug can write real data.

</details>

### 9. How do schedule, tumbling window and event triggers differ?

<details>
<summary>Model answer</summary>

Schedule runs at specified times. Tumbling window represents fixed tracked intervals and supports window dependencies and backfills. Storage event trigger responds to supported storage events. Make event processing idempotent.

</details>

### 10. What is the difference between ADF and the data stores it connects to?

<details>
<summary>Model answer</summary>

ADF coordinates and executes supported integration operations; business records persist in the source/sink systems. ADF metadata and run logs are not the business data lake.

</details>

## Control flow and Copy Activity (intermediate)

### 11. How do you pass a pipeline parameter into a dataset?

<details>
<summary>Model answer</summary>

Define pipeline and dataset parameters. Bind the activity's dataset parameter to @pipeline().parameters.tableName. Reference @dataset().tableName inside the dataset.

</details>

### 12. Parameters versus variables?

<details>
<summary>Model answer</summary>

Parameters are read-only inputs per run. Variables are mutable pipeline state. Avoid changing shared variables in parallel ForEach iterations.

</details>

### 13. How do you build a dynamic dated output path?

<details>
<summary>Model answer</summary>

Pass batchDate as a parameter. Use @concat('raw/transactions/',formatDateTime(pipeline().parameters.batchDate,'yyyy/MM/dd')). Use a business window date instead of current execution time for replay.

</details>

### 14. How do you use Lookup output?

<details>
<summary>Model answer</summary>

With firstRowOnly enabled read @activity('Lookup1').output.firstRow. With it disabled use output.value for an array. Respect result size limits; Lookup is not a bulk data transport.

</details>

### 15. How do you copy 100 tables with one reusable pipeline?

<details>
<summary>Model answer</summary>

Lookup an allowlisted metadata table; ForEach passes table and target path to parameterized Copy or child pipeline. Limit concurrency and keep per-table audit/checkpoint state.

</details>

### 16. Get Metadata versus Lookup versus Filter?

<details>
<summary>Model answer</summary>

Get Metadata inspects supported dataset properties such as childItems. Lookup reads small records/configuration. Filter selects items from an existing array.

</details>

### 17. How do you implement conditional execution and child pipelines?

<details>
<summary>Model answer</summary>

Use If Condition or Switch for branches. Use Execute Pipeline with explicit parameters and waitOnCompletion when results are required. Use a child pipeline for nested iteration.

</details>

### 18. What is the difference between Web, Webhook and REST Copy?

<details>
<summary>Model answer</summary>

Web invokes a small HTTP operation; Webhook waits for a callback; REST Copy ingests supported API data at scale. Do not pull large datasets into Web Activity output.

</details>

### 19. How do you handle CSV-to-Parquet copy and type mapping?

<details>
<summary>Model answer</summary>

Configure CSV delimiter, header, quotes and encoding. Configure Parquet sink and explicit mapping when needed. Validate dates, decimals, nulls and output counts.

</details>

### 20. How do you manage incompatible records in Copy Activity?

<details>
<summary>Model answer</summary>

Where supported, log or skip incompatible rows/files using fault tolerance. Define a rejection threshold and reconcile counts. Never silently skip errors that breach data quality rules.

</details>

## Incremental ingestion and data transformation (intermediate–advanced)

### 21. Design an incremental load with a watermark.

<details>
<summary>Model answer</summary>

Read old checkpoint; capture a reliable upper bound; select old < modified <= new; stage, validate and publish; then persist new checkpoint. Use a consistent source sequence or overlap and deduplication for late changes.

</details>

### 22. Why do you need two watermarks?

<details>
<summary>Model answer</summary>

A lower bound excludes previously processed changes; an upper bound fixes the extraction window. This makes the batch repeatable, subject to source consistency.

</details>

### 23. Can last_modified capture deleted rows?

<details>
<summary>Model answer</summary>

Not hard deletes unless a deletion marker is retained. Use CDC, Change Tracking or another supported change feed for deleted keys.

</details>

### 24. CDC versus SQL Change Tracking?

<details>
<summary>Model answer</summary>

CDC captures change records; Change Tracking provides changed keys and operation metadata, and normally requires joining to current source rows. Both have retention/checkpoint constraints.

</details>

### 25. Copy fails halfway through a batch. What happens to the watermark?

<details>
<summary>Model answer</summary>

Keep the previous durable checkpoint. Inspect partial sink output. Replay through a deterministic staging and publish strategy that prevents duplicate effects.

</details>

### 26. Publish succeeds but checkpoint update fails. How do you recover?

<details>
<summary>Model answer</summary>

Replay the same batch safely. Use stable batch IDs and an idempotent target merge or atomic publish protocol. Reconcile output before advancing checkpoint.

</details>

### 27. How do you handle late data and historical backfills?

<details>
<summary>Model answer</summary>

Pass explicit time ranges; separate backfill state from live checkpoint; use overlap and key-based dedup or source change sequence. Prevent concurrent writers on overlapping partitions.

</details>

### 28. How do you ingest a paginated REST API?

<details>
<summary>Model answer</summary>

Use supported pagination rules for next URL or token. Respect rate limits, backoff and supported authentication. Keep page progress only if replay semantics are defined. Never log access tokens.

</details>

### 29. How do you handle schema drift?

<details>
<summary>Model answer</summary>

Permit flexible landing where useful; enforce curated schema, mandatory columns and type rules. Quarantine incompatible changes. Mapping Data Flow supports drift and rule-based mappings.

</details>

### 30. How do you implement SCD Type 1 and Type 2?

<details>
<summary>Model answer</summary>

Type 1 overwrites changed attributes. Type 2 expires current rows and inserts new versions. Use supported SQL, Delta or Data Flow logic with keys and effective dates; check one current row per key. Copy alone is not sufficient.

</details>

## Production troubleshooting and performance (advanced)

### 31. A 20-minute copy now takes 90 minutes. What do you check first?

<details>
<summary>Model answer</summary>

Inspect run duration, queue time, data volume, source read, transfer and sink write metrics. Compare with baseline and isolate the limiting component before tuning.

</details>

### 32. SQL query takes 75 minutes, SHIR CPU is 20%, network is idle. What is likely wrong?

<details>
<summary>Model answer</summary>

Likely source-side bottleneck. Investigate SQL execution plan, locks, indexing, filter selectivity and query changes. More IR compute is not the first fix.

</details>

### 33. DIUs versus parallelCopies?

<details>
<summary>Model answer</summary>

DIUs represent supported Azure IR copy resources; parallelCopies controls concurrent copy work where supported. SHIR does not use DIUs. Both depend on connector, source and sink capacity.

</details>

### 34. How do you parallelize a large SQL table extraction?

<details>
<summary>Model answer</summary>

Use supported physical or dynamic range partitioning with suitable balanced column/ranges. Confirm no gaps or overlaps and monitor database load. Parallelism is not a guarantee of speed.

</details>

### 35. SQL CPU is 95%; should parallel copies increase from 4 to 32?

<details>
<summary>Model answer</summary>

No, not without evidence. Reduce or cap source pressure, investigate query tuning, and test controlled concurrency against SLA.

</details>

### 36. Pipeline concurrency versus ForEach batchCount versus parallelCopies?

<details>
<summary>Model answer</summary>

Pipeline concurrency caps simultaneous runs; batchCount limits concurrent iterations; parallelCopies controls internal copy work. Combined settings can amplify total load.

</details>

### 37. When should you use staged copy?

<details>
<summary>Model answer</summary>

Use temporary storage where supported and beneficial for the source/sink loading path. Consider extra data movement, staging security and cleanup. Benchmark against direct copy.

</details>

### 38. How do you troubleshoot SHIR offline or a failed private connection?

<details>
<summary>Model answer</summary>

Check host service, IR node health and Azure connectivity; from host verify DNS, route, firewall and source port. Verify linked service uses correct IR, then credentials and query permissions.

</details>

### 39. Why might a pipeline show success after an activity failure?

<details>
<summary>Model answer</summary>

Dependency topology can handle a failed activity through a successful failure path. Log and explicitly propagate terminal failure with Fail Activity where required; test all branches.

</details>

### 40. How do you optimize Mapping Data Flow?

<details>
<summary>Model answer</summary>

Measure cluster startup, source, shuffle/skew, transformations and sink duration. Reduce data early, tune partitioning only when needed, choose appropriate compute, and stop unused debug sessions.

</details>

## Architecture, security, DevOps and reliability (senior)

### 41. Managed identity versus service principal versus Key Vault?

<details>
<summary>Model answer</summary>

Managed identity supplies Azure-managed credentials for supported authentication. Service principal represents an application. Key Vault stores secrets when needed. Grant only required data-plane permissions.

</details>

### 42. Why can ADF Contributor still fail to read ADLS?

<details>
<summary>Model answer</summary>

Management-plane access to the factory does not grant data access. Check storage data roles, ACL traversal where applicable, correct identity and network restrictions.

</details>

### 43. How do you securely connect ADF to Azure SQL or ADLS?

<details>
<summary>Model answer</summary>

Use supported identity authentication, least privilege, approved private connectivity, and Key Vault for required secrets. Verify DNS, firewall and endpoint approval; protect activity logs.

</details>

### 44. How do you deploy ADF from DEV to QA to PROD?

<details>
<summary>Model answer</summary>

Use feature branch, PR, collaboration branch, validation and ARM export; deploy one versioned artifact with environment parameters to QA, test, approve and promote to PROD.

</details>

### 45. What happens to triggers during CI/CD?

<details>
<summary>Model answer</summary>

Control affected triggers with supported pre/post deployment scripts, avoid unintended runs during changes, restore intended state and verify schedule/parameters after deployment.

</details>

### 46. QA works but PROD deployment fails. How do you troubleshoot?

<details>
<summary>Model answer</summary>

Compare deployment errors, parameter overrides, target IR name/type/subtype, identities, roles, network and private endpoints. Test connections and run a synthetic smoke pipeline.

</details>

### 47. How do you monitor ADF and enforce SLA?

<details>
<summary>Model answer</summary>

Use Monitor and diagnostic logs in Log Analytics. Track errors, duration, freshness, throughput and queue time. Alert via Azure Monitor action groups, and maintain runbooks and owners.

</details>

### 48. How do you invoke Databricks and consume its result?

<details>
<summary>Model answer</summary>

Configure linked service and notebook path; pass base parameters to widgets. Use dbutils.notebook.exit for small output and read activity output.runOutput. Raise exceptions to signal failure.

</details>

### 49. Design a disaster recovery strategy for ADF.

<details>
<summary>Model answer</summary>

Version definitions in Git, protect source/sink/checkpoint state, provision recovery identities and network, deploy multiple SHIR nodes for local HA, and test regional recovery against RPO/RTO. Avoid dual writers.

</details>

### 50. Design an end-to-end production ingestion pipeline for 100 tables.

<details>
<summary>Model answer</summary>

Use scheduled/window trigger, metadata lookup, bounded ForEach, parameterized child pipeline, per-table checkpoints, staging and quality gates, idempotent publish, audit and alerts. Deploy via CI/CD; prove correctness with failure, replay and backfill tests.

</details>

## Technical scenario map

```mermaid
flowchart TD
 A[Interview incident] --> B[Read error and metrics]
 B --> C[Identify source IR network or sink]
 C --> D[Choose targeted correction]
 D --> E[Test correctness and performance]
 E --> F[Document prevention]
```

## References
- [ADF Copy Activity](https://learn.microsoft.com/en-us/azure/data-factory/copy-activity-overview)
- [Integration Runtime](https://learn.microsoft.com/en-us/azure/data-factory/concepts-integration-runtime)
- [Expressions](https://learn.microsoft.com/en-us/azure/data-factory/how-to-expression-language-functions)
- [Mapping Data Flow](https://learn.microsoft.com/en-us/azure/data-factory/concepts-data-flow-overview)
- [Copy troubleshooting](https://learn.microsoft.com/en-us/azure/data-factory/copy-activity-performance-troubleshooting)
- [CI/CD](https://learn.microsoft.com/en-us/azure/data-factory/continuous-integration-deployment)
- [Disaster recovery](https://learn.microsoft.com/en-us/azure/data-factory/pipelines-disaster-recovery)
