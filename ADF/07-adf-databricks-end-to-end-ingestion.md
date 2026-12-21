# 07 — Azure Data Factory + Azure Databricks: End-to-End Ingestion and Processing
**Track:** Senior Azure Data Engineer / C2C | Beginner → Advanced | ASD-STE100-inspired simplified technical English

Read modules 01–04 first. This module connects them to Spark and Delta Lake. Examples use synthetic banking transactions. Names, paths and dates are examples, not live resources. Code requires a configured workspace, storage and permissions.

## 1. The mental model
ADF is the coordinator. ADLS Gen2 is the persistent storage. Databricks supplies distributed processing. Delta Lake adds transactional table behavior to data files.

```mermaid
flowchart LR
 SQL[(SQL Server)] --> COPY[ADF Copy Activity]
 API[REST API] --> COPY
 COPY --> RAW[(ADLS Landing)]
 RAW --> BR[Databricks Bronze]
 BR --> SI[Silver Delta]
 SI --> GO[Gold Delta]
 GO --> BI[SQL warehouse / BI]
 ADF[ADF Pipeline] -. schedules .-> COPY
 ADF -. invokes .-> BR
 ADF -. validates .-> GO
```

| Component | Responsibility | Example |
|---|---|---|
| ADF | Trigger, move, coordinate, retry and monitor | Copy then run job |
| Integration Runtime | Copy connectivity and execution | SHIR for private SQL |
| ADLS Gen2 | Durable file storage | Raw Parquet files |
| Databricks compute | Execute Spark/SQL transformations | Clean and merge |
| Delta Lake | Transaction log and consistent table versions | Silver transactions |
| Unity Catalog | Govern data objects and storage access | prod.silver.transactions |
| Databricks SQL warehouse | Serve SQL queries | BI reads Gold |
Important: ADF does not send a Spark DataFrame to Databricks. It passes small parameters; the data remains in storage. Databricks reads the data independently. The ADF IR does not execute the Databricks notebook.

## 2. Choose the integration architecture
| Pattern | Data path | Best fit |
|---|---|---|
| ADF Copy then Databricks | Source → ADLS → Spark → Delta | Hybrid enterprise sources, replayable landing |
| ADF invokes Databricks Job only | Databricks reads supported source and writes Delta | All processing already owned by Databricks |
| ADF Delta Lake connector | Source → Azure Storage/staging → Databricks Delta | Supported direct table copy requirements |
| Auto Loader | New ADLS files → Bronze Delta | Incremental file ingestion |
| Lakeflow Connect / Spark streaming | Supported database/SaaS/event source → Databricks | Native ingestion or low-latency needs |
| Databricks exports then ADF copies | Gold → export location → SQL/Synapse/etc. | Downstream systems outside lakehouse |

The ADF Azure Databricks Delta Lake connector uses Databricks compute and may use temporary Azure Storage staging. Check connector-specific authentication, catalog/table support and runtime requirements; do not assume it supports every Unity Catalog configuration. Do not write ordinary Parquet files directly into a Delta table directory: they will not automatically become committed Delta rows.

ADF is useful for enterprise-wide dependencies and hybrid connectivity. Lakeflow Jobs is useful for Databricks-native task graphs. Use one owner for each schedule/retry boundary. Do not trigger the same job independently from both systems.

## 3. End-to-end example — requirements
A bank has SQL table dbo.Transactions:
```sql
CREATE TABLE dbo.Transactions (
 transaction_id bigint PRIMARY KEY,
 customer_id varchar(20) NOT NULL,
 amount decimal(18,2) NOT NULL,
 status varchar(20) NOT NULL,
 modified_utc datetime2 NOT NULL
);
INSERT INTO dbo.Transactions VALUES
(1,'C1',100,'POSTED','2026-01-01T10:00:00'),
(2,'C1',200,'POSTED','2026-01-01T10:10:00'),
(3,'C2',50,'POSTED','2026-01-01T10:20:00');
```
Later:
```sql
UPDATE dbo.Transactions SET amount=250,modified_utc='2026-01-01T11:10:00' WHERE transaction_id=2;
INSERT INTO dbo.Transactions VALUES
(4,'C2',70,'POSTED','2026-01-01T11:20:00');
```
Batch B001 covers (09:00,11:00]; B002 covers (11:00,12:00], UTC on January 1. Assume updates occur after the initial extract; a mutable source table cannot reconstruct historical versions from timestamps alone.

| Batch | Extracted IDs | Count |
|---|---|---:|
| B001 | 1,2,3 | 3 |
| B002 | 2,4 | 2 |

Expected Silver after both batches: (1,C1,100), (2,C1,250), (3,C2,50), (4,C2,70). Expected Gold totals: C1=350, C2=120. Five raw change records become four current records.

## 4. Set up Azure resources and authentication
Create or use approved DEV resources: ADF, ADLS Gen2, Databricks workspace, source SQL and Unity Catalog metastore/catalog. Use separate DEV/QA/PROD identities and storage locations. Do not provision paid compute outside your sandbox.

```mermaid
flowchart TD
 A[ADF execution identity] -->|Read| S[(SQL source)]
 A -->|Write| L[(ADLS landing)]
 A -->|Invoke permitted activity| W[Databricks workspace]
 R[Databricks run identity] -->|Unity Catalog grants| C[Catalog schema table volume]
 M[Access Connector managed identity] -->|Azure storage authorization| L
 C --> M
```

These are separate permission boundaries. The factory identity that launches a notebook is not automatically the storage identity of Spark. The actual authorization depends on connector, compute and job run-as settings.

### ADF linked services
- LS_SQL: source server, database, supported identity/credential and selected IR.
- LS_ADLS: storage account, authentication and IR. Grant only required data-plane access and ACLs where applicable.
- LS_Databricks: workspace, supported authentication and compute configuration. Test connection. Prefer managed identity where supported; follow activity-specific workspace authorization requirements. A legacy PAT is a secret; store in Key Vault, rotate, never commit it.
- LS_KeyVault if required: references secrets without exposing values to Git.

For managed identity notebook integration, follow Microsoft's documented Azure Databricks resource role requirements; limit the scope to the necessary resource. Also verify workspace permissions, compute policy/use permissions, notebook permissions or job run permissions as applicable. Azure RBAC alone does not grant Unity Catalog table privileges.

### Databricks storage access
For modern Unity Catalog deployments, create an Azure Databricks Access Connector with managed identity. Authorize that identity to required Azure storage, create a Unity Catalog storage credential and external location, then create an external volume for landing files. Grant the processing identity USE CATALOG, USE SCHEMA, READ VOLUME (and WRITE VOLUME if necessary), SELECT/MODIFY on target tables and creation privileges only when required. Administrators provision these objects.

Example paths:
- Azure: abfss://landing@examplestorage.dfs.core.windows.net/transactions/
- Databricks volume: /Volumes/finance/ingest/landing/transactions/
- Managed table: finance.silver.transactions

A volume is for files; a table is for tabular data. Use Unity Catalog managed tables for curated data where appropriate. DBFS root and legacy mounts are older patterns, not the preferred design for new governed workloads. Do not overlap external volume/table paths or manually edit managed table files.

### Networking
ADF → SQL/ADLS and Databricks → ADLS are different routes. A successful ADF Copy does not prove Databricks can read the files. Check SHIR reachability, managed private endpoints, Databricks networking, firewall, private DNS and endpoint approval separately.

## 5. ADF pipeline design (step by step)
In ADF Studio:
1. Manage → Linked services: configure SQL, ADLS and Databricks.
2. Author → Datasets: create DS_SQL_Transactions and DS_Landing_Parquet. Add a string folder parameter to the sink dataset.
3. Author → Pipelines: create PL_Transactions_E2E. Add parameters batchId, oldWatermark, newWatermark, batchDate.
4. Add Lookup activities or a control-table procedure to obtain a durable checkpoint and capture an upper bound.
5. Add Copy activity CopyTransactions. Select a bounded source query; configure sink folder and mapping.
6. Add validation and a completion manifest or durable READY status. Only a complete batch is eligible for processing.
7. Add Databricks Notebook Activity or Databricks Job Activity. Connect using success dependency.
8. Add validation, audit and checkpoint commit as appropriate. Connect failure branches to logging and explicit failure propagation.

```mermaid
flowchart TD
 T[Schedule or window trigger] --> L[Read checkpoint]
 L --> U[Capture upper bound / claim batch]
 U --> C[Copy to staging]
 C --> V{Landing validated?}
 V -- No --> F[Log failure; keep checkpoint]
 V -- Yes --> R[Mark batch READY]
 R --> N[Databricks processing]
 N --> Q{Target validated?}
 Q -- No --> F
 Q -- Yes --> A[Commit checkpoint and audit]
 C -. failure .-> F
 N -. failure .-> F
```

A source watermark extract uses a trusted typed parameter mechanism or validated query inputs:
```sql
SELECT transaction_id,customer_id,amount,status,modified_utc
FROM dbo.Transactions
WHERE modified_utc > @old AND modified_utc <= @new;
```
These SQL variables are conceptual; ADF query text does not bind them automatically. Use a supported parameterized stored procedure/query mechanism or validated dynamic SQL. CDC sequence is preferable where timestamp consistency cannot be guaranteed. Capture deletes explicitly through CDC or tombstones; timestamp filters do not capture hard deletes.

Dynamic folder example:
```text
@concat('transactions/batch=',pipeline().parameters.batchId)
```
Dataset directory uses @dataset().folder. Bind the dataset folder parameter from the activity. File names are connector-dependent. Each batch must have a stable logical ID; an ADF run ID is useful for attempt correlation but changes on rerun.

Landing:
```text
landing/transactions/batch=B001/part-....parquet
landing/transactions/batch=B002/part-....parquet
```
Keep manifests outside data file glob paths, or filter them out explicitly. A retry must not append uncontrolled duplicates to a partial landing directory. Use isolated attempt paths and publish a manifest referencing the validated attempt, or a controlled clean/rebuild of an unpublished batch.

### Two valid checkpoint strategies
- End-to-end checkpoint: advance source checkpoint after Silver/Gold validation. Requires safe replay of landing and all downstream writes.
- Decoupled checkpoints: advance extraction checkpoint after durable landing and verified manifest; Databricks tracks its own progress separately. This allows source ingestion to continue if Spark is down.
Do not mix these semantics. Choose based on replay guarantees, retention and SLA.

## 6. How ADF invokes Databricks
### Option A — Notebook Activity
Create a notebook /Shared/ingestion/transactions. Select linked service and notebook path. Under Base parameters configure:
| Name | Value |
|---|---|
| batchId | @pipeline().parameters.batchId |
| inputPath | @concat('/Volumes/finance/ingest/landing/transactions/batch=',pipeline().parameters.batchId) |
| adfRunId | @pipeline().RunId |
| batchDate | @pipeline().parameters.batchDate |

For an attempt-specific path, pass the exact validated path from your manifest instead of reconstructing it.
Notebook widgets receive strings:
```python
dbutils.widgets.text("batchId", "")
dbutils.widgets.text("inputPath", "")
dbutils.widgets.text("adfRunId", "")
dbutils.widgets.text("batchDate", "")
batch_id = dbutils.widgets.get("batchId")
input_path = dbutils.widgets.get("inputPath")
adf_run_id = dbutils.widgets.get("adfRunId")
batch_date = dbutils.widgets.get("batchDate")
if not batch_id or not input_path:
    raise ValueError("Missing required batch parameters")
```
Use trusted paths; validate prefixes and batch identifiers. Do not pass credentials in widgets.
Return only small metadata:
```python
import json
dbutils.notebook.exit(json.dumps({"batchId": batch_id, "status": "OK"}))
```
ADF reads @activity('RunNotebook').output.runOutput. For a JSON string return, use json() to parse it if needed; inspect the actual output type before choosing an expression. A returned ERROR string does not necessarily mark the activity failed. Raise an exception when processing fails.

### Option B — Databricks Job Activity
Create a Lakeflow Job with Bronze, Silver, Gold and Validate tasks. Configure job compute, run-as identity, libraries, task dependencies, job parameters, retry and concurrency. In ADF select Databricks Job Activity and the job ID; configure supported job parameters. Check current activity support in your factory.
Prefer job orchestration when Databricks owns a multi-task workflow and ADF needs only to coordinate external systems.

### Option C — Other execution interfaces
ADF supports Databricks Python and JAR activities for applicable workloads. Jobs API via Web Activity is an alternative if needed: authenticate securely, submit run, store returned run ID, poll terminal state with bounded Until/Wait, propagate failures and avoid duplicate submission. Use API idempotency mechanisms where supported. A successful HTTP submit is not successful Spark processing. Check cancellation and timeout behavior; an ADF timeout may require explicit downstream cancellation/reconciliation.

### Compute selection
| Compute | Use |
|---|---|
| Existing interactive compute | Development/debug; shared contention and idle cost |
| New job compute | Isolated repeatable scheduled execution |
| Instance pool | Reduce startup latency where supported |
| Serverless jobs compute | Where supported by workspace, workload and governance requirements |

Configure runtime compatibility, access mode, policies, worker size, autoscaling and library versions. ADF DIUs do not increase Spark executor memory. ADF linked service compute options and Lakeflow Job compute options are not identical.

## 7. Bronze → Silver → Gold (guided implementation)
Provision catalog/schemas and tables with an administrator. Example DDL on Databricks SQL or Spark SQL:
```sql
CREATE TABLE IF NOT EXISTS finance.bronze.transactions (
 transaction_id BIGINT, customer_id STRING, amount DECIMAL(18,2),
 status STRING, modified_utc TIMESTAMP, batch_id STRING
) USING DELTA;
CREATE TABLE IF NOT EXISTS finance.silver.transactions (
 transaction_id BIGINT, customer_id STRING, amount DECIMAL(18,2),
 status STRING, modified_utc TIMESTAMP
) USING DELTA;
```
### Bronze: preserve source records
Bronze stores source data with provenance; landing is the original extracted files. Do not confuse landing with a committed Bronze Delta table.
```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window
spark.conf.set("spark.sql.session.timeZone", "UTC")
raw = spark.read.parquet(input_path)
bronze = raw.select(
    F.col("transaction_id").cast("long").alias("transaction_id"),
    F.col("customer_id").cast("string").alias("customer_id"),
    F.col("amount").cast("decimal(18,2)").alias("amount"),
    F.col("status").cast("string").alias("status"),
    F.col("modified_utc").cast("timestamp").alias("modified_utc")
).withColumn("batch_id", F.lit(batch_id))
bronze.createOrReplaceTempView("incoming_batch")
```
For this controlled snapshot example, batch + transaction ID is unique. Assert it before merging; for CDC with multiple events per key use the event sequence as identity.
```python
if bronze.filter("transaction_id IS NULL OR modified_utc IS NULL").limit(1).count():
    raise ValueError("Invalid source key or timestamp")
if bronze.groupBy("transaction_id").count().filter("count > 1").limit(1).count():
    raise ValueError("Duplicate key in snapshot batch")
spark.sql("""
MERGE INTO finance.bronze.transactions t
USING incoming_batch s
ON t.batch_id = s.batch_id AND t.transaction_id = s.transaction_id
WHEN NOT MATCHED THEN INSERT *
""")
```
This makes an immutable batch replay-safe under the stated key assumptions and single-writer policy. Reject conflicting content for an already committed batch via manifest/checksum validation. In production preserve source bytes in landing, capture file name, extraction time, source system, batch and attempt identifiers; quarantine parsing errors instead of silently casting them to null.

### Silver: clean, deduplicate, upsert
```python
valid = spark.table("finance.bronze.transactions").filter(F.col("batch_id")==batch_id)
bad = valid.filter(
    F.col("customer_id").isNull() | F.col("amount").isNull() |
    F.col("status").isNull()
)
if bad.limit(1).count():
    raise ValueError("Quality check failed")
# Example assumes one event per transaction per batch.
# For CDC use a deterministic source sequence for ties.
silver_input = valid.drop("batch_id")
silver_input.createOrReplaceTempView("silver_input")
spark.sql("""
MERGE INTO finance.silver.transactions t
USING silver_input s
ON t.transaction_id = s.transaction_id
WHEN MATCHED AND s.modified_utc > t.modified_utc THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")
```
For equal timestamps with different content, fail or resolve by reliable source sequence; do not choose arbitrary rows. For event batches with repeated keys, use row_number over key ordered by source sequence descending, and validate unique source keys before MERGE. A MERGE can fail or become ambiguous when several source rows match the same target.

### Gold: business aggregates
For a small teaching dataset recompute the full aggregate:
```sql
CREATE OR REPLACE TABLE finance.gold.customer_totals
USING DELTA AS
SELECT customer_id, SUM(amount) AS total_amount
FROM finance.silver.transactions
WHERE status = 'POSTED'
GROUP BY customer_id;
```
For large tables use affected keys/partitions or suitable incremental logic, including deletions and changed customer assignments. Full recompute is not always affordable. Multiple Delta tables do not form one automatic cross-table transaction. Publish a completion marker for downstream readers after all required tables validate.

### Validate
Expected counts: Bronze=5, Silver=4, Gold=2 after B001+B002. Replaying B002 must not change these counts or totals. Test exact values, not counts alone. Return small status and counts, log detailed results in an audit Delta/SQL table. Never collect entire datasets to the driver just to return ADF output.

## 8. Delta Lake and change handling
Delta stores data files plus a transaction log. Readers use committed versions. ACID protects table operations, not every external activity in the ADF pipeline.
- Schema enforcement: reject incompatible writes; explicitly approve schema evolution.
- MERGE: update/insert/delete based on keys and conditions.
- CDC: carry operation and sequence. Delete matching target for D, update/insert for I/U. Preserve a durable delete sequence or tombstone where late events could resurrect deleted keys.
- SCD1: overwrite current attributes. SCD2: expire old version and insert new version; build transactional logic that handles both operations and exactly one current record.
- Change Data Feed: consume downstream Delta changes when enabled; maintain version checkpoint and retention. It is different from SQL source CDC.
- Time travel: inspect earlier table versions within retention; not a substitute for backups.
- OPTIMIZE/compaction: reduce small file overhead where appropriate; use supported clustering features based on access patterns.
- VACUUM: removes old unreferenced files according to retention; do not reduce retention blindly because streaming readers, recovery and time travel depend on retained files.
- Unity Catalog managed table maintenance features may automate parts of optimization; verify settings instead of duplicating work.

## 9. Batch ingestion vs incremental files vs streaming
```mermaid
flowchart LR
 S[ADF batch Copy] --> L[(ADLS files)]
 L --> B[Batch spark.read]
 L --> A[Auto Loader]
 A --> C[(Durable checkpoint)]
 B --> D[(Delta)]
 A --> D
```
Batch read: process an explicit manifest or batch path. Use for controlled historical intervals.
COPY INTO: Databricks SQL file ingestion with file tracking for supported formats and scenarios. Use for simpler incremental file loads.
Auto Loader: cloudFiles source discovers new files and tracks them in a durable checkpoint. Good for growing file collections. Structured Streaming processes micro-batches. AvailableNow processes currently available input then stops, useful for scheduled ADF-triggered jobs.
Lakeflow Spark Declarative Pipelines can manage ingestion, dependencies and expectations; Lakeflow Connect provides supported native connectors. For continuous event streams, use appropriate Event Hubs/Kafka integration and a long-running Databricks workload rather than triggering an ADF pipeline per message.

### Auto Loader example (alternative Bronze design, not simultaneous with section 7)
Use a dedicated input directory containing immutable Parquet data files only and dedicated metadata volume. Provision a separate target table through streaming write.
```python
source = "/Volumes/finance/ingest/landing/stream_transactions"
meta = "/Volumes/finance/ingest/state/transactions_v1"
query = (spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "parquet")
    .option("cloudFiles.schemaLocation", meta + "/schema")
    .load(source)
    .writeStream.format("delta")
    .option("checkpointLocation", meta + "/checkpoint")
    .trigger(availableNow=True)
    .toTable("finance.bronze.transactions_stream"))
query.awaitTermination()
```
Use separate stable checkpoint locations for independent streams and targets. Do not delete checkpoints on every ADF run. Do not run two streams against the same checkpoint simultaneously. With supported Delta streaming sinks, checkpointing provides file/stream processing guarantees; it does not deduplicate duplicate business events written to different files. If using foreachBatch MERGE, implement idempotent batch processing because foreachBatch is at-least-once by default. AvailableNow is not a perpetual real-time stream. Schema evolution/rescued data handling must be planned; test restart behavior on compatible schema changes. Use managed file events when supported, or listing where appropriate.
An extraction watermark tracks source changes; an Auto Loader checkpoint tracks file/stream progress; a Structured Streaming event-time watermark controls late-event state. These are three different things.

## 10. Metadata-driven orchestration for 100 tables
Control configuration:
| table | source | mode | key | target | enabled |
|---|---|---|---|---|---|
| Transactions | SQL | incremental | transaction_id | silver.transactions | true |
| Customers | SQL | CDC | customer_id | silver.customers | true |
| Products | SQL | full | product_id | silver.products | true |

```mermaid
flowchart TD
 M[Master ADF] --> L[Lookup configuration]
 L --> F[Bounded ForEach]
 F --> P[Child pipeline per table]
 P --> C[Copy / manifest]
 C --> J[Databricks job with table config]
 J --> V[Validate and audit]
```
Pass table identifier, source path, batch ID, keys and load mode. Validate identifiers against allowlist. Avoid one cluster per tiny table when batching compatible tasks is cheaper; avoid one huge job when independent recovery matters. Use dependency groups for dimensions/facts. Store checkpoints per source table; limit simultaneous SQL queries and Databricks runs. Separate job parameters from credentials.

## 11. Failure, retry, rerun and recovery
| Failure | What to do |
|---|---|
| Copy failed halfway | Do not publish incomplete landing. Retry isolated attempt or clean unpublished data. |
| Copy succeeded, notebook failed | Reuse validated landing; rerun processing without unnecessary extraction. |
| Notebook committed Silver, Gold failed | Replay safely; rebuild affected Gold; validate before completion. |
| All data committed, checkpoint failed | Reconcile durable audit and replay idempotently before advancing. |
| ADF timed out but Databricks still runs | Check Databricks run state before retry; cancel or reconcile. |
| Duplicate trigger | Claim stable batch ID in durable control storage; prevent concurrent writer. |
| Schema changed | Quarantine or approve migration; replay original landing. |
| CDC retention expired | Stop normal incremental load; establish new consistent baseline. |
| Source records changed after extraction | Replay immutable landing rather than re-querying mutable history. |

```mermaid
stateDiagram-v2
 [*] --> CLAIMED
 CLAIMED --> LANDED: validated Copy
 LANDED --> PROCESSING: job starts
 PROCESSING --> VALIDATED: target checks pass
 VALIDATED --> COMMITTED: checkpoint and audit
 CLAIMED --> FAILED
 PROCESSING --> FAILED
 FAILED --> CLAIMED: safe replay
 COMMITTED --> [*]
```
Use bounded retries for transient issues only. Record terminal failures. ADF retries can create a new Databricks run; job/task retries may also occur. Coordinate retry layers to avoid multiplicative load. Do not claim end-to-end exactly-once without testing all side effects. Backfills use explicit intervals and separate checkpoint handling. Store source extraction bounds, manifest, attempt ID and target status durably.

## 12. Monitoring and production troubleshooting
Correlate ADF pipeline run ID + activity run ID + Databricks job/run ID + stable batch ID. Include them in audit logs. Do not log secrets or sensitive transaction rows.
Audit fields: table, batch_id, attempt_id, source_from, source_to, manifest_path, rows_read, rows_landed, rows_accepted, rows_rejected, rows_inserted, rows_updated, rows_deleted, status, start/end UTC, error category, ADF run ID, Databricks run ID. Some write metrics depend on runtime and operation; obtain from supported Delta history/operation metrics or explicit audit queries.

| Symptom | First investigation |
|---|---|
| ADF cannot reach SQL | SHIR/IR, DNS, port, network and authentication |
| Copy slow | ADF copy output, source execution plan, network, sink throughput |
| Databricks 403 / permission denied | Workspace run permission, compute policy, UC grants, storage identity and ACL |
| File not found | Exact path, manifest readiness, environment, volume mapping |
| Notebook startup slow | Compute provisioning, pool/policy, library installation |
| Spark job slow | Spark UI stage/task metrics, skew, shuffle, spill, GC |
| Driver OOM | collect/toPandas, oversized results, driver logs |
| Executor OOM | Large/skewed partitions, joins, caching, executor metrics |
| MERGE multiple match | Duplicate source business keys, deterministic ordering |
| Streaming reprocesses files | Changed checkpoint, new paths, duplicated upstream files |
| Gold count incorrect | Source bounds, dedup keys, filters, deletes, joins and validation |

Production incident example: ADF Copy completes in 5 minutes but notebook takes 80 minutes instead of 10. Check Databricks run timeline. If 60 minutes is compute provisioning, optimize startup rather than Spark code. If a single task reads 110 GB while others read 400 MB, investigate skew and join strategy. Validate both performance and correctness after changes.

## 13. Performance and cost across both systems
Total duration = orchestration/queue + copy + compute startup + Spark processing + validation/publish (when sequential). Measure each.
- Source: incremental filters, column pruning, indexed predicates and bounded parallel reads.
- ADF: tune Azure IR DIUs and parallel copy only if evidence warrants; SHIR capacity is separate.
- Landing: use appropriate Parquet files, avoid millions of tiny files, balance file sizes.
- Spark: inspect physical plan; use predicate/partition pruning, AQE, suitable joins, selective caching, correct partitioning and Photon where supported and justified.
- Delta: compact and cluster based on workload; avoid high-cardinality partition columns; test MERGE pruning without breaking correctness.
- Compute: right-size and terminate idle compute; use job compute or supported serverless/pools based on measured needs.
- Scheduling: avoid duplicate schedules and overlapping jobs; batch small work where useful.
Costs include ADF operations/data movement, ADLS transactions/storage/network, Databricks DBUs and applicable infrastructure. Track cost per successful batch, not just hourly compute price.

## 14. DEV → QA → PROD deployment
```mermaid
flowchart LR
 G[Git pull request] --> A[ADF validate and ARM export]
 G --> B[Databricks tests and bundle validation]
 A --> Q[QA factory]
 B --> D[QA workspace job]
 Q --> T[End-to-end synthetic test]
 D --> T
 T --> P[Approval and PROD promotion]
```
ADF definitions and Databricks code/jobs have separate deployment artifacts. Use Azure DevOps or GitHub Actions with approved deployment identities. ADF: Git-connected DEV, validate/export ARM, environment parameters, pre/post deployment trigger management. Databricks: version notebooks/Python packages and job definitions with Declarative Automation Bundles (formerly Databricks Asset Bundles) or supported infrastructure tooling. Pin library/runtime versions as appropriate.
Deploy prerequisite network, identity, catalogs, schemas and grants. Deploy compatible Databricks job/code before enabling ADF activity that invokes it. Job IDs and workspace URLs may differ by environment. Resolve from deployment outputs/configuration, not hard-coded DEV IDs. Keep secrets in approved stores. Use same tested artifact versions across stages. Stop affected triggers when required, smoke test with synthetic data, verify expected counts, restore intended trigger state. Rollback code and orchestration together when compatibility demands it; data repair is separate.

## 15. Serving and outbound ingestion
Gold Delta tables can serve Databricks SQL/BI directly through authorized connections. For downstream SQL Server, Synapse or other systems, choose supported ADF Delta connector or Databricks export to a controlled ADLS path then ADF Copy. Use staging plus transactional sink merge where available. Reconcile exported and loaded rows; respect privacy policies, network and downstream schema. Never copy managed Delta directory contents as if they were a current snapshot.

## 16. Hands-on mini lab (optional 60-minute integration extension)
Prerequisites: pre-provisioned ADF, Databricks, SQL and ADLS/UC access; permissions to run compute. Not a guaranteed O'Reilly sandbox capability. Do not provision paid resources outside sandbox.
0–10 min: verify both identities and storage access; create synthetic source.
10–25 min: create ADF linked services/datasets and Copy B001 to landing.
25–40 min: invoke notebook with batch ID/path; process Bronze/Silver; inspect output.
40–50 min: insert/update B002; run again; validate expected counts/totals.
50–60 min: replay B002; prove no duplicate effects; inspect run IDs and stop compute.
If Databricks unavailable, complete ADF landing lab and use synthetic local Spark/Delta where installed; this does not prove the live ADF–Databricks integration. If SQL unavailable, use two provided synthetic Parquet/CSV batches and adapt schema/reader; this tests file ingestion rather than SQL change capture.

## 17. Interview practice — integration-specific questions
1. Where does the data travel when ADF invokes a notebook? → Storage to Spark, not through notebook parameters.
2. What is the difference between ADF IR and Databricks compute? → Copy execution/connectivity versus Spark execution.
3. How do you pass the batch date to Databricks? → ADF base/job parameters, notebook widgets, trusted typed validation.
4. How do you return status? → Small notebook exit value; inspect runOutput; raise exceptions for failure.
5. Notebook Activity versus Job Activity? → Single notebook invocation versus existing job task graph and job configuration.
6. When would you use direct Delta connector? → Supported table-copy path with Databricks compute and possible staging; verify compatibility.
7. How do you prevent duplicate records on rerun? → Stable batch, immutable landing, deterministic key and sequence, idempotent MERGE.
8. Why are Bronze and landing different? → Raw extracted files versus committed raw Delta table with lineage.
9. How do you handle hard deletes? → Source CDC/tombstones and ordered target delete logic.
10. What is the difference between source watermark and streaming checkpoint? → Source change boundary versus durable ingestion/stream progress.
11. Why use Auto Loader? → Incremental cloud file discovery and checkpointed processing.
12. How do you schedule Auto Loader from ADF? → Invoke a bounded AvailableNow job; reuse checkpoint and await completion.
13. Why is successful Copy not proof of Databricks access? → Separate network paths, identities and UC permissions.
14. How do you investigate a failed MERGE? → Check duplicate keys, schema, privileges, sequence, target state and concurrent writers.
15. How do you deploy both systems? → Coordinated versioned ADF ARM and Databricks job/code artifacts, environment config and smoke tests.
16. How do you recover after Silver succeeded but Gold failed? → Reuse landing/committed Silver, safely replay affected Gold and validate.
17. How do you handle schema evolution? → Preserve raw, approve compatible changes, quarantine incompatible changes and test readers.
18. How do you scale 100 tables? → Metadata, bounded orchestration, per-table state and job batching where justified.
19. How do you troubleshoot slow end-to-end execution? → Separate copy, startup and Spark metrics before choosing a fix.
20. When is ADF unnecessary? → If all supported ingestion and dependencies are owned by Databricks, native jobs/pipelines may simplify architecture.

## 18. One-minute revision card
```text
ADF = orchestration + movement
ADLS = durable landing
DATABRICKS = Spark processing
DELTA = transactional table
UNITY CATALOG = governed access
PARAMETERS = small control information
MANIFEST = complete batch contract
CHECKPOINT = durable progress
MERGE = key-based replay-safe writes when correctly designed
MONITOR = ADF runs + Databricks runs + audit
CI/CD = coordinated, versioned artifacts
```
Senior answer structure: requirement → architecture → data path → identity → incremental strategy → failure/replay → performance → validation → deployment.

## Official documentation
- [ADF Copy Activity](https://learn.microsoft.com/en-us/azure/data-factory/copy-activity-overview)
- [ADF Databricks Notebook Activity](https://learn.microsoft.com/en-us/azure/data-factory/transform-data-databricks-notebook)
- [ADF notebook walkthrough](https://learn.microsoft.com/en-us/azure/data-factory/transform-data-using-databricks-notebook)
- [ADF Databricks Job Activity](https://learn.microsoft.com/en-us/azure/data-factory/transform-data-databricks-job)
- [ADF Delta Lake connector](https://learn.microsoft.com/en-us/azure/data-factory/connector-azure-databricks-delta-lake)
- [Databricks Unity Catalog storage](https://learn.microsoft.com/en-us/azure/databricks/getting-started/starter-journey/access-your-data/cloud-object-storage/azure)
- [Auto Loader](https://learn.microsoft.com/en-us/azure/databricks/ingestion/cloud-object-storage/auto-loader/)
- [Auto Loader with Unity Catalog](https://learn.microsoft.com/en-gb/azure/databricks/ingestion/cloud-object-storage/auto-loader/unity-catalog)
- [Lakeflow Jobs](https://learn.microsoft.com/en-us/azure/databricks/jobs/)
- [ADF CI/CD](https://learn.microsoft.com/en-us/azure/data-factory/continuous-integration-deployment)
Examples are instructional and have not been executed against a live Azure environment. Validate current connector options, permissions, runtime versions and sandbox limits before implementation.
