# 03 — Production ingestion patterns

**Beginner to advanced | ASD-STE100-inspired simplified technical English**

Read module 02 first. This module teaches you how to move data reliably every day, not just how to make a Copy Activity succeed once.

All business examples below are synthetic. They are interview practice scenarios, not claims of actual production experience. The examples have not been executed in Azure.

## Learning path

| Level | Topic | Business question |
|---|---|---|
| 1 | Full and incremental load | How do we avoid copying unchanged data? |
| 2 | Watermarks, CDC and Change Tracking | How do we know what changed? |
| 3 | Metadata-driven ingestion | How do we manage 100 tables? |
| 4 | REST APIs and files | How do we ingest from different systems? |
| 5 | Recovery, audit and backfills | How do we prevent missing or duplicate data? |
| 6 | Mapping Data Flow and data quality | How do we clean and validate data? |
| 7 | SCD Type 1 and Type 2 | How do we manage changes to customer information? |

# Level 1 — Full and incremental load

## 1. Understand the business problem

Imagine you work for a bank. SQL Server stores customer transactions. Every morning, the reporting team needs updated data in Azure.

```mermaid
flowchart LR
 S["On-premises SQL Server"] --> I["Self-hosted IR: copy execution"]
 I --> L["ADLS landing"]
 A["ADF: orchestration"] -. controls .-> I
 A -. invokes .-> D["Databricks"]
 L --> D
 D --> G["Delta tables and reports"]
```

ADF orchestrates the pipeline. Self-hosted Integration Runtime (SHIR) executes the supported copy from the private source. ADLS stores the files. Databricks transforms the data if required. A database or another durable control store records progress.

Imagine yesterday's source table looked like this:

| transaction_id | amount | last_modified |
|---|---:|---|
| 101 | 100 | Dec 23 08:00 |
| 102 | 200 | Dec 23 09:00 |
| 103 | 300 | Dec 23 10:00 |

Today transaction 102 changes from 200 to 250, and transaction 104 is inserted.

| transaction_id | amount | last_modified |
|---|---:|---|
| 101 | 100 | Dec 23 08:00 |
| 102 | 250 | Dec 24 01:10 |
| 103 | 300 | Dec 23 10:00 |
| 104 | 500 | Dec 24 01:20 |

Which rows should we copy today? It depends on the load strategy.

## 2. Full load — copy everything

```sql
SELECT transaction_id, amount, last_modified
FROM dbo.Transactions;
```

This returns all four rows.

Full load is useful for the initial load, a small reference table or an approved full rebuild. If the target represents the latest snapshot, replace it safely after validation. Do not append a complete snapshot every day to a current-state table.

## 3. Incremental load — copy only changes

Instead of copying all four records, copy 102 and 104. They are the rows that changed today.

Imagine the production table has 500 million rows and only 250,000 rows change every day.

| Method | Rows extracted |
|---|---:|
| Full load | 500,000,000 |
| Incremental load | 250,000 |

The incremental extraction reads 0.05% as many records in this example, a 99.95% reduction in extracted row count. This does not guarantee a 2,000-times speed improvement. Query plans, indexes, startup overhead and processing costs matter.

```mermaid
flowchart TD
 A["500 million source rows"] --> B{"Load type"}
 B -- Full --> C["Copy all selected rows"]
 B -- Incremental --> D["Copy 250,000 changed rows"]
 C --> E["Validated snapshot publication"]
 D --> F["Merge changed records"]
```

**Checkpoint:** A full load copies all selected data. An incremental load copies changes. A full load is not automatically bad; it may be simpler for a small table.

# Level 2 — How to identify changes

## 4. Watermark — a saved bookmark

Imagine reading a book. Yesterday you stopped at page 100. Today you read pages 101 to 150. You save page 150 as your new bookmark only when you finish.

A watermark works in a similar way. It records the source progress that the pipeline has successfully committed.

We will use timestamps for a beginner example. All example timestamps below are UTC, on Dec 24, unless otherwise stated.

| ID | last_modified |
|---|---|
| 201 | 09:55 |
| 202 | 10:00 |
| 203 | 10:15 |
| 204 | 10:45 |
| 205 | 11:00 |
| 206 | 11:05 |

Old watermark = 10:00. New upper bound = 11:00.

| ID | Copy? | Reason |
|---|---|---|
| 201 | No | Before old watermark |
| 202 | No | Equal to old watermark |
| 203 | Yes | Inside the interval |
| 204 | Yes | Inside the interval |
| 205 | Yes | Equal to upper bound |
| 206 | No | After upper bound |

```sql
SELECT transaction_id, amount, last_modified
FROM dbo.Transactions
WHERE last_modified > @old
  AND last_modified <= @new;
```

The lower boundary is exclusive. The upper boundary is inclusive. On the next successful interval, 11:00 becomes the lower boundary.

These are SQL parameters, not ADF expressions. Use a supported typed query or procedure mechanism, or carefully validated dynamic queries. Never insert untrusted text into SQL. Use consistent time zones and precision.

## 5. Store the watermark in a control table

ADF variables disappear when a run finishes. Store progress in a durable database or equivalent control store instead.

```sql
CREATE TABLE dbo.ETL_Watermark (
    table_name varchar(100) PRIMARY KEY,
    last_watermark datetime2(7) NOT NULL
);
```

Example:

| table_name | last_watermark (UTC) |
|---|---|
| Transactions | 2026-12-24 10:00:00 |
| Customers | 2026-12-24 08:00:00 |

Each table has its own progress. Transactions can fail without incorrectly advancing the Customers checkpoint.

## 6. Build the incremental pipeline in ADF

Pipeline: PL_Incremental_Transactions.

```mermaid
flowchart TD
 A["Lookup_Old: read checkpoint"] --> B["Lookup_New: capture upper bound"]
 B --> C["Persist logical batch and boundaries"]
 C --> D["Copy bounded changes into landing"]
 D --> E["Validate and publish"]
 E --> F["Update checkpoint"]
 D -. failure .-> X["Log failure; keep old checkpoint"]
 E -. failure .-> X
```

### Step A — Lookup old watermark

Create Lookup_Old. Select the control database dataset. Enable First row only. Example SQL:

```sql
SELECT last_watermark
FROM dbo.ETL_Watermark
WHERE table_name = 'Transactions';
```

Sample Lookup output:

```json
{
  "firstRow": {
    "last_watermark": "2026-12-24T10:00:00"
  }
}
```

ADF expression:

```text
@activity('Lookup_Old').output.firstRow.last_watermark
```

This expression gets the saved value from the Lookup result.

### Step B — Capture the new upper bound

For a simple timestamp-based teaching example, Lookup_New queries:

```sql
SELECT MAX(last_modified) AS new_watermark
FROM dbo.Transactions;
```

Read the result with:

```text
@activity('Lookup_New').output.firstRow.new_watermark
```

If the source is empty, MAX can return null. Define an explicit no-data policy. Do not replace a valid checkpoint with null or move it backwards.

### Step C — Copy changes

Use the SQL filter from section 4 with the two captured values. Configure the Copy Activity to write into an isolated logical batch folder, for example:

```text
raw/transactions/batch_id=B20261224_1000_1100/
```

Here raw is the container or file system. The remaining text is the directory. Do not repeat the container name inside the directory by accident.

### Step D — Validate and publish

Check the expected extraction, accepted and rejected records, required columns and business totals. If processing is required, invoke the downstream workflow and verify its result.

### Step E — Update progress

Update the checkpoint after the agreed durable commit boundary.

```sql
UPDATE dbo.ETL_Watermark
SET last_watermark = @new
WHERE table_name = 'Transactions'
  AND last_watermark = @old;
```

Check that exactly one row was updated. Use controlled concurrency or a durable claim mechanism. The comparison with @old helps detect a conflicting checkpoint update; it does not replace a complete concurrency strategy.

Some designs advance the extraction checkpoint after validated durable landing and maintain a separate processing checkpoint for Databricks. Other designs commit an end-to-end checkpoint after downstream validation. State which model your project uses.

### Execution storyboard

| Frame | Action | Saved watermark |
|---|---|---|
| 1 | Start batch | 10:00 |
| 2 | Capture upper bound 11:00 | 10:00 |
| 3 | Copy the three eligible records | 10:00 |
| 4 | Validate and publish | 10:00 |
| 5 | Commit checkpoint | 11:00 |

If Copy fails at frame 3, the saved watermark remains 10:00. A safe retry uses the original captured boundaries.

## 7. Why a timestamp watermark can miss data

A timestamp is not always the same as the database commit order.

Example:

| Time | Event |
|---|---|
| 10:50 | A transaction is assigned last_modified = 10:50 |
| 11:00 | The ingestion process captures a boundary; that transaction is still uncommitted |
| 11:01 | Ingestion commits watermark 11:00 |
| 11:02 | The source transaction commits |

If the next query requests last_modified greater than 11:00, it can miss the transaction with timestamp 10:50.

Other problems: multiple records with equal timestamps, inaccurate clocks, missing modification updates and hard deletes.

Possible solutions:
- Use a reliable source change sequence or CDC feed.
- Use a source-consistent extraction strategy.
- Read an overlap before the old watermark and deduplicate or merge using keys and change ordering. A finite overlap only handles delays within its design assumptions.
- For pagination within a batch, use a deterministic tie-breaker where appropriate; this alone does not solve late commits.

**Senior interview point:** A timestamp filter is an implementation technique, not a guarantee of complete change capture.

## 8. CDC — Change Data Capture

Imagine the database keeps a separate history of changes.

| Change sequence | Operation | ID | Amount |
|---|---|---|---:|
| 501 | INSERT | 104 | 500 |
| 502 | UPDATE | 102 | 250 |
| 503 | DELETE | 103 | — |

This is a simplified view of CDC. Actual SQL Server CDC records have system metadata, LSNs (log sequence numbers), operation codes and potentially before/after update images.

```mermaid
flowchart LR
 S["SQL table changes"] --> C["CDC change history"]
 C --> A["ADF extraction: bounded change range"]
 A --> L["ADLS"]
 L --> M["Apply insert, update, delete"]
```

CDC can represent inserts, updates and deletes when enabled, supported and retained. A normal last_modified query cannot see a hard-deleted row because the row no longer exists.

In SQL Server, CDC reads changes from the transaction log into change tables asynchronously. Use the documented CDC functions, valid LSN ranges and operation semantics. Do not substitute wall-clock times for LSNs without a supported mapping.

### CDC retention

Change history is not necessarily kept forever. Suppose a pipeline is offline for seven days, while the source retains only three days of changes. The saved checkpoint might no longer be available.

Do not silently jump to the newest position. Detect the expired checkpoint, alert, and coordinate a consistent reinitialization or recovery from another retained source. Reconcile the rebuilt target before restarting normal extraction.

## 9. SQL Change Tracking versus CDC

SQL Change Tracking identifies changed keys and operation information. Retrieve current values separately when needed. It is not a complete record of every intermediate row version.

| Feature | Timestamp | Change Tracking | CDC |
|---|---|---|---|
| Detect insert/update | If reliable column | Yes | Yes |
| Detect hard delete | Generally no | Yes, changed key | Yes |
| Historical row images | No | No | Available according to CDC semantics |
| Progress | Timestamp | Change version | LSN/change range |
| Main risk | Late commits or missed updates | Version expiry and consistency | Retention expiry and change processing |

Change Tracking also requires version-retention checks and consistent retrieval of current values. Consult the source platform requirements.

**Interview answer:** I choose the mechanism based on whether the business needs a current snapshot, deletes, intermediate history and reliable replay.

# Level 3 — Metadata-driven ingestion

## 10. Why not create 100 pipelines?

Imagine a bank has Customers, Accounts and Transactions tables. Each needs ingestion. Then the project expands to 100 tables.

Building a separate pipeline for every table makes maintenance difficult. Instead, put information describing the work in a configuration table.

Metadata means information about the work, not the business records themselves.

| tableName | targetFolder | loadType | watermarkColumn | enabled |
|---|---|---|---|---:|
| Customers | customers | full | null | 1 |
| Transactions | transactions | incremental | last_modified | 1 |
| Accounts | accounts | full | null | 1 |
| Legacy | legacy | full | null | 0 |

enabled = 0 means skip that configuration row.

## 11. Parent pipeline and child pipeline

```mermaid
flowchart TD
 L["Parent: Lookup enabled configuration"] --> F["ForEach table"]
 F --> E["Execute child pipeline with one row"]
 E --> S{"loadType"}
 S -- full --> A["Full load"]
 S -- incremental --> B["Read per-table checkpoint and copy changes"]
 S -- other --> X["Fail unsupported configuration"]
 A --> V["Validate, publish, audit"]
 B --> V
```

Parent PL_Master controls the work. Child PL_LoadTable processes one table. Each child receives its own tableName, targetFolder, loadType and watermarkColumn inputs.

### Step A — Lookup configuration

LookupTables reads enabled rows:

```sql
SELECT tableName, targetFolder, loadType, watermarkColumn
FROM dbo.IngestionConfig
WHERE enabled = 1;
```

With First row only disabled, example output:

```json
{
  "value": [
    {"tableName":"Customers","targetFolder":"customers","loadType":"full","watermarkColumn":null},
    {"tableName":"Transactions","targetFolder":"transactions","loadType":"incremental","watermarkColumn":"last_modified"},
    {"tableName":"Accounts","targetFolder":"accounts","loadType":"full","watermarkColumn":null}
  ]
}
```

### Step B — ForEach

Items:

```text
@activity('LookupTables').output.value
```

Inside the loop, @item().tableName gives the current table name. For example, in the second iteration it is Transactions.

### Step C — Execute Pipeline

Select PL_LoadTable. Bind child parameters using the current row:

| Child parameter | Expression |
|---|---|
| tableName | @item().tableName |
| targetFolder | @item().targetFolder |
| loadType | @item().loadType |
| watermarkColumn | @item().watermarkColumn |

Use parameter types and null handling consistent with your design; for example, normalize an absent watermarkColumn to an empty string if the String parameter requires it. Set waitOnCompletion = true when the parent needs to wait for the child.

### Step D — Child pipeline decides load type

Use a Switch with @pipeline().parameters.loadType. Full load writes an isolated snapshot and publishes it after validation. Incremental load uses per-table progress and replay-safe publication. Default branch fails on an unsupported value.

### Step E — Secure dynamic table names

SQL values can often be passed as typed parameters. SQL identifiers such as table names and column names generally cannot be bound in the same way. Validate identifiers against a trusted allowlist and use database-appropriate safe quoting. Never concatenate arbitrary user-supplied text into SQL.

### Production failure story

Customers and Accounts succeed. Transactions fails.

Keep successful tables committed if their business dependencies permit it. Log Transactions as failed, preserve its checkpoint, then recover that child batch. The parent must expose the failure rather than silently report success. If tables require a consistent shared snapshot, coordinate their publication as a group.

Start ForEach sequentially. Increase concurrency only after measuring source, runtime and sink capacity. Do not share mutable pipeline variables across parallel iterations.

# Level 4 — REST API and file ingestion

## 12. REST API basics

A REST API allows one system to request data from another system over HTTP.

Example: A vendor provides customer records through a hypothetical endpoint:

```text
GET https://api.example.com/customers
```

Response:

```json
{
  "data": [
    {"id":101,"name":"Ana"},
    {"id":102,"name":"Sam"}
  ],
  "next": "https://api.example.com/customers?cursor=abc"
}
```

This is a fictional endpoint, not a working lab URL.

### Why pagination exists

A vendor might return only 100 records per response instead of all 1,000. The response provides a link or token to request the next page.

```mermaid
flowchart TD
 A["Request page 1"] --> B["Save returned records"]
 B --> C{"Next link or token?"}
 C -- Yes --> D["Request next page"]
 D --> B
 C -- No --> E["Validate complete extraction"]
```

## 13. Configure REST ingestion in ADF

1. Create a REST linked service with the approved base URL and authentication.
2. Create a REST dataset with the relative endpoint.
3. Add Copy Activity and select the REST source.
4. Configure connector-supported pagination rules to match the actual API.
5. Select an ADLS destination. Preserve raw responses or records as required by the source and sink format.
6. Run a small test and validate the records and page termination.

For APIs returning a next-link in a supported response shape, a pagination rule may use AbsoluteUrl with a JSON path such as $.next. This is only an example: connector pagination support depends on response shape and API behavior. Verify the actual response. Some cursor APIs require updating a query parameter instead.

When connector pagination cannot represent the API protocol, use a controlled Until loop for small control responses or external code for bulk extraction. Web Activity is not a general-purpose bulk data loader.

Never log access tokens. Use approved credential storage and authentication. Follow only trusted pagination URLs.

## 14. REST API failure — HTTP 429

429 means the server is limiting requests.

Imagine the vendor allows 60 requests per minute. Your pipeline sends requests too quickly. Page 5 returns HTTP 429.

Wrong fix: immediately retry in a tight loop or increase concurrency.

Better fix:
1. Inspect the HTTP status and response.
2. Respect Retry-After if provided and supported by the implementation.
3. Use bounded backoff and reduce request rate/concurrency.
4. Recover the failed page or safely replay the batch.
5. Validate completeness and record failures.

ADF's generic activity retry configuration is not a guarantee of adaptive Retry-After handling or exponential backoff. If the connector cannot implement the vendor's required behavior, use a suitable controlled implementation. Define maximum attempts and timeout.

Other common errors:

| Status | Meaning | First check |
|---|---|---|
| 401 | Authentication failed or expired | Token validity and authentication flow |
| 403 | Access forbidden | Permissions and access policy |
| 404 | Resource not found | URL and endpoint |
| 429 | Rate limited | Retry-After and request rate |
| 5xx | Server-side error | Service availability and bounded retry |

A successful response does not prove you retrieved all pages. Check vendor totals, pagination termination, unique keys and expected date range where possible.

## 15. File ingestion from a Linux edge node

Imagine three completed CSV files are generated on an on-premises Linux server. They must reach Azure Blob or ADLS.

```mermaid
flowchart TD
 A["Linux edge node: completed files"] --> B["Push with approved AzCopy script"]
 A --> C["Pull using ADF SFTP and SHIR"]
 B --> D["Batch-specific ADLS landing"]
 C --> D
 D --> E["Validate expected files"]
 E --> F["Publish completion marker or manifest"]
 F --> G["Downstream processing"]
```

Push and pull are alternative designs. For push, the edge node initiates transfer using an approved tool such as AzCopy. For pull, ADF can use SFTP and an appropriately connected Self-hosted IR on a supported Windows host. The Linux edge node itself does not host the standard Windows SHIR installation.

Both need approved connectivity and authentication.

## 16. Discover and filter files

If using ADF and a supported file connector, Get Metadata can request childItems.

Example output:

```json
{
  "childItems": [
    {"name":"customers.csv","type":"File"},
    {"name":"transactions.csv","type":"File"},
    {"name":"transactions.tmp","type":"File"},
    {"name":"archive","type":"Folder"}
  ]
}
```

Add Filter activity. Items:

```text
@activity('ListFiles').output.childItems
```

Condition:

```text
@and(equals(item().type,'File'),endsWith(item().name,'.csv'))
```

ForEach Items:

```text
@activity('FilterFiles').output.value
```

Inside ForEach, @item().name gives the filename. Pass it to a parameterized Copy dataset.

Do not assume every .csv file is finished. A producer can write a file slowly. Agree on a completion signal: atomic rename where supported, manifest, or marker written only after all required files are ready.

For very large directories, listing every item repeatedly can be inefficient and encounter activity output limits. Use manifests, partitioned folders or suitable event-driven ingestion. Storage events may be delivered more than once. Deduplicate using a reliable file or batch identity.

Late files need a business policy: wait within an allowed window, ingest a correction later, or fail a mandatory batch. Record the decision.

# Level 5 — Production failure recovery

## 17. What is idempotency?

Idempotency means repeating an operation does not produce unintended additional effects.

Example: a batch of two new records is processed twice.

| Method | After first run | After second run |
|---|---:|---:|
| Blind append | 2 rows | 4 rows |
| Replay-safe key-based merge | 2 rows | 2 rows |

This assumes the business keys uniquely identify the intended records and merge logic is deterministic.

### Stable batch ID versus run ID

Batch ID identifies the logical work, for example Transactions_20261224_1000_1100. A retry uses the same batch ID. Run ID or attempt ID identifies one execution. A rerun can have a new run ID.

## 18. Incident: Copy fails halfway through

Expected batch: 2 million records. A network interruption occurs after 1.2 million have been written.

```mermaid
flowchart TD
 A["Copy 2 million expected"] --> B["Failure: 1.2 million written"]
 B --> C["Inspect activity, connectivity and downstream state"]
 C --> D{"Safe to delete isolated unpublished batch?"}
 D -- Yes --> E["Delete failed batch; replay"]
 D -- No --> F["New attempt path; reconcile downstream if needed"]
 E --> V["Validate complete result"]
 F --> V
 V --> P["Publish and commit checkpoint"]
```

### Recovery option A — Cleanup and reload

This is the simplest approach for a controlled batch pipeline.

1. Inspect ADF Monitor and fix connectivity with the responsible team.
2. Confirm no downstream consumer read the partial files.
3. Confirm no other writer uses the folder and deletion is authorized.
4. Delete only the failed batch output, not prior successful batches.
5. Replay using the original reliable extraction boundaries.
6. Validate and commit progress.

ADF Delete Activity can automate scoped cleanup where supported. Coordinate cleanup with automatic retries. Preserve audit evidence according to retention rules.

### Recovery option B — Separate attempt folders

```text
batch_id=B20261224/
  attempt_001/   (failed)
  attempt_002/   (validated)
  manifest.json (points to validated attempt)
```

Only publish the validated attempt. Retain or remove failed attempts according to policy. Downstream readers must honor the manifest or durable publication status rather than scan every attempt folder.

Deleting source files does not undo records already written into a Delta table. Reconcile downstream state before replay.

## 19. Incident: Data published, checkpoint update fails

The Copy and Delta processing succeed. ADF fails while updating the control table. The old watermark remains.

On the next run, the same logical interval may be extracted again.

If the target blindly appends, duplicates can appear. If the target uses replay-safe merge, it can recognize existing rows and avoid incorrect duplicates.

Simplified Delta SQL example:

```sql
MERGE INTO silver.transactions AS t
USING incoming_transactions AS s
ON t.transaction_id = s.transaction_id
WHEN MATCHED AND s.last_modified > t.last_modified
  THEN UPDATE SET *
WHEN NOT MATCHED
  THEN INSERT *;
```

This assumes compatible schemas, unique source keys after deterministic deduplication, and reliable ordering. Equal timestamps with conflicting values require a stronger tie-breaker. Deletes and CDC operations need explicit handling. The same logic does not automatically make every downstream side effect replay-safe.

Before updating the checkpoint, verify the committed batch state. Use durable audit/manifest evidence and reconcile the target. If the sink already contains the batch, avoid unnecessary reprocessing when the recovery design supports it.

## 20. Audit logging — how do we know what happened?

Store one record per execution attempt or another clearly defined audit grain.

| Field | Purpose |
|---|---|
| run_id / attempt_id | Identify execution |
| batch_id | Identify logical work |
| table_name | Identify source |
| old_watermark | Lower boundary |
| new_watermark | Upper boundary |
| rows_read | Extracted record count |
| rows_written | Written record count |
| status | Running, Failed, Validated or Committed |
| error | Failure description |
| start_utc / end_utc | Execution times |

Example:

| batch_id | attempt | rows_written | status |
|---|---:|---:|---|
| B001 | 1 | 1,200,000 | Failed |
| B001 | 2 | 2,000,000 | Committed |

Record actual metrics when available. Missing failed-activity metrics are unknown, not automatically zero. Do not log credentials or unnecessary sensitive customer data.

Prevent concurrent writers for the same checkpoint using a durable claim or lock. ADF pipeline concurrency settings can help for a simple design but may not cover separate pipelines, backfills and external writers.

## 21. Backfill — process historical data

Suppose the Dec 20 report is incorrect. Today is Dec 24. The team asks you to rebuild Dec 20.

A backfill is processing a historical interval again.

```mermaid
flowchart LR
 A["Live checkpoint: Dec 24"] --> B["Continue normal runs"]
 C["Backfill input: Dec 20 start/end"] --> D["Replay historical partition"]
 D --> E["Validate and publish correction"]
```

Use explicit historical start and end parameters. Do not reset the live watermark to Dec 20 merely to run the correction. Keep separate audit records and coordinate writes to overlapping target data.

A current-state source table may no longer contain historical versions. To rebuild a true historical snapshot, use retained raw batches, historical tables, CDC history or another approved historical source. Do not assume a query on today's table can reconstruct yesterday.

## 22. Empty batch and late data

An empty batch is not always a failure. Maybe no customers changed today.

If a reliable bounded interval has been checked and contains zero changes, record zero rows and advance progress only if the source mechanism and agreed commit rules make that safe.

If a required daily file is missing, do not treat it as a valid empty batch. Check expected arrival, log and alert.

Late data example: a transaction for Dec 20 arrives Dec 24. Process using the reliable arrival/change mechanism, preserve the business event date, and recompute affected historical aggregates according to business rules.

# Level 6 — Mapping Data Flow and data quality

## 23. Copy Activity versus Mapping Data Flow

Copy Activity moves and maps data between sources and sinks. Mapping Data Flow provides visual transformations executed on managed Spark compute. ADF orchestrates the Data Flow Activity.

Suppose you have these orders:

| order_id | customer_id | amount |
|---|---|---:|
| 1 | C1 | 100 |
| 2 | C1 | 200 |
| 3 | C2 | -5 |

Business rules for this exercise: accept positive amounts, calculate illustrative tax of 10%, and summarize by customer. Negative amounts are rejected for this example only; real financial systems may treat refunds as valid negative transactions.

```mermaid
flowchart LR
 A["Source orders"] --> B["Filter amount > 0"]
 B --> C["Derived column: tax"]
 C --> D["Join customer dimension if needed"]
 D --> E["Aggregate by customer"]
 E --> F["Sink"]
```

After Filter:

| order_id | customer_id | amount |
|---|---|---:|
| 1 | C1 | 100 |
| 2 | C1 | 200 |

After Derived Column:

| order_id | customer_id | amount | tax |
|---|---|---:|---:|
| 1 | C1 | 100 | 10 |
| 2 | C1 | 200 | 20 |

After Aggregate:

| customer_id | total_amount | total_tax |
|---|---:|---:|
| C1 | 300 | 30 |

For a join, assume the customer dimension has exactly one matching row per customer for this exercise. Duplicate dimension keys could multiply order rows.

### How to build a simple Mapping Data Flow

In an approved environment that supports Data Flow compute:

1. Create a Mapping Data Flow in Author.
2. Add Source and select the input dataset.
3. Add Filter with the expression amount > 0, using an appropriate numeric source type.
4. Add Derived Column tax = amount * 0.1, with appropriate decimal precision for money.
5. Add Aggregate. Group by customer_id, calculate sum(amount) and sum(tax).
6. Add Sink and configure destination/mapping.
7. Add Data Flow Activity to an ADF pipeline.
8. Preview and validate, then run with approved test data.

Mapping Data Flow expressions are not the same language as ADF pipeline dynamic expressions. For real currency calculations, use explicit decimal precision and rounding rules.

Debug data preview samples data and does not write to the sink. Pipeline debug execution can write. Debug compute can incur costs; turn it off when finished. Sandbox permissions may restrict this feature.

## 24. Transformation dictionary

| Transformation | Simple explanation |
|---|---|
| Select | Keep, rename or map columns |
| Filter | Keep rows matching a condition |
| Derived Column | Calculate or replace a column |
| Conditional Split | Route rows by conditions |
| Join | Combine rows based on matching keys |
| Lookup | Enrich a stream using another stream |
| Union | Combine compatible row streams |
| Aggregate | Calculate sums, counts or other grouped results |
| Window | Calculate values across ordered/grouped rows |
| Surrogate Key | Generate a key for records |
| Assert | Define data quality assertions |
| Alter Row | Mark rows for insert, update, upsert or delete on supported sinks |

Mapping Data Flow Lookup is a transformation that enriches data. ADF Lookup Activity reads a small orchestration result. They are different.

Alter Row marks operations; configure compatible sink capabilities, keys and write behavior. It is not an automatic SCD2 solution.

## 25. Schema drift — source changes its columns

Yesterday:

```text
customer_id,name,city
```

Today:

```text
customer_id,name,city,email
```

The extra email column is a schema change. Some pipelines can allow schema drift to ingest new columns without immediately redesigning every mapping. Rule-based mappings can handle column patterns.

But consider a different change: customer_id disappears, or amount becomes invalid text. These may break business rules.

```mermaid
flowchart TD
 A["Incoming data"] --> B{"Mandatory columns and types valid?"}
 B -- Yes --> C["Accept and process"]
 B -- No --> D["Quarantine or fail according to policy"]
 C --> E["Curated publication"]
 D --> F["Alert and investigate"]
```

Allow flexible ingestion where useful, but enforce the curated schema. Protect sensitive fields; a new column does not automatically have permission to flow into reports.

## 26. Data quality — a green pipeline is not enough

Imagine ADF reports success. 100 rows were read. 95 passed quality checks and five were rejected.

| Metric | Count |
|---|---:|
| Read | 100 |
| Accepted | 95 |
| Rejected | 5 |

For this example, read = accepted + rejected at the row-validation stage. Other transformations such as joins, deduplication and aggregation change row counts; validate them according to their own expected behavior.

Checks:
- Required keys are not null.
- Current-state business keys are unique.
- Amount and date values satisfy business rules.
- Expected files and freshness requirements are met.
- Financial totals reconcile where applicable.
- Rejected rows retain batch ID and error reason in an approved quarantine area.

If the permitted rejection count is zero, fail publication. If the business permits some rejected data, record the exception and publish only according to that agreement. Do not advance an end-to-end checkpoint if agreed publication criteria are not met.

# Level 7 — Slowly Changing Dimensions (SCD)

## 27. What is a dimension?

A dimension describes a business entity, such as a customer or product. A fact table contains events, such as transactions.

Customer C1 lives in Ohio. Later C1 moves to New York.

Should the reporting system remember the old city? The answer depends on business requirements.

## 28. SCD Type 1 — replace the old value

Before:

| customer_id | city |
|---|---|
| C1 | OH |

After:

| customer_id | city |
|---|---|
| C1 | NY |

The old value is overwritten. Use Type 1 when historical attribute values are not needed for that reporting purpose, for example correcting a typo.

Simplified Delta merge:

```sql
MERGE INTO dim_customer AS t
USING incoming_customer AS s
ON t.customer_id = s.customer_id
WHEN MATCHED THEN UPDATE SET t.city = s.city
WHEN NOT MATCHED THEN INSERT (customer_id, city)
VALUES (s.customer_id, s.city);
```

Ensure one relevant incoming row per key and prevent older changes from overwriting newer data in production.

## 29. SCD Type 2 — preserve history

Use Type 2 when the business wants to know where the customer lived at the time of a transaction.

Before:

| surrogate_key | customer_id | city | effective_from | effective_to | is_current |
|---|---|---|---|---|---:|
| 1 | C1 | OH | Jan 1 | null | 1 |

Customer moves on June 1.

After:

| surrogate_key | customer_id | city | effective_from | effective_to | is_current |
|---|---|---|---|---|---:|
| 1 | C1 | OH | Jan 1 | Jun 1 | 0 |
| 2 | C1 | NY | Jun 1 | null | 1 |

Use half-open intervals: effective_from inclusive, effective_to exclusive. A transaction on May 15 joins to OH. A transaction on June 1 joins to NY under this example's date convention.

```mermaid
flowchart TD
 A["Incoming customer"] --> B{"Current version exists?"}
 B -- No --> C["Insert new current version"]
 B -- Yes --> D{"Tracked attributes changed?"}
 D -- No --> E["No change"]
 D -- Yes --> F["Close previous version"]
 F --> G["Insert new current version"]
```

Closing and inserting must be coordinated transactionally using an appropriate SQL or Delta pattern, or a supported Data Flow sink design. A single naive MERGE with WHEN MATCHED UPDATE and WHEN NOT MATCHED INSERT does not automatically do both operations for the same matched customer.

### Beginner implementation logic

1. Deduplicate incoming changes using a reliable sequence.
2. Find the current customer version.
3. Compare tracked attributes, with explicit null-safe comparison.
4. For a new customer, insert a current version.
5. For an unchanged customer, do nothing.
6. For a changed customer, close the old version and insert the new version.
7. Validate exactly one current version per applicable active key and no overlapping effective intervals.

Handle deletes, multiple changes per key and late-arriving history explicitly. A late change may need to split an older interval, not simply close the current row.

ADF orchestrates the workflow. SQL, Databricks or an appropriate Mapping Data Flow implements the history logic. Copy Activity alone is not a complete SCD2 engine.

# Interview practice

## 30. Production stories to explain aloud

### Story A — Incremental SQL ingestion

Business: 500 million rows, 250,000 changes per day. I would use ADF and approved source connectivity to extract a bounded change range into ADLS, validate it, apply changes to the target and commit durable progress. For deletes and reliable change history, I would evaluate CDC or Change Tracking rather than assume timestamps are sufficient.

### Story B — Reusable ingestion framework

Business: 100 source tables. I would store table and load configuration centrally, read it with Lookup, iterate using ForEach, and call a parameterized child pipeline. Each table has its own checkpoint and audit state. I would bound concurrency and validate dynamic identifiers.

### Story C — Pipeline failure and recovery

Business: Copy writes part of a batch and loses connectivity. I would inspect ADF Monitor, restore connectivity, check partial output and downstream consumption, then choose scoped cleanup or a separate attempt location. I would replay the original logical batch, validate and commit progress. The sink must support safe replay.

### Story D — API rate limiting

Business: a vendor returns HTTP 429 halfway through pagination. I would inspect rate limits, honor supported Retry-After behavior, reduce concurrency, implement bounded backoff and recover without duplicating or skipping pages. I would reconcile the complete result.

### Story E — Schema change

Business: a vendor adds a column and changes a required field type. I would inspect the actual schema, allow compatible raw changes where appropriate, quarantine or fail incompatible records, and enforce curated schema and data quality before publishing.

### Story F — Customer history

Business: reports must show the customer's city at transaction time. I would implement SCD2 with non-overlapping effective intervals, coordinated old-version closure and new-version insertion, and validate current-row uniqueness.

These are hypothetical model answers. Use actual incidents and measured results if asked what you personally implemented.

## 31. Quiz with answers

<details>
<summary>1. Why capture an upper watermark before Copy?</summary>

To define a bounded batch. Persist the boundary for reliable recovery and use a source-consistent extraction strategy.

</details>

<details>
<summary>2. Can a timestamp watermark capture hard deletes?</summary>

Generally no. Use CDC, Change Tracking with suitable handling, or explicit deletion markers.

</details>

<details>
<summary>3. Copy fails after writing 60% of the data. Can you delete and rerun?</summary>

Yes, if the failed batch is isolated, unpublished, reproducible, not consumed downstream, has no competing writer, and deletion is authorized. Otherwise use a safer attempt/reconciliation design.

</details>

<details>
<summary>4. Publish succeeded but checkpoint update failed. What next?</summary>

Reconcile the published batch and recover using durable state and replay-safe target behavior. Do not blindly append or skip changes.

</details>

<details>
<summary>5. How do you ingest 100 tables with one framework?</summary>

Lookup configuration, ForEach with bounded concurrency, parameterized child pipelines and per-table checkpoints/audit.

</details>

<details>
<summary>6. What does HTTP 429 mean?</summary>

Rate limiting. Respect provider limits and Retry-After where applicable; use bounded backoff and safe recovery.

</details>

<details>
<summary>7. A historical report is wrong. Should you reset the live watermark?</summary>

Generally no. Run a separate backfill with explicit historical bounds, appropriate source history and coordinated target publication.

</details>

<details>
<summary>8. What if no records changed?</summary>

Record a valid zero-row batch and advance only if the bounded source mechanism and agreed commit policy permit it. Missing mandatory input is different.

</details>

<details>
<summary>9. Copy says succeeded but five records were rejected. Is the batch successful?</summary>

Only if it satisfies the agreed quality and publication rules. Otherwise fail or quarantine and preserve the appropriate checkpoint.

</details>

<details>
<summary>10. What is the difference between SCD1 and SCD2?</summary>

Type 1 overwrites attributes. Type 2 preserves historical versions with effective intervals and a current indicator.

</details>

## 32. Practice plan

Start with a paper exercise: calculate which rows belong to two consecutive watermark intervals. Then design the control table and draw the Copy success/failure dependencies.

Next, extend the existing HTTP-to-ADLS lab with parameters and a stable batch path. Practice a failed run using an invalid source file name and recover using synthetic data. An HTTP file exercise demonstrates orchestration and recovery, not SQL CDC or actual watermark extraction.

If your authorized sandbox supports SQL and Data Flow, practice a small incremental table and the transformation example. Our earlier Pluralsight sandbox rejected the attempted SQL database configuration and Databricks workspace creation. Do not bypass sandbox restrictions. Use separate approved environments for those exercises.

## Revision card

| Term | Remember |
|---|---|
| Full load | Copy everything selected |
| Incremental load | Copy changes |
| Watermark | Saved progress |
| CDC | Retained change history |
| Change Tracking | Changed keys and operations |
| Metadata-driven | Configuration controls reusable work |
| Pagination | Retrieve all pages |
| 429 | Rate limiting |
| Manifest | Identifies complete batch |
| Idempotency | Safe replay |
| Audit | Evidence of work and outcome |
| Backfill | Historical processing |
| Schema drift | Changes in source columns/types |
| Quarantine | Isolate rejected data |
| SCD1 | Replace attributes |
| SCD2 | Preserve attribute history |

## Next modules and references

- [Module 02: Data movement and control flow](02-adf-data-movement.md)
- [Module 04: Advanced production](04-adf-advanced-production.md)
- [Module 07: ADF and Databricks](07-adf-databricks-end-to-end-ingestion.md)
- [Module 09: Production troubleshooting](09-adf-production-troubleshooting.md)
- [Microsoft: Incremental copy overview](https://learn.microsoft.com/en-us/azure/data-factory/tutorial-incremental-copy-overview)
- [Microsoft: SQL Server change tracking and CDC](https://learn.microsoft.com/en-us/sql/relational-databases/track-changes/track-data-changes-sql-server)
- [Microsoft: REST connector](https://learn.microsoft.com/en-us/azure/data-factory/connector-rest)
- [Microsoft: Mapping Data Flow](https://learn.microsoft.com/en-us/azure/data-factory/concepts-data-flow-overview)
- [Microsoft: Schema drift](https://learn.microsoft.com/en-us/azure/data-factory/concepts-data-flow-schema-drift)

The lesson expands the original eight topics into progressive examples. It is inspired by simplified technical English rather than formal ASD-STE100 compliance. Connector-specific configuration, SQL snippets and recovery logic require testing in your actual environment before production use.
