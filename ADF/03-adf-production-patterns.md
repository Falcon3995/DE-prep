# 03 — Production ingestion patterns
## 1. Full load versus incremental load
Full load copies all selected rows. Incremental load copies changes. Example: 500 million existing rows and 250,000 changes. Use a reliable last_modified column or change tracking mechanism.
```sql
SELECT transaction_id, amount, last_modified
FROM dbo.Transactions
WHERE last_modified > @old AND last_modified <= @new;
```
These are SQL parameters, not automatically bound ADF expressions. Use a supported parameterized query mechanism or carefully validated dynamic query. Use UTC and consistent precision.
```mermaid
flowchart TD
 A[Read old watermark] --> B[Capture upper bound]
 B --> C[Copy bounded changes]
 C --> D[Validate and publish]
 D --> E[Commit watermark]
 C --> F[Failure: keep old watermark]
```
Example: old 10:00, new 11:00. Copy 10:00 exclusive to 11:00 inclusive. If copy fails, keep 10:00. Handle equal timestamps, late commits and concurrent changes with overlap plus deduplication or a reliable change sequence. A timestamp alone does not guarantee lossless ingestion.
## 2. CDC and change tracking
CDC records inserts, updates and deletes when enabled and supported. SQL Change Tracking identifies changed keys and operations; retrieve current values separately. Watermark queries generally miss hard deletes. Track source retention and checkpoint expiry. Reinitialize safely if the checkpoint is no longer valid.
## 3. Metadata-driven ingestion
Configuration table example:
| tableName | targetFolder | loadType | watermarkColumn | enabled |
|---|---|---|---|---|
| Customers | customers | full | null | 1 |
| Transactions | transactions | incremental | last_modified | 1 |
Lookup enabled rows. ForEach invokes a child pipeline with one configuration row. Child chooses full or incremental path, validates results and records status. Store checkpoints per table. Validate identifiers against an allowlist; never concatenate untrusted SQL identifiers.
## 4. REST APIs
Configure REST linked service, authentication and relative URL. Use connector-supported pagination rules for next links or tokens. For unsupported pagination, use controlled Until loop or external code. Handle 429 with backoff and Retry-After where available. Avoid logging tokens. Web Activity is for HTTP calls and small responses, not bulk extraction.
## 5. File ingestion
Use Get Metadata to inspect childItems where supported. Filter eligible files; copy into deterministic paths. For many files use manifests or suitable event-driven ingestion instead of listing huge directories. Handle late files and duplicate events.
## 6. Idempotency and audit
Use business keys and a stable batch ID. Stage data, validate, merge or publish, then checkpoint. If publish succeeds but checkpoint update fails, rerun must be safe. Audit table: run_id, table_name, old_watermark, new_watermark, rows_read, rows_written, status, error, start_utc, end_utc. Prevent overlapping runs for the same checkpoint.
## Quiz
1. Why capture an upper watermark? Bound the batch.
2. Can timestamp loads detect hard deletes? Generally no.
3. What if publish succeeds and checkpoint fails? Replay safely with idempotent sink.
4. API returns 429? Respect throttling and retry with backoff.
[Next: advanced production](04-adf-advanced-production.md)

## 7. Mapping Data Flow: beginner to advanced
Use Data Flow Activity to run a visual transformation on managed Spark compute. Start with a source; add transformations; finish with a sink.
```mermaid
flowchart LR
 A[Source orders] --> B[Filter valid amount]
 B --> C[Derived column: tax]
 C --> D[Join customers]
 D --> E[Aggregate by customer]
 E --> F[Sink]
```
Example input: orders (1,C1,100), (2,C1,200), (3,C2,-5). Filter amount > 0; derive tax = amount * 0.1; aggregate sum by customer. Expected output C1: total 300, tax 30. Other transformations include Select, Conditional Split, Lookup, Union, Window, Surrogate Key and Assert. Alter Row marks inserts, updates, deletes or upserts for supported sinks; configure keys and sink behavior. Debug data preview samples data and does not write to the sink; a pipeline debug execution can write. Turn off debug compute when finished.
### Schema drift and data quality
Schema drift means the source adds, removes or changes columns. Allow schema drift for flexible ingestion, but validate mandatory columns and types before curated publication. Rule-based mappings can handle patterns. Reject incompatible changes to a quarantine path with error reason and batch ID. Reconcile read = accepted + rejected. Check null keys, duplicates, ranges and freshness.
### SCD Type 1 versus Type 2
Type 1 replaces changed attributes. Type 2 closes the current version and inserts a new version with effective dates and current flag. Example customer C1 moves OH to NY: Type 1 stores NY only; Type 2 retains expired OH and active NY. Use transactional SQL or Delta MERGE logic designed for both operations, or supported Data Flow sink patterns. Validate exactly one active row per key. ADF orchestrates this workflow; Copy alone is not a complete SCD2 engine.
## 8. Backfills, late data and consistency
A backfill reprocesses an older interval. Pass explicit start/end parameters; do not overwrite the live checkpoint with a historical one. Use stable partition keys, replay-safe merge and a separate audit record. Empty batch is valid: record zero rows; define whether checkpoint advancement is safe. Avoid concurrent writers for the same batch; use a durable lock or control-table claim. Capture source-consistent upper bounds; late commits can otherwise be skipped. CDC sequence/LSN or overlap with deduplication can mitigate this.
### Example audit decision
If 100 rows were read, 95 accepted, 5 rejected, decide whether rejected records violate SLA. Do not treat activity success as data quality success. Keep checkpoint unchanged if batch has not met the agreed publish criteria.
Sources: https://learn.microsoft.com/en-us/azure/data-factory/concepts-data-flow-overview
https://learn.microsoft.com/en-us/azure/data-factory/concepts-data-flow-schema-drift
