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
