# 05 — Hands-on projects
Two separate 60-minute sandbox sessions are assumed. Check O'Reilly permissions and available services first. No paid resources outside the sandbox. If Azure SQL is unavailable, use Blob/ADLS CSV ingestion; this tests orchestration but not SQL watermark semantics.
## Project 1 — Fully guided incremental SQL to ADLS
Goal: copy an initial batch and then only changes. Use pre-provisioned Azure SQL, ADF and ADLS if available. Provisioning time is not guaranteed.
### 0–10 min: prepare
Open ADF Studio. Create or select SQL and ADLS linked services. Use permitted authentication. Test connections. Create source SQL table and sink Parquet dataset pointing to raw/transactions.
```sql
CREATE TABLE dbo.Transactions (
 id int PRIMARY KEY, amount decimal(10,2), modified datetime2 NOT NULL
);
INSERT INTO dbo.Transactions VALUES
(1,10,'2026-01-01T10:00:00'),(2,20,'2026-01-01T10:05:00');
```
### 10–25 min: first copy
Create pipeline PL_Transactions. Add string parameters oldWatermark and newWatermark. Set source query dynamic content to:
```text
@concat('SELECT id, amount, modified FROM dbo.Transactions WHERE modified > CAST(''',pipeline().parameters.oldWatermark,''' AS datetime2) AND modified <= CAST(''',pipeline().parameters.newWatermark,''' AS datetime2)')
```
Use only trusted fixed lab timestamps; production should use safe parameter binding or validated inputs. Configure sink folder per batch, e.g. batch1. Debug with old 2026-01-01T09:00:00 and new 2026-01-01T11:00:00. Expect two rows. Inspect Copy output.
### 25–40 min: second copy
```sql
UPDATE dbo.Transactions SET amount=25, modified='2026-01-01T11:10:00' WHERE id=2;
INSERT INTO dbo.Transactions VALUES (3,30,'2026-01-01T11:20:00');
```
Run with old 11:00 and new 12:00 on the same date; write to batch2. Expect IDs 2 and 3. The raw files contain change records, not a merged current-state table.
### 40–55 min: failure and validation
Use an invalid source table in a debug run, inspect the error, restore query. Confirm failed run does not advance the manual checkpoint. Rerun to a clean batch path and verify row counts. For this lab the checkpoint is manual; production uses durable control storage and idempotent publish.
### 55–60 min: evidence
Capture run IDs, counts, pipeline diagram and error screenshot. Remove only resources you created if sandbox rules require it.
## Project 2 — Independent homework: metadata-driven copy
Goal: one pipeline copies three CSV files or three SQL tables into separate folders. Use an array parameter or a JSON configuration file with objects containing sourceName and targetFolder. If SQL is available, use a Lookup configuration table instead.
```mermaid
flowchart LR
 A[Configuration] --> B[ForEach] --> C[Parameterized Copy] --> D[Separate target folders]
```
Time budget: 10 min setup, 25 min implementation, 15 min testing, 10 min evidence.
Requirements: reusable source and sink datasets; no duplicated Copy Activity per table; at least one intentional failure; explain retry and duplicate handling; show Monitor output for all three items. Do not use shared mutable variables in parallel loops.
Input CSV examples: customers.csv (id,name: 1,Ana;2,Sam), orders.csv (id,amount: 10,25;11,40;12,50), products.csv (id,name: 100,Pen). Expected output row counts 2,3,1 respectively. Preserve headers and schema.
Deliverables: pipeline screenshot or JSON export, run IDs, row counts, failure evidence, short explanation of how to deploy to QA and PROD.
Rubric /10: parameterization 3, correct outputs 3, failure handling 2, explanation 2. No step-by-step solution until after submission.
## Revision
Explain linked service versus dataset, IR choice, Copy bottlenecks, watermarks, CDC, metadata-driven design, idempotency and CI/CD aloud. Static Mermaid diagrams render in GitHub; animation is represented by execution sequences rather than embedded video.

## Sandbox preparation checklist (before the timed lab)
Confirm allowed region, ADF creation, storage container access, Azure SQL query editor access and authentication. Prepare the two SQL batches from Project 1 locally before opening the sandbox. If services must be provisioned, the 60-minute timing may not be achievable. Do not bypass sandbox restrictions.
### Guided project: exact artifact names
1. Manage > Linked services > New. Create LS_SQL and LS_ADLS. Select permitted authentication; test and save both.
2. Author > Datasets > New. Select Azure SQL Database for DS_Transactions; choose dbo.Transactions. Create DS_Parquet using ADLS Gen2 and Parquet format; choose raw container and add string dataset parameter batchFolder. Set directory dynamic content to @dataset().batchFolder.
3. Create PL_Transactions with oldWatermark, newWatermark and batchFolder string parameters. Add Copy activity CopyTransactions. Select DS_Transactions, choose query and use the dynamic query from the original lab. Select DS_Parquet at sink; bind its batchFolder to @pipeline().parameters.batchFolder. Inspect Mapping and import schema if required.
4. Debug using batchFolder transactions/batch1 and the original first interval. Check rowsRead/rowsCopied and destination file preview. Repeat batch2 after SQL updates. Expected records: batch1 (1,10),(2,20); batch2 (2,25),(3,30). Do not interpret the four raw records as four distinct current transactions.
5. Use a deliberately nonexistent table for a separate test run. Restore the valid query afterward. Record the failed activity error and confirm the manual checkpoint did not advance. Publish only if sandbox permits.
### Fallback if SQL is blocked
Upload two CSV files with batch IDs 1 and 2, containing the same example rows. Parameterize source filename and sink folder. Copy only selected batch per run, validate counts and test missing-file failure. This demonstrates file-based incremental ingestion, not database change tracking.
### Homework verification
Use a test matrix: normal run -> counts 2/3/1; missing input -> expected failure; repaired input -> successful rerun without unintended duplicates. Explain how you would replace manual checkpoints with control-table transactions. Bonus (only if time remains): pass a batch date from a trigger, or add a failure log path. Keep the solution independent.
Next: [50 technical interview questions](06-adf-technical-interview-questions.md).
