# Day 02 — Delta Lake and Medallion architecture

**Beginner to advanced | ASD-STE100-inspired simplified technical English**

Prerequisite: [Day 01 — Databricks fundamentals](day-01-fundamentals-and-architecture.md). You know how a notebook executes, how to pass a business date and how to write a table. Today we learn what happens inside that table, how to modify it safely and how to build a complete data pipeline.

We will use a single banking example throughout. Do not start with MERGE or SCD2 until you understand why plain files are not enough. All data and incidents are synthetic. Code is intended for an authorized training workspace; it has not been executed in Databricks.

## How to study this edition

Read the beginner walkthrough before the SQL. Predict the intermediate results. Study implementation next and production limitations last. The original 42 sections are preserved.

## Learning path

| Level | Topic | Question |
|---|---|---|
| 1 | Parquet and Delta | Why do we need a table format? |
| 2 | Transactions and tables | How does Delta make writes safe? |
| 3 | Insert, update, delete and MERGE | How do we apply changes? |
| 4 | Schema and quality | How do we prevent invalid data? |
| 5 | History, recovery and CDF | How do we investigate and recover? |
| 6 | Medallion and dimensions | How do we organize production data? |
| 7 | Complete project and incidents | How do we prove a pipeline works? |

# Level 1 — From files to reliable tables

## 1. Begin with the business problem

Yesterday the bank's current transaction table had:

| transaction_id | customer_id | amount |
|---|---|---:|
| 101 | C1 | 100 |
| 102 | C1 | 200 |
| 103 | C2 | 300 |

Today the source sends three changes:

| transaction_id | customer_id | amount | operation |
|---|---|---:|---|
| 102 | C1 | 250 | UPDATE |
| 103 | C2 | NULL | DELETE |
| 104 | C2 | 500 | INSERT |

The correct current-state result is:

| transaction_id | customer_id | amount |
|---|---|---:|
| 101 | C1 | 100 |
| 102 | C1 | 250 |
| 104 | C2 | 500 |

Expected total = 850. Yesterday's total was 600.

If you blindly append today's changes to yesterday's files, there are six rows, including two versions of transaction 102 and a deletion event. That might be appropriate for a raw event history, but it is wrong for a table that promises one current record per transaction.

How do we update a table stored in cloud object storage? This is why Delta Lake matters.

## 2. What is Parquet?

Parquet is a column-oriented file format. Instead of organizing all values primarily as complete rows on disk, it groups data into structures that allow efficient column reads and compression.

Imagine a table with 100 columns. A report needs only customer_id and amount. A Parquet reader can often avoid reading unrelated columns.

```mermaid
flowchart LR
 A["CSV: text records"] --> B["Parse into typed columns"]
 B --> C["Parquet files"]
 C --> D["Read required columns"]
```

Parquet is useful because it supports typed data, compression, column pruning and statistics that can help readers skip irrelevant data.

But a collection of ordinary Parquet files does not itself define a transactional table protocol. If two writers replace files at once, or a writer fails halfway, an application needs additional coordination to decide which files represent the correct table.

## 3. What is Delta Lake?

Delta Lake is a transactional table technology. A Delta table commonly consists of Parquet data files plus transaction metadata. The metadata tells compatible readers which files and other table state belong to a committed version.

```text
transactions/
    part-A.parquet
    part-B.parquet
    part-C.parquet
    _delta_log/
        00000000000000000000.json
        00000000000000000001.json
        ...
```

This is a simplified illustration, not a promise about exact physical file names. Modern Delta implementations can use checkpoints, deletion vectors and other metadata features.

| Parquet alone | Delta table |
|---|---|
| File format | Transactional table format using data files and metadata |
| Read and write files | Read and modify committed table state |
| No built-in table version protocol | Versioned commits |
| Application must coordinate replacements | Transactional write protocol |
| No native Delta MERGE or time travel | Supports MERGE and retained historical versions |

Delta is not a replacement for ADLS. ADLS stores the files; Delta defines how a reader interprets those files as a table. Databricks executes the queries and writes.

# Level 2 — Understand Delta transactions

## 4. The transaction log: _delta_log

### Beginner walkthrough — Follow the files

| Step | Physical files | Current snapshot |
|---|---|---|
| Initial commit | A, B | A, B |
| Prepare C | A, B, C | A, B |
| Commit replacement | A, B, C | A, C |

B still exists but is no longer active. A reader follows the log rather than reading every Parquet file. Old snapshots may still need B.


Imagine version 0 of the table refers to files A and B.

A new write replaces file B with file C. Delta commits metadata indicating that B is no longer part of the current snapshot and C is now active.

| Version | Active files | Operation |
|---|---|---|
| 0 | A, B | Initial write |
| 1 | A, C | Update |
| 2 | A, C, D | Append |

```mermaid
flowchart TD
 V0["Version 0: A + B"] --> V1["Version 1: remove B, add C"]
 V1 --> V2["Version 2: add D"]
 V0 -. historical read .-> B["Old B file may still exist"]
 V2 --> R["Current reader sees A + C + D"]
```

A compatible reader reads the table snapshot, not every physical Parquet file in the directory. Reading the directory as ordinary Parquet may include obsolete files or fail to interpret other Delta features correctly.

Use:

```python
df = spark.read.format("delta").load(authorized_delta_path)
```

Or for a registered table:

```python
df = spark.table("training.banking.transactions")
```

The names are examples. Do not assume the training catalog already exists.

### Why checkpoints exist

After many commits, reconstructing state from every JSON log entry would be inefficient. Delta periodically writes transaction-log checkpoints containing consolidated metadata. Readers can use a checkpoint plus subsequent commits to reconstruct a snapshot.

A Delta log checkpoint is **not** a Structured Streaming checkpoint. The first describes table state; the second records a stream's processing progress. Day 3 covers streaming checkpoints.

## 5. ACID — four guarantees

### Beginner walkthrough — Before and after commit

If the writer fails before commit, readers see the old snapshot. If it fails after commit, readers may already see the new snapshot. A failed notebook does not prove no data was written. ACID does not prevent duplicate business events.


Imagine a write changes transaction 102 and adds transaction 104.

| Property | Meaning | Example |
|---|---|---|
| Atomicity | Commit succeeds as a unit or is not published | Readers do not see a half-committed table write |
| Consistency | Commit respects enforced rules and table protocol | Incompatible schema or enforced constraints can reject a write |
| Isolation | Concurrent operations have defined visibility and conflict behavior | A reader uses a consistent snapshot |
| Durability | Committed state persists in durable storage | Stopping compute does not erase a committed table |

These guarantees apply within the supported transaction scope. They do not automatically make a sequence of writes to Bronze, Silver, Gold and an external audit database one atomic transaction.

### What happens if the cluster crashes?

A writer may create new data files before committing the transaction log. If it crashes before a successful commit, those files are not part of the committed snapshot. Readers continue using the previous committed state. Unreferenced files can remain until eligible cleanup.

If the commit succeeded but the notebook did not receive the success response, a retry might write again. ACID alone does not prevent duplicate business records.

```mermaid
flowchart TD
 A["Write new data files"] --> B{"Commit succeeds?"}
 B -- No --> C["Previous committed snapshot remains visible"]
 B -- Yes --> D["New table version visible"]
 D --> E["Validate business result and checkpoint"]
```

## 6. Optimistic concurrency control

Two jobs read version 10. Job A prepares a change; Job B prepares another. Delta validates a proposed commit against intervening changes under the configured isolation and table features.

```mermaid
sequenceDiagram
 participant A as Job A
 participant T as Delta table
 participant B as Job B
 A->>T: Read version 10
 B->>T: Read version 10
 A->>T: Commit change
 T-->>A: Version 11
 B->>T: Attempt commit against changed state
 T-->>B: Commit if valid, otherwise conflict
```

Not every simultaneous write conflicts. Operation type, isolation level, overlapping data and row-level concurrency support affect results.

Optimistic means the system does not assume every concurrent operation requires a global lock. It validates the proposed transaction before committing.

A conflicting job should inspect the error, refresh its view of the data and retry only if the operation is safe. Never ignore a conflict or retry indefinitely. Coordinate overlapping business batches and maintenance operations.

## 7. Managed and external tables

Unity Catalog registers tables in catalog.schema.table namespaces.

A managed table uses storage managed by Unity Catalog. An external table references an explicitly chosen cloud location governed through supported access configuration.

| Question | Managed | External |
|---|---|---|
| Who selects the underlying storage location? | Unity Catalog managed storage | Engineer/admin specifies approved location |
| Who manages data lifecycle? | Platform-managed | Storage owner retains responsibility |
| Drop table | Metadata and managed data subject to lifecycle/recovery behavior | Metadata removed; external files normally remain |
| Typical use | New governed analytical tables | Existing files or explicit external storage requirements |

Managed versus external is independent of Delta versus Parquet. External tables can also use Delta. Managed data is not necessarily stored on a compute node.

```sql
CREATE TABLE training.banking.transactions (
  transaction_id BIGINT,
  customer_id STRING,
  amount DECIMAL(18,2)
) USING DELTA;
```

For an external table, the DDL additionally specifies an approved LOCATION:

```sql
CREATE TABLE training.banking.external_transactions (
  transaction_id BIGINT,
  customer_id STRING,
  amount DECIMAL(18,2)
) USING DELTA
LOCATION 'abfss://curated@exampleaccount.dfs.core.windows.net/transactions/';
```

This requires an authorized external location, compatible storage and privileges. The account is fictional. Do not run external DDL in Free Edition or against an unauthorized path. Day 5 covers governance in detail.

# Level 3 — Modify data safely

## 8. Prepare your training notebook

For the executable examples, select a dedicated, authorized training catalog and schema. Use a fresh schema or unique table names. In SQL:

```sql
SELECT current_catalog(), current_schema();
```

If needed and permitted, create a training schema in your actual writable catalog, then USE CATALOG and USE SCHEMA. Run following SQL examples in that context. In a Python notebook, prefix SQL cells with %sql or use spark.sql. Do not run CREATE/UPDATE/DELETE/RESTORE examples against real business tables.

The lab table names begin with d02_. Do not reuse existing tables without confirming their purpose. CREATE TABLE statements intentionally fail if the name already exists.

## 9. Create a Delta table and insert rows

```sql
CREATE TABLE d02_transactions (
    transaction_id BIGINT NOT NULL,
    customer_id STRING NOT NULL,
    amount DECIMAL(18,2) NOT NULL,
    change_seq BIGINT NOT NULL
) USING DELTA;

INSERT INTO d02_transactions VALUES
    (101, 'C1', 100.00, 1),
    (102, 'C1', 200.00, 1),
    (103, 'C2', 300.00, 1);

SELECT * FROM d02_transactions ORDER BY transaction_id;
```

change_seq represents a reliable source ordering value in this synthetic example. It is not an ADF run ID or a Delta table version. Production CDC may require a compound sequence with a tie-breaker.

Expected: three rows totaling 600.

PySpark equivalent for an independent training table:

```python
from decimal import Decimal

df = spark.createDataFrame(
    [(101, "C1", Decimal("100.00"), 1)],
    "transaction_id LONG, customer_id STRING, amount DECIMAL(18,2), change_seq LONG"
)
df.write.format("delta").mode("errorifexists").saveAsTable("d02_python_example")
```

Use Decimal for exact monetary calculations rather than floating-point numbers.

## 10. Append versus overwrite

Append adds records. Overwrite replaces data within the configured write scope.

Example: initial target contains 101 and 102. A new batch contains 103.

| Method | Result |
|---|---|
| Append | 101, 102, 103 |
| Full overwrite | 103 only |
| Replay append | Could contain 103 twice |

```python
# Illustrative only: these operations change an existing target.
# Use a separate disposable table if you practice them.
df.write.format("delta").mode("append").saveAsTable("d02_python_example")
```

A full overwrite is appropriate only if the input is a complete authoritative replacement and the operation is approved. Partial snapshots need carefully scoped replacement or MERGE. Day 4 will cover file layout and efficient scoped writes.

Do not use overwrite simply because a pipeline failed. First establish which data would be replaced.

## 11. INSERT, UPDATE and DELETE

INSERT adds rows. UPDATE modifies matching rows. DELETE removes matching rows from the current snapshot.

Independent examples for a disposable table (do not execute on d02_transactions before section 12):

```sql
INSERT INTO d02_sandbox VALUES (104, 'C2', 500.00, 2);
UPDATE d02_sandbox
SET amount = 250.00, change_seq = 2
WHERE transaction_id = 102;
DELETE FROM d02_sandbox WHERE transaction_id = 103;
```

Create d02_sandbox with the same schema and seed data first if you want to practice these separately.

A logical delete does not mean every physical copy of the data disappears immediately. Retention, deletion vectors, backups and compliance workflows matter.

## 12. MERGE INTO — the most important transformation

### Beginner walkthrough — Predict the output first

Start with 101=100, 102=200, 103=300. Update 102 to 250 (total 650), delete 103 (total 350), insert 104=500 (total 850). These are logical teaching steps, not separately committed writes.

Read ON first (find the key), WHEN next (choose the action), then SET or VALUES (write the values).


MERGE compares source and target using a matching condition. It can update existing records, insert missing records and delete matching records based on explicit rules.

First create a source view:

```sql
CREATE OR REPLACE TEMP VIEW d02_changes AS
SELECT * FROM VALUES
 (102L, 'C1', CAST(250 AS DECIMAL(18,2)), 2L, 'U'),
 (103L, 'C2', CAST(NULL AS DECIMAL(18,2)), 2L, 'D'),
 (104L, 'C2', CAST(500 AS DECIMAL(18,2)), 2L, 'I')
AS c(transaction_id, customer_id, amount, change_seq, op);
```

```mermaid
flowchart TD
 A["Read source change"] --> B{"transaction_id exists in target?"}
 B -- Yes --> C{"Operation and sequence?"}
 C -- Newer D --> D["Delete"]
 C -- Newer I or U --> E["Update"]
 C -- Older or same --> F["No action"]
 B -- No --> G{"I or U?"}
 G -- Yes --> H["Insert"]
 G -- No --> F
```

Run this beginner MERGE:

```sql
MERGE INTO d02_transactions AS t
USING d02_changes AS s
ON t.transaction_id = s.transaction_id
WHEN MATCHED AND s.op = 'D' AND s.change_seq > t.change_seq
  THEN DELETE
WHEN MATCHED AND s.op IN ('I','U') AND s.change_seq > t.change_seq
  THEN UPDATE SET
    t.customer_id = s.customer_id,
    t.amount = s.amount,
    t.change_seq = s.change_seq
WHEN NOT MATCHED AND s.op IN ('I','U')
  THEN INSERT (transaction_id, customer_id, amount, change_seq)
  VALUES (s.transaction_id, s.customer_id, s.amount, s.change_seq);
```

Line by line:
- INTO selects the target table.
- USING selects incoming records.
- ON compares business keys.
- WHEN MATCHED means the target key exists.
- The first branch deletes newer deletion events.
- The second branch updates newer insert/update events.
- WHEN NOT MATCHED inserts only valid insert/update events.

| Source | Target before | Action |
|---|---|---|
| 102 U, sequence 2 | 102, sequence 1 | Update to 250 |
| 103 D, sequence 2 | 103, sequence 1 | Delete |
| 104 I, sequence 2 | No row | Insert 500 |

```sql
SELECT * FROM d02_transactions ORDER BY transaction_id;
```

Expected: 101 = 100, 102 = 250, 104 = 500. Total 850.

Repeat the exact MERGE: business rows remain the same. This is safe for this particular batch and current state. It is not a universal out-of-order CDC solution: the hard delete removed the last known sequence for 103. A later replay of an old insert for 103 could resurrect it. Section 15 solves that problem with retained tombstones.

### PySpark DeltaTable API

The equivalent concept in an environment supporting the DeltaTable Python API:

```python
from delta.tables import DeltaTable

target = DeltaTable.forName(spark, "d02_transactions")
changes = spark.table("d02_changes")
(
    target.alias("t")
    .merge(changes.alias("s"), "t.transaction_id = s.transaction_id")
    .whenMatchedDelete("s.op = 'D' AND s.change_seq > t.change_seq")
    .whenMatchedUpdate(
        condition="s.op IN ('I','U') AND s.change_seq > t.change_seq",
        set={"customer_id": "s.customer_id",
             "amount": "s.amount",
             "change_seq": "s.change_seq"}
    )
    .whenNotMatchedInsert(
        condition="s.op IN ('I','U')",
        values={"transaction_id": "s.transaction_id",
                "customer_id": "s.customer_id",
                "amount": "s.amount",
                "change_seq": "s.change_seq"}
    )
    .execute()
)
```

Use SQL MERGE if your compute does not support the required Python API. Do not add both versions to a production pipeline as two distinct transformations.

## 13. Duplicate records before MERGE

### Beginner walkthrough — Window output

| ID | Seq | Amount | row_number | Keep? |
|---|---|---|---|---|
| 102 | 3 | 270 | 1 | Yes |
| 102 | 2 | 250 | 2 | No |

PARTITION BY groups the key. ORDER BY DESC places the newer event first. Filter rn=1. Do not discard intermediate events needed for history.


Imagine source contains two updates to transaction 102:

| Key | Amount | Sequence |
|---|---:|---:|
| 102 | 250 | 2 |
| 102 | 270 | 3 |

Which value should MERGE use? A matching target row may have multiple source candidates, which can cause ambiguity and failure. Duplicate source keys can also insert duplicate new target keys.

For a latest-state table, first keep the newest event per business key.

```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window

w = Window.partitionBy("transaction_id").orderBy(F.col("change_seq").desc())
latest = (
    changes.withColumn("rn", F.row_number().over(w))
    .filter(F.col("rn") == 1)
    .drop("rn")
)
```

Use a real total ordering with a source-provided tie-breaker if sequences can tie. Conflicting events with the same key and sequence should be quarantined or resolved using a documented source contract. Do not choose an arbitrary winner.

Keep all intermediate events for audit or SCD2 if history is required. Latest-per-key deduplication is for current-state synchronization with full after-images, not partial patches or complete history reconstruction.

Databricks Runtime versions differ in how MERGE detects duplicate matches. Do not depend on runtime-specific ambiguity handling; preprocess deterministically.

## 14. Snapshot synchronization versus change batches

If the source sends a complete snapshot, a target record absent from the snapshot may represent a deletion. For a verified complete snapshot, WHEN NOT MATCHED BY SOURCE can implement reconciliation, where supported.

If the source sends only changed rows, a missing key usually means no change.

Example: target contains 101, 102 and 104. Incoming incremental batch contains only 102. Deleting all target rows absent from that batch would incorrectly delete 101 and 104.

**Interview trap:** Never apply unrestricted WHEN NOT MATCHED BY SOURCE THEN DELETE to a partial incremental change batch.

## 15. Production-safe replay with tombstones

### A. Beginner — Why do deleted records return?

Forget SQL. Follow transaction 103 over three days.

| Day | Incoming event | Sequence |
|---|---|---|
| Monday | Insert $300 | 1 |
| Tuesday | Delete | 2 |
| Wednesday | Replay Monday's insert | 1 |

| Day | Normal hard-delete target | Tombstone target |
|---|---|---|
| Monday | 103, $300, seq 1 | 103, $300, seq 1, false |
| Tuesday | Empty | 103, NULL, seq 2, true |
| Wednesday | Wrong: 103 comes back | Correct: still deleted |

The hard delete removes the sequence information. The replay finds no target key and inserts it. A tombstone remembers the key, latest sequence and deletion flag. The old insert matches the marker, but 1 > 2 is false, so no update occurs.

### B. Implementation — What each line means

| SQL fragment | Meaning |
|---|---|
| ON t.transaction_id = s.transaction_id | Match even deleted keys |
| s.change_seq > t.change_seq | Accept only newer events |
| CASE WHEN s.op = 'D' THEN NULL | Clear optional business values |
| t.change_seq = s.change_seq | Remember the latest sequence |
| t.is_deleted = (s.op = 'D') | True for delete, false for insert/update |
| WHEN NOT MATCHED INSERT | Store new keys, even deletion markers |

If DELETE seq 2 arrives first, insert a marker anyway. When INSERT seq 1 arrives later, ignore it. If a legitimate INSERT seq 3 arrives and reuse is allowed, reactivate the row.

### C. Production — Consumer view and recovery

Keep tombstones in the MERGE matching target. Exclude them only when presenting active records to consumers. Preserve ordering metadata for the replay horizon.

Self-check: marker seq 5, incoming seq 3? Ignore. New seq 7? Apply if valid. Unknown key with DELETE? Store marker. The complete implementation below assumes valid full-image events and reliable ordering.


Idempotency means repeated processing does not produce unintended additional business effects. To handle out-of-order CDC after a deletion, retain the latest source sequence with a deletion marker (tombstone).

A tombstone is a record saying that a key was deleted. It preserves ordering information.

| Incoming event | Existing state | Result |
|---|---|---|
| 103 delete seq 2 | Active seq 1 | Deleted seq 2 |
| 103 insert seq 1 arrives late | Deleted seq 2 | Ignore old event |
| 103 insert seq 3 | Deleted seq 2 | Active seq 3, if source permits reuse |

```sql
CREATE TABLE d02_state (
    transaction_id BIGINT NOT NULL,
    customer_id STRING,
    amount DECIMAL(18,2),
    change_seq BIGINT NOT NULL,
    is_deleted BOOLEAN NOT NULL
) USING DELTA;

INSERT INTO d02_state VALUES
 (101,'C1',100.00,1,false),
 (102,'C1',200.00,1,false),
 (103,'C2',300.00,1,false);
```

Apply normalized, validated full-image events (one latest event per key):

```sql
MERGE INTO d02_state t
USING d02_changes s
ON t.transaction_id = s.transaction_id
WHEN MATCHED AND s.change_seq > t.change_seq THEN
  UPDATE SET
    t.customer_id = CASE WHEN s.op = 'D' THEN NULL ELSE s.customer_id END,
    t.amount = CASE WHEN s.op = 'D' THEN NULL ELSE s.amount END,
    t.change_seq = s.change_seq,
    t.is_deleted = (s.op = 'D')
WHEN NOT MATCHED THEN
  INSERT (transaction_id, customer_id, amount, change_seq, is_deleted)
  VALUES (
    s.transaction_id,
    CASE WHEN s.op = 'D' THEN NULL ELSE s.customer_id END,
    CASE WHEN s.op = 'D' THEN NULL ELSE s.amount END,
    s.change_seq,
    s.op = 'D'
  );
```

The source must already be restricted to valid I/U/D events. The query stores even an unmatched delete so that an older event cannot resurrect the key.

Expose current records with:

```sql
SELECT transaction_id, customer_id, amount
FROM d02_state
WHERE NOT is_deleted;
```

Test with a separate temporary view containing an old insert for 103 with sequence 1, and run the same MERGE with that view as the source. Expected: 103 remains deleted. Do not remove tombstones before the maximum supported replay horizon without another reliable ordering mechanism.

This is still a simplified latest-state model. Real CDC requires source transaction ordering, correct event identity, deletion/retention policy and handling of key changes or partial row images.

# Level 4 — Schema enforcement and data quality

## 16. Schema enforcement

A schema describes columns and data types.

| Column | Expected type |
|---|---|
| transaction_id | BIGINT |
| customer_id | STRING |
| amount | DECIMAL(18,2) |

Imagine an incoming CSV contains amount = 'unknown'. This is not a valid monetary amount.

Delta checks write compatibility. Some compatible values can be cast, so do not assume every different source type is rejected. Validate explicitly before writing curated data.

```sql
SELECT try_cast('unknown' AS DECIMAL(18,2)) AS parsed_amount;
```

Expected: NULL. Distinguish a parsing failure from a legitimately missing value according to business rules.

## 17. Schema evolution

Yesterday source fields were transaction_id, customer_id and amount. Today the vendor adds currency.

Schema evolution intentionally changes the target schema to accept compatible new fields.

```sql
ALTER TABLE d02_transactions ADD COLUMNS (currency STRING);
```

Existing rows have NULL for the newly added column unless other supported defaults or subsequent updates apply.

For a permitted append, an operation-specific schema evolution option can be used:

```python
# Illustrative: new_df must exist and target the correct table.
new_df.write.format("delta").option("mergeSchema", "true").mode("append").saveAsTable(target_name)
```

This is not a safe general CDC write: append is still append. Recent supported runtimes also offer operation-specific MERGE schema evolution syntax. Check runtime support and test before enabling.

Prefer explicit schema contracts in Silver and Gold. Do not enable broad session-level schema evolution just to make an error disappear.

| Change | Typical response |
|---|---|
| New optional field | Review and evolve schema if approved |
| Missing required field | Reject or fail batch |
| Incompatible type change | Quarantine or coordinate migration |
| Column rename | Plan compatibility and supported column mapping/migration |
| New sensitive field | Restrict access before publication |

## 18. Constraints and business rules

Delta supports enforced constraints such as NOT NULL and CHECK. Some Unity Catalog key constraints are informational rather than enforced uniqueness guarantees; check platform support.

In the synthetic banking exercise, we assume amount cannot be negative. Real banks can have legitimate negative amounts.

```sql
ALTER TABLE d02_transactions
ADD CONSTRAINT d02_nonnegative_amount CHECK (amount >= 0);
```

An invalid write should fail under the enforced constraint. Adding a constraint can validate existing rows; do not add one to production blindly.

Primary-key declarations do not replace explicit uniqueness validation.

```sql
SELECT transaction_id, COUNT(*) AS n
FROM d02_transactions
GROUP BY transaction_id
HAVING COUNT(*) > 1;
```

Expected: zero rows.

## 19. Quarantine and reconciliation

Suppose five raw records arrive.

| ID | Amount as text | Decision |
|---|---|---|
| 201 | 100.00 | Accept |
| 202 | 200.00 | Accept |
| 203 | unknown | Reject: invalid amount |
| NULL | 50.00 | Reject: missing key |
| 204 | 300.00 | Accept |

```mermaid
flowchart TD
 R["Bronze: 5 raw records"] --> V["Parse and validate"]
 V --> A["3 accepted"]
 V --> Q["2 quarantined with reasons"]
 A --> S["Silver"]
 Q --> O["Audit and review"]
```

Record raw count = accepted count + rejected count at this validation stage. Deduplication and aggregation need separate accounting.

Quarantine should preserve sufficient source information, batch ID and error reason to recover under the organization's privacy and retention rules. Do not expose sensitive records in logs.

A green notebook does not prove business success. If the contract allows zero rejected records, stop publication and alert when any are rejected. If exceptions are allowed, publish only within documented thresholds.

# Level 5 — History and recovery

## 20. DESCRIBE HISTORY

A Delta commit creates a table version. History shows recorded operations and available metadata.

```sql
DESCRIBE HISTORY d02_transactions;
```

Typical information includes version, timestamp, operation and operation metrics where available. Use this to identify an unexpected overwrite, MERGE or deletion.

Do not assume version numbers correspond to dates or source CDC sequence. Extra writes and metadata operations may create versions. History is not a permanent compliance audit log.

## 21. Time travel

Time travel reads an older table snapshot without modifying the current table.

```sql
SELECT * FROM d02_transactions VERSION AS OF 1
ORDER BY transaction_id;
```

The example assumes version 1 is the initial INSERT commit. Inspect DESCRIBE HISTORY to confirm the actual version first.

Python alternative:

```python
old = spark.read.option("versionAsOf", 1).table("d02_transactions")
display(old)
```

Or use a supported timestamp-as-of query. Version selection is often clearer for incident investigation.

Time travel requires retained transaction metadata and data files. A visible history entry does not guarantee its old files are still available.

## 22. RESTORE

RESTORE changes the current table state to a retained earlier snapshot by creating a new commit. It does not erase later history.

```mermaid
flowchart LR
 A["Version 1: correct"] --> B["Version 2: incorrect change"]
 B --> C["Version 3: restore state of version 1"]
 A -. state reused .-> C
```

Illustrative SQL for a disposable table only:

```sql
RESTORE TABLE d02_transactions TO VERSION AS OF 1;
```

Do not execute this on the main training table before the remaining exercises. It would undo subsequent intended changes and schema alterations in the current snapshot.

### Production recovery steps

1. Stop affected writers and coordinate downstream consumers.
2. Identify the bad commit in history.
3. Read the earlier state and validate the intended recovery.
4. Decide between targeted corrective changes and RESTORE.
5. Obtain approval and restore only if it is the right business state.
6. Validate counts, financial totals, schema and downstream state.
7. Reprocess affected dependent data or checkpoints as required.

RESTORE is itself a data-changing operation. Downstream streams or CDF consumers may see restored changes as new events. A restored Silver table does not automatically restore Gold, external exports or audit checkpoints.

## 23. VACUUM and retention

Old data files can remain physically present after they stop belonging to the current table. VACUUM removes eligible files according to retention and supported cleanup behavior.

```mermaid
flowchart TD
 A["Old files no longer active"] --> B["Retention window"]
 B --> C{"Eligible and safe to remove?"}
 C -- Yes --> D["VACUUM cleanup"]
 C -- No --> E["Retain"]
 D --> F["Older snapshots may become unreadable"]
```

Typical defaults are seven days for deleted-file retention and 30 days for log retention; verify the actual table properties and current runtime rules. They are different retention settings.

Safe investigation:

```sql
SHOW TBLPROPERTIES d02_transactions;
VACUUM d02_transactions DRY RUN;
```

DRY RUN lists eligible candidates subject to command output limits; it does not delete them.

Do not disable the retention safety check or use zero-hour VACUUM as a routine fix. Coordinate long-running readers, streams, CDF consumers, recovery requirements and maintenance. Managed tables may have automated optimization/cleanup depending on configuration.

Delta history is not a backup strategy. Define independent backup/recovery and retention obligations. Never manually delete files inside a Delta table directory.

## 24. Change Data Feed (CDF)

### Beginner walkthrough — CDC at two layers

An amount changes from 100 to 150. A normal current-state read returns 150. CDF can return both the before-image (100) and after-image (150). SQL source CDC ordering and Delta CDF commit versions are different checkpoints.


You learned SQL Server CDC in ADF. Delta CDF is a similar idea at a different layer: it exposes changes made to a Delta table.

```mermaid
flowchart LR
 S["SQL Server CDC"] --> B["Bronze Delta"]
 B --> M["MERGE into Silver"]
 M --> C["Delta CDF"]
 C --> G["Incremental downstream processing"]
```

Source database CDC captures database changes. Delta CDF captures supported changes to a Delta table. One does not automatically replace the other.

For a classic CDF teaching exercise, use a separate table:

```sql
CREATE TABLE d02_cdf (
  id BIGINT,
  amount DECIMAL(18,2)
) USING DELTA
TBLPROPERTIES (delta.enableChangeDataFeed = true);

INSERT INTO d02_cdf VALUES (1,100.00);
UPDATE d02_cdf SET amount = 150.00 WHERE id = 1;
INSERT INTO d02_cdf VALUES (2,200.00);
DELETE FROM d02_cdf WHERE id = 2;

DESCRIBE HISTORY d02_cdf;
```

With confirmed versions 1 through 4 for the four DML operations, read:

```sql
SELECT id, amount, _change_type, _commit_version, _commit_timestamp
FROM table_changes('d02_cdf', 1, 4)
ORDER BY _commit_version, id, _change_type;
```

Expected logical events:

| Version | ID | Amount | _change_type |
|---|---|---:|---|
| 1 | 1 | 100 | insert |
| 2 | 1 | 100 | update_preimage |
| 2 | 1 | 150 | update_postimage |
| 3 | 2 | 200 | insert |
| 4 | 2 | 200 | delete |

The ordering within a commit is not inferred from alphabetical change type. For current-state propagation, use the postimage and appropriate insert/delete handling; for history, preserve relevant events and ordering.

Python batch read:

```python
cdf = (
    spark.read.format("delta")
    .option("readChangeFeed", "true")
    .option("startingVersion", 1)
    .option("endingVersion", 4)
    .table("d02_cdf")
)
display(cdf)
```

The traditional property-based CDF captures eligible changes after enablement, not all earlier history. Newer Databricks capabilities may offer automatic CDF for supported tables; verify availability rather than assume it. CDF is retained for a limited time. Persist required long-term history independently.

A consumer saves the last successfully committed table version. Batch version bounds are inclusive; after processing through version 4, start the next eligible range at 5. Handle no-new-version cases and expired history. Day 3 teaches streaming consumption.

# Level 6 — Medallion architecture and history

## 25. Why Bronze, Silver and Gold?

Imagine several reports consume data from the same bank. If every report reads raw CSV, each report might interpret invalid amounts, duplicates and deletes differently.

Medallion architecture separates raw ingestion, validated data and business-ready data.

```mermaid
flowchart LR
 A["SQL / API / file feeds"] --> L["ADLS landing"]
 L --> B["Bronze: raw history"]
 B --> S["Silver: clean and apply changes"]
 S --> G["Gold: business models"]
 G --> R["Power BI / SQL"]
 S --> Q["Quarantine and audit"]
```

| Layer | Data grain | Purpose |
|---|---|---|
| Landing | Source files or objects | Preserve arrivals according to policy |
| Bronze | Raw record or event | Traceability and replay |
| Silver | Validated event or current entity | Standardized, deduplicated and governed data |
| Gold | Business fact, dimension or aggregate | Consumption-ready metrics and models |

Landing and Bronze may be separate in an ADF design. They do not need to duplicate everything. Medallion is an architectural pattern, not three mandatory storage accounts.

## 26. Bronze layer

Keep source payload and ingestion metadata such as source file, source system, batch ID, ingestion time and reliable change sequence where available.

Example:

| batch_id | transaction_id | raw_amount | op | change_seq |
|---|---|---|---|---:|
| B001 | 101 | 100 | I | 1 |
| B001 | 102 | 200 | I | 1 |
| B002 | 102 | 250 | U | 2 |
| B002 | 103 | NULL | D | 2 |

Bronze is often append-oriented. But retrying the same source batch can duplicate raw records unless the ingestion contract handles replay. Retain stable event identifiers and define whether raw retries are logged separately or deduplicated.

Raw does not mean unrestricted. Apply access controls and retention policies.

## 27. Silver layer

Silver applies parsing, required column checks, business-key validation, deduplication, sequence handling and change processing.

For our transaction current-state table, keep one state per transaction, including tombstones where needed. A separate Silver event table can preserve normalized history.

```mermaid
flowchart TD
 B["Bronze events"] --> P["Parse types"]
 P --> V["Validate key and operation"]
 V --> D["Deduplicate with source order"]
 D --> M["MERGE state"]
 M --> S["Silver current records"]
 V --> Q["Quarantine"]
```

Do not deduplicate across all fields and assume business keys are unique. Define the intended grain.

## 28. Gold layer

Gold serves business requirements. Example: total active transaction amount per customer.

```sql
SELECT customer_id,
       SUM(amount) AS total_amount,
       COUNT(*) AS transaction_count
FROM d02_state
WHERE NOT is_deleted
GROUP BY customer_id
ORDER BY customer_id;
```

Expected C1 = 350, count 2. C2 = 500, count 1. Total = 850.

Gold may contain fact tables, dimensions and aggregates. It does not always mean a single denormalized summary.

If a transaction changes from 200 to 250, blindly adding 250 to the previous total overcounts the result. Recompute the affected aggregate from Silver, or implement correct signed deltas and replay protection.

For small teaching tables, rebuilding a complete Gold snapshot is simple. At scale, choose affected-key or partition recomputation, supported materialized views or reliable incremental processing.

## 29. Fact versus dimension

A fact records an event or measurement: transaction ID, customer key, amount, event time.

A dimension describes an entity: customer, city, category.

A customer relocates from Ohio to New York. The business asks whether historical reports should retain the old city.

That is a slowly changing dimension (SCD) requirement.

## 30. SCD Type 1 — replace old attributes

Before:

| customer_id | city |
|---|---|
| C1 | OH |

After:

| customer_id | city |
|---|---|
| C1 | NY |

Use Type 1 when the old attribute is not required by that reporting model. Example: fix a spelling mistake.

```sql
CREATE TABLE d02_customer_type1 (
    customer_id STRING NOT NULL,
    city STRING,
    change_seq BIGINT NOT NULL
) USING DELTA;

INSERT INTO d02_customer_type1 VALUES ('C1','OH',1);

MERGE INTO d02_customer_type1 t
USING (SELECT 'C1' AS customer_id, 'NY' AS city, 2L AS change_seq) s
ON t.customer_id = s.customer_id
WHEN MATCHED AND s.change_seq > t.change_seq
  THEN UPDATE SET city = s.city, change_seq = s.change_seq
WHEN NOT MATCHED
  THEN INSERT (customer_id, city, change_seq)
  VALUES (s.customer_id, s.city, s.change_seq);
```

Expected: C1, NY, sequence 2. Rerunning does not change the business result.

## 31. SCD Type 2 — preserve history

The bank needs to report the customer's location as of the transaction date. Overwriting OH would lose that information.

Before:

| customer_id | city | effective_from | effective_to | is_current |
|---|---|---|---|---|
| C1 | OH | Jan 1 | NULL | true |

After customer relocates on June 1:

| customer_id | city | effective_from | effective_to | is_current |
|---|---|---|---|---|
| C1 | OH | Jan 1 | Jun 1 | false |
| C1 | NY | Jun 1 | NULL | true |

Use half-open intervals: start inclusive and end exclusive. June 1 belongs to NY. A unique version key can be a surrogate identifier or a carefully defined composite business key plus effective timestamp.

```mermaid
flowchart TD
 A["Incoming customer state"] --> B{"Current customer exists?"}
 B -- No --> C["Insert first version"]
 B -- Yes --> D{"Tracked attributes changed?"}
 D -- No --> E["No new version"]
 D -- Yes --> F["Close current version"]
 F --> G["Insert new current version"]
```

Why not a simple MERGE with WHEN MATCHED UPDATE and WHEN NOT MATCHED INSERT? A matched source row takes the update branch. It does not automatically take the insert branch too.

We must prepare two logical source rows for a changed existing customer: one matches the existing version and closes it; the other deliberately does not match and inserts the new version.

## 32. SCD2 guided single-MERGE implementation

### A. Beginner — Why normal MERGE fails

| ID | City | From | To | Current |
|---|---|---|---|---|
| C1 | OH | Jan 1 | NULL | true |

Incoming C1 NY Jun 1. We must close OH and insert NY. Normal MERGE matches C1 and updates the old record, but that source row cannot execute the unmatched insert branch. We would have no current record. Separate independently committed UPDATE and INSERT also have a failure window.

### B. Implementation — Two logical source rows

| merge_key | Actual customer_id | City | Purpose |
|---|---|---|---|
| C1 | C1 | NY | Close OH |
| NULL | C1 | NY | Insert NY |

Only the temporary merge_key is NULL. Actual customer_id stays C1. SQL ordinary equality with NULL is UNKNOWN, so the second row cannot match.

```mermaid
flowchart TD
 S["C1 NY Jun 1"] --> A["merge_key C1"]
 S --> B["merge_key NULL"]
 A --> C["MATCHED: close OH"]
 B --> D["NOT MATCHED: insert NY"]
 C --> E["Atomic MERGE commit"]
 D --> E
```

The first SELECT gives every input a normal key. The second SELECT generates an extra NULL-key row only when an existing customer's tracked city changes with a newer effective date. UNION ALL combines them.

| Scenario | First SELECT | Second SELECT | Outcome |
|---|---|---|---|
| C1 OH to NY | C1 | NULL | Close + insert |
| C2 unchanged TX | C2 | No row | No change |
| C3 new CA | C3 | No row | Insert |

| SQL fragment | Meaning |
|---|---|
| ON t.customer_id = s.merge_key AND t.is_current | Match only current version |
| NOT (s.city <=> t.city) | Attribute changed, including NULL transitions |
| s.effective_from > t.effective_from | Newer date |
| effective_to = s.effective_from | End old interval |
| is_current = false | Mark historical |
| WHEN NOT MATCHED INSERT | Add new version |
| VALUES (s.customer_id, ...) | Insert C1, never NULL merge_key |

Null-safe equality compares NULL with NULL as true, and NULL with a value as false. Negating it detects changes.

### C. Production — Replay and validation

After success the current row is NY Jun 1. Rebuild staging on replay: first SELECT returns C1; second SELECT returns nothing because city and date are unchanged. The remaining matched row does nothing. Do not reuse frozen staging rows.

An older conflicting PA event effective March 1 needs historical repair, not closing NY in March. The validation SELECT below identifies this example; your notebook must explicitly stop or redirect it. It is not a complete historical-correction detector.

Validation: false and true current flags become 0 and 1; SUM=1. LEAD gives OH's next start Jun 1. OH ends Jun 1, so no overlap. If OH ended Aug 1, the overlap query detects it.

Self-check: Why is customer_id not NULL? INSERT uses s.customer_id. Why regenerate staging? To prevent duplicate versions after replay. Why one MERGE? Atomic commit.

Now read the complete SQL.


Scope: one full-image, chronologically newer change per customer per batch, non-null customer keys, deterministic effective dates, serialized dimension writer. Backdated and multiple changes per key require separate history logic in section 33. Use a fresh training table.

```sql
CREATE TABLE d02_customer_type2 (
    customer_id STRING NOT NULL,
    city STRING,
    effective_from DATE NOT NULL,
    effective_to DATE,
    is_current BOOLEAN NOT NULL
) USING DELTA;

INSERT INTO d02_customer_type2 VALUES
 ('C1','OH',DATE '2026-01-01',NULL,true);

CREATE OR REPLACE TEMP VIEW d02_customer_input AS
SELECT 'C1' AS customer_id, 'NY' AS city, DATE '2026-06-01' AS effective_from;
```

First check for non-newer conflicting changes. If the following query returns rows, stop and investigate. An identical replay is not a conflicting change.

```sql
SELECT s.*
FROM d02_customer_input s
JOIN d02_customer_type2 t
  ON s.customer_id = t.customer_id AND t.is_current
WHERE s.effective_from <= t.effective_from
  AND NOT (s.city <=> t.city);
```

For this example the result is empty. Before production use, additionally validate uniqueness, null keys, effective timestamps, source sequence and the target's interval integrity.

Create a staging view:

```sql
CREATE OR REPLACE TEMP VIEW d02_scd_stage AS
SELECT s.customer_id AS merge_key,
       s.customer_id, s.city, s.effective_from
FROM d02_customer_input s
UNION ALL
SELECT CAST(NULL AS STRING) AS merge_key,
       s.customer_id, s.city, s.effective_from
FROM d02_customer_input s
JOIN d02_customer_type2 t
  ON s.customer_id = t.customer_id AND t.is_current
WHERE NOT (s.city <=> t.city)
  AND s.effective_from > t.effective_from;
```

Before the first merge:

| merge_key | customer_id | city | effective_from | Purpose |
|---|---|---|---|---|
| C1 | C1 | NY | Jun 1 | Close old row |
| NULL | C1 | NY | Jun 1 | Insert new row |

The NULL merge key is intentional. It cannot match a non-null customer key using ordinary equality. The null-safe comparison operator <=> compares nullable city values correctly.

```sql
MERGE INTO d02_customer_type2 t
USING d02_scd_stage s
ON t.customer_id = s.merge_key AND t.is_current
WHEN MATCHED
  AND NOT (s.city <=> t.city)
  AND s.effective_from > t.effective_from
THEN UPDATE SET
  t.effective_to = s.effective_from,
  t.is_current = false
WHEN NOT MATCHED
THEN INSERT (customer_id, city, effective_from, effective_to, is_current)
VALUES (s.customer_id, s.city, s.effective_from, NULL, true);
```

The two operations are within a single Delta table MERGE. Do not reuse a frozen copy of the staged rows for retry: recompute them from current target state under the serialized writer assumption. On identical replay, the current NY row is unchanged, so the NULL-key insert row is not generated.

```sql
SELECT * FROM d02_customer_type2 ORDER BY customer_id,effective_from;
```

Expected two rows: OH Jan 1–Jun 1, NY Jun 1–open.

Validate current-row uniqueness:

```sql
SELECT customer_id
FROM d02_customer_type2
GROUP BY customer_id
HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1;
```

Expected zero rows for this active-customer model. Deleted customers require a separate business policy. Validate intervals as well:

```sql
WITH x AS (
 SELECT *,
   LEAD(effective_from) OVER (
     PARTITION BY customer_id ORDER BY effective_from
   ) AS next_from
 FROM d02_customer_type2
)
SELECT * FROM x
WHERE (effective_to IS NOT NULL AND effective_to <= effective_from)
   OR (next_from IS NOT NULL AND
       (effective_to IS NULL OR effective_to > next_from))
   OR (is_current AND effective_to IS NOT NULL)
   OR (NOT is_current AND effective_to IS NULL);
```

Expected zero rows. Check gaps separately if continuous history is required.

### Historical fact join

A transaction on May 15 should match OH; a transaction on June 10 should match NY.

```sql
WITH facts AS (
 SELECT * FROM VALUES
 ('C1',DATE '2026-05-15',100),
 ('C1',DATE '2026-06-10',200)
 AS f(customer_id,event_date,amount)
)
SELECT f.*, d.city
FROM facts f
JOIN d02_customer_type2 d
 ON f.customer_id = d.customer_id
 AND f.event_date >= d.effective_from
 AND (f.event_date < d.effective_to OR d.effective_to IS NULL);
```

Expected: 100 in OH and 200 in NY.

## 33. Late-arriving data and historical corrections

Separate three time concepts:
- Event time: when the business event happened.
- Ingestion time: when the data platform received it.
- Source sequence: ordering of source changes.

A customer moved to Pennsylvania on March 1, but the update arrives in July after we already recorded the June move to NY.

Correct history:

| City | From | To |
|---|---|---|
| OH | Jan 1 | Mar 1 |
| PA | Mar 1 | Jun 1 |
| NY | Jun 1 | open |

Simply closing the current NY row on March 1 would create an invalid interval.

A late historical correction requires finding the affected interval, splitting or rebuilding history from reliable retained changes and validating facts or aggregates that depend on it. Preserve every relevant event; do not keep only the latest event per customer for SCD2.

If multiple events share an effective date, define a business tie-breaker or use finer timestamp precision. If history is incomplete, alert rather than invent missing versions.

Databricks declarative CDC features can implement supported SCD processing with ordering configuration. Day 3 introduces those features. The explicit MERGE exercise teaches the underlying problem rather than promising one universal implementation.

# Level 7 — Hands-on production project

## 34. Build Bronze, Silver and Gold across two batches

### Beginner walkthrough — Predict before executing

| Stage | B001 | B002 |
|---|---|---|
| Raw | 3 | 5 |
| Accepted | 3 | 4 |
| Rejected | 0 | 1 |
| After dedup | 3 | 3 |
| Active keys | 101,102,103 | 101,102,104 |
| Gold total | 600 | 850 |

Run A and B once. Run C through G for each batch, inspecting intermediate outputs. Step H tests replay without reinserting Bronze seed records.


This is the practical continuation of Day 1. Use a fresh authorized training schema. It needs only SQL and synthetic data. No external storage, live credentials or classic cluster is required for this exercise.

### Step A — Create Bronze event table

```sql
CREATE TABLE d02_bronze (
  event_id STRING NOT NULL,
  batch_id STRING NOT NULL,
  transaction_id BIGINT,
  customer_id STRING,
  raw_amount STRING,
  change_seq BIGINT,
  op STRING
) USING DELTA;
```

Load two logical batches in this teaching dataset:

```sql
INSERT INTO d02_bronze VALUES
 ('E1','B001',101,'C1','100.00',1,'I'),
 ('E2','B001',102,'C1','200.00',1,'I'),
 ('E3','B001',103,'C2','300.00',1,'I'),
 ('E4','B002',102,'C1','250.00',2,'U'),
 ('E5','B002',103,'C2',NULL,2,'D'),
 ('E6','B002',104,'C2','500.00',2,'I'),
 ('E6','B002',104,'C2','500.00',2,'I'),
 ('E7','B002',105,'C2','bad',2,'I');
```

This deliberately includes an identical retry event E6 and one invalid amount E7. Do not repeatedly run the INSERT in this lab. Production Bronze ingestion needs its own stable event identity and replay policy.

### Step B — Create Silver and quarantine tables

```sql
CREATE TABLE d02_silver (
  transaction_id BIGINT NOT NULL,
  customer_id STRING,
  amount DECIMAL(18,2),
  change_seq BIGINT NOT NULL,
  is_deleted BOOLEAN NOT NULL
) USING DELTA;

CREATE TABLE d02_quarantine (
  event_id STRING NOT NULL,
  batch_id STRING,
  raw_amount STRING,
  reason STRING
) USING DELTA;
```

### Step C — Select a business batch and validate

In a Python notebook, use a widget:

```python
dbutils.widgets.text("batch_id", "B001")
batch_id = dbutils.widgets.get("batch_id")
if batch_id not in {"B001","B002"}:
    raise ValueError("Unknown training batch")
```

The batch allowlist is only for this synthetic lab. Use a proper validated production contract rather than hardcoded dates.

```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window

raw = spark.table("d02_bronze").filter(F.col("batch_id") == batch_id)
parsed = raw.withColumn("amount", F.expr("try_cast(raw_amount AS DECIMAL(18,2))"))
valid_condition = (
    F.col("transaction_id").isNotNull()
    & F.col("change_seq").isNotNull()
    & F.col("op").isin("I","U","D")
    & (
        (F.col("op") == "D")
        | (F.col("customer_id").isNotNull()
           & F.col("amount").isNotNull()
           & (F.col("amount") >= 0))
    )
)
valid_condition = F.coalesce(valid_condition, F.lit(False))
accepted = parsed.filter(valid_condition)
rejected = parsed.filter(~valid_condition)

assert raw.count() == accepted.count() + rejected.count()
```

A delete may have no amount, so do not reject it just because amount is NULL. The coalesce handles SQL three-valued logic so invalid null conditions do not disappear from both outputs.

Create a quarantine view:

```python
(
    rejected.select("event_id","batch_id","raw_amount")
    .withColumn("reason",F.lit("Invalid key, operation or required value"))
    .dropDuplicates()
    .createOrReplaceTempView("d02_rejects")
)
```

For real systems, produce specific reason codes and validate event ID uniqueness. This toy dataset uses one generic reason and identical duplicate IDs only.

```sql
MERGE INTO d02_quarantine t
USING d02_rejects s
ON t.event_id = s.event_id
WHEN NOT MATCHED THEN INSERT (event_id,batch_id,raw_amount,reason)
VALUES (s.event_id,s.batch_id,s.raw_amount,s.reason);
```

### Step D — Deduplicate accepted events

```python
# Exact duplicate removal is safe for the synthetic E6.
unique = accepted.dropDuplicates()
conflicting = (
    unique.groupBy("transaction_id","change_seq")
    .count().filter(F.col("count") > 1)
)
assert conflicting.count() == 0, "Conflicting same-sequence events"

w = Window.partitionBy("transaction_id").orderBy(F.col("change_seq").desc())
latest = unique.withColumn("rn",F.row_number().over(w)).filter("rn = 1").drop("rn")
latest.createOrReplaceTempView("d02_valid_changes")
```

The input carries full row images. If the real source provides only changed columns, this latest-row pattern is insufficient.

### Step E — Apply Silver changes

```sql
MERGE INTO d02_silver t
USING d02_valid_changes s
ON t.transaction_id = s.transaction_id
WHEN MATCHED AND s.change_seq > t.change_seq THEN
 UPDATE SET
  t.customer_id = CASE WHEN s.op = 'D' THEN NULL ELSE s.customer_id END,
  t.amount = CASE WHEN s.op = 'D' THEN NULL ELSE s.amount END,
  t.change_seq = s.change_seq,
  t.is_deleted = (s.op = 'D')
WHEN NOT MATCHED THEN
 INSERT (transaction_id,customer_id,amount,change_seq,is_deleted)
 VALUES (s.transaction_id,
         CASE WHEN s.op = 'D' THEN NULL ELSE s.customer_id END,
         CASE WHEN s.op = 'D' THEN NULL ELSE s.amount END,
         s.change_seq,s.op = 'D');
```

In this exercise, explicitly allow quarantine of E7 so the valid records can continue. In production the agreed rejection threshold determines whether publication is allowed.

### Step F — Build Gold

The complete synthetic Silver table is tiny, so a full Gold rebuild is acceptable for this exercise.

```sql
CREATE OR REPLACE TABLE d02_gold
USING DELTA AS
SELECT customer_id,
       SUM(amount) AS total_amount,
       COUNT(*) AS transaction_count
FROM d02_silver
WHERE NOT is_deleted
GROUP BY customer_id;
```

Use only the disposable d02_gold name. This replaces the complete Gold snapshot. Do not use this approach for a partial production input or concurrently written table.

### Step G — Validate every batch

Run steps C through G first with B001, then with B002. Keep Python and SQL cells in the same notebook session so temporary views are available.

| Metric | B001 | B002 |
|---|---:|---:|
| Raw batch rows | 3 | 5 |
| Valid before dedup | 3 | 4 |
| Rejected | 0 | 1 |
| Accepted after dedup | 3 | 3 |
| Current active Silver records | 3 | 3 |
| Retained deletion markers | 0 | 1 |
| Gold total | 600 | 850 |

After B002:

```sql
SELECT * FROM d02_silver ORDER BY transaction_id;
SELECT * FROM d02_gold ORDER BY customer_id;
SELECT * FROM d02_quarantine ORDER BY event_id;
```

Expected Silver state:

| ID | Customer | Amount | Seq | Deleted |
|---|---|---:|---:|---|
| 101 | C1 | 100 | 1 | false |
| 102 | C1 | 250 | 2 | false |
| 103 | NULL | NULL | 2 | true |
| 104 | C2 | 500 | 2 | false |

Expected Gold: C1 350, C2 500. Quarantine contains E7 once.

```python
from decimal import Decimal
silver = spark.table("d02_silver")
gold = spark.table("d02_gold")
assert silver.filter("NOT is_deleted").count() == 3
assert silver.groupBy("transaction_id").count().filter("count > 1").count() == 0
assert gold.agg(F.sum("total_amount")).first()[0] == Decimal("850.00")
assert spark.table("d02_quarantine").count() == 1
```

These assertions are for the completed B002 state. Use 600 and zero quarantined records for B001.

### Step H — Simulate failure and replay

Rerun B002 from validation through Gold publication without inserting Bronze again.

Expected: no duplicate Silver keys, total still 850, quarantine still one row.

Then replay B001 through the same steps. Expected: current state stays at the newer B002 result; 103 remains deleted. The Gold rebuild reads the complete current Silver state, not just the replayed batch.

This is a data-level replay demonstration. It does not implement an enterprise audit database, distributed lock, source checkpoint or atomic multi-table publication. Those require production orchestration and validation.

```mermaid
flowchart TD
 A["ADF or Databricks Job: batch_id"] --> B["Bronze raw events"]
 B --> V["Validate and deduplicate"]
 V --> Q["Quarantine MERGE"]
 V --> S["Silver sequence-aware MERGE"]
 S --> G["Gold recompute"]
 Q --> R["Validate all required outputs"]
 G --> R
 R --> C["Production: publish audit/checkpoint"]
```

# Production interview stories

## 35. Story 1 — Duplicate transactions after a retry

Situation: a pipeline appended the same batch twice. Reports are overstated.

Investigate the batch IDs, source event IDs, target key counts and table history. Determine whether the source replayed duplicates or the target was written twice.

Fix the confirmed affected data with a reviewed corrective operation or rebuild from authoritative retained events. Replace blind append with replay-safe processing for current-state tables. Validate keys and totals, then test a second execution of the same batch.

Do not automatically drop duplicate rows if they represent genuine distinct events.

## 36. Story 2 — Accidental overwrite

Situation: a notebook wrote only today's batch using full overwrite. Historical rows disappeared.

Inspect DESCRIBE HISTORY. Read the retained pre-overwrite snapshot using time travel. Stop conflicting writes. Choose a targeted recovery or approved RESTORE. Verify downstream impacts and checkpoint state.

If retention removed required files, recover from an approved backup or retained raw source. RESTORE cannot reconstruct permanently deleted data.

Prevent recurrence with scoped writes, restricted permissions, tests and explicit table ownership.

## 37. Story 3 — MERGE fails with duplicate matches

Situation: incoming batch contains several changes for one key.

Inspect business-key counts and source sequence. For latest-state full-image events, reduce to the newest valid event per key. For event history or SCD2, preserve and order all necessary events.

Do not add arbitrary dropDuplicates("transaction_id") to make the error disappear. That can select an older record.

## 38. Story 4 — Schema drift causes a Silver failure

Situation: amount changes from decimal-compatible text to invalid strings.

Keep raw data according to Bronze policy. Validate and quarantine incompatible rows. Coordinate with the source owner. If the contract permits a new field, evolve the curated schema deliberately. Do not accept every type change automatically.

Reconcile raw, accepted, rejected and deduplicated counts. Confirm Gold metrics before publication.

## 39. Story 5 — Concurrent writes conflict

Situation: two jobs process overlapping customer updates.

Inspect the actual conflict, table history, predicates and scheduler. Serialize work for overlapping business keys or partitions where appropriate. Use bounded safe retries only after rereading relevant state. Revalidate input order and checkpoint ownership.

ACID protects table consistency, but the orchestrator still must ensure correct business sequencing.

## 40. Story 6 — SCD2 history is wrong

Situation: historical reports show every customer in the current city.

Inspect the dimension's effective intervals and the fact join condition. Check for overlapping or missing versions and multiple current records. Recover history from retained source events if available. Rebuild the affected intervals and recompute impacted facts/Gold data.

Do not claim a complete historical repair if the source history was never retained.

# Interview revision and assessment

## 41. Questions with model answers

<details><summary>1. What is Delta Lake?</summary>

A transactional table technology using data files and transaction metadata to support consistent snapshots, reliable writes and table operations such as MERGE.

</details>

<details><summary>2. How is Delta different from Parquet?</summary>

Parquet is a file format. Delta defines a versioned transactional table protocol over its data and metadata.

</details>

<details><summary>3. What does _delta_log contain?</summary>

Transaction and table metadata needed to determine committed state, including file actions and other supported table features.

</details>

<details><summary>4. What if a writer crashes before committing?</summary>

The uncommitted files are not visible in the committed Delta snapshot. A later cleanup can remove eligible orphan files.

</details>

<details><summary>5. Does ACID prevent business duplicates?</summary>

No. Correct event identity, business keys, ordering and replay-safe writes are also required.

</details>

<details><summary>6. What is optimistic concurrency?</summary>

Writers prepare changes and validate commits against intervening table changes; incompatible concurrent operations can fail.

</details>

<details><summary>7. Managed vs external table?</summary>

Managed tables use platform-managed storage lifecycle. External tables reference a specified location whose files normally remain when table metadata is dropped.

</details>

<details><summary>8. Append vs overwrite?</summary>

Append adds data; overwrite replaces the configured scope. A partial source must not accidentally replace a complete target.

</details>

<details><summary>9. How do you handle inserts, updates and deletes?</summary>

Use a normalized ordered change batch and Delta MERGE with explicit branches. Preserve tombstones or other sequence state when delayed replay can resurrect deleted keys.

</details>

<details><summary>10. Why deduplicate before MERGE?</summary>

Multiple matching source rows can make updates ambiguous, and duplicate unmatched keys may be inserted. Choose a deterministic winner only when current-state requirements allow it.

</details>

<details><summary>11. When is WHEN NOT MATCHED BY SOURCE dangerous?</summary>

When the input is a partial change batch rather than a verified complete snapshot of the relevant scope.

</details>

<details><summary>12. What is schema enforcement?</summary>

Write compatibility checks against the target schema. Explicit validation is still needed for business semantics.

</details>

<details><summary>13. What is schema evolution?</summary>

A controlled change to the table schema, such as adding an approved optional column.

</details>

<details><summary>14. Do Delta key declarations guarantee uniqueness?</summary>

Do not assume this. Some key constraints are informational; enforce business-key validation explicitly.

</details>

<details><summary>15. Time travel vs RESTORE?</summary>

Time travel reads an older snapshot. RESTORE creates a new current commit based on a retained older state.

</details>

<details><summary>16. Why does VACUUM affect time travel?</summary>

It removes eligible obsolete files, which older snapshots may need.

</details>

<details><summary>17. Delta CDF vs SQL Server CDC?</summary>

CDF reports changes to a Delta table. SQL Server CDC reports changes from the source database.

</details>

<details><summary>18. What are CDF update images?</summary>

The captured row before and after an update, identified by change metadata.

</details>

<details><summary>19. What is Bronze/Silver/Gold?</summary>

Raw traceable data, validated standardized data, and business-ready data products respectively.

</details>

<details><summary>20. SCD1 vs SCD2?</summary>

Type 1 overwrites attributes. Type 2 preserves historical versions with effective intervals.

</details>

<details><summary>21. Why does SCD2 need special MERGE logic?</summary>

A matched row cannot automatically execute both the matched update and unmatched insert. A valid staged pattern or supported declarative solution is needed.

</details>

<details><summary>22. How do you handle late historical updates?</summary>

Identify and rebuild or split affected effective intervals using reliable history, then validate and repair dependent data.

</details>

<details><summary>23. How do you recover when Silver commits but Gold fails?</summary>

Use durable batch evidence, replay-safe Silver logic and safe Gold recomputation. Advance the relevant checkpoint only at its defined commit boundary.

</details>

<details><summary>24. Does restoring one table roll back the entire pipeline?</summary>

No. Downstream tables, exports, audit and checkpoints require separate reconciliation.

</details>

<details><summary>25. How do you prove a data pipeline is correct?</summary>

Reconcile input, accepted and rejected records; validate keys, totals, freshness and ordering; test failure and replay; verify the published target.

</details>

## 42. Day 2 completion assessment

Before moving to Day 3, explain without notes:

1. Draw a Delta directory and explain active versus obsolete files.
2. Explain ACID using a failed write.
3. Predict the output of the three-change MERGE example.
4. Explain why a hard delete can be resurrected by an older event.
5. Demonstrate deterministic deduplication and replay.
6. Distinguish schema enforcement from evolution.
7. Explain history, time travel, RESTORE and VACUUM.
8. Read a small CDF interval and explain its checkpoint.
9. Draw Bronze, Silver and Gold and define the grain of each.
10. Explain why SCD2 needs a close and insert operation.
11. Draw the result of a late historical correction.
12. Run both project batches and verify the expected totals if your environment permits.

## Quick revision card

| Term | Remember |
|---|---|
| Parquet | Column-oriented file format |
| Delta | Transactional table protocol |
| Snapshot | Committed table state at a version |
| ACID | Transaction guarantees |
| MERGE | Conditional change application |
| Tombstone | Deletion marker with ordering state |
| Schema enforcement | Write compatibility |
| Schema evolution | Controlled schema change |
| Time travel | Read older state |
| RESTORE | New commit returning to older state |
| VACUUM | Remove eligible obsolete files |
| CDF | Delta row-level changes |
| Bronze | Raw traceable data |
| Silver | Validated and standardized |
| Gold | Business-ready data |
| SCD1 | Replace attribute |
| SCD2 | Preserve history |
| Idempotency | Safe replay |

## Official references

- [Delta MERGE](https://learn.microsoft.com/en-us/azure/databricks/delta/merge)
- [Delta MERGE SQL syntax](https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/delta-merge-into)
- [Table concepts](https://learn.microsoft.com/en-us/azure/databricks/tables/tables-concepts)
- [Delta history and time travel](https://learn.microsoft.com/en-us/azure/databricks/delta/history)
- [Change data feed](https://learn.microsoft.com/en-us/azure/databricks/delta/delta-change-data-feed)
- [Schema evolution](https://learn.microsoft.com/en-us/azure/databricks/tables/update-schema)
- [Delta best practices](https://learn.microsoft.com/en-us/azure/databricks/delta/best-practices)
- [Medallion architecture](https://learn.microsoft.com/en-us/azure/databricks/lakehouse/medallion)
- [Delta architecture design](https://learn.microsoft.com/en-us/azure/databricks/lakehouse-architecture/deployment-guide/delta-lake)

The module covers all 25 planned Day 2 topics. Documentation was reviewed for MERGE, schema evolution, CDF, history, managed/external tables and architecture. Other code and environment-specific behavior still require live verification. The lesson is inspired by simplified technical English, not formal ASD-STE100 compliance.

Next: Day 3 — Incremental ingestion, Auto Loader, Structured Streaming and orchestration. We will build on the same banking data and explain how new files become new committed batches automatically.
