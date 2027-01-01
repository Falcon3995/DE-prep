# Day 03 — Incremental ingestion, streaming and orchestration

**Beginner → implementation → production | ASD-STE100-inspired simplified technical English**

Continue [Day 01](day-01-fundamentals-and-architecture.md) and [Day 02](day-02-delta-lake-and-medallion.md). You already know what compute is and how Delta MERGE updates a target. Today we learn how Databricks discovers new data, remembers progress, runs transformations automatically and recovers from failures.

Do not start with a streaming checkpoint or Kafka. Start with the file problem. Every major section explains why the feature exists before showing code. Examples are synthetic and intended for an authorized training environment. They have not been executed in Databricks. Features and UI labels depend on runtime, cloud, permissions and edition.

## Learning route

| Level | Learn | Outcome |
|---|---|---|
| 1 | Batch, incremental, CDC | Understand what changes arrive |
| 2 | Auto Loader | Discover new files and preserve progress |
| 3 | Structured Streaming | Understand micro-batches, state and event time |
| 4 | Reliable streaming writes | Apply changes and handle replay |
| 5 | Lakeflow Declarative Pipelines | Declare managed data transformations |
| 6 | Jobs and ADF | Schedule and coordinate work |
| 7 | Banking project and incidents | Recover, validate and explain production systems |

Start with the new prerequisite lessons below, then follow the session order. First predict the results, then read the code, then study limitations. Reading alone is not mastery.

# Start here — Learn Day 3 without streaming jargon

**First pass: read this entire introduction before opening Level 1.** You do not need to memorize a single API. You already know ADF Copy, Spark DataFrames and Delta MERGE. We will build from those.

## Lesson A — One file per day

Imagine ADF copies 100 new transactions each day into the same ADLS directory. No updates or deletes yet. Just new records.

```text
raw/transactions/
  Monday.json      100 rows
  Tuesday.json     100 rows
  Wednesday.json   100 rows
```

Your normal PySpark notebook contains:

```python
df = spark.read.json(landing_path)
```

landing_path is a variable containing the directory address. Spark reads the matching files available to that bounded read.

| Day | Files present | New rows | Rows read |
|---|---|---:|---:|
| Monday | Monday | 100 | 100 |
| Tuesday | Monday, Tuesday | 100 | 200 |
| Wednesday | Monday, Tuesday, Wednesday | 100 | 300 |

Only 300 distinct new rows arrived, but the three reads processed 600 rows in total. If each run blindly appends everything it reads, the output can also have 600 rows.

We want to read only the new files, not the entire growing folder.

## Lesson B — Build a manual bookmark first

Suppose you keep a list of completed files on paper.

| Run | Files in directory | Already processed | Read now |
|---|---|---|---|
| 1 | Monday | None | Monday |
| 2 | Monday, Tuesday | Monday | Tuesday |
| 3 | Monday, Tuesday, Wednesday | Monday, Tuesday | Wednesday |

After each successful run, you remember the newly completed work. If the notebook restarts, you need the list to survive. A Python list held in memory is not enough. The progress must be saved in durable storage.

That is the basic purpose of a **checkpoint**. A real streaming checkpoint is more sophisticated than our paper list: it holds progress and recovery metadata, and relevant state.

**Auto Loader** is Databricks' incremental file ingestion capability. It discovers files and uses streaming progress tracking so you do not have to maintain this manual file list yourself.

```mermaid
flowchart LR
 A["ADF copies completed files"] --> B["ADLS landing"]
 B --> C["Auto Loader"]
 C --> D["Bronze Delta"]
 C <--> E["Durable checkpoint"]
```

Do not confuse the output with the checkpoint. Bronze contains transactions. The checkpoint remembers processing progress. Stopping compute does not erase either if durable storage remains intact.

## Lesson C — What is a stream? What is a micro-batch?

A normal batch read processes a bounded input. A streaming query is designed to process newly arriving input over time. A micro-batch is a small bounded group of newly available input processed by that query.

Imagine these arrivals:

| Arrival | Records |
|---|---|
| 10:00 | E1, E2 |
| 10:01 | E3 |
| 10:02 | E4, E5 |

Spark might process them in three micro-batches, or group them differently depending on configuration and availability. A micro-batch is not necessarily a file, a minute or an ADF run.

```mermaid
flowchart LR
 A["New input"] --> B["Micro-batch 0: E1 E2"]
 B --> C["Micro-batch 1: E3"]
 C --> D["Micro-batch 2: E4 E5"]
```

A stream does not have to run 24 hours a day. For daily ingestion, a supported AvailableNow trigger lets a query process available input and stop. Tomorrow's run resumes with the same compatible checkpoint.

## Lesson D — Read the smallest possible streaming example

Before Auto Loader options, separate input from output. These fragments are explanatory, not standalone runnable cells.

```python
incoming = spark.readStream
```

readStream tells Spark that input is incremental. We still have to tell Spark where the input is and how to read it.

```python
incoming = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .load(landing_path)
)
```

cloudFiles selects Auto Loader. JSON is the actual file format. The directory is the source. Real execution also needs appropriate schema configuration; Level 2 supplies it.

The read definition does not start ingestion by itself. Now we define output:

```python
writer = incoming.writeStream
```

writeStream tells Spark that the output is produced incrementally. We must specify a sink, checkpoint and execution behavior. Later we will combine these pieces into runnable code.

**ReadStream = how input arrives. WriteStream = how output is produced. Checkpoint = how progress survives. Trigger = when work runs.**

## Lesson E — Why do we still need MERGE?

Auto Loader discovers files. It does not automatically understand a bank's business rules.

Monday: transaction 103 is inserted for $300. Tuesday: transaction 103 is deleted. Wednesday: a retry file arrives containing Monday's old event.

| Layer | What it should do |
|---|---|
| Auto Loader | Discover the new retry file |
| Bronze | Preserve the arrived raw event according to policy |
| Silver | Recognize the older source sequence and keep 103 deleted |
| Gold | Exclude deleted 103 from reporting |

This is exactly the tombstone problem from Day 2. File-level progress and business-level replay safety are different.

## Lesson F — How does a streaming query execute normal MERGE?

Imagine a micro-batch contains three events E4, E5, E6. A normal batch DataFrame containing these three rows can be used with the MERGE code from Day 2. foreachBatch is the bridge: Spark invokes your function for each micro-batch and passes the bounded DataFrame and a micro-batch ID.

```text
Stream of arrivals
    ↓
Spark creates a micro-batch DataFrame
    ↓
Your function receives the DataFrame
    ↓
Validate → Deduplicate → MERGE into Silver
```

Do not worry about function syntax yet. First understand that the same Day 2 business transformation can be reused. If a micro-batch is retried, your MERGE must still be safe to repeat.

## Lesson G — Who schedules this?

ADF already has a pipeline with dependencies. Databricks Jobs has a similar orchestration purpose for Databricks workloads.

| ADF | Databricks Jobs |
|---|---|
| Pipeline | Job |
| Activity | Task |
| Depends on success | Task dependency |
| Trigger | Schedule or other supported trigger |
| Pipeline parameter | Job/task parameter |

These are analogies, not identical APIs. ADF can copy data, then start a Databricks workload. Databricks Jobs can run Bronze, Silver, Gold and validation in order. Lakeflow Spark Declarative Pipelines is a separate way of defining datasets and letting the platform manage supported dataset dependencies.

## First-pass checkpoint — Can you answer these?

<details><summary>Why is reading the same folder every day inefficient?</summary>

The bounded read does not independently remember yesterday's completed files.

</details>

<details><summary>What does Auto Loader remember through the checkpoint?</summary>

File ingestion and streaming progress, not the meaning of a business delete.

</details>

<details><summary>Does streaming require a cluster to run all day?</summary>

No. A supported AvailableNow run can finish and stop.

</details>

<details><summary>What is foreachBatch?</summary>

A bridge that invokes our function with each bounded micro-batch, allowing supported batch transformations such as MERGE.

</details>

<details><summary>Does an old business event in a new file get ignored automatically?</summary>

Not by file tracking alone. Silver needs reliable business ordering and replay protection.

</details>

If these five answers make sense, continue. Study the detailed sections in the recommended order below, not in one sitting.

| Session | Sections | Priority |
|---|---|---|
| 1: foundations | 1–7, 14–15, 10–11 | Essential |
| 2: practical file ingestion | 8–9, 12–13, 16 | Essential |
| 3: CDC and failures | 20–21, 31–32 | Essential |
| 4: scheduling | 27–30 | Essential |
| 5: state and event time | 17–19, 22 | Second pass |
| 6: declarative pipelines | 23–26 | Second pass |
| 7: hands-on | 33–42 | After foundations |

The session order intentionally differs from the original section numbering to keep existing references stable. You can postpone Kafka, stateful deduplication and declarative CDC until ordinary Auto Loader and Jobs are clear.


# Level 1 — Understand the ingestion problem

## 1. Start with a banking project

On Monday, a bank sends a file with three transactions:

| event_id | transaction_id | customer_id | amount | seq | op |
|---|---|---|---:|---:|---|
| E1 | 101 | C1 | 100 | 1 | I |
| E2 | 102 | C1 | 200 | 1 | I |
| E3 | 103 | C2 | 300 | 1 | I |

On Tuesday, it sends three changes:

| event_id | transaction_id | customer_id | amount | seq | op |
|---|---|---|---:|---:|---|
| E4 | 102 | C1 | 250 | 2 | U |
| E5 | 103 | C2 | NULL | 2 | D |
| E6 | 104 | C2 | 500 | 2 | I |

Day 2 showed how MERGE handles these rows. Day 3 answers a different question: how does Databricks know which file to read and when to run the MERGE?

```mermaid
flowchart LR
 S["Source SQL or file feed"] --> A["ADF or approved producer"]
 A --> L["ADLS landing files"]
 L --> B["Auto Loader: new arrivals"]
 B --> R["Bronze Delta events"]
 R --> M["Silver: ordered MERGE"]
 M --> G["Gold: business totals"]
```

Expected business results: Monday total 600. Tuesday total 850. A retry must not inflate either total.

## 2. Batch versus streaming

### Beginner — When does the work run?

A batch job processes a bounded set of input and finishes. A streaming query processes new arrivals incrementally as a logical continuous workload, potentially across many small batches. It can also be configured to stop after processing available data.

| Scenario | Typical choice |
|---|---|
| Daily file delivered at 1 AM | Scheduled batch or triggered incremental stream |
| Events arrive throughout the day | Streaming if freshness warrants |
| Historical one-time migration | Bounded batch |
| Daily new files with millions of older files | Incremental file ingestion |

Streaming does not mean every record is processed instantly. Spark Structured Streaming commonly uses micro-batches. Latency includes arrival, discovery, processing and commit time.

**Check:** Does a daily AvailableNow run need compute running all day? No, it processes available data and terminates under supported execution.

## 3. Full versus incremental ingestion

### Beginner — Why not reread everything?

Suppose landing contains 100 historical files and five new files today.

| Method | Input files read for this run |
|---|---:|
| Full reread | 105 |
| Correct incremental ingestion | 5 new files |

Incremental ingestion reduces repeated work but requires a durable record of progress. The file count is illustrative; discovery and metadata operations may still inspect more than five objects.

A full reread can be appropriate for a small complete snapshot or controlled recovery. Incremental is not automatically correct if new events modify historical keys.

## 4. Extraction watermark versus streaming watermark

**Start with what you know from ADF:** a stored extraction watermark might be yesterday's last_modified value. It tells the source query where to start next time. A streaming event-time watermark is completely different: it helps Spark decide how long to retain calculations for late events. For now, learn the extraction bookmark; defer event-time watermark details until section 17.


A watermark can mean two different things in data engineering. Keep them separate.

### A. Beginner — Source extraction bookmark

ADF extracts SQL rows with last_modified greater than the saved value and within the selected upper boundary.

| Old bookmark | New boundary | Example interval |
|---|---|---|
| 10:00 | 11:00 | (10:00, 11:00] |

Only after required durable output is verified do we advance the extraction bookmark. Late commits, timestamp precision and deletes can make naive timestamp-based extraction unsafe; use a source-supported change contract or controlled overlap and deduplication.

### B. Streaming event-time watermark

A Structured Streaming watermark is used by supported stateful operations to reason about late events and limit state. It is not a saved source extraction bookmark. Section 17 explains it from scratch.

### C. Production

ADF extraction checkpoint, Auto Loader checkpoint, Delta CDF version and streaming event-time watermark solve different problems. Do not use one as a substitute for another.

## 5. CDC ingestion — Capture changes before transforming

CDC means Change Data Capture. A source can provide inserts, updates and deletes with ordering metadata.

| Operation | Meaning |
|---|---|
| I | Insert |
| U | Update |
| D | Delete |

In SQL Server CDC, actual metadata differs from the simple seq column. Normalize operation codes and source ordering. Preserve event identity, transaction boundaries where required, and before/after images as needed.

A reliable architecture separates ingestion from application:

```mermaid
flowchart LR
 C["Source CDC range"] --> L["Durable raw events"]
 L --> B["Bronze append"]
 B --> S["Silver ordered application"]
 S --> G["Gold recompute or correct incremental update"]
```

If you retain only the latest row per key, you may lose intermediate history needed for SCD2. If you hard-delete without retaining ordering state, old replays may resurrect data. Review Day 2 sections 13, 15 and 32.

**Self-check:** Does Auto Loader automatically convert a CSV delete indicator into a Delta delete? No. It ingests data; your transformation applies business changes.

# Level 2 — Auto Loader from absolute basics

## 6. Why normal Spark read is not enough

Monday landing contains B001.json. Tuesday contains B001.json and B002.json.

```python
df = spark.read.json(landing_path)
```

This reads the matching input files for that bounded read. It does not independently remember that yesterday's job already processed B001. If you run it again and blindly append, B001 may be duplicated.

Possible manual solution: maintain a manifest of processed files, identify new arrivals, read only those files, and update the manifest safely. This becomes harder with many files, failures and concurrent arrivals.

Auto Loader is a Databricks incremental file ingestion capability that uses the cloudFiles source and durable progress tracking.

## 7. Auto Loader versus normal file read

| Feature | spark.read | Auto Loader |
|---|---|---|
| Input style | Bounded read | Incremental streaming source |
| Discover new arrivals | Your logic | Managed discovery mechanisms |
| Remember processed files across runs | Your logic | Stream checkpoint |
| Apply row-level CDC changes | Your logic | Still your logic, or supported declarative CDC downstream |

Auto Loader discovers files, not logical business transactions. Two different files containing the same event can both be ingested. That is why event-level deduplication remains necessary.

```mermaid
flowchart TD
 L["Landing: B001, B002, B003"] --> D["Auto Loader discovers files"]
 C["Durable checkpoint"] <--> D
 D --> B["Bronze Delta"]
 B --> S["Business-level validation and dedup"]
```

## 8. Your first cloudFiles read

### Before the full code — assemble one piece at a time

| Piece | Where the value comes from | What happens if it is wrong |
|---|---|---|
| landing | Authorized directory containing completed JSON files | Query finds wrong/no files or fails |
| schema_location | Dedicated durable schema-tracking path | Inference/evolution may fail or use wrong metadata |
| checkpoint | Dedicated durable query progress path | Wrong progress or unsafe replay |
| bronze_table | Authorized catalog.schema.table | Wrong output or permission failure |

First define variables. Next create incoming. Then create the writer. Finally start the writer with toTable and wait. Do not attempt to display or count the unbounded incoming DataFrame using a normal batch action.

**Expected run:** first file 3 rows → Bronze 3; next file 3 rows → Bronze 6; no new files → still 6. Read the source and output blocks separately below.


### A. Beginner — Define the input first

Assume an authorized volume contains JSON Lines files, one JSON object per line. The path names below are examples; use actual permitted training volumes.

```text
/Volumes/training/banking/landing/transactions/
/Volumes/training/banking/state/transactions_schema/
/Volumes/training/banking/state/transactions_checkpoint/
```

The landing directory contains input files. The schema directory stores supported schema tracking metadata. The checkpoint stores streaming progress. Do not mix these with the output directory.

### B. Implementation — Read and write

```python
landing = "/Volumes/training/banking/landing/transactions"
schema_location = "/Volumes/training/banking/state/transactions_schema"
checkpoint = "/Volumes/training/banking/state/transactions_checkpoint"
bronze_table = "training.banking.d03_bronze"

incoming = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", schema_location)
    .load(landing)
)

query = (
    incoming.writeStream
    .format("delta")
    .option("checkpointLocation", checkpoint)
    .trigger(availableNow=True)
    .toTable(bronze_table)
)
query.awaitTermination()
```

Line by line:
- readStream defines an incremental input.
- cloudFiles selects Auto Loader.
- cloudFiles.format tells it the underlying file format.
- schemaLocation stores schema tracking information.
- load specifies the source directory.
- writeStream defines a streaming output.
- checkpointLocation stores this query's progress.
- AvailableNow processes available input, potentially in multiple micro-batches, then stops.
- toTable writes to the named Delta table.
- awaitTermination waits for completion; it is not a durability guarantee by itself.

The input paths, writable schema and supported compute must exist. Some serverless environments constrain streaming trigger choices; use supported AvailableNow for this bounded exercise. Production continuous ingestion requires supported compute and trigger configuration.

### C. Production — Use stable schemas and paths

The first example demonstrates the API. Production should explicitly decide schema inference versus declared schema, schema evolution policy, malformed records, file immutability, event identity, checkpoint access and target contract. Do not let a test point to a production checkpoint.

## 9. Directory listing versus file events

### Beginner — How does Databricks discover files?

One method lists storage directories and finds new files. Another uses supported file notification or managed file event mechanisms to discover arrivals more efficiently.

| Discovery | Concept |
|---|---|
| Directory listing | Inspect available objects and identify new files |
| File events | Use storage event infrastructure and associated discovery state |

```mermaid
flowchart LR
 L["New file in ADLS"] --> A["Directory discovery"]
 L --> B["Supported file event discovery"]
 A --> C["Auto Loader"]
 B --> C
 C --> D["Checkpoint tracks processed files"]
```

### Production

Current Databricks supports different file event configurations depending on the external location, runtime and cloud setup. For managed file events, an administrator must configure supported event discovery for the external location; a supported option is cloudFiles.useManagedFileEvents = true. Do not assume it can be enabled simply by changing notebook code in every workspace.

File events can be duplicated, delayed or delivered out of order. Discovery order is not a business CDC ordering guarantee. Do not use file arrival order to decide the latest customer version.

## 10. Checkpoint — the bookmark that survives compute restart

### Beginner walkthrough — What survives a restart?

| Time | Action | Durable result |
|---|---|---|
| Monday | Read B001 and successfully commit | Bronze contains E1–E3; query progress saved |
| Monday evening | Compute terminates | Both durable outputs remain |
| Tuesday | Same compatible query and checkpoint starts | Processes B002 |
| Tuesday later | Same query runs again, no new arrivals | No additional source rows |

A checkpoint is not just the name of the last file. It is Spark-managed metadata. Do not open it and manually change file names or offsets. If you delete the checkpoint, you remove the query's recovery information, even if Bronze still exists.


### A. Beginner — Watch three runs

| Run | Files present | Newly processed with same checkpoint | Bronze cumulative rows |
|---|---|---|---:|
| 1 | B001 | B001 | 3 |
| 2 | B001, B002 | B002 | 6 |
| 3 | B001, B002 | None | 6 |

This assumes immutable files, successful commits and supported Auto Loader progress retention. The checkpoint stores information necessary to recover streaming progress, including offsets/commits and state for relevant queries.

### B. Implementation — What must remain stable?

```python
.option("checkpointLocation", checkpoint)
```

Use the same authorized checkpoint for a compatible restart of the same logical query. A different independent query needs a different checkpoint. Do not share one checkpoint between unrelated streaming writers.

### C. Production — What if you delete it?

If the checkpoint disappears, the new query does not automatically inherit the old progress. It may rediscover files, rebuild state or process data differently. A fresh checkpoint with an existing append target can duplicate records.

A checkpoint is not a database backup. Protect it against lifecycle cleanup and unauthorized deletion. Query changes can make restart from an old checkpoint unsupported, especially changes to sources or stateful logic. Plan migration instead of blindly reusing it.

**Check:** Does stopping a compute resource erase a durable checkpoint? Not if the checkpoint is stored in durable authorized storage and remains intact.

## 11. Schema location versus checkpoint location

### Think of three separate folders

The landing folder is the mailbox. The schema folder remembers the expected shape of messages. The checkpoint remembers which work has completed. The Bronze table is the filing cabinet containing the messages themselves. These are analogies, not actual checkpoint file formats.

| Problem | Look at |
|---|---|
| New column currency appears | Schema metadata and target schema |
| Query repeats or skips input after restart | Checkpoint and source progress |
| Unexpected transaction values | Bronze data and validation |
| Need previous Delta version | Delta transaction log |


| Directory | What it remembers |
|---|---|
| cloudFiles.schemaLocation | Schema inference/evolution metadata |
| checkpointLocation | Stream progress and relevant state |
| Bronze table | Committed data |
| Delta transaction log | Versioned table state |

Imagine a file arrives with a new currency column. Schema metadata helps track the shape of records. Checkpoint metadata tells the query how far ingestion progressed. They answer different questions.

A single directory can be supported for both in certain configurations, but separate clearly named paths are useful for teaching and operational ownership. Do not manually edit internal metadata files.

## 12. Auto Loader schema inference and evolution

### Predict the effect of an added column

Assume the initial tracked schema has event_id and amount. If currency appears later, a rescue strategy may store it in _rescued_data without adding a normal currency column. An add-new-columns strategy may update inferred schema metadata and require restarting before continuing. In both cases, Silver still needs to decide whether to accept currency. The actual behavior depends on declared/inferred schema and supported options.


### A. Beginner — What if the vendor adds a column?

Yesterday JSON:

```json
{"event_id":"E1","amount":100}
```

Today JSON:

```json
{"event_id":"E2","amount":200,"currency":"USD"}
```

We must decide whether currency is accepted, rescued, ignored or causes a failure. Bronze may be flexible; Silver should have a controlled contract.

### B. Implementation — Example options

```python
raw = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", schema_location)
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .option("rescuedDataColumn", "_rescued_data")
    .load(landing)
)
```

With compatible Auto Loader configuration, rescue mode keeps the tracked schema and captures unexpected fields in the rescued data column. The initial inferred schema depends on sampled input. Auto Loader commonly infers JSON/CSV fields as strings by default unless type inference or explicit schema is configured.

Other supported modes include addNewColumns, failOnNewColumns and none, with different defaults and constraints. Under addNewColumns, discovery of new columns can update schema metadata and stop the stream so an appropriate restart can use the new schema. This is not an automatic guarantee that the Delta sink accepts the change.

### C. Production

Source schema evolution and Delta target schema evolution are separate. Review new sensitive fields, compatible types, downstream consumers and target write policy. Do not enable unrestricted evolution merely to suppress errors.

## 13. Rescued data column and malformed rows

Imagine the tracked input expects event_id and amount, and a new record also contains currency.

| event_id | amount | _rescued_data (illustrative) |
|---|---|---|
| E1 | 100 | NULL |
| E2 | 200 | JSON containing unexpected field |

The rescued data column can retain fields that do not fit the expected schema, including supported type or case mismatches. It is not a guarantee that every corrupt record is rescued; malformed syntax and parser behavior require separate handling.

A production pipeline should measure rescued records, classify the reason, quarantine or fail according to policy, and coordinate schema changes. Do not assume _rescued_data is always harmless.

```python
# For a Bronze table with this column:
from pyspark.sql import functions as F
suspect = spark.table(bronze_table).filter(F.col("_rescued_data").isNotNull())
```

Avoid printing sensitive raw payloads into logs. Self-check: if 10 records have rescued fields, does that automatically mean the batch is acceptable? No; business policy decides.

# Level 3 — Structured Streaming from scratch

## 14. What is Structured Streaming?

### Compare the code with familiar PySpark

```python
# Bounded read
batch_df = spark.read.table(bronze_table)

# Incremental query definition
stream_df = spark.readStream.table(bronze_table)
```

The first represents a bounded read of the table. The second defines an incremental source. It needs a streaming writer and checkpoint to execute as a streaming query. Do not assume calling display or count works exactly like a batch DataFrame.


### Beginner — A table that keeps growing

Imagine new bank events arrive every minute. Rather than create a separate handwritten job for every arrival, define a query once and let the engine process newly available input.

```mermaid
flowchart LR
 A["Events arrive"] --> B["Incremental source"]
 B --> C["Structured Streaming transformations"]
 C --> D["Durable sink"]
 C <--> E["Checkpoint and state"]
```

A streaming DataFrame represents an ongoing input rather than a fixed bounded dataset. You define transformations using familiar Spark APIs, subject to streaming support.

```python
stream = spark.readStream.table(bronze_table)
print(stream.isStreaming)
```

Expected True. A streaming DataFrame is not usually executed using ordinary batch count or collect. Define a supported streaming sink and start the query.

## 15. Micro-batches

### Beginner — Process a little at a time

At 10:00, events E1 and E2 arrive. At 10:01, E3 arrives. At 10:02, E4 and E5 arrive.

| Micro-batch | Input records | Example cumulative output |
|---|---|---:|
| 0 | E1, E2 | 2 |
| 1 | E3 | 3 |
| 2 | E4, E5 | 5 |

Actual micro-batch grouping depends on source availability, trigger and admission controls. A micro-batch is not necessarily one file or one event.

```mermaid
flowchart LR
 A["Source offsets"] --> B["Micro-batch 0"]
 B --> C["Commit output/progress"]
 C --> D["Micro-batch 1"]
 D --> E["Commit output/progress"]
```

A batch ID identifies a micro-batch within a particular streaming query/checkpoint context. It is not a globally unique business batch ID or source CDC sequence.

## 16. Triggers and output modes

### Separate two questions

Trigger answers WHEN to process. Output mode answers WHICH results to emit. These are independent.

Suppose a running count starts at C1=2, C2=1. One new C1 event arrives. The logical result changes to C1=3, C2=1. In a compatible update-mode aggregate, the changed result C1=3 may be emitted. In complete mode, both results may be emitted. Append mode is not a generic method for replacing a previously emitted aggregate; supported windowed append aggregates usually require finalization.

For our raw append-only Bronze events, the simple choice is append output and AvailableNow execution. Do not start with aggregation output modes.


### A. Beginner — When should Spark process data?

A trigger controls how a query runs.

| Trigger | Concept |
|---|---|
| AvailableNow | Process data available at start boundary, possibly in multiple batches, then stop |
| Processing time | Attempt periodic micro-batches while the query runs |
| Default micro-batch | Process as data becomes available and resources permit |

Supported triggers vary by compute and source. Processing-time intervals are not hard latency guarantees. Do not assume classic continuous-processing mode or every trigger is supported in Databricks.

### B. Beginner — Which results should the sink receive?

Imagine counting transactions by customer. Initially C1 has two transactions, then a third arrives.

| Mode | Meaning (supported query/sink combinations only) |
|---|---|
| Append | Newly finalized/output rows |
| Update | Rows whose result changed |
| Complete | Entire result table each trigger |

For an unaggregated append-only event stream, append is straightforward. For a windowed aggregate in append mode, a watermark may be required to finalize windows. Update/complete compatibility depends on the sink and operation. Delta streaming sinks commonly support append and complete for appropriate workloads; do not assume update mode works with every Delta sink.

### C. Production

Choose mode based on result semantics, not convenience. Appending every changing aggregate value to a current summary table can double-count. A foreachBatch MERGE or supported declarative materialized view may be suitable.

## 17. Event time, processing time and streaming watermark

### Beginner — Draw the clock

Imagine you keep a notebook page for every ten-minute period. The page for 10:00–10:10 has a count of 2. A delayed 10:02 event arrives at 10:25. If that page is still retained, its count can become 3. But you cannot keep every page forever.

A watermark helps decide when old pages (state) can be finalized or removed for supported operations.

| Event time | Arrival time | Meaning |
|---|---|---|
| 10:02 | 10:03 | On-time example |
| 10:05 | 10:25 | Delayed event |

The watermark is derived from observed event times and the configured delay, not simply arrival time minus delay. For example, max observed event time 10:40 minus 20 minutes gives an illustrative watermark of 10:20. A 10:00–10:10 window may then be eligible for finalization. Actual processing/eviction can lag and depends on the operation. Events beyond the delay may or may not be processed.

**Remember:** no streaming watermark is required merely to read newly arrived files.


### A. Beginner — A late transaction

A transaction occurred at 10:02 but arrived at 10:25 because the source was delayed. Event time is 10:02. Processing time is when the platform processes it.

Suppose the business groups transactions into ten-minute windows. A 10:02 event belongs to the 10:00–10:10 window regardless of its arrival time.

Spark needs to know how long to retain information about earlier windows. Otherwise, state can grow without bound.

### B. Implementation — A teaching watermark

```python
from pyspark.sql import functions as F
events = spark.readStream.table("training.banking.d03_timed_events")
counts = (
    events.withWatermark("event_time", "20 minutes")
    .groupBy(F.window("event_time", "10 minutes"), "customer_id")
    .count()
)
```

The input must have a timestamp event_time column. This defines a stateful aggregate, not a complete runnable stream until a supported sink and checkpoint are configured.

Conceptual example:

| Maximum event time observed | Delay threshold | Approximate watermark |
|---|---|---|
| 10:20 | 20 minutes | 10:00 |
| 10:40 | 20 minutes | 10:20 |

The actual watermark advances according to Spark execution and supported policies, not continuously from the wall clock. A watermark helps determine when a supported window/state can be finalized or removed.

```mermaid
flowchart TD
 A["Event time 10:02"] --> B["Window 10:00–10:10"]
 C["Later observed event times"] --> D["Watermark advances"]
 B --> E["Retain state until eligible to finalize"]
 D --> E
 E --> F["Finalize / remove state under supported operation"]
```

### C. Production — What does the delay guarantee?

For supported watermark-aware operations, events less delayed than the configured threshold have the documented protection from being dropped due to watermarking. Events beyond it may or may not still be processed. Do not describe the threshold as an exact universal drop cutoff.

A watermark does not repair out-of-order CDC history, and it does not mean the source has delivered every event before that time. Choose delay from observed lateness, business accuracy, state cost and correction policy.

Self-check: Does a 20-minute watermark mean the job runs every 20 minutes? No. Trigger scheduling and event-time state are separate.

## 18. Stateful versus stateless transformations

### Beginner — Why does Spark remember anything?

Filter: E1 is SUCCESS, keep it; E2 is FAILED, drop it. No previous event is needed. Count per customer: after E1, C1=1; after E3 for C1, C1=2. To continue the running count, the query needs the previous count. That remembered intermediate information is state. It differs from the business table and from source progress.


Filtering SUCCESS records can process each row independently: stateless. Counting customers over a moving window needs remembered information: stateful.

| Operation | State typically required? |
|---|---|
| Filter | No |
| Derived column | No |
| Windowed aggregate | Yes |
| Streaming deduplication | Yes |
| Stream-stream join | Yes |

State is information retained across micro-batches. It is distinct from durable business rows in Bronze or Silver. Stateful operations have specific requirements and checkpoint compatibility constraints.

If a query groups by an unbounded key or retains state forever, memory/disk and recovery cost can grow. Use an appropriate supported state retention strategy. Inspect state metrics and query progress rather than assuming more workers fixes everything.

## 19. Streaming deduplication

### Beginner — Duplicate file versus duplicate record

| File | Contents | Auto Loader sees |
|---|---|---|
| B002.json | E6 | New file |
| B002_retry.json | E6 | Another new file |

Both files can be read. If the business requires only one E6, event-level deduplication is necessary. A bounded watermark-based deduplication remembers IDs within its supported state horizon; a durable event ledger or sequence-aware state is needed for longer replay requirements.


### A. Beginner — A duplicate can arrive later

E6 arrives in file B002. A retry file B002_retry contains E6 again. Auto Loader sees two files, so file tracking alone does not remove the duplicate logical event.

### B. Implementation

For supported Spark/Databricks versions and a suitable event-time contract:

```python
unique_events = (
    events.withWatermark("event_time", "30 minutes")
    .dropDuplicatesWithinWatermark(["event_id"])
)
```

This is a bounded-state streaming deduplication pattern. Availability depends on runtime. The delay must cover expected timestamp differences among duplicate events and the business lateness requirements. Do not claim it remembers every event ID forever.

A batch deduplication within foreachBatch only removes duplicates in that batch. It does not automatically remember duplicates from prior batches.

### C. Production

For long replay horizons, maintain durable event identity or sequence-aware target logic. Validate same-ID conflicting payloads rather than arbitrarily discard them. Current-state MERGE and event-history deduplication have different contracts.

# Level 4 — Reliable streaming writes

## 20. foreachBatch — Why do we need it?

### Level A — Start with a function you already know

```python
def transform(df):
    return df.filter("op = 'I'")
```

This function receives an ordinary bounded DataFrame and returns another DataFrame. In foreachBatch we use a similar function, but Spark calls it for each micro-batch and supplies a second argument batch_id.

| Invocation | batch_df contains | batch_id (illustrative) |
|---|---|---|
| First | E1 E2 E3 | 0 |
| Second | E4 E5 E6 | 1 |

### Level B — Read each method

- readStream.table: incrementally read append-only Bronze.
- writeStream: define how to process the incremental results.
- foreachBatch(process_batch): call the named function on each group of new records.
- checkpointLocation: save this Bronze-to-Silver query's progress separately from Auto Loader.
- trigger(availableNow=True): process available input and terminate.
- start(): start the streaming query.
- awaitTermination(): wait for it to finish or surface failure.

The following example only shows a small sample. It does not write Silver. Use a disposable demonstration checkpoint, not the real Silver checkpoint, because a successful sample-only run can advance its own progress without writing business results.


### A. Beginner — A stream arrives, MERGE expects a bounded source

We want to apply each new group of Bronze events to a Silver Delta table. Instead of writing a continuous stream blindly to Silver, process each micro-batch as a bounded DataFrame and execute the business transformation.

```mermaid
flowchart LR
 A["Bronze stream"] --> B["Micro-batch DataFrame"]
 B --> C["foreachBatch function"]
 C --> D["Validate and deduplicate"]
 D --> E["Delta MERGE"]
```

foreachBatch calls your function with a DataFrame and batch ID for each micro-batch. It can be used for supported batch operations such as MERGE.

### B. Implementation — First understand the function

```python
# Define demo_checkpoint as a fresh authorized durable path first.
def process_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    # Illustrative: replace with the validated transformation.
    batch_df.select("event_id").show(5)

q = (
    spark.readStream.table(bronze_table)
    .writeStream
    .foreachBatch(process_batch)
    .option("checkpointLocation", demo_checkpoint)
    .trigger(availableNow=True)
    .start()
)
q.awaitTermination()
```

The example prints a small synthetic sample and does not persist Silver. Some execution environments route logs differently. The complete banking implementation is section 34. Use a separate disposable demo_checkpoint path for the sample-only query; do not share the production Silver checkpoint.

### C. Production

foreachBatch provides at-least-once execution semantics for custom writes. A retry can run the same micro-batch again. Make the writes idempotent. Fully consume batches when required by upstream stateful operators. Propagate errors rather than swallowing them and advancing progress. Handle empty batches.

## 21. Exactly-once — What it does and does not mean

### Beginner — The two different successes

Imagine the MERGE commits at 10:01. At 10:02 the driver crashes before the stream records completion. The next attempt can receive the same micro-batch again. The fact that Delta MERGE is atomic does not automatically prevent a retry from applying a business change twice.

| Writer | First attempt | Retry | Outcome |
|---|---|---|---|
| Blind append | Insert E4 | Insert E4 again | Duplicate |
| Sequence-aware MERGE | Set 102 to 250, seq 2 | Same seq not newer | No extra business effect |

Exactly-once claims must identify what is guaranteed: native sink transaction handling versus custom business effects.


Imagine Silver MERGE succeeds but the driver crashes before streaming progress is committed.

| Attempt | Silver operation | Checkpoint |
|---|---|---|
| 1 | Commit succeeds | Not advanced |
| 2 | Same micro-batch reruns | Advances after success |

If Silver uses blind append, attempt 2 can create duplicates. If Silver applies only newer source sequences, repeating the same valid event does not change the business state.

```mermaid
flowchart TD
 A["Read micro-batch"] --> B["Write target"]
 B --> C{"Failure before progress commit?"}
 C -- No --> D["Advance progress"]
 C -- Yes --> E["Replay micro-batch"]
 E --> B
```

A supported native Delta streaming sink and compatible checkpoint can provide exactly-once processing guarantees for its transaction protocol. That is not the same as exactly one real-world event in your business data. Duplicate records in different source files remain possible.

External API calls, audit writes and multiple table writes inside foreachBatch are not automatically one transaction. Use replay-safe designs and defined commit boundaries. Do not call a pipeline exactly-once simply because it uses Delta.

## 22. Kafka and Azure Event Hubs

### Beginner — A message queue analogy

Instead of delivering a daily envelope of transactions, a producer sends one message per event to a broker. A topic is a named stream. Partitions are separate ordered lanes. An offset is a position in a lane.

| Partition | Offset | Message |
|---|---:|---|
| 0 | 0 | E1 |
| 0 | 1 | E2 |
| 1 | 0 | E3 |

Offset 1 in partition 0 is not comparable as a global source sequence with offset 0 in partition 1. Use source ordering metadata for CDC. This section is optional until you understand file ingestion.


### A. Beginner — Files versus messages

A source can send a CSV file once a day or publish individual events throughout the day. Kafka-style systems retain events in ordered partitions. Azure Event Hubs can expose a Kafka-compatible endpoint for supported integrations.

| Term | Meaning |
|---|---|
| Topic | Named event stream |
| Partition | Ordered subset of events |
| Offset | Position within a partition |
| Consumer | Reads events |

Offsets from different partitions are not a single global ordering sequence. Business-key ordering depends on producer partitioning and event contracts.

```mermaid
flowchart LR
 P["Transaction producer"] --> K["Kafka / Event Hubs"]
 K --> S["Spark streaming consumer"]
 S --> B["Bronze Delta"]
 B --> M["Silver transformations"]
```

### B. Implementation — Conceptual source configuration

```python
# Illustrative; supply approved connection/auth settings securely.
kafka = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", approved_bootstrap_servers)
    .option("subscribe", approved_topic)
    .option("startingOffsets", "earliest")
    .load()
)
```

Additional provider-specific authentication and networking options are required. Never put passwords, tokens or connection strings directly into a notebook. Starting offsets apply to a new query as documented; an existing compatible checkpoint controls restart progress.

Kafka values are typically binary payloads; parse them into a validated schema before applying business logic.

```python
from pyspark.sql import functions as F
payloads = kafka.select(
    F.col("value").cast("string").alias("raw_json"),
    "topic", "partition", "offset", "timestamp"
)
```

### C. Production

Monitor source lag, throughput, retention horizon and checkpoint health. If source offsets expire during an outage, recover from retained authoritative data or reinitialize under an approved plan. Do not silently skip missing data. No live Kafka or Event Hubs connection is required in this module.

# Level 5 — Lakeflow Declarative Pipelines

## 23. Why declarative pipelines?

### Beginner — Compare two ways to build the same pipeline

Imperative notebook code tells the system each action: read files, write Bronze, call Silver MERGE, write Gold. A declarative pipeline defines what Bronze, Silver and Gold should contain and their dependencies. The managed service coordinates supported refresh and incremental execution.

Jobs can run either notebooks or a declarative pipeline. They are not interchangeable concepts. Learn ordinary Jobs first if the declarative vocabulary is confusing.


### A. Beginner — Describe what you want

Imperative code says: read A, run B, write C, schedule D, recover failures. Declarative pipeline code defines datasets and their relationships; the pipeline service manages supported execution and dependencies.

Lakeflow Spark Declarative Pipelines (formerly Delta Live Tables or DLT) is Databricks' managed declarative data pipeline capability. Older projects may still use DLT terminology and APIs. Check the current supported API in your workspace.

```mermaid
flowchart LR
 B["Declare Bronze"] --> S["Declare Silver"]
 S --> G["Declare Gold"]
 G --> P["Pipeline service executes dependency graph"]
```

A declarative pipeline does not eliminate the need for correct keys, business rules, schemas, ordering or data quality. It manages supported execution mechanics.

## 24. Streaming tables versus materialized views

### Beginner — A concrete example

Bronze has E1=100 and E2=200. Then E3=300 arrives. A streaming table can ingest E3 incrementally. A materialized view defined as SUM(amount) can refresh its stored result from 300 to 600. An ordinary view stores the query definition instead of persisting that query result itself. Actual incremental refresh support depends on the query and platform.


### Beginner — Two different output requirements

Bronze receives new events over time. A streaming table is a natural fit for incremental ingestion. A Gold summary represents the result of a query over data that may change; a materialized view can maintain that query result under supported refresh behavior.

| Object | Common use |
|---|---|
| Streaming table | Incrementally process new source records |
| Materialized view | Persist a query result and refresh it |
| Ordinary view | Store query definition, not materialized result |

Materialized view refresh can be incremental where supported and appropriate, or use a full recomputation. Do not promise all queries refresh incrementally.

### Implementation — Illustrative pipeline SQL

Use a Lakeflow pipeline configured with an authorized catalog/schema. This syntax is for the supported declarative pipeline context, not an arbitrary notebook cell in every environment.

```sql
CREATE OR REFRESH STREAMING TABLE d03_decl_bronze
AS SELECT *
FROM STREAM read_files(
  '/Volumes/training/banking/landing/transactions/',
  format => 'json'
);
```

```sql
CREATE OR REFRESH MATERIALIZED VIEW d03_decl_summary
AS SELECT customer_id, COUNT(*) AS event_count
FROM d03_decl_bronze
GROUP BY customer_id;
```

The summary counts raw events, not current active transaction totals. A CDC-aware Silver stage is needed before a business current-state aggregate. This distinction is intentional.

## 25. Expectations — Data quality rules

### Beginner — Translate an expectation into ordinary SQL

A rule such as transaction_id IS NOT NULL is familiar from validation in Day 2. Expectations attach supported actions to such rules: retain and measure violations, drop violations, or fail the relevant update. The rules themselves do not fix invalid data. If you need the rejected rows later, build an explicit quarantine path.


### A. Beginner — Choose what happens to an invalid row

| Incoming amount | Rule: amount is numeric and nonnegative for this toy model | Decision |
|---|---|---|
| 100 | Pass | Keep |
| bad | Fail | Depends on policy |
| -5 | Fail | Depends on policy |

A pipeline expectation defines a data quality condition and supported action.

| Policy | Meaning |
|---|---|
| Warn/retain | Track failures, retain rows |
| Drop | Exclude violating rows |
| Fail | Fail the relevant update under supported semantics |

### B. Implementation — Example pipeline SQL

```sql
CREATE OR REFRESH STREAMING TABLE d03_decl_valid (
  CONSTRAINT valid_key EXPECT (transaction_id IS NOT NULL)
  ON VIOLATION DROP ROW
)
AS SELECT *
FROM STREAM(d03_decl_bronze);
```

This rule only checks the key; it is not complete banking validation. Dropping a row does not automatically preserve a quarantine copy. Create an explicit invalid-data path if required.

### C. Production

Do not use a drop rule when rejected records must be reviewed or when business policy allows zero data loss. Monitor expectations, reconcile counts and alert responsible owners. Use supported event logs/metrics for investigation.

## 26. Declarative CDC — AUTO CDC

### Beginner — Connect AUTO CDC to Day 2

Remember our MERGE: match transaction_id, compare seq, delete when op=D, otherwise insert/update. AUTO CDC expresses these requirements as configuration in a supported declarative pipeline.

| Day 2 manual logic | Declarative instruction |
|---|---|
| Match business key | KEYS |
| Compare source order | SEQUENCE BY |
| Detect delete event | APPLY AS DELETE WHEN |
| Latest state or history | STORED AS SCD TYPE 1 or 2 |

For Monday 103 insert seq1 and Tuesday delete seq2, the intended current-state result excludes 103. The managed feature handles supported ordering and deletion semantics; you still must provide the correct source contract. Read this after the manual MERGE pattern.


### A. Beginner — Why not write every MERGE manually?

In Day 2, we built sequence-aware MERGE and SCD2 staging. A managed declarative CDC feature can apply supported source change semantics when you supply business keys, sequencing and deletion rules.

| Field | Example |
|---|---|
| Key | transaction_id |
| Sequence | seq |
| Delete predicate | op = 'D' |
| History type | SCD Type 1 or Type 2 |

### B. Implementation — Illustrative pipeline SQL

```sql
CREATE OR REFRESH STREAMING TABLE d03_decl_current;

CREATE FLOW d03_apply_changes AS AUTO CDC INTO d03_decl_current
FROM STREAM(d03_decl_valid)
KEYS (transaction_id)
APPLY AS DELETE WHEN op = 'D'
SEQUENCE BY seq
COLUMNS * EXCEPT (op, seq)
STORED AS SCD TYPE 1;
```

Use a compatible pipeline edition and runtime supporting this syntax. Validate input types, full-image contract, event ordering, key uniqueness/sequence tie rules and deletion retention. If sequences can tie, use a supported compound ordering expression such as a struct with a reliable tie-breaker.

SCD Type 2 keeps supported history rather than only the latest state. The platform can manage ordering and deletion behavior within documented limits. Do not assume arbitrary source backfills or incomplete history can always be repaired. Tombstone retention and downstream expectations must match the actual replay horizon.

### C. Production

Compare explicit MERGE with declarative CDC by requirements, supported features, maintainability and recovery. Learn the underlying MERGE semantics so you can diagnose wrong results even when the service manages execution.

Self-check: Does AUTO CDC infer the correct business key for you? No.

# Level 6 — Orchestration: run the pipeline automatically

## 27. Databricks Jobs and tasks

### Beginner — ADF analogy

You previously used ADF Copy → Notebook → Validation dependencies. In Databricks Jobs, a task is one unit of work and a dependency says which tasks must complete before the next task can run. A notebook by itself is code; a job is the scheduled/orchestrated execution definition.

Start with two tasks, Bronze then Silver. Add Gold and validation after the first dependency works.


### A. Beginner — A notebook is not a schedule

The Bronze notebook can run manually. The production requirement is to run Bronze first, then Silver, then Gold, then validate every night. A Databricks Job (Lakeflow Jobs) defines automated work and its tasks.

```mermaid
flowchart LR
 A["1 AM schedule"] --> B["Bronze ingestion task"]
 B --> S["Silver CDC task"]
 S --> G["Gold summary task"]
 G --> V["Validation task"]
```

Each task has a workload definition, compute configuration and dependencies. Tasks can run in parallel when dependencies permit.

### B. Implementation — Suggested job configuration

| Task key | Workload | Depends on |
|---|---|---|
| bronze | Notebook or pipeline | None |
| silver | Notebook | bronze |
| gold | Notebook | silver |
| validate | Notebook | gold |

In the Jobs UI, create a job, add tasks, select approved compute, configure parameters and dependencies, then test a synthetic run. UI labels vary. Use a dedicated training namespace.

### C. Production

Do not assume the job succeeded simply because Bronze succeeded. Validate required outputs and define behavior for partial failure. Set maximum concurrent runs appropriate to shared targets. A single writer can simplify sequencing for overlapping batches.

## 28. Job parameters, task values and branching

### Beginner — Follow the value through each screen

| Place | Example |
|---|---|
| Job task key | bronze |
| Inside Bronze notebook | set task value accepted_count = 3 |
| Silver task parameter value | reference Bronze task's accepted_count |
| Inside Silver notebook | read the corresponding widget |

The value 3 is metadata, not the three transaction rows. The actual records are stored in Bronze. For a scheduled Auto Loader run, batch_id is often audit metadata rather than a file-selection filter: the checkpoint determines newly available input. Do not assume passing B002 restricts a stream to that file.


### A. Beginner — Follow a batch ID

The job receives batch_id=B002. Bronze uses it to select the intended input; Silver uses it for audit or bounded processing; Gold publishes the appropriate result.

A job parameter is input. A task value is a small output from one task that another task can reference.

### B. Implementation — Small task values

```python
# In Bronze task, after obtaining a validated count:
dbutils.jobs.taskValues.set(key="accepted_count", value=3)
```

In a downstream task's parameter configuration, a supported dynamic reference is:

```text
{{tasks.bronze.values.accepted_count}}
```

The task key must match the actual job task name. A notebook task can read the forwarded parameter using a widget, as in Day 1.

Use an If/else task or supported run-if conditions to branch on documented values or prior task outcomes. Example: if accepted_count is zero and empty batches are valid, follow the no-data path; otherwise run transformations. Do not mark unexpected empty input as success without checking the source contract.

### C. Production

Task values are not a durable data transport for large DataFrames. Persist actual data and audit evidence in approved storage. Validate parameters and never include secrets in task values or log output.

## 29. Schedules, retries and repair runs

### Beginner — Retry versus repair

Retry means attempt the failing work again under its retry policy. Repair means rerun eligible tasks of a prior job run, often starting from failed tasks and affected dependencies. Neither reverses committed Delta writes. If Gold failed after Silver succeeded, inspect whether Silver is already correct before reprocessing it.


### Beginner — Failure is not always a reason to rerun everything

| Task | First run |
|---|---|
| Bronze | Success |
| Silver | Success |
| Gold | Failed |
| Validate | Not run |

A repair run can rerun eligible failed/skipped tasks and dependents according to supported job behavior. It does not roll back Bronze or Silver. Check whether outputs are already committed and whether task input is still consistent.

Schedules require an explicit timezone and consideration of daylight-saving behavior. Configure retries/timeouts based on workload. Retries are appropriate for transient failures; invalid schemas or credentials need correction first.

### Production

A retry may execute a task after its output committed. Use the same logical batch identifier and idempotent writes. Record attempt IDs separately. Confirm repair run parameters, deployed code version, dependency state and source/target freshness.

## 30. ADF and Databricks integration

### Beginner — Decide who owns the schedule

If ADF handles SQL extraction and ADLS landing, it can invoke Databricks after the files are safely published. Alternatively, Databricks ingestion may run on its own schedule with an explicit completed-file contract. Do not accidentally run two competing schedules against the same target/checkpoint. The ADF Notebook Activity and Databricks Job invocation are distinct integration patterns.


### A. Beginner — Who starts what?

ADF can coordinate systems outside Databricks: SQL extraction, REST calls, on-premises file movement, ADLS landing and Databricks transformation. Databricks Jobs can orchestrate internal notebook and pipeline tasks. Choose one clear owner of each dependency.

```mermaid
flowchart TD
 A["ADF trigger"] --> B["Copy source data"]
 B --> C["Validate completed landing"]
 C --> D["Databricks Notebook Activity or approved Job invocation"]
 D --> E["Validate published data"]
 E --> F["Advance appropriate extraction checkpoint"]
```

### B. Implementation — Parameter forwarding

| Location | Name | Value |
|---|---|---|
| ADF pipeline | p_batchId | B002 |
| Notebook activity base parameter | batch_id | @pipeline().parameters.p_batchId |
| Notebook widget | batch_id | B002 |

```python
dbutils.widgets.text("batch_id", "")
batch_id = dbutils.widgets.get("batch_id")
if not batch_id:
    raise ValueError("Missing batch_id")
```

Configure an approved Databricks linked service and supported activity/compute settings. For a full Databricks Job, use a supported orchestration integration or authenticated Jobs API invocation with proper completion polling and error propagation. Starting a job is not the same as waiting for its successful completion.

### C. Production — Completed-file contract

ADF Copy can write partial outputs if it fails. Do not let an independent ingestion stream consume incomplete or mutable objects. Use isolated attempt paths and an agreed publication mechanism (for example, validated immutable finalized files and a supported ingestion scope). A marker alone does not make Auto Loader wait unless the architecture explicitly enforces that gate.

Separate extraction and downstream checkpoints when durable replayable landing permits it. If the contract requires end-to-end publication before checkpoint advancement, enforce that boundary. Day 2 explains idempotent MERGE.

## 31. Historical backfills

### Beginner — Two kinds of old data

| Arrival | Business date | Source sequence | Meaning |
|---|---|---|---|
| July | January | 100 | Potentially new correction |
| July | January | 5 | Potentially stale replay |

A backfill is a controlled historical run. Business date alone does not determine whether the event is newer. Do not reset the live checkpoint to force a backfill without a recovery plan.


### A. Beginner — A January correction arrives in July

A backfill is controlled processing of older or missing data. It may contain genuinely new corrections to old business dates or replayed old events.

Do not confuse event date with source arrival or source sequence. A correction for January can have a newer source sequence than yesterday's event.

### B. Implementation — Separate run identity and scope

Use explicit batch/date parameters, isolated input paths or a defined source range, and a durable audit record. Where a separate streaming query is required, use its own checkpoint. Avoid resetting the live checkpoint just to process historical data.

### C. Production

For current-state full-image CDC, sequence-aware MERGE can ignore stale events and apply valid newer corrections. For SCD2, historical intervals may need splitting/rebuilding. Recompute affected Gold data. Coordinate overlapping writers and preserve live checkpoint ownership.

## 32. Checkpoint recovery

### Beginner — Choose the recovery based on what failed

If compute crashed but durable progress remains, restart compatibly. If a checkpoint was deleted, the new query cannot automatically know the previous progress. Inspect the last verified output and retained source before choosing a replay. The checkpoint and the target must be reconciled together.


### Beginner — Three different failures

| Situation | Preferred investigation |
|---|---|
| Compute stopped, checkpoint intact | Compatible restart |
| Checkpoint exists but query code changed | Check restart compatibility |
| Checkpoint lost or source history expired | Controlled recovery/reinitialization |

### Production runbook

1. Stop conflicting writers and preserve evidence.
2. Identify last verified committed output and source range.
3. Inspect checkpoint accessibility, compatibility and source retention.
4. If compatible checkpoint is intact, restart with the same query configuration.
5. If lost, define a recovery range from authoritative retained source or a consistent snapshot.
6. Use an isolated recovery target or replay-safe existing target with approval.
7. Validate keys, counts, freshness, sequences and deleted records.
8. Reconcile live progress before resuming scheduled operation.

Do not create a new checkpoint and blindly append into the same target. Do not manually edit offsets/commit files. If missing source history cannot be recovered, state that limitation and reconcile with the source owner.

# Level 7 — Build the complete banking pipeline

## 33. Lab preparation — What is required?

This lab uses synthetic data and a writable governed volume plus tables. A training workspace with compatible Auto Loader and AvailableNow support is required. No production data, external credentials or real bank system. Free Edition quotas/feature support may limit some exercises; if Auto Loader is unavailable, practice the bounded transformation using the Day 2 data instead.

Create a dedicated permitted catalog/schema and two managed volumes (landing and state) if allowed, using your actual namespace. Do not assume training.banking exists.

```sql
-- Replace namespace with your authorized training namespace.
CREATE VOLUME IF NOT EXISTS training.banking.landing;
CREATE VOLUME IF NOT EXISTS training.banking.state;
```

Use a fresh lab namespace or unique paths and table names for a new first run. Do not reuse old checkpoints. The examples below assume training.banking.

## 34. Guided project — Two files, two checkpoints, three layers

### Start with only Bronze — do not run the whole project at once

This project is divided into independent learning milestones.

| Milestone | Steps | What you must see before continuing |
|---|---|---|
| 1 | A–C | B001 creates exactly 3 Bronze rows |
| 2 | D–F | Silver has 3 active keys, no tombstones |
| 3 | G | Gold totals 600 |
| 4 | H | Second file changes Gold to 850 |
| 5 | I–J | Same-file rerun adds nothing; renamed old file adds raw events but not stale Silver state |
| 6 | K | Tasks execute in the intended order |

If the Bronze exercise is blocked by workspace permissions or feature availability, stop there and practice Day 2 bounded MERGE separately. Do not attempt to fix an unsupported environment by deleting checkpoints or bypassing controls.

Before the larger Silver function, trace the second file manually: E4 updates 102 from 200 to 250; E5 marks 103 deleted; E6 inserts 104=500. Silver active total becomes 100+250+500=850. The function below implements the same logic with validation and deduplication.


### Step A — Create the initial synthetic file

Use a Python notebook. In environments supporting Python file operations on Unity Catalog volume paths:

```python
import json
from pathlib import Path

landing = Path("/Volumes/training/banking/landing/d03_transactions")
landing.mkdir(parents=True, exist_ok=True)

def write_new_file(name, rows):
    # Exclusive creation prevents accidental overwrite in this lab.
    with (landing / name).open("x", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row) + "\n")

b001 = [
    {"event_id":"E1","transaction_id":101,"customer_id":"C1","amount":"100.00","seq":1,"op":"I"},
    {"event_id":"E2","transaction_id":102,"customer_id":"C1","amount":"200.00","seq":1,"op":"I"},
    {"event_id":"E3","transaction_id":103,"customer_id":"C2","amount":"300.00","seq":1,"op":"I"}
]
write_new_file("B001.json", b001)
```

Write the file fully before starting ingestion. This small sequential lab is not a production atomic file publication protocol.

### Step B — Configure paths and explicit schema

```python
namespace = "training.banking"
bronze_table = f"{namespace}.d03_bronze"
silver_table = f"{namespace}.d03_silver"
gold_table = f"{namespace}.d03_gold"

state = "/Volumes/training/banking/state/d03"
bronze_checkpoint = f"{state}/bronze_checkpoint"
schema_location = f"{state}/bronze_schema"
silver_checkpoint = f"{state}/silver_checkpoint"

source_schema = """
 event_id STRING,
 transaction_id BIGINT,
 customer_id STRING,
 amount STRING,
 seq BIGINT,
 op STRING
"""
```

Amounts are intentionally strings so invalid values can be validated explicitly. Source sequence is a reliable simplified integer in the lab.

### Step C — Define and run Bronze ingestion

```python
def run_bronze():
    stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", schema_location)
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("rescuedDataColumn", "_rescued_data")
        .schema(source_schema)
        .load(str(landing))
    )
    q = (
        stream.writeStream.format("delta")
        .option("checkpointLocation", bronze_checkpoint)
        .trigger(availableNow=True)
        .toTable(bronze_table)
    )
    q.awaitTermination()

run_bronze()
assert spark.table(bronze_table).count() == 3
```

Expected: E1, E2, E3. Inspect the records in the training notebook. If a platform creates additional metadata columns, validate the actual schema.

### Step D — Create Silver table

```python
spark.sql(f"""
CREATE TABLE {silver_table} (
 transaction_id BIGINT NOT NULL,
 customer_id STRING,
 amount DECIMAL(18,2),
 seq BIGINT NOT NULL,
 is_deleted BOOLEAN NOT NULL
) USING DELTA
""")
```

Run once in a fresh lab. Silver retains tombstones. A separate stream checkpoint will track Bronze-to-Silver progress.

### Step E — Build the Silver micro-batch function

This lab uses a fail-on-invalid policy to avoid silently losing records. A production implementation may also have a replay-safe quarantine table and accepted/rejected reconciliation.

```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window

def apply_silver(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    parsed = batch_df.withColumn(
        "parsed_amount", F.expr("try_cast(amount AS DECIMAL(18,2))")
    )
    valid = (
        F.col("event_id").isNotNull()
        & F.col("transaction_id").isNotNull()
        & F.col("seq").isNotNull()
        & F.col("op").isin("I", "U", "D")
        & F.col("_rescued_data").isNull()
        & (
            (F.col("op") == "D")
            | (F.col("customer_id").isNotNull()
               & F.col("parsed_amount").isNotNull()
               & (F.col("parsed_amount") >= 0))
        )
    )
    valid = F.coalesce(valid, F.lit(False))
    if parsed.filter(~valid).limit(1).count():
        raise ValueError("Invalid input in training micro-batch")

    # Remove exact repeats of business event fields in this batch.
    events = parsed.select(
        "event_id","transaction_id","customer_id",
        "parsed_amount","seq","op"
    ).dropDuplicates()

    # Reject conflicting events at the same sequence in this batch.
    conflicts = (
        events.groupBy("transaction_id","seq")
        .count().filter("count > 1")
    )
    if conflicts.limit(1).count():
        raise ValueError("Conflicting same-sequence events")

    w = Window.partitionBy("transaction_id").orderBy(F.col("seq").desc())
    latest = (
        events.withColumn("rn", F.row_number().over(w))
        .filter("rn = 1").drop("rn")
    )

    # Use the session associated with the micro-batch for temp view and SQL.
    session = batch_df.sparkSession
    latest.createOrReplaceTempView("d03_current_microbatch")
    session.sql(f"""
    MERGE INTO {silver_table} t
    USING d03_current_microbatch s
    ON t.transaction_id = s.transaction_id
    WHEN MATCHED AND s.seq > t.seq THEN UPDATE SET
      t.customer_id = CASE WHEN s.op = 'D' THEN NULL ELSE s.customer_id END,
      t.amount = CASE WHEN s.op = 'D' THEN NULL ELSE s.parsed_amount END,
      t.seq = s.seq,
      t.is_deleted = (s.op = 'D')
    WHEN NOT MATCHED THEN INSERT
      (transaction_id, customer_id, amount, seq, is_deleted)
    VALUES (
      s.transaction_id,
      CASE WHEN s.op = 'D' THEN NULL ELSE s.customer_id END,
      CASE WHEN s.op = 'D' THEN NULL ELSE s.parsed_amount END,
      s.seq, s.op = 'D'
    )
    """)
```

Line-by-line explanation:
- Parse raw amount into exact decimal.
- Validate required keys, operation, source sequence and rescued data.
- Permit NULL amount for a delete.
- Remove exact repeat events.
- Detect conflicting same-sequence events within this batch.
- Choose newest full image per key for this current-state model.
- MERGE by business key; compare source ordering.
- Save deletion markers even when no current target exists.

Limitations: the lab assumes the source guarantees consistent payloads for a key and sequence across batches. The in-batch conflict check does not detect all cross-batch conflicting events. Production can keep an event ledger or validate equal-sequence payloads. Full-image semantics and serialized target writing are required. In some Spark Connect/serverless environments, foreachBatch restrictions apply to captured variables, globals, modules and session operations; adapt to the documented environment rather than assume this code runs unchanged.

### Step F — Run Silver incrementally

```python
def run_silver():
    q = (
        spark.readStream.table(bronze_table)
        .writeStream.foreachBatch(apply_silver)
        .option("checkpointLocation", silver_checkpoint)
        .trigger(availableNow=True)
        .start()
    )
    q.awaitTermination()

run_silver()
```

The Bronze table is append-only for this lab. A standard streaming read of a Delta source may reject upstream updates/deletes; use a suitable CDF strategy or supported semantics if the source is mutable. Do not use skipChangeCommits expecting it to propagate row-level deletes.

### Step G — Build and validate Gold

```python
from decimal import Decimal

def refresh_gold():
    spark.sql(f"""
    CREATE OR REPLACE TABLE {gold_table} USING DELTA AS
    SELECT customer_id, SUM(amount) AS total_amount,
           COUNT(*) AS transaction_count
    FROM {silver_table}
    WHERE NOT is_deleted
    GROUP BY customer_id
    """)

refresh_gold()
assert spark.table(gold_table).agg(
    F.sum("total_amount")
).first()[0] == Decimal("600.00")
```

Gold is rebuilt from the complete tiny Silver state. Do not use full replacement of a partial production dataset. Expected C1=300, C2=300.

### Step H — Deliver the second file

```python
b002 = [
    {"event_id":"E4","transaction_id":102,"customer_id":"C1","amount":"250.00","seq":2,"op":"U"},
    {"event_id":"E5","transaction_id":103,"customer_id":"C2","amount":None,"seq":2,"op":"D"},
    {"event_id":"E6","transaction_id":104,"customer_id":"C2","amount":"500.00","seq":2,"op":"I"}
]
write_new_file("B002.json", b002)
run_bronze()
run_silver()
refresh_gold()
```

Expected intermediate output:

| Layer | After B001 | After B002 |
|---|---|---|
| Bronze events | 3 | 6 |
| Silver state rows | 3 | 4 |
| Active Silver keys | 101,102,103 | 101,102,104 |
| Tombstones | 0 | 103 |
| Gold C1 | 300 | 350 |
| Gold C2 | 300 | 500 |
| Gold total | 600 | 850 |

### Step I — Replay test 1: no new files

```python
run_bronze()
run_silver()
refresh_gold()
assert spark.table(bronze_table).count() == 6
```

The same compatible checkpoints prevent reprocessing the same immutable input files in this exercise.

### Step J — Replay test 2: old events in a new file

```python
write_new_file("B001_retry.json", b001)
run_bronze()
run_silver()
refresh_gold()
```

Now Bronze has nine rows because the new file is a new arrival. Silver still has three active rows. The old E3 cannot resurrect 103 because its sequence 1 is older than the tombstone sequence 2.

```python
silver = spark.table(silver_table)
gold = spark.table(gold_table)
assert spark.table(bronze_table).count() == 9
assert silver.filter("NOT is_deleted").count() == 3
assert silver.filter("transaction_id = 103 AND is_deleted AND seq = 2").count() == 1
assert silver.groupBy("transaction_id").count().filter("count > 1").count() == 0
assert gold.agg(F.sum("total_amount")).first()[0] == Decimal("850.00")
```

This is the key learning outcome: **file-level progress and business-level replay protection are different.**

### Step K — Schedule the pipeline

Split the lab into Bronze, Silver, Gold and Validate tasks. Put file creation in a separate training-only producer, not in the recurring consumer. Share stable path/table configuration through approved job parameters or modules. Each notebook initializes its own dependencies rather than assuming another notebook's Python variables are available.

Configure task dependencies and test a run with no new files. Then deliver a controlled new synthetic file and verify the expected changed state.

This exercise does not implement transactional multi-table publication, external source checkpointing, enterprise network configuration or a complete data contract. Test in your actual supported environment before using it as a production template.

## 35. Production story 1 — Auto Loader stops finding files

Situation: ADF writes a new file but Bronze does not grow.

Investigate actual landing path, completed-file publication, permissions, query status, discovery configuration and checkpoint. Verify whether the file was already processed or placed outside the ingestion scope. Inspect streaming progress and the actual error.

Do not delete the checkpoint as a first response. Correct the confirmed problem, restart compatibly if required and verify event counts.

## 36. Production story 2 — Vendor adds a column

Situation: new currency field arrives unexpectedly.

Check schema metadata, evolution mode, rescued data and Delta target schema. Determine whether the stream stopped for a supported schema evolution event or failed for another reason. Approve compatible changes, test downstream behavior and restart safely. Preserve or quarantine unexpected fields according to policy.

## 37. Production story 3 — Silver commits but checkpoint does not

Situation: a micro-batch MERGE succeeds and compute fails before progress commit.

The micro-batch can rerun. Check Delta history and business state. A sequence-aware MERGE makes a repeated valid full-image event a no-op. Do not increment Gold totals blindly on retry. Validate current rows and recompute affected summaries.

## 38. Production story 4 — Gold task fails

Bronze and Silver succeeded. Gold failed due to a confirmed runtime error. Fix the error and use a supported repair run or controlled rerun of Gold and validation. Do not reingest the entire source without need. Reconcile batch state; a repair is not rollback.

## 39. Production story 5 — Checkpoint deleted

Stop writers. Identify source retention and last verified output. Recover the checkpoint if supported and trustworthy; otherwise design a bounded recovery from authoritative retained source. Rebuild state or use replay-safe targets. Validate and coordinate cutover. Never claim no data loss without evidence.

## 40. Production story 6 — Late events and historical corrections

A customer moved in March, but the change arrives after June. A current-state sequence check and an event-time watermark do not automatically rebuild SCD2 intervals. Route the historical correction to appropriate logic, preserve history and recompute affected facts. See Day 2 section 33.

# Interview revision

## 41. Questions with model answers

<details><summary>1. What is Auto Loader?</summary>

A Databricks incremental cloud file ingestion capability using the cloudFiles streaming source and durable progress tracking.
</details>

<details><summary>2. Auto Loader versus spark.read?</summary>

A bounded read does not independently remember previous file processing. Auto Loader tracks incremental discovery and progress.
</details>

<details><summary>3. Does Auto Loader deduplicate business events?</summary>

Not automatically. Different files may contain the same logical event. Apply appropriate event-level deduplication and replay-safe target logic.
</details>

<details><summary>4. What is a checkpoint?</summary>

Durable streaming progress and relevant state used to recover a compatible query.
</details>

<details><summary>5. Schema location versus checkpoint?</summary>

Schema tracking metadata versus streaming progress/state.
</details>

<details><summary>6. Directory listing versus file events?</summary>

Different file discovery mechanisms. Neither guarantees source business change ordering.
</details>

<details><summary>7. What is schema evolution?</summary>

Controlled response to new source fields or approved schema changes. Source and sink policies are separate.
</details>

<details><summary>8. What is rescued data?</summary>

A column that can capture fields that do not fit the tracked input schema under supported parsing behavior.
</details>

<details><summary>9. What is a micro-batch?</summary>

A bounded group of newly available input processed within an incremental streaming query.
</details>

<details><summary>10. What is AvailableNow?</summary>

A supported trigger that processes available input, possibly across several batches, and then terminates.
</details>

<details><summary>11. What is a streaming output mode?</summary>

A definition of which result rows are emitted, such as append, update or complete, subject to sink/query support.
</details>

<details><summary>12. Event time versus processing time?</summary>

When the business event happened versus when the processing platform handles it.
</details>

<details><summary>13. What is a streaming watermark?</summary>

A mechanism for supported stateful operations to reason about event-time lateness and state retention.
</details>

<details><summary>14. Does a watermark schedule the query?</summary>

No. Trigger configuration controls execution cadence.
</details>

<details><summary>15. What is stateful processing?</summary>

Processing that retains information across micro-batches, such as windowed aggregation or streaming deduplication.
</details>

<details><summary>16. What does foreachBatch do?</summary>

Invokes a function on each bounded micro-batch, allowing supported batch transformations such as Delta MERGE.
</details>

<details><summary>17. Is foreachBatch exactly-once automatically?</summary>

No. Custom writes may execute again on retry. Make them idempotent and validate commit boundaries.
</details>

<details><summary>18. How do you avoid resurrection after deletion?</summary>

Retain latest per-key ordering state, such as a tombstone, and reject older events.
</details>

<details><summary>19. What is a Kafka offset?</summary>

A position within a partition, not a global business sequence across partitions.
</details>

<details><summary>20. Lakeflow Declarative Pipelines versus Jobs?</summary>

Declarative pipelines manage supported dataset dependency execution and refresh. Jobs orchestrate tasks, which can include pipelines and notebooks.
</details>

<details><summary>21. Streaming table versus materialized view?</summary>

A streaming table supports incremental ingestion/processing; a materialized view persists a query result and refreshes it under supported semantics.
</details>

<details><summary>22. What are expectations?</summary>

Declared data quality rules with supported retain/warn, drop or fail behavior.
</details>

<details><summary>23. What is AUTO CDC?</summary>

A supported declarative CDC capability that applies ordered source changes using configured keys, sequencing, delete rules and SCD type.
</details>

<details><summary>24. How do Jobs tasks communicate?</summary>

Parameters and small task values for control information; durable tables/files for actual large data.
</details>

<details><summary>25. What is a repair run?</summary>

A supported way to rerun eligible failed or dependent tasks without treating prior successful writes as rolled back.
</details>

<details><summary>26. How does ADF invoke Databricks?</summary>

Use supported linked service/activity or approved Jobs integration, forward parameters, wait for required completion and validate results.
</details>

<details><summary>27. What if a checkpoint is lost?</summary>

Investigate retained source and verified target state, perform controlled replay/reinitialization, validate and reconcile before resuming.
</details>

<details><summary>28. How do you process historical backfills?</summary>

Use explicit scope and run identity, protect live progress, apply correct source ordering/history logic, and recompute affected downstream outputs.
</details>

<details><summary>29. Why is file arrival order insufficient for CDC?</summary>

Files can be delayed, retried or discovered out of order. Use reliable source change ordering.
</details>

<details><summary>30. How do you prove the pipeline is replay-safe?</summary>

Test both the same-file rerun and old business events in a new file; compare keys, tombstones, sequences and Gold totals to the expected state.
</details>

## 42. Day 3 assessment

Answer without notes:
1. Draw ADF → ADLS → Auto Loader → Bronze → Silver → Gold.
2. Predict what happens when a new file contains an old event.
3. Explain the difference between schema location, checkpoint, extraction bookmark and event-time watermark.
4. Explain AvailableNow versus a recurring processing-time trigger.
5. Explain why foreachBatch needs replay-safe writes.
6. Draw two micro-batches and explain when progress is committed.
7. Compare Lakeflow Declarative Pipelines, Jobs and ADF.
8. Explain how AUTO CDC uses keys and sequence metadata.
9. Recover a Gold task failure without unnecessary source reload.
10. Recover a lost checkpoint without silently duplicating or skipping data.
11. Run the two-file lab and verify the 850 total if supported.
12. Explain the different result when the old file arrives under a new name.

## Quick revision card

| Term | Remember |
|---|---|
| Batch | Bounded input |
| Streaming | Incremental ongoing query |
| Auto Loader | Incremental file discovery |
| cloudFiles | Auto Loader source |
| Checkpoint | Durable query progress/state |
| Schema location | Schema metadata |
| Watermark | Event-time state/lateness mechanism |
| AvailableNow | Process available input then stop |
| foreachBatch | Process bounded micro-batches |
| CDF | Changes to a Delta table |
| AUTO CDC | Declarative ordered change application |
| Expectations | Data quality rules |
| Jobs | Automated task orchestration |
| Task values | Small task outputs |
| Repair | Rerun eligible tasks, not rollback |
| Backfill | Controlled historical processing |

## Official documentation for further verification

- [Auto Loader](https://learn.microsoft.com/en-us/azure/databricks/ingestion/cloud-object-storage/auto-loader/)
- [Auto Loader schema](https://learn.microsoft.com/en-us/azure/databricks/ingestion/cloud-object-storage/auto-loader/schema)
- [Auto Loader options](https://learn.microsoft.com/en-us/azure/databricks/ingestion/cloud-object-storage/auto-loader/options)
- [Structured Streaming](https://learn.microsoft.com/en-us/azure/databricks/structured-streaming/)
- [Streaming triggers](https://learn.microsoft.com/en-us/azure/databricks/structured-streaming/triggers)
- [foreachBatch](https://learn.microsoft.com/en-us/azure/databricks/structured-streaming/foreach)
- [Streaming watermarks](https://learn.microsoft.com/en-us/azure/databricks/structured-streaming/watermarks)
- [Streaming checkpoints](https://learn.microsoft.com/en-us/azure/databricks/structured-streaming/checkpoints)
- [Kafka integration](https://learn.microsoft.com/en-us/azure/databricks/connect/streaming/kafka)
- [Lakeflow Spark Declarative Pipelines](https://learn.microsoft.com/en-us/azure/databricks/ldp/)
- [Declarative CDC](https://learn.microsoft.com/en-us/azure/databricks/ldp/cdc)
- [Lakeflow Jobs](https://learn.microsoft.com/en-us/azure/databricks/jobs/)
- [ADF Databricks notebook activity](https://learn.microsoft.com/en-us/azure/data-factory/transform-data-databricks-notebook)

These reference links are provided for further verification; the examples have not been run in a live workspace and the current documentation has not been independently checked for every feature. Use the supported runtime and official documentation for environment-specific syntax, limits and availability.

Next: Day 04 — Performance optimization and troubleshooting. We will reuse Spark fundamentals to inspect actual bottlenecks, Delta file layout, Photon, liquid clustering and cost.
