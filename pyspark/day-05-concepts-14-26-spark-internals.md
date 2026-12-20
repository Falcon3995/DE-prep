# PySpark Spark Internals — Concepts 14–26

**From fundamentals to advanced production troubleshooting and senior Data Engineer interviews**

Scope: Apache Spark 3.5.6, classic PySpark (not Spark Connect). Examples assume a working Spark installation and Java runtime. Managed runtimes may override defaults. This is a continuation of Concepts 1–13 in DE-prep; it does not cover streaming or Delta Lake as separate subjects.

## Contents

| Concept | Topic | Key question |
|---|---|---|
| 14 | Tungsten | How does Spark reduce CPU and memory overhead? |
| 15 | Whole-stage code generation | How are operators fused? |
| 16 | Memory architecture | Where does executor memory go? |
| 17 | On-heap vs off-heap | Why can a container die even with free JVM heap? |
| 18 | Spill and garbage collection | How do we diagnose memory pressure? |
| 19 | Serialization | How are objects transported? |
| 20 | Fault tolerance and lineage | How is lost work recovered? |
| 21 | Checkpoint vs localCheckpoint vs cache | When should lineage be truncated? |
| 22 | RDD vs DataFrame vs Dataset | Which abstraction should we choose? |
| 23 | SparkContext vs SparkSession | What owns resources and SQL state? |
| 24 | Broadcast variables and accumulators | How is shared data managed? |
| 25 | Cost-based optimization | How does Spark estimate costs? |
| 26 | Statistics and join reordering | How do we avoid huge intermediate joins? |

## Lab setup

Run snippets in classic PySpark 3.5.6. For a local environment:

```bash
python -m pip install pyspark==3.5.6
```

```python
from pyspark.sql import SparkSession, functions as F
from pyspark import StorageLevel

spark = (SparkSession.builder.master('local[4]')
         .appName('SparkInternalsLab')
         .config('spark.sql.shuffle.partitions', '8')
         .getOrCreate())
sc = spark.sparkContext
orders = (spark.range(100_000, numPartitions=8)
          .withColumn('customer_id', F.col('id') % 1000)
          .withColumn('amount', (F.col('id') % 100).cast('long')))
customers = spark.range(1000).selectExpr('id as customer_id',
                                        "concat('customer_', id) as name")
```

Local mode demonstrates plans and correctness, not real network shuffle, container eviction or distributed failure behavior. Run those experiments only in a disposable test cluster. Configurations affecting executor launch must be supplied before the application starts. Examples below are instructional, not measured benchmarks.

---

## Concept 14 — Tungsten Engine

### Basic idea

Think of a warehouse with millions of packages. Keeping every package inside a bulky individual container wastes space; storing compact, consistently shaped records makes reading and processing cheaper. Tungsten is an umbrella for Spark's execution-efficiency work, including compact internal representations, memory management and generated execution code. It is not a separate engine you install or a setting that automatically makes every workload fast.

Catalyst decides what to execute; Tungsten-related techniques make supported physical operations more efficient.

```text
Python DataFrame expressions
       ↓
Catalyst: analyze → optimize → choose physical operators
       ↓
Spark SQL execution: compact rows / vectorized batches / generated code
       ↓
JVM executors process partitions
```

### Internal row representation

Spark SQL commonly uses `UnsafeRow`, a binary row format. It contains a null bitmap, fixed-width slots and a variable-width area. Fixed-width primitives can be accessed by offset; variable-width values use offset/length information. This avoids building a large graph of Java objects for every value. Some operations use columnar batches instead. Compact representation does not mean all data lives outside the JVM heap.

```text
Illustrative row: (id=7, amount=125, name='Ravi')
[null bits] [id slot] [amount slot] [offset/length] [UTF-8 bytes]
```

CPU caches are small and fast. Compact, locality-friendly data can reduce pointer chasing and memory traffic. Actual speed depends on the algorithm, data and hardware.

### Practical example

```python
q = orders.filter(F.col('amount') > 50).select('id', 'amount')
q.explain('formatted')
q.show(5)
```

Built-in expressions stay visible to Spark SQL; an opaque Python function usually requires data to cross into Python. SQL execution can use compact data regardless of whether the API call originated in Python or Scala.

### Production scenario

A billion-row transformation spends substantial CPU time converting objects. Prefer built-in expressions, project only required columns and inspect the plan before adjusting memory or cores. Do not assume Tungsten removes shuffle or disk I/O.

**Interview:** What is Tungsten versus Catalyst? Catalyst optimizes query plans; Tungsten is execution-efficiency work that reduces representation and processing overhead.

**Trap:** UnsafeRow is not synonymous with off-heap memory, and vectorized reads are not identical to generated code.

---

## Concept 15 — Whole-Stage Code Generation

### Basic idea

Rather than calling a separate generic function for every row at each operator, Spark can generate JVM code combining compatible physical operators into a tight execution loop.

```text
Without operator fusion (conceptual):
read row → call filter → call projection → call aggregate

With fusion (conceptual):
for each row:
    if amount > 50:
        update aggregation using projected columns
```

This can reduce virtual calls, intermediate row creation and repeated expression evaluation. It is not the same as a Spark scheduler stage: a scheduler stage is generally separated by shuffle dependencies, while a codegen stage is a group of compatible operators.

### Inspect generated code

```python
q = orders.filter('amount > 50').selectExpr('id', 'amount * 2 as doubled')
q.explain('codegen')
q.explain('formatted')
```

Look for `WholeStageCodegen` subtrees or matching codegen IDs; simple physical plans often mark fused operators with `*`. An adaptive plan may not expose final codegen details before execution. For a controlled lab, temporarily disable AQE and recreate the query; restore settings afterward.

```python
old_aqe = spark.conf.get('spark.sql.adaptive.enabled')
try:
    spark.conf.set('spark.sql.adaptive.enabled', 'false')
    orders.filter('amount > 50').selectExpr('amount + 1 as x').explain('codegen')
finally:
    spark.conf.set('spark.sql.adaptive.enabled', old_aqe)
```

### Boundaries and limitations

An Exchange, Python evaluation operator, or unsupported operator can interrupt a fused pipeline. Extremely wide or complex expressions can exceed code-generation limits, leading to splitting or fallback. Columnar readers may introduce `ColumnarToRow`. Not every Spark operator participates in codegen.

```python
@F.udf('long')
def twice(x):
    return None if x is None else x * 2

orders.select(twice('amount').alias('x')).explain('formatted')
orders.select((F.col('amount') * 2).alias('x')).explain('formatted')
```

Expect Python evaluation in the first plan (typically `BatchEvalPython` in the default non-Arrow case), rather than an equivalent native arithmetic expression.

**Interview:** Why can a built-in function outperform a Python UDF? Spark can optimize and generate code for built-in expressions without ordinary per-batch Python evaluation overhead.

**Advanced:** `spark.sql.codegen.wholeStage` is a diagnostic toggle, not a universal production tuning recommendation. Benchmark identical results with a realistic workload; a `count()` alone may prune the expression you intend to measure.

---

## Concept 16 — Spark Memory Architecture

### Basic idea

Executor memory is shared by concurrent tasks. A 16 GiB executor does not give each task 16 GiB. Driver and executor memory are distinct, and JVM heap is only part of a process/container's total footprint.

```text
Executor JVM heap (spark.executor.memory)
├── Reserved region (300 MiB in standard unified memory manager)
├── Other/user heap: application objects, metadata, etc.
└── Unified managed memory M
    ├── Execution: sort, join, aggregation, shuffle buffers
    └── Storage: managed cached blocks and related storage

Outside JVM heap: native allocations, direct buffers, Python workers,
                  optionally Spark-managed off-heap memory
```

### Unified memory calculation

For Spark 3.5.6 defaults, let H be executor heap in MiB:

- M = (H - 300) × `spark.memory.fraction` (0.6)
- R = M × `spark.memory.storageFraction` (0.5)
- R is a protected storage threshold, not a permanently reserved cache allocation.
- Execution can reclaim storage above R; storage does not evict active execution memory. Both can borrow unused managed space within the applicable rules.

For a 16 GiB heap:

| Region | Approximate MiB |
|---|---:|
| Total heap | 16,384 |
| Reserved | 300 |
| Unified M | 9,650 |
| Protected storage threshold R | 4,825 |
| Other heap | 6,434 |

With four concurrent tasks and no other consumers, dividing M by four gives roughly 2,413 MiB as a rough planning illustration, **not** a guaranteed per-task quota. Actual execution memory is dynamically shared; tasks may spill, use additional memory outside M, or have very different needs.

### Why does a 4 GB partition fail on a 16 GB executor?

Input bytes may be compressed. Decoded rows, hash tables, sorting buffers, duplicates, Python objects and output records can expand memory demand. Multiple tasks can compete. A skewed task can be especially expensive. Some allocations are not managed/spillable.

### Key settings

| Setting | Spark 3.5.6 baseline |
|---|---|
| `spark.executor.memory` | 1g configuration default; cluster may differ |
| `spark.driver.memory` | 1g configuration default |
| `spark.memory.fraction` | 0.6 |
| `spark.memory.storageFraction` | 0.5 |
| `spark.memory.offHeap.enabled` | false |
| `spark.memory.offHeap.size` | 0 |
| `spark.executor.memoryOverheadFactor` | 0.10 generally; deployment exceptions apply |
| `spark.executor.pyspark.memory` | unset by default |

### Production diagnosis

Use Spark UI Executors and Stages, JVM GC metrics, spill, peak execution memory, process/container logs, task concurrency and cache utilization. Peak execution memory is not total executor RSS. Reduce unnecessary columns and rows, fix skew, reconsider join strategies and task concurrency, then adjust resources if evidence supports it.

**Interview:** Can execution evict cached data? Yes, above the protected storage threshold; storage cannot evict active execution memory.

---

## Concept 17 — On-Heap vs Off-Heap Memory

### Basic idea

On-heap means memory governed by the JVM heap and its garbage collector. Off-heap is memory outside that heap. Python worker memory is also outside the executor JVM heap but is not the same thing as Spark-managed off-heap memory.

| Memory | Example | Main risk |
|---|---|---|
| JVM heap | Java objects, managed on-heap buffers | Java heap OOM, GC |
| Spark-managed off-heap | Supported execution/storage allocations | Native memory pressure |
| Other native/direct memory | Network buffers, native libraries | Container memory limit |
| Python processes | UDF objects, pandas, Arrow buffers | Python OOM or container kill |

### Enabling managed off-heap

Example launch configuration, not a blanket recommendation:

```bash
spark-submit --conf spark.executor.memory=8g \
  --conf spark.executor.memoryOverhead=2g \
  --conf spark.memory.offHeap.enabled=true \
  --conf spark.memory.offHeap.size=2g job.py
```

On YARN/Kubernetes, the executor resource request/limit calculation generally accounts for heap, overhead, configured off-heap size and separately configured PySpark memory. With the example above, this is approximately 12 GiB before any separate Python allocation. If Python memory is not separately configured it generally shares the overhead budget. Other deployment modes differ.

### Production scenario

The cluster reports a container killed for exceeding memory, but JVM GC and heap usage appear reasonable. Inspect process RSS, Python workers, Arrow batch sizes, native buffers and deployment limits. Increasing JVM heap may not address the true bottleneck and can change container sizing.

**Interview:** Does enabling off-heap eliminate GC? No. JVM objects still exist and unmanaged/native allocations can fail independently.

**Trap:** `spark.memory.offHeap.size` does not move all JVM objects or Python objects outside the heap, nor does it cap all native memory.

---

## Concept 18 — Memory Spill and Garbage Collection

### Spill in simple English

When a supported operator cannot keep all intermediate working data in its memory budget, it can write temporary data to local disk and later read or merge it. Spill is a normal safety mechanism, not automatically a failure.

```text
Input → sort/aggregate buffer → memory pressure
                             ↓
                      temporary spill files
                             ↓
                      merge / continue processing
```

Sorts and some aggregation/shuffle implementations spill; do not assume every hash table, Python object or operator can spill safely. A broadcast build or oversized individual row can still fail.

### Garbage collection (GC)

The JVM periodically reclaims unreachable heap objects. Too much allocation or retained data can increase GC time and reduce useful processing time. Native and Python memory have different management mechanisms. A high GC metric alone does not identify the allocation source.

### Diagnostic matrix

| Observation | Possible cause | First action |
|---|---|---|
| One task spills much more than peers | Skew or variable row size | Inspect max/median input and shuffle bytes |
| All tasks spill heavily | Large working sets / too few partitions | Check partition size and operator |
| High GC across executors | Heap object pressure / cache / concurrency | Inspect heap and GC logs |
| Disk full | Spill or shuffle files exceed disk capacity | Inspect local disks and shuffle lifecycle |
| Container killed, low JVM GC | Native/Python memory | Inspect RSS and memory limits |
| FetchFailed after executor loss | Missing shuffle output or connectivity | Investigate underlying executor failure |

Spark UI memory spill and disk spill represent different quantities (in-memory versus serialized on-disk sizes); do not add them to estimate total data or memory.

### Lab: observe a shuffle and sort

```python
q = orders.repartition(8, 'customer_id').sortWithinPartitions('amount')
q.explain('formatted')
# Force the sorted rows to be consumed; count() may prune sorting.
q.foreachPartition(lambda rows: sum(1 for _ in rows))
```

This small lab may show zero spill. Do not intentionally exhaust a shared cluster. Use representative data and compare task duration, shuffle bytes, GC and disk metrics across runs.

**Interview:** What do you do if all executors spill? Check data sizes, plan, skew, concurrent tasks, caching and disk; change partition count or join plan where appropriate, and only then increase memory based on evidence.

---

## Concept 19 — Serialization: Java, Kryo, Pickle

### Basic idea

Serialization converts an object into bytes for storage or transmission. Deserialization reconstructs a usable representation. Hashing chooses a destination; serialization encodes the data; shuffle moves it.

```text
Python/JVM object → serialized bytes → disk/network → decode → consumer
```

| Mechanism | Typical scope | Key consideration |
|---|---|---|
| Java serialization | JVM object serialization | General compatibility, object overhead |
| Kryo | Configurable JVM serialization | Often more compact for JVM objects; registration can help |
| Pickle/cloudpickle | PySpark objects/functions and Python RDD data | Python-specific encoding and closure size |
| Arrow | Columnar JVM/Python exchange for supported operations | Batch memory and type support |
| Spark SQL binary formats | Internal rows and SQL exchanges | Not universally controlled by spark.serializer |

### Example

```bash
spark-submit --conf spark.serializer=org.apache.spark.serializer.KryoSerializer job.py
```

Changing this config does not replace Python pickle or convert every DataFrame shuffle to Kryo. Spark SQL uses specialized encodings in relevant paths. Do not deserialize untrusted pickle payloads.

### Closure size trap

```python
lookup = {i: i * 10 for i in range(1000)}
# Function captures lookup; larger objects increase task serialization costs.
a = sc.parallelize([1, 2, 3], 2).map(lambda x: lookup[x])
print(a.collect())
```

For a sufficiently small read-only lookup used repeatedly across tasks, broadcast it instead (Concept 24). For relational data prefer a DataFrame join if appropriate.

### Arrow example (optional pandas and pyarrow dependencies)

```python
import pandas as pd
@F.pandas_udf('long')
def double_batch(s: pd.Series) -> pd.Series:
    return s * 2
orders.select(double_batch('amount')).show(5)
```

A Pandas UDF transfers batches using Arrow, but custom computation still runs in Python. Built-in expressions are usually the first choice. Batch size and expanded memory matter; Arrow is not guaranteed zero-copy end to end.

**Interview:** Does Kryo speed up every PySpark job? No. It targets relevant JVM serialization; SQL and Python have additional paths, and the actual bottleneck may be unrelated.

---
## Concept 20 — Fault Tolerance and Lineage Recovery

### Basic idea

Spark records how distributed datasets are derived. If a partition disappears, Spark can often recompute it from the inputs and its dependencies instead of restarting everything.

```text
Source partitions P0 P1 P2
       ↓ map/filter
Intermediate       X P1 P2   (P0 lost)
       ↓
Recompute missing P0 from its dependencies
```

RDD lineage describes dependencies. DataFrame execution also has logical and physical plans and uses underlying distributed execution machinery. A narrow dependency may allow a small amount of recomputation; a wide dependency may require regeneration of missing shuffle output.

### Failure levels

| Failure | Typical recovery | Important limitation |
|---|---|---|
| Task exception | Retry the failed task | Deterministic code errors recur |
| Executor loss | Reschedule affected tasks; recover lost blocks | Cached and shuffle data can disappear |
| Shuffle fetch failure | Invalidate missing output and rerun necessary upstream work | Investigate disk, network, executor loss |
| Driver failure | Application generally fails; external manager may restart it | Ordinary lineage is not an automatic driver recovery mechanism |
| Source data removed | Recompute may fail | Source durability and reproducibility matter |

`spark.task.maxFailures` defaults to 4 in Spark 3.5.6: a particular task may fail continuously up to the configured limit before the job is aborted (normally three retries after the first failure). Stage attempts, fetch failures, excluded executors and cluster policies have separate behavior. Local master modes may use different retry settings.

### Example: deterministic recomputation

```python
rdd = sc.parallelize(range(10), 4).map(lambda n: n * n)
rdd.persist(StorageLevel.MEMORY_ONLY)
assert rdd.sum() == 285
rdd.unpersist()
assert rdd.sum() == 285
print(rdd.toDebugString())
```

Unpersisting illustrates recomputation, not an actual executor crash. In a disposable cluster, inspect event logs and stage attempts after an authorized executor-loss test.

### Side effects and exactly-once traps

```python
# BAD pattern (conceptual): a task may execute more than once.
# rdd.foreach(lambda row: external_service.insert(row))
```

A retry or speculative duplicate can repeat external writes. Use a sink with appropriate transactional or idempotent behavior, stable business keys and retry-aware handling. Spark retry mechanisms do not by themselves guarantee exactly-once arbitrary side effects.

### Production scenario

A 200-task reduce stage fails with FetchFailed. One executor was killed for exceeding its container memory. The upstream shuffle block disappeared. Raising retry limits without diagnosing the memory failure can reproduce the problem. Investigate the original executor logs, skew and process footprint.

**Interview:** Does Spark always rerun the entire job after executor failure? No. It attempts to recompute necessary lost outputs, but the amount of recovery depends on dependencies, available shuffle data and scheduler state.

**Advanced:** Non-deterministic transformations and mutable sources can undermine reproducibility. Durable inputs, deterministic business logic and idempotent outputs are essential.

---

## Concept 21 — Checkpoint vs LocalCheckpoint vs Cache

### Basic idea

Cache is like keeping frequently accessed pages on your desk. Checkpoint is like making a new saved starting point so you no longer have to follow the full chain of instructions. Local checkpoint makes that starting point using executor-local storage, trading reliability for convenience.

| Feature | cache/persist | checkpoint | localCheckpoint |
|---|---|---|---|
| Primary purpose | Reuse computed data | Truncate lineage / logical plan | Truncate lineage cheaply |
| Typical location | Executor memory/disk per storage level | Configured checkpoint filesystem | Executor caching layer |
| Keeps original lineage | Yes | No, after materialization | No, after materialization |
| Recover after executor loss | Often recompute using lineage | Read reliable checkpoint if available | May fail if blocks lost |
| Materialization | Normally lazy | DataFrame default eager=True | DataFrame default eager=True |
| Durable business dataset | No | Not a substitute | No |

### PySpark example

```python
import tempfile
# Local demo only. In a real cluster use a supported reliable shared filesystem.
sc.setCheckpointDir(tempfile.mkdtemp(prefix='spark-checkpoint-'))
base = orders.filter('amount > 50')

cached = base.persist(StorageLevel.MEMORY_AND_DISK)
cached.count()

reliable = base.checkpoint(eager=True)
local = base.localCheckpoint(eager=True)

assert reliable.count() == cached.count() == local.count()
base.explain('extended')
reliable.explain('extended')
cached.unpersist()
```

RDD checkpointing differs: `rdd.checkpoint()` marks an RDD for checkpointing, with actual materialization triggered by execution. Persist an expensive RDD first where appropriate to avoid recomputing it during checkpoint creation.

### When long lineage hurts

Iterative graph algorithms and repeated plan composition can create long dependency chains or very large query plans. Reliable checkpoints can bound planning and recovery costs at the expense of additional I/O. Do not checkpoint every step blindly.

```text
Before: A → B → C → D → E → F
After:  A → B → C → D → checkpoint
                       checkpoint → E → F
```

### Production caveats

- Use a reliable shared checkpoint path appropriate to the cluster.
- Local checkpointing may be unsafe when executors are removed dynamically.
- Batch checkpoint files are not automatically a restartable business workflow or a Structured Streaming checkpoint.
- Manage checkpoint retention and sensitive-data permissions.
- DataFrame cache can be reused without truncating the logical dependency chain.

**Interview:** When would you checkpoint instead of cache? When truncating a long lineage or plan is the main goal and the checkpoint I/O cost is justified.

---

## Concept 22 — RDD vs DataFrame vs Dataset

### Basic idea

An RDD is a distributed collection of objects; a DataFrame is distributed structured data with named, typed columns; a Dataset in Scala/Java adds a typed object API with encoders to the SQL execution engine.

| Property | RDD | DataFrame | Typed Dataset |
|---|---|---|---|
| Structure | Arbitrary elements | Schema and columns | Encoded typed objects |
| Catalyst SQL optimization | Not for arbitrary RDD functions | Yes | Yes for relational operations |
| Compile-time schema/type checking | Depends on language | Not for ordinary column names | Stronger typed API in Scala/Java |
| Python API | Yes (classic) | Yes | No separate typed Dataset API |
| Typical use | Custom low-level processing | ETL, SQL, joins | Typed JVM applications |

In Scala, `DataFrame` is an alias for `Dataset[Row]`. The PySpark DataFrame is not a typed Scala Dataset exposed to Python.

### Compare two implementations

```python
# RDD: user-defined Python code
rdd_result = (orders.rdd
              .filter(lambda r: r.amount > 50)
              .map(lambda r: (r.customer_id, r.amount))
              .reduceByKey(lambda a, b: a + b))

# DataFrame: relational expressions visible to Catalyst
sql_result = (orders.filter(F.col('amount') > 50)
              .groupBy('customer_id').agg(F.sum('amount').alias('total')))

assert dict(rdd_result.collect()) == {
    r.customer_id: r.total for r in sql_result.collect()
}
sql_result.explain('formatted')
```

These results are small enough for this local assertion. Do not collect an unbounded production result to the driver.

### Why DataFrames often win

DataFrames expose types and expressions to Catalyst. Spark can prune columns, push predicates, select join strategies, partially aggregate and generate supported execution code. Arbitrary RDD lambdas generally obscure their internal semantics from SQL optimization. RDDs still have partitioning, dependency and scheduling optimizations; they are not inherently wrong or always slower.

### When an RDD is justified

A specialized partition-level algorithm or unusual non-relational computation may fit RDD APIs. First consider built-in expressions, higher-order functions, vectorized UDFs or `mapInPandas` where suitable. Converting a DataFrame to an RDD moves the work outside SQL optimization and can introduce Python serialization overhead.

**Interview:** Why does PySpark use DataFrames for most ETL? Schema-aware optimization and efficient distributed relational execution, with a high-level API.

---

## Concept 23 — SparkContext vs SparkSession

### Basic idea

SparkContext connects the application to Spark Core and coordinates distributed execution. SparkSession is the main entry point for SQL and DataFrame work. In classic PySpark a session exposes its underlying context.

```text
Driver application
 ├─ SparkSession: SQL config, catalog, DataFrame APIs
 │    └─ SparkContext: core scheduling and cluster connection
 └─ Executors execute tasks
```

### APIs

```python
sc = spark.sparkContext
print(sc.applicationId)
print(sc.defaultParallelism)
print(spark.version)

rdd = sc.parallelize([1, 2, 3])
df = spark.createDataFrame([(1, 'A'), (2, 'B')], ['id', 'name'])
df.createOrReplaceTempView('people_demo')
spark.sql('SELECT * FROM people_demo').show()
```

### Session isolation

```python
other = spark.newSession()
other.conf.set('spark.sql.shuffle.partitions', '12')
assert other.sparkContext is spark.sparkContext
print(spark.conf.get('spark.sql.shuffle.partitions'))
print(other.conf.get('spark.sql.shuffle.partitions'))
```

A new session shares SparkContext and table cache, but has separate SQL configuration, session-local temporary views and registered functions. Global temporary views are shared within the application. A new session does not create another cluster or independent executor pool.

### Configuration and lifecycle

`SparkSession.builder.getOrCreate()` may reuse an existing session/context. Runtime SQL settings may be changed where supported; executor memory and deployment settings generally must be supplied at launch. Avoid creating a second active SparkContext in one JVM. Calling `spark.stop()` stops the underlying context, so do not stop a shared session during another workload.

Spark Connect is architecturally different: the remote client does not expose the classic local SparkContext/RDD interface. This guide uses classic Spark.

**Interview:** Can two SparkSessions share executors? Yes, when they use the same SparkContext; their session-local SQL state can differ.

---

## Concept 24 — Broadcast Variables and Accumulators

### Broadcast variables: distribute read-only shared data

Instead of capturing a large lookup in many task closures, create a broadcast variable. Spark distributes the broadcast payload efficiently and tasks access its value. The variable must be treated as read-only; Python workers can have separate deserialized copies.

```python
lookup_bc = sc.broadcast({1: 'Retail', 2: 'Business'})
try:
    result = sc.parallelize([1, 2, 3], 2).map(
        lambda x: (x, lookup_bc.value.get(x, 'Unknown'))
    ).collect()
    print(result)
finally:
    lookup_bc.destroy()
```

Expected: `[(1, 'Retail'), (2, 'Business'), (3, 'Unknown')]`.

`unpersist()` removes cached executor copies (they may be recreated); `destroy()` removes broadcast data and metadata and makes the variable unusable. Do not destroy a broadcast before lazy actions consuming it finish.

### Broadcast variable versus broadcast join

| Broadcast variable | Broadcast join |
|---|---|
| `sc.broadcast(python_object)` | `F.broadcast(dataframe)` |
| Explicit shared lookup for task code | Join strategy hint for Spark SQL |
| Python object may deserialize in workers | Spark SQL chooses an eligible physical join |
| User handles lookup semantics | SQL engine handles relational matching |

### Accumulators: workers add, driver reads

```python
bad_count = sc.accumulator(0)
def inspect_record(x):
    if x < 0:
        bad_count.add(1)

sc.parallelize([1, -2, 3, -4], 2).foreach(inspect_record)
print(bad_count.value)  # expected 2 in this successful single action
```

Accumulators support aggregate updates from tasks. Workers should not read the driver-side value. Do not rely on task-side updates as a durable transaction counter. Spark provides stronger once-per-task update semantics for action updates, but transformations may be recomputed and repeated actions count again. Failed work and lifecycle details complicate operational accounting.

### Production-safe alternative for business metrics

```python
quality = orders.agg(
    F.count('*').alias('total'),
    F.sum(F.when(F.col('amount') < 0, 1).otherwise(0)).alias('invalid')
)
quality.show()
```

Use explicit aggregation and persist metrics to a controlled sink when exact reconciliation matters.

**Interview:** Why not update a normal Python global from executors? Worker processes have their own copies; mutations do not reliably update driver state.

---

## Concept 25 — Cost-Based Optimization (CBO)

### Basic idea

Rule-based optimization applies transformations known to preserve semantics, such as pushing supported filters or pruning columns. Cost-based optimization uses estimates of table and intermediate result sizes to compare eligible alternatives. AQE uses observed runtime information after execution starts. These techniques complement one another.

```text
Logical query
  ↓ analysis and rule-based rewrites
Statistics → cost-based decisions (when enabled and applicable)
  ↓ physical planning
Initial physical plan
  ↓ execution and runtime statistics
AQE may adapt eligible choices
```

### Example: why estimates matter

Orders contains 100 million rows. Customers contains one million rows, but a region filter keeps only 1,000. If Spark knows the filter is selective, it may estimate a much smaller intermediate result, improving its decisions. If statistics are stale, the chosen plan can be poor. The estimated size is not the same as compressed Parquet bytes or the actual hash-table footprint.

### Settings (Spark 3.5.6)

| Setting | Default / role |
|---|---|
| `spark.sql.cbo.enabled` | false; enables CBO features |
| `spark.sql.cbo.planStats.enabled` | false; permits fetching catalog row/column statistics for plans |
| `spark.sql.cbo.joinReorder.enabled` | false; cost-based join reordering |
| `spark.sql.cbo.joinReorder.dp.threshold` | 12; bound for dynamic-programming join enumeration |
| `spark.sql.autoBroadcastJoinThreshold` | 10 MiB; size threshold for eligible automatic broadcast selection |
| `spark.sql.adaptive.enabled` | true; runtime adaptation |

Rule-based optimization and some size-based physical join selection occur even when CBO is disabled. CBO does not simply calculate exact execution seconds or globally optimize every operator.

### Inspect estimates

```python
orders.join(customers, 'customer_id').explain('cost')
orders.join(customers, 'customer_id').explain('formatted')
```

Cost mode shows available logical-plan statistics. Formatted mode describes physical operators. Spark UI can reveal actual output row counts, shuffle sizes, broadcast size and adaptive plan changes. Compare estimates with measured runtime output rather than assuming estimates are exact.

**Interview:** What is the difference between CBO and AQE? CBO relies on estimates before execution; AQE uses runtime statistics to adapt supported plan decisions. Neither guarantees a globally optimal plan.

---

## Concept 26 — Table Statistics and Join Reordering

### Basic idea

Suppose a bank joins transactions, customers and a tiny set of eligible regions. Joining all transactions with all customers first may produce an enormous intermediate result. Filtering customers against eligible regions first can reduce the amount of work. For reorderable inner joins, the optimizer may choose a better order if sufficient information is available.

```text
Illustrative intermediate row counts, not benchmark results:
Plan A: (orders 100M JOIN customers 1M) → 100M → JOIN regions → 1M
Plan B: (customers 1M JOIN regions) → 10K → JOIN orders → 1M
```

The result is equivalent under the assumed inner-join predicates; intermediate costs differ. Outer joins and other semantic constraints restrict legal reorderings. A selective join is not necessarily the smallest table by stored byte size.

### Types of statistics

| Statistic | Why useful |
|---|---|
| Table size | Approximate scan and broadcast eligibility |
| Row count | Intermediate cardinality estimates |
| Distinct values | Join and filter selectivity estimates |
| Null count | Predicate and join estimates |
| Min/max | Range selectivity |
| Average/max column length | Estimated row size |
| Optional histograms | More detailed distribution estimates; not a perfect hot-key model |

### SQL lab: catalog tables and statistics

Run in a disposable database with write permission. The following creates three managed Parquet tables; table names use a unique suffix to avoid touching existing tables. Cleanup is included. Catalog support and optimizer output can vary.

```python
import uuid
suffix = uuid.uuid4().hex[:8]
to, tc, tr = [f'internals_{x}_{suffix}' for x in ('orders', 'customers', 'regions')]
keys = ['spark.sql.cbo.enabled', 'spark.sql.cbo.planStats.enabled',
        'spark.sql.cbo.joinReorder.enabled']
old = {k: spark.conf.get(k) for k in keys}
try:
    orders.write.format('parquet').saveAsTable(to)
    customers.withColumn('region_id', F.col('customer_id') % 10).write.format('parquet').saveAsTable(tc)
    spark.createDataFrame([(1,), (2,)], ['region_id']).write.format('parquet').saveAsTable(tr)

    for table in (to, tc, tr):
        spark.sql(f'ANALYZE TABLE {table} COMPUTE STATISTICS')
        spark.sql(f'ANALYZE TABLE {table} COMPUTE STATISTICS FOR ALL COLUMNS')

    spark.sql(f'DESCRIBE EXTENDED {tc}').show(100, truncate=False)
    query = f'''SELECT o.id, o.amount, c.name
                FROM {to} o JOIN {tc} c ON o.customer_id = c.customer_id
                JOIN {tr} r ON c.region_id = r.region_id'''
    for k in keys:
        spark.conf.set(k, 'false')
    before = spark.sql(query)
    before.explain('cost')
    before.explain('formatted')
    n_before = before.count()

    for k in keys:
        spark.conf.set(k, 'true')
    after = spark.sql(query)
    after.explain('cost')
    after.explain('formatted')
    assert after.count() == n_before == 20_000
finally:
    for k, v in old.items():
        spark.conf.set(k, v)
    for table in (to, tc, tr):
        spark.sql(f'DROP TABLE IF EXISTS {table}')
```

A visible join-order change is not guaranteed in this small lab: broadcast selection, optimizer rules and equal-cost alternatives can affect the plan. The assertion tests expected cardinality, not complete row equality; a rigorous comparison would also compare both directions with `exceptAll` while tables remain available.

### Production checklist

Refresh statistics following significant loads if your catalog/workload requires it. `ANALYZE TABLE ... COMPUTE STATISTICS NOSCAN` is useful for obtaining size information without a full data scan in supported cases; full and column statistics can incur scan cost. Use meaningful column statistics, inspect `EXPLAIN COST`, check real cardinalities and avoid excessive hinting. Join reordering searches eligible alternatives, not every possible query plan.

**Interview:** Why can a query slow down after a large ingestion? Table or column statistics may become stale; the data distribution may change; a prior broadcast or join order may no longer suit the workload. Inspect estimates and actual metrics before choosing a fix.

---

## Integrated senior interview questions and answers

| Question | Strong answer |
|---|---|
| Catalyst vs Tungsten? | Catalyst plans; Tungsten improves supported execution representation and CPU efficiency. |
| Is codegen stage the same as a DAG stage? | No. Codegen fuses compatible operators; scheduler stages are separated by dependencies. |
| Why does a 16 GiB executor fail on 4 GB input? | Expanded representation, concurrent tasks, hash/sort buffers, native/Python memory and skew can exceed usable budgets. |
| Does off-heap remove JVM GC? | No; it changes where certain buffers live, not all allocations. |
| Is disk spill always bad? | No; it is a memory safety mechanism, but heavy spill may indicate expensive working sets. |
| Does Kryo replace Python pickle? | No; Kryo affects relevant JVM serialization paths. |
| What happens when an executor dies? | Tasks are rescheduled and necessary lost outputs recovered if possible. |
| Why can retrying cause duplicates? | External side effects may execute again; use retry-safe sink semantics. |
| Cache vs checkpoint? | Cache reuses results; checkpoint truncates dependencies after materialization. |
| Why avoid localCheckpoint on volatile executors? | Losing the local blocks may make truncated dependencies unrecoverable. |
| Does Python support typed Dataset? | No separate typed Dataset API; use DataFrame or classic RDD. |
| Does newSession start new executors? | No, it shares the existing SparkContext. |
| Broadcast variable vs broadcast join? | Shared task object versus Spark SQL physical join mechanism. |
| Are accumulator metrics reliable financial totals? | Not as a durable reconciliation mechanism; prefer explicit data aggregation. |
| CBO vs AQE? | Estimated statistics before execution versus runtime adaptation. |
| Can all joins be reordered freely? | No; join semantics and optimizer constraints restrict legal reorderings. |

## End-to-end production troubleshooting case

A 1 TB transaction pipeline becomes slow after a customer dimension refresh. The SQL plan changes to a shuffle join, one executor is lost, and GC and spill increase.

1. Locate the slow stage and check max/median task duration and shuffle bytes.
2. Compare previous and current physical plans and table/column statistics.
3. Profile hot keys and duplicate dimension records; validate join cardinality.
4. Check executor JVM heap, native/Python memory, container logs and local disk capacity.
5. Determine whether pruning, fresh statistics, safe broadcast, AQE or targeted salting is appropriate.
6. Re-evaluate cache use and concurrent tasks per executor.
7. Run the revised query against representative data; verify result equality, task metrics and total runtime.
8. Document the configuration, dataset snapshot, initial/final plans and rollback procedure.

## Practical lab completion checklist

- [ ] Inspect a whole-stage codegen subtree and a Python UDF boundary.
- [ ] Calculate managed memory for 8 GiB, 16 GiB and 32 GiB heaps.
- [ ] Explain why heap size differs from container size.
- [ ] Identify shuffle, spill and GC metrics in Spark UI.
- [ ] Compare a Python closure with a broadcast lookup.
- [ ] Demonstrate deterministic RDD recomputation.
- [ ] Compare cache, checkpoint and localCheckpoint plans.
- [ ] Compare RDD and DataFrame outputs for the same aggregation.
- [ ] Create two sessions sharing a SparkContext.
- [ ] Demonstrate accumulator updates and explain repeated actions.
- [ ] Inspect logical statistics with explain('cost').
- [ ] Analyze disposable catalog tables and compare join plans.
- [ ] Answer all 16 interview questions without reading notes.

## Devil's advocate and top-tier engineering approach

Do not memorize settings as universal fixes. Off-heap memory, Kryo, codegen, caching and CBO each address specific bottlenecks and can introduce new costs. Start with correctness, inspect evidence, change one relevant factor, compare equivalent workloads and preserve reproducible measurements. A senior engineer explains when an optimization does NOT help as clearly as when it does.

## Official references

- [Spark 3.5.6 configuration](https://spark.apache.org/docs/3.5.6/configuration.html)
- [Spark tuning guide](https://spark.apache.org/docs/3.5.6/tuning.html)
- [Spark SQL performance tuning](https://spark.apache.org/docs/3.5.6/sql-performance-tuning.html)
- [RDD programming guide](https://spark.apache.org/docs/3.5.6/rdd-programming-guide.html)
- [Spark SQL and DataFrames guide](https://spark.apache.org/docs/3.5.6/sql-programming-guide.html)
- [Spark cluster overview](https://spark.apache.org/docs/3.5.6/cluster-overview.html)
- [Spark Web UI](https://spark.apache.org/docs/3.5.6/web-ui.html)
- [DataFrame.explain API](https://spark.apache.org/docs/3.5.6/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.explain.html)
- [ANALYZE TABLE SQL reference](https://spark.apache.org/docs/3.5.6/sql-ref-syntax-aux-analyze-table.html)
- [PySpark API reference](https://spark.apache.org/docs/3.5.6/api/python/reference/index.html)

Verification scope: configuration and conceptual descriptions were checked against the versioned documentation; lab snippets were reviewed but not executed in a Spark runtime. Numerical scenarios are illustrative. No production benchmarks or repository changes are claimed.