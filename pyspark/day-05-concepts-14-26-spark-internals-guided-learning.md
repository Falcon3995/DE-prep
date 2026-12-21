# Spark Internals — Guided Learning Edition (Concepts 14–26)

**Start from zero on each new internal mechanism; build toward senior-level reasoning.**

This is a separate companion to the [original reference edition](day-05-concepts-14-26-spark-internals.md), not a replacement. All original conceptual sections, examples, settings, interview material and references are retained below, with a new progressive teaching layer before each concept's reference material. Some repetition is intentional: first understand the idea, then read the precise technical version.

## How to study

Read Levels 1–3 of one concept, try to answer the checkpoint aloud, then run the original lab. Read Levels 4–5 after the basic example makes sense. Do not try to memorize all configurations on the first pass.

## Prerequisite bridge

You already need the ideas of driver, executor, task, partition, lazy evaluation and shuffle from Concepts 1–13. Here is how they connect:

    PySpark code on driver
      → logical plan (what to do)
      → Catalyst optimization
      → physical plan (how to do it)
      → jobs/stages/tasks
      → JVM executors process partitions
      → Python workers only where Python execution is required

A JVM is the process environment executing Java/Scala bytecode. Heap is the managed memory within that JVM. A Python worker is a separate process. Data can be represented as objects, bytes, rows or column batches. None of these terms changes the business meaning of a transaction.

Throughout this guide, GiB means 1024 MiB. File bytes, decoded memory and shuffle bytes are distinct quantities. All large-scale examples are illustrative, not measured performance results.

## Learning dependencies

| Concepts | First understand | Then advance to |
|---|---|---|
| 14–15 | Objects, bytes, operators | Compact rows, generated code |
| 16–18 | Shared memory, heap, disk | Unified memory, container limits, spill and GC |
| 19–21 | Packing data, recipes, saved work | Serialization paths, retries, checkpoint boundaries |
| 22–24 | Tables, sessions, shared values | Optimizer visibility, lifecycle, distributed counters |
| 25–26 | Estimates and selectivity | CBO, statistics and legal join ordering |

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

### Level 1 — What is it and why does it exist?

Imagine a cashier reading a million transactions. If every number is wrapped in several boxes, the cashier spends time opening boxes instead of adding numbers. Tungsten is Spark's effort to reduce this unnecessary work. You do not install it or call a Tungsten function. Spark SQL uses these techniques internally.

### Level 2 — Build the missing foundations

Before understanding Tungsten, understand three things:
- RAM holds data that a program is working on.
- A Java object is a representation of a value in the JVM (Java Virtual Machine). It can carry extra information and references beyond the value itself.
- A CPU cache is a small, fast memory close to the processor. Reading compact nearby values can be cheaper than chasing references scattered around memory.

Imagine storing the number 7 and the word Ravi. A traditional object representation may need several objects and references. A compact binary representation instead stores information in a predictable sequence of bytes. Binary simply means information encoded as bits/bytes; it does not mean encrypted or compressed.

### Level 3 — Walk through a concrete example

Consider a transaction (7, 125, "Ravi"). Spark SQL may represent it as an UnsafeRow. Conceptually:

    [NULL information] [7] [125] [offset and length] [Ravi bytes]

The fixed slots allow Spark to find values without traversing a separate object for each field. Variable-size strings need a location and length. The NULL bitmap tells Spark which fields are missing. This is a conceptual picture, not a literal byte layout for every Spark type.

Now connect it to your code:

    df.filter("amount > 50").select("amount")

Catalyst determines that only the amount column and filter are necessary. The execution engine reads values, evaluates the condition and produces output using suitable internal representations. Whole-stage code generation (next concept) can reduce the overhead of the loop itself. Vectorized readers instead work with batches of columns. These mechanisms can cooperate but are not identical.

### Level 4 — Internal execution and production implications

A 100 GB Parquet file is not necessarily represented as 100 GB of Java objects in memory. Spark processes partitions, reads selected columns, and may use compact rows or columnar batches. Tungsten cannot eliminate a required shuffle, fix a hot key, or guarantee that all records fit into RAM. UnsafeRow can live on heap or in supported off-heap memory; compact representation does not imply off-heap. If a Python UDF is required, some data must cross into Python, so not all execution benefits apply.

If you see high CPU usage in a transformation, first determine whether the cost comes from actual computation, Python conversion, serialization, sorting, or object allocation. Prefer built-in functions when equivalent, then inspect the physical plan.

### Level 5 — Interview-ready answers

What is Tungsten? Spark's execution-efficiency work, reducing CPU and memory overhead through compact representations, memory management and generated code.

What is Catalyst? The planner/optimizer; it decides what operations Spark should perform. Tungsten helps supported physical operations execute efficiently.

Do you need to enable Tungsten for normal DataFrame code? No separate installation or universal switch is needed.

### Check your understanding before continuing

Draw the row representation above from memory. Explain why reading fewer Java objects may improve performance, but why a shuffle can remain expensive.

### Technical reference and hands-on lab (original coverage retained)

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

### Level 1 — What is it and why does it exist?

Imagine washing, peeling and chopping vegetables. You could move every vegetable to three separate stations, or have one worker do the three steps together. Whole-stage code generation combines compatible Spark operators into a more efficient execution loop.

### Level 2 — Build the missing foundations

An operator is a physical step such as Filter, Project or HashAggregate. A function call has some overhead. If Spark runs a generic filter function, then a projection function for every row, billions of repeated calls and intermediate objects may add cost.

Code generation means Spark produces JVM code specialized for a query instead of relying entirely on generic operator execution. Operator fusion means multiple compatible operators can execute inside a combined loop.

### Level 3 — Walk through a concrete example

Example input: amounts 20, 60, 80.

    filter amount > 50 → 60, 80
    select amount * 2 → 120, 160

Conceptual unfused loop:

    for row in input:
        filtered = filter_operator(row)
        projected = project_operator(filtered)
        emit(projected)

Conceptual fused loop:

    for amount in input:
        if amount > 50:
            emit(amount * 2)

The second picture illustrates the idea, not actual generated Java. Spark can produce a codegen subtree for compatible operations.

Run q.explain("codegen") and q.explain("formatted") using the reference lab below. Look for WholeStageCodegen subtrees and matching codegen IDs or asterisks. AQE can hide the final codegen details until execution; the controlled lab temporarily disables it.

### Level 4 — Internal execution and production implications

A scheduler stage and a codegen stage are different. A scheduler stage organizes distributed tasks around dependencies, commonly shuffle boundaries. A codegen stage fuses compatible operators within a physical pipeline. An Exchange, Python evaluation or unsupported operator can break that fusion. ColumnarToRow may bridge columnar and row execution. Very wide generated expressions may hit code-generation limits.

A Python UDF generally executes in a Python worker, so Spark cannot simply inline its arbitrary Python code into generated Java. Compare a built-in multiplication with a scalar UDF in the supplied lab. BatchEvalPython is the usual default non-Arrow operator. A count() on the result might prune the multiplication altogether, so benchmark a result-dependent sum or write instead.

### Level 5 — Interview-ready answers

Why is a built-in function usually faster than a Python UDF? Catalyst understands it and supported execution can fuse operators, avoiding ordinary Python evaluation and conversion overhead.

Is WholeStageCodegen the same as one Spark stage? No.

Can disabling spark.sql.codegen.wholeStage be useful? Yes for controlled diagnosis, not as a universal tuning fix.

### Check your understanding before continuing

Explain the difference between a filter/projection fusion boundary and a shuffle boundary. Predict the result for amounts 20, 60 and 80 before inspecting a plan.

### Technical reference and hands-on lab (original coverage retained)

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

### Level 1 — What is it and why does it exist?

Imagine an office with a shared desk, a filing cabinet and four employees. The desk is used for work in progress; the cabinet holds reusable work. Employees share these resources. Spark's executor memory works similarly: tasks share memory, and some memory supports execution while some supports storage.

### Level 2 — Build the missing foundations

An executor is a process that runs tasks. Its JVM heap holds Java objects and managed on-heap buffers. A task normally processes one partition for a stage. With four available CPU slots, four tasks may run concurrently.

Execution memory supports sorting, aggregation and joins. Storage memory holds managed cached blocks. Other heap holds application objects, metadata and allocations outside the unified managed region. The driver has its own memory; it is not part of the executor's heap.

### Level 3 — Walk through a concrete example

Work through 16 GiB step by step:

    16 GiB = 16 × 1024 = 16,384 MiB
    reserved = 300 MiB
    remainder = 16,084 MiB
    unified M = 16,084 × 0.6 = 9,650.4 MiB
    protected storage R = 9,650.4 × 0.5 = 4,825.2 MiB
    other heap = 6,433.6 MiB

Why is R not a fixed cache allotment? If there is no cached data, execution can borrow unused managed space. If storage occupies more than R and execution needs room, execution can evict storage above R. Storage cannot evict active execution memory.

If four tasks are running, M / 4 is about 2,413 MiB. This is only a rough illustration, not a Spark-enforced quota. Some memory is used elsewhere; each task's demand varies. A supported operator can spill to disk.

### Level 4 — Internal execution and production implications

Suppose a task reads a 4 GB compressed partition. Decompression, decoded rows, a hash table, sort state and a many-to-many join can enlarge the working set. Four tasks may contend simultaneously. Native buffers and Python workers also affect container memory. That is why a 16 GiB heap does not guarantee this partition succeeds.

Configuration defaults in the reference below are upstream Spark 3.5.6, not universal cluster settings. First inspect skew, task concurrency, GC, spill, cache and physical operators; peak execution memory is not total resident process memory. Reducing columns, fixing a hot key or choosing a better join can be preferable to raising memory.

### Level 5 — Interview-ready answers

Why can an executor with 16 GiB run out of memory on 4 GB of data? Input size differs from working-set size, memory is shared, and other allocations may be limiting.

Can execution evict cache? Above the protected threshold, yes. Cache cannot evict active execution.

Does a 16 GiB executor mean each task gets 16 GiB? No.

### Check your understanding before continuing

Calculate M and R for 8 and 32 GiB heaps using the formula. Answers: 8 GiB gives M=4,735.2 MiB and R=2,367.6 MiB; 32 GiB gives M=19,480.8 MiB and R=9,740.4 MiB.

### Technical reference and hands-on lab (original coverage retained)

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

### Level 1 — What is it and why does it exist?

Think of your house as the JVM heap and the garage as additional space outside it. Both belong to your property's total footprint. Moving something to the garage does not make it disappear from the property. Off-heap is memory outside the JVM heap.

### Level 2 — Build the missing foundations

The JVM garbage collector manages heap objects. Native/direct buffers and Python worker processes are outside the executor JVM heap. Spark-managed off-heap memory is a specific optional pool used by supported Spark allocations, not a name for everything outside the heap.

A container is a resource boundary enforced by a manager such as YARN or Kubernetes. The container can include JVM heap, non-heap/native memory and Python memory. A container can be killed even when the Java heap has room.

### Level 3 — Walk through a concrete example

Example launch request:

    executor heap             8 GiB
    memory overhead           2 GiB
    managed off-heap          2 GiB
    separate PySpark budget   unset
    approximate request      12 GiB

When separately configured PySpark memory is added to applicable resource accounting, include it too. Otherwise ordinary Python memory typically competes within overhead. Avoid double-counting it.

A different example: 10 GiB heap in use, 1 GiB other JVM/native footprint, and Python workers totaling 4 GiB. The simplified total is 15 GiB, which may exceed a 14 GiB container. Real process memory accounting is more nuanced than adding RSS values.

### Level 4 — Internal execution and production implications

Off-heap can reduce pressure on the JVM for supported allocations but it does not eliminate all JVM objects or GC. It also increases native-memory resource requirements. The offHeap.size setting is not a cap for every native or Python allocation. Changing heap size may change container requests and reduce cluster placement capacity.

If the manager says OOMKilled or exceeded container limits while heap/GC look normal, inspect Python workers, Arrow/pandas batches, native allocations and actual limits. An exit code alone is not definitive. Use the exact manager's resource model.

### Level 5 — Interview-ready answers

What is on-heap? JVM heap memory.

Is Python worker memory the same as Spark-managed off-heap? No.

Does enabling off-heap remove GC? No; heap objects still exist.

### Check your understanding before continuing

Explain the 12 GiB request without counting Python memory twice. Identify which logs you would inspect if a Python-heavy executor disappeared.

### Technical reference and hands-on lab (original coverage retained)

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

### Level 1 — What is it and why does it exist?

Imagine sorting 10,000 papers on a small desk. When the desk fills, you put sorted stacks on the floor and merge them later. That is similar to spilling. Garbage collection is different: it clears objects that are no longer needed so space can be reused.

### Level 2 — Build the missing foundations

Spill deals with intermediate data that still matters. GC deals with unreachable JVM heap objects. A spilling operator writes temporary data to local storage and may read or merge it later. GC does not write your business records to disk. Both can add runtime overhead, but they are not the same symptom.

### Level 3 — Walk through a concrete example

Suppose a sort has room for two batches but receives five. It may sort and spill batches, then merge the sorted runs. A hash aggregation may spill or switch strategies where supported. Not all objects or operators are spillable; a huge individual allocation or broadcast build can fail.

Compare two tasks:
- Task A reads 200 MiB, finishes in 10 seconds, spills nothing.
- Task B reads 20 GiB, takes 10 minutes, spills heavily.

This is evidence of uneven work. Check the join/group key or preceding explosion before increasing every executor's heap.

If all tasks spill heavily, inspect the overall partition sizes, concurrency, working set and disk throughput. If GC is high, investigate heap allocation and retained data. If the container is killed with little GC, inspect native and Python memory instead.

### Level 4 — Internal execution and production implications

Spark UI reports memory bytes spilled and disk bytes spilled. They represent different forms of the spilled data; compression and serialization can change their values. Do not add them to estimate unique bytes. High spill is not automatically an error; zero spill is not automatically efficient.

The sort lab below forces consumption of sorted rows instead of merely counting them. It may show zero spill on a small dataset, which is expected. Never intentionally exhaust a shared cluster. Investigate local disk capacity when shuffle and spill files grow; a missing shuffle block after executor loss may produce FetchFailed.

### Level 5 — Interview-ready answers

What is the difference between spill and GC? Spill preserves intermediate data on disk; GC reclaims unreachable JVM heap objects.

Is spill always bad? No, it is a safety mechanism but can be expensive.

Why might one task spill far more? Skew or variable row sizes can cause disproportionate work.

### Check your understanding before continuing

Classify these incidents: one large reducer spills (investigate skew), every reducer spills (working set/concurrency), container dies with low GC (native/Python/limit), disk full (local storage).

### Technical reference and hands-on lab (original coverage retained)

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

### Level 1 — What is it and why does it exist?

You cannot send a live Java or Python object through a network cable as an object. You turn its information into bytes, send the bytes, and reconstruct a usable value. That is serialization and deserialization.

### Level 2 — Build the missing foundations

Keep three terms separate:
- Hashing: decide where a record belongs.
- Serialization: represent its information as bytes.
- Shuffling: redistribute records between partitions.

A delivery analogy: choose the warehouse (hash), pack the parcel (serialize), transport the parcel (shuffle), unpack at the warehouse (deserialize). Serialization can also occur without a shuffle, for example when distributing task code.

### Level 3 — Walk through a concrete example

Suppose a Python dictionary maps 1 to Retail. A Python RDD function using it must be made available to workers. Python pickle/cloudpickle supports relevant Python objects and functions. JVM object paths use Java serialization or configured alternatives such as Kryo. Spark SQL also has specialized binary row and exchange representations.

Arrow represents columns in buffers with type and validity information. Instead of sending thousands of individual Python objects, supported paths transfer batches. A Pandas UDF uses Arrow batches but still runs custom Python logic.

For a small example:
    1, 2, 3 → serialize → bytes → deserialize → 1, 2, 3

For a large closure, the captured lookup itself can add task serialization/distribution overhead. A broadcast variable can make reusable read-only data available more efficiently (Concept 24).

### Level 4 — Internal execution and production implications

Kryo can help relevant JVM object serialization; it does not replace Python pickle or force every Spark SQL exchange to use Kryo. Arrow is not guaranteed zero-copy end to end; conversions, types and batch memory matter. Standard scalar Python UDFs and Pandas UDFs have different execution paths; Spark 3.5 also supports optional Arrow-optimized scalar UDFs. Prefer built-ins when equivalent.

Never deserialize untrusted pickle data. Changing the serializer is not an automatic solution for disk bottlenecks, skew or an oversized driver result.

### Level 5 — Interview-ready answers

What is serialization? Converting objects/data into a transportable byte representation.

Does Kryo replace pickle? No; different language and execution paths.

Does serialization mean compression? No. Encoding a value and reducing its byte size are distinct operations.

### Check your understanding before continuing

Explain the entire journey of a customer record in a hash shuffle: choose destination, encode, move, decode, then process.

### Technical reference and hands-on lab (original coverage retained)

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

### Level 1 — What is it and why does it exist?

Imagine losing one page of a calculation but keeping the original spreadsheet and the formula that created that page. You can calculate the missing page again. Spark's lineage helps it recover distributed work in a similar way.

### Level 2 — Build the missing foundations

Lineage describes dependencies between datasets: what input and transformation produced a partition. A narrow dependency often needs a small set of input partitions; a wide dependency can require shuffle outputs from many upstream tasks.

A task attempt is one execution of a logical task. An executor is the process running it. A driver coordinates the entire application. Losing each of these has different consequences.

### Level 3 — Walk through a concrete example

Example:

    Input: P0=[1,2], P1=[3,4]
    map(x → x*x)
    Result: P0=[1,4], P1=[9,16]

If cached P0 is lost but the source and dependency remain available, Spark can recompute P0. It does not necessarily need to restart the whole application.

If a reducer loses access to a required map-output block, Spark may invalidate the missing output and rerun necessary upstream work. A preserved shuffle service or other supported mechanism can sometimes avoid regeneration.

The RDD lab below persists, evaluates, unpersists and evaluates again. That demonstrates recomputation, not an actual executor crash.

### Level 4 — Internal execution and production implications

A transient failure may succeed on retry. A deterministic exception for the same bad input usually fails again. spark.task.maxFailures defaults to 4 consecutive counted failures for a task in Spark 3.5.6 (typically initial attempt plus three retries); stage and fetch failure policies differ. Local mode can behave differently.

Driver failure is not ordinary partition recovery: the application generally fails and may be restarted by an external manager. Source deletion can make recomputation impossible. Nondeterministic inputs or functions can produce different results.

A task can write to an external system and fail before Spark receives confirmation. A retry can write again. Therefore retry, lineage and speculation are not a guarantee of exactly-once external side effects. Design idempotent or transactional sinks.

### Level 5 — Interview-ready answers

What happens when an executor dies? Affected tasks are rescheduled and lost blocks recovered where possible.

Does lineage recover every driver crash? No.

Why can a retry duplicate a database insert? The first attempt may have committed before its failure was observed.

### Check your understanding before continuing

Trace a failed reducer whose map producer was lost. State what Spark can retry, what may be recomputed, and why the original executor failure matters.

### Technical reference and hands-on lab (original coverage retained)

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

### Level 1 — What is it and why does it exist?

A cache is a saved working copy of a calculation. A checkpoint is a new starting point in the calculation's history. A local checkpoint is a less reliable new starting point stored using executor-local caching mechanisms.

### Level 2 — Build the missing foundations

Lazy execution means calling a transformation usually describes work rather than performing it immediately. Cache/persist marks data for reuse; an action materializes it. Lineage is the recipe Spark can use to recreate lost data. Truncating lineage means future execution can start from the checkpoint instead of retaining the full original recipe.

### Level 3 — Walk through a concrete example

Imagine stages A → B → C → D → E.

Cache C:
    A → B → C (cached) → D → E
    If cache disappears, the original recipe is still available.

Reliable checkpoint C:
    A → B → C → checkpoint files
    checkpoint files → D → E

Local checkpoint C:
    A → B → C → local checkpoint blocks
    local blocks → D → E
    If blocks are lost, the truncated recipe may no longer be recoverable.

DataFrame checkpoint(eager=True) writes a reliable checkpoint using the configured checkpoint directory; localCheckpoint(eager=True) uses local mechanisms. RDD checkpoint() marks the RDD and materializes during execution. Persisting expensive RDD computation first can avoid repeating work during checkpoint creation.

### Level 4 — Internal execution and production implications

Long iterative algorithms and repeated plan composition can increase planning and recovery costs. Checkpoint at justified boundaries; reliable checkpoints cost I/O and storage. Local checkpoint is risky when dynamic allocation removes executors. Use a supported reliable shared filesystem for real distributed checkpoints, not a driver-local temporary path.

Cache alone does not necessarily truncate a DataFrame's logical dependency chain. Batch checkpoints are not automatically restartable workflows, transactions or Structured Streaming checkpoints. Handle retention and permissions. The reference lab below compares plans and counts.

### Level 5 — Interview-ready answers

When use cache? Repeated actions need the same intermediate data.

When use reliable checkpoint? Long lineage or plan needs truncation and durable recovery justifies I/O.

When use localCheckpoint? A disposable or recoverable workflow accepts its reliability risk.

### Check your understanding before continuing

Choose a technique: same DataFrame used by five reports (cache); huge iterative plan with reliable storage (checkpoint); disposable experiment where recomputation from source is acceptable if the application restarts (possibly localCheckpoint).

### Technical reference and hands-on lab (original coverage retained)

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

### Level 1 — What is it and why does it exist?

An RDD is like a distributed collection of parcels without a standard form. A DataFrame is like a table with named fields. A typed Dataset in Scala/Java adds a typed object interface backed by Spark SQL encoders.

### Level 2 — Build the missing foundations

RDD means Resilient Distributed Dataset. Resilient refers to dependency-based recovery; distributed means records live in partitions; dataset means a collection of elements.

A schema describes names and types, such as customer_id long and amount long. Catalyst can understand relational expressions over a schema, but cannot generally inspect the meaning of arbitrary Python lambdas.

A typed Scala Dataset can express types such as Dataset[Customer]. In Scala a DataFrame is Dataset[Row]. Python does not expose a separate typed Dataset API.

### Level 3 — Walk through a concrete example

Same business task: sum amounts above 50 per customer.

RDD approach:
    filter Python records → map to (customer, amount) → reduceByKey

DataFrame approach:
    filter amount > 50 → groupBy customer → sum amount

The RDD approach tells Spark how to call functions. The DataFrame approach exposes a structured expression, allowing Catalyst to reason about filters, projection and aggregation. Both can use distributed scheduling, partitions and local combining where supported. The reference lab below compares actual result dictionaries on bounded data.

### Level 4 — Internal execution and production implications

For normal ETL, DataFrames often offer better optimization, compact SQL representations, generated code and less Python serialization. RDDs are not always slower or wrong: custom partition-level algorithms or unusual non-relational computations may justify them. Consider native higher-order functions, built-ins, vectorized UDFs or mapInPandas first. Converting to .rdd moves subsequent work outside the SQL optimizer and can add conversion overhead.

Typed Dataset APIs do not make every expression compile-time safe, and arbitrary object functions may limit relational optimizations even in Scala/Java.

### Level 5 — Interview-ready answers

Which API for most PySpark ETL? DataFrames.

Why? Schema-aware optimization and efficient SQL execution.

Does PySpark have typed Dataset like Scala? No separate typed Dataset API.

### Check your understanding before continuing

Explain why selecting two columns in a DataFrame can help a Parquet reader avoid other columns, whereas an arbitrary RDD lambda may obscure that opportunity.

### Technical reference and hands-on lab (original coverage retained)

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

### Level 1 — What is it and why does it exist?

Think of a restaurant kitchen and two menus. The kitchen is shared infrastructure. Each menu can have its own ordering rules. SparkContext connects the application to core execution; SparkSession is the entry point for structured queries and session-level SQL state.

### Level 2 — Build the missing foundations

A Spark application has a driver and resources for distributed execution. SparkContext is the core connection and exposes RDD APIs, application identifiers and scheduling-related interfaces. SparkSession provides DataFrame creation, reading, SQL, catalog access and runtime SQL configuration.

In classic PySpark:
    spark = SparkSession.builder.getOrCreate()
    sc = spark.sparkContext

You typically create the session and use its existing context rather than create another independent context.

### Level 3 — Walk through a concrete example

Suppose session A uses 8 SQL shuffle partitions and session B uses 12:

    other = spark.newSession()
    other.conf.set("spark.sql.shuffle.partitions", "12")

Both share the same underlying SparkContext and executor resources. They can have separate session-local temporary views, SQL configuration and registered functions. Table cache is shared; global temporary views are application-scoped. The supplied lab demonstrates shared context identity and different settings.

### Level 4 — Internal execution and production implications

getOrCreate() can reuse an existing session/context; it is not a guarantee of a new application. Runtime SQL settings can often be changed before a query, but executor heap and launch resource settings must generally be configured before application startup. Avoid multiple active SparkContexts in one JVM. spark.stop() stops the underlying context, potentially affecting other sessions sharing it.

Spark Connect uses a remote client/server architecture and does not expose the same classic local context and RDD interface. This guide is for classic Spark.

### Level 5 — Interview-ready answers

SparkSession vs SparkContext? SQL/DataFrame entry point versus core execution context.

Does newSession create new executors? No.

Can stopping one shared session affect another? Yes, it can stop their shared context.

### Check your understanding before continuing

Draw two sessions pointing to one context and one executor pool. Explain which settings or views can differ between sessions.

### Technical reference and hands-on lab (original coverage retained)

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

### Level 1 — What is it and why does it exist?

Two problems arise when workers run on different machines. First, every worker may need the same reference dictionary. Second, you may want workers to report a count back to the driver. Broadcast variables address shared read-only information; accumulators address aggregate updates.

### Level 2 — Build the missing foundations

Processes do not share ordinary Python variables across machines. Changing a Python global inside a worker does not reliably update the driver's global. A closure captures information referenced by a function. Capturing a large lookup repeatedly can increase serialization costs.

A broadcast variable distributes a value for tasks to read. An accumulator supports adding updates from workers and reading the aggregate on the driver.

### Level 3 — Walk through a concrete example

Example reference dictionary: 1→Retail, 2→Business.

Without broadcast, a task closure may carry the lookup. With sc.broadcast, workers access lookup_bc.value. Result for [1,2,3] is [(1,Retail),(2,Business),(3,Unknown)].

A broadcast join is a different API: F.broadcast(dim) hints Spark SQL to use an eligible broadcast join; the SQL engine handles relational matching. With sc.broadcast, your Python function handles dictionary lookup semantics.

Accumulator example: [1,-2,3,-4]. Each task adds one for a negative number. After one successful foreach action, the driver can read 2.

### Level 4 — Internal execution and production implications

Treat broadcast values as read-only; Python workers can deserialize separate copies. unpersist removes executor cached copies that may later be recreated; destroy removes the broadcast and makes it unusable. Do not destroy it before lazy actions complete.

Accumulators have retry and recomputation nuances: action updates have stronger once-per-task semantics, while transformation recomputation can repeat updates; repeated actions can count again. They are not durable transactional business counters. Workers should not read the driver-side value.

For exact data-quality or financial counts, use DataFrame aggregation and persist the result to an appropriate controlled sink. Broadcasting a large object can consume memory; a relational lookup may be better as a join.

### Level 5 — Interview-ready answers

Broadcast variable vs broadcast join? Read-only task object versus SQL join mechanism.

Can a normal Python global collect worker results? Not reliably across processes.

Would you use an accumulator as the authoritative financial transaction count? No.

### Check your understanding before continuing

Predict the result if you intentionally run the accumulator foreach action twice: with successful executions it accumulates again. Explain why that differs from a stable business count.

### Technical reference and hands-on lab (original coverage retained)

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

### Level 1 — What is it and why does it exist?

Imagine planning a shopping trip. One shop might have a short queue and another might be far away. If you have reliable estimates, you can choose a better route before leaving. CBO uses statistics to compare eligible query-plan alternatives.

### Level 2 — Build the missing foundations

Catalyst performs rule-based optimization (known safe rewrites such as pruning unused columns) and can use statistics for cost-based decisions. A statistic is an estimate or summary of the data: rows, bytes, distinct values and related information.

AQE (Adaptive Query Execution) uses runtime observations after work has started. CBO estimates before execution; AQE can adapt supported choices later. They complement one another.

### Level 3 — Walk through a concrete example

Suppose orders has 100 million rows, customers has one million rows, and a filter on customers keeps only 1,000 customers. A planner that knows the filtered side is small may choose a better eligible plan than one that estimates it as huge.

Three steps:
    estimated input sizes → estimated intermediate sizes → plan choice

If the estimate says 5 MiB but the actual prepared relation is very large, a broadcast decision can be unsafe or slow. Compressed disk bytes, logical size estimates and a built hash table's memory footprint are different quantities.

Use explain("cost") for logical estimates and explain("formatted") for physical operators. Compare the actual executed plan and metrics in the SQL UI.

### Level 4 — Internal execution and production implications

CBO in Spark 3.5.6 has separate switches for CBO features, catalog plan statistics and cost-based join reordering. The reference below lists exact defaults, including the dynamic-programming threshold. Rule-based optimizations and some size-based physical join choices work even if CBO is disabled.

CBO is not a stopwatch that accurately predicts execution seconds. Statistics can be stale, correlations can be missed, and the search space is constrained. AQE can help with runtime information but cannot reverse every poor upstream decision.

### Level 5 — Interview-ready answers

CBO vs AQE? Estimated statistics before execution versus runtime observations.

Does disabling CBO disable Catalyst? No.

Does CBO always find the globally optimal plan? No.

### Check your understanding before continuing

Explain why a table refresh that changes row counts and selectivity can change the best join strategy even if the SQL code stays identical.

### Technical reference and hands-on lab (original coverage retained)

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

### Level 1 — What is it and why does it exist?

Imagine joining orders with customers and then checking whether those customers belong to two eligible regions. If you first eliminate ineligible customers, you may avoid processing many unnecessary order matches. Join reordering tries to choose an efficient legal order.

### Level 2 — Build the missing foundations

Cardinality means number of rows. Selectivity means how much of the input survives a condition. Distinct count estimates how many different values a column has. Row counts, size estimates, distinct counts, NULL counts, min/max and average/max column lengths help estimate cost. Optional histograms summarize value distribution more finely but do not perfectly represent every hot key or correlation.

### Level 3 — Walk through a concrete example

Assume an inner join with unique customer IDs:

    Orders: 100 million rows
    Customers: 1 million rows
    Eligible customers: 10,000

Plan A joins orders to all customers, yielding 100 million rows, then filters via regions. Plan B joins customers to regions first, yielding 10,000 customers, then joins orders. If qualifying customers represent 1% of orders, both produce about 1 million rows.

The final result is equivalent under the stated inner-join assumptions; intermediate work differs. Real distributions need not be uniform. Outer joins cannot always be reordered freely because preserving unmatched rows matters.

ANALYZE TABLE COMPUTE STATISTICS gathers supported table statistics; FOR ALL COLUMNS gathers column statistics. NOSCAN can collect size information without a full scan in supported cases. The disposable three-table lab below creates statistics, compares CBO off/on and checks the expected 20,000 joined records.

### Level 4 — Internal execution and production implications

Gathering full/column stats costs work; choose useful columns and refresh after material loads where appropriate. Stale stats can produce poor size/cardinality estimates. A visible join-order change is not guaranteed in the tiny lab because broadcasting, rules and equal-cost alternatives can affect the decision. Compare both directions with exceptAll for stronger row equivalence, not only counts.

Cost-based reordering is bounded and applies to eligible joins. Hints and semantic constraints may limit choices. A small compressed file is not necessarily a selective relation or a safe broadcast hash table.

### Level 5 — Interview-ready answers

What are table statistics? Summaries used for query estimates.

Why reorder joins? Reduce intermediate data and expensive work when semantics permit.

Can you freely reorder all outer joins? No.

### Check your understanding before continuing

Given 100 million orders and one million customers, explain why filtering customers first might help, then state the assumptions required for the two plans to return the same result.

### Technical reference and hands-on lab (original coverage retained)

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
## Final self-assessment

For each of the 13 topics, explain the analogy, draw the execution flow, predict the small example, identify one failure mode, and answer the interview question without notes. Then run the original code in Spark 3.5.6 and inspect the plan. The learning additions were authored and reviewed conceptually; neither edition's examples were executed here. The original reference is preserved verbatim within each concept's technical subsection, including its existing caveats.
