# PySpark Advanced Optimization — Concepts 39–53

**Basics to advanced | Senior Data Engineer interview preparation | Apache Spark 3.5.6**

Continuation of [Cluster Management and Configuration](day-05-concepts-27-38-cluster-management-configuration.md). This guide uses classic PySpark and ordinary Spark SQL file sources unless stated otherwise. Managed runtimes and DataSource V2 implementations can differ. Examples and calculations are illustrative; inspect the physical plan rather than assuming an optimization occurs.

## Contents

| Concept | Topic |
|---|---|
| 39 | Dynamic partition pruning |
| 40 | Static vs dynamic partition pruning |
| 41 | Hash vs range vs round-robin partitioning |
| 42 | Runtime vs storage partitioning |
| 43 | Bucketing and shuffle avoidance |
| 44 | Small-file problem and compaction |
| 45 | Optimal partition and file sizing |
| 46 | Python UDF internals |
| 47 | Built-ins vs Python UDFs vs Pandas UDFs |
| 48 | Apache Arrow |
| 49 | map vs flatMap vs mapPartitions |
| 50 | groupByKey vs reduceByKey vs aggregateByKey |
| 51 | Partial and hash aggregation |
| 52 | Exchange reuse and shuffle avoidance |
| 53 | Predicate pushdown and column pruning |

## Lab setup

Use a disposable local environment with Spark 3.5.6, compatible Java/Python, and pandas/pyarrow for Arrow examples. Each example is independent unless explicitly linked. Never run overwrite examples against production paths.

```python
from pyspark.sql import SparkSession, functions as F
import tempfile
from pathlib import Path

spark = (SparkSession.builder.master("local[4]")
         .appName("AdvancedOptimizationLab").getOrCreate())
root = Path(tempfile.mkdtemp(prefix="spark-opt-"))
sc = spark.sparkContext
```

For benchmarks, measure a representative action that actually evaluates the target expressions, not just count() when Catalyst can prune them. Compare equal outputs, keep input and resources fixed, and separate cold vs warm cache.

---

## Concept 39 — Dynamic partition pruning (DPP)

### Basic English

Imagine a 365-day transactions table physically organized by day, and a calendar table that tells Spark which days were holidays. Instead of reading all 365 days and then joining, Spark may discover the matching holiday days from the calendar and scan only relevant transaction partitions.

```text
Filtered calendar → matching day IDs → runtime pruning predicate
                                            ↓
Transactions directories → skip irrelevant directories → join
```

DPP is a scan optimization, not salting, not shuffle partition coalescing, and not simply filtering rows after reading them.

### Runnable local demonstration

```python
path = str(root / "transactions")
(spark.range(12000)
 .withColumn("day_id", (F.col("id") % 12).cast("int"))
 .withColumn("amount", F.col("id") % 500)
 .write.partitionBy("day_id").parquet(path))

fact = spark.read.parquet(path)
calendar = spark.createDataFrame(
    [(i, i in (2, 7)) for i in range(12)],
    "day_id int, holiday boolean")
holidays = calendar.filter("holiday").select("day_id")
spark.conf.set("spark.sql.optimizer.dynamicPartitionPruning.enabled", "true")

q = fact.join(F.broadcast(holidays), "day_id")
q.explain("formatted")
assert q.count() == 2000
```

The result is 2,000 rows regardless of whether DPP fires. Small local examples can be simplified or rejected by optimizer cost rules. Inspect the final plan and scan metrics. Look for dynamicpruningexpression, a pruning subquery, or a reused broadcast. Depending on plan, the optimizer may replace the pruning expression with true.

### Advanced mechanics

DPP is considered when eligible join semantics permit filtering a partitioned scan by keys derived from the other side. Selectivity, statistics, scan support, join direction and cost matter. Spark can sometimes reuse a broadcast exchange to obtain the relevant keys rather than compute them twice.

Configuration: spark.sql.optimizer.dynamicPartitionPruning.enabled is true by default in upstream Spark 3.5.6.

It is not guaranteed on every join, particularly when partition keys are obscured by expressions, the relevant scan is not partitioned, pruning would not preserve outer-join semantics, or optimizer cost decisions reject the candidate.

### Interview scenario

Fact is 10 TiB across 365 equal-size day partitions; dimension selects 7 days. Ideal partition-level scan footprint is about 10 × 7 / 365 = 0.192 TiB, before accounting for compression, metadata and other filters. This is a possible scan reduction, not a predicted end-to-end speedup.

**Question:** Does DPP eliminate a join shuffle? No. It can reduce the scan input; the remaining join can still require exchanges.

---

## Concept 40 — Static vs dynamic partition pruning

Static pruning uses predicates available independently of the runtime join result. Dynamic pruning obtains pruning values through a runtime subquery.

```python
# Static: explicit known directory values.
static = fact.filter(F.col("day_id").isin(2, 7))

# Dynamic candidate: values determined from another relation.
dynamic = fact.join(F.broadcast(holidays), "day_id")
static.explain("formatted")
dynamic.explain("formatted")
```

| Property | Static pruning | Dynamic pruning |
|---|---|---|
| Source of partition values | Literal or optimizable expression | Runtime keys from another relation |
| Typical example | WHERE year=2026 | Join to filtered date dimension |
| Extra runtime work | Usually little | May require subquery or reuse |
| Scan evidence | PartitionFilters | Dynamic pruning expression / subquery |
| Requires supported scan layout | Yes | Yes |

A predicate on a regular Parquet column can use file statistics, but that is not directory partition pruning. Both static and dynamic pruning can coexist.

### Common mistakes

- Reading from a specific partition directory without basePath may prevent Spark discovering the partition column.
- Wrapping a partition column in an incompatible UDF can obscure a pruning opportunity.
- Filtering a nonpartitioned column does not automatically skip directories.
- DPP is not the same as dynamic partition overwrite, which concerns writes.

```python
subset = (spark.read.option("basePath", path)
          .parquet(path + "/day_id=2"))
assert "day_id" in subset.columns
```

**Interview answer:** Static pruning eliminates partitions using known conditions; dynamic pruning derives eligible partition filters at execution time from another relation.

---

## Concept 41 — Hash vs range vs round-robin partitioning

### Basic English

Hashing calculates a bucket destination from key values. Shuffling moves data into the destination partitions. Range partitioning assigns ordered ranges. Round-robin distributes rows across partitions without grouping by a business key.

```text
Input: A A B C D A B C
Hash:       [A A A] [B B D] [C C]  (illustrative)
Round-robin:[A C B] [A D C] [B A]  (illustrative)
Range:      [A A A] [B B] [C C D]  (illustrative)
```

```python
df = spark.range(10000).withColumn("key", F.col("id") % 20)
rr = df.repartition(8)
hp = df.repartition(8, "key")
rp = df.repartitionByRange(8, "key")

def distribution(frame):
    return (frame.groupBy(F.spark_partition_id().alias("pid"))
            .agg(F.count("*").alias("rows"),
                 F.min("key").alias("min_key"),
                 F.max("key").alias("max_key"))
            .orderBy("pid"))

for frame in (rr, hp, rp):
    frame.explain("formatted")
    distribution(frame).show()
```

Inspect RoundRobinPartitioning, hashpartitioning and rangepartitioning in the plan. With AQE, runtime partition IDs can differ from initial IDs. Disable AQE temporarily for controlled comparisons, then restore it.

### Hash calculation

For common Spark SQL hash partitioning expressions, the conceptual destination is pmod(hash(key), N), with Murmur3 hashing used by the SQL hash expression. Do not substitute Python's hash() or assume identical hash behavior across types and systems.

```python
df.select("key", F.hash("key").alias("h"),
          F.pmod(F.hash("key"), F.lit(8)).alias("expected_pid")).show()
```

Hash collisions mean different keys can share one partition. A hot key still maps to one logical hash destination even with thousands of partitions.

### Range caveats

Range boundaries are estimated from sampled records and can vary. Repeated values and skew can reduce balance. repartitionByRange does not itself promise sorted records inside each output partition.

```python
sorted_ranges = rp.sortWithinPartitions("key")
```

| Technique | Best use | Limitation |
|---|---|---|
| Round-robin | Redistribute independent rows | Balances counts more directly than bytes |
| Hash | Equi-joins, groups | Hot keys |
| Range | Ordered ranges, range-oriented processing | Sampling and repeated-key imbalance |

**Interview trap:** Repartitioning by ID does not guarantee unique IDs per partition, balanced partition sizes, or globally sorted results.

---

## Concept 42 — Runtime vs storage partitioning

```text
Runtime: P0 P1 P2 P3 → tasks in a stage
Storage: /orders/year=2025/part-*.parquet
         /orders/year=2026/part-*.parquet
```

```python
orders = spark.range(10000).withColumn(
    "year", (2025 + F.col("id") % 2).cast("int"))
orders.repartition(4).write.partitionBy("year").parquet(
    str(root / "orders"))
```

repartition controls execution distribution; write.partitionBy controls directory organization. One task can write into several storage partitions, and multiple tasks can write files into one directory. Therefore 4 runtime partitions do not guarantee 4 files.

| Property | Runtime | Storage |
|---|---|---|
| Lifetime | Execution plan/stage | Persistent layout |
| Benefit | Parallelism and data placement | Selective scans |
| Example | repartition(200, "customer_id") | write.partitionBy("year") |
| Risk | Shuffle, skew | High cardinality, small files |

### Advanced design example

A banking fact table contains years, days, customer IDs. Day-based storage partitioning may be useful when daily filtering is common and daily volume supports reasonable file sizes. Customer ID partitioning could create millions of tiny directories. For high-volume dates, multiple files within each day are desirable.

```python
# Repartition by year ONLY would concentrate two keys into at most two
# nonempty hash destinations. Add a distribution key if necessary.
balanced = orders.withColumn("write_shard", F.pmod(F.col("id"), F.lit(8)))
(balanced.repartition(16, "year", "write_shard")
 .drop("write_shard")
 .write.partitionBy("year").parquet(str(root / "orders_sharded")))
```

The shard helps distribute writes; it is not a storage partition column. Choose shard using a well-distributed row identifier, not a hot business key.

**Interview question:** Does partitionBy on disk guarantee a later join avoids shuffle? No. Directory layout alone is not proof of compatible execution distribution.

---

## Concept 43 — Bucketing and shuffle avoidance

### Basic English

Bucketing organizes records into a fixed number of hash buckets on disk. It is different from directory partitioning by distinct values.

```text
Directory partition: day=2026-12-20
Buckets: 0, 1, 2, 3 ... 63
Same bucket key → same bucket ID (for compatible bucket scheme)
```

Unlike customer-ID directory partitioning, 64 buckets do not require one directory per customer.

### Spark 3.5 catalog table lab

Use a disposable Spark catalog and unique table names. These tables are not ordinary path-only Parquet reads; the catalog retains bucketing metadata.

```python
import uuid
tag = uuid.uuid4().hex[:8]
a_name, b_name = "bucket_a_" + tag, "bucket_b_" + tag
a = spark.range(10000).withColumnRenamed("id", "customer_id")
b = spark.range(10000).select(F.col("id").alias("customer_id"),
                               F.col("id").alias("balance"))
for frame, name in [(a, a_name), (b, b_name)]:
    (frame.write.format("parquet").bucketBy(8, "customer_id")
     .sortBy("customer_id").saveAsTable(name))

spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.adaptive.enabled", "false")
j = spark.table(a_name).join(spark.table(b_name), "customer_id")
j.explain("formatted")
assert j.count() == 10000

# Drop only lab-created tables after inspection.
spark.sql(f"DROP TABLE {a_name}")
spark.sql(f"DROP TABLE {b_name}")
```

Restore modified settings to their original values before subsequent experiments.

### Conditions for shuffle avoidance

Compatible bucket columns, bucket counts or supported coalescing, catalog metadata, join requirements and enabled bucketing support can allow Spark to reuse existing distribution. Look for Bucketed: true and absence of an otherwise necessary Exchange. Spark can decide bucketed scanning is unnecessary. SortBy at write time does not guarantee no Sort in later plans; multiple files per bucket and scan ordering requirements matter.

spark.sql.sources.bucketing.enabled is normally true. Spark also supports certain bucket coalescing optimizations; do not assume arbitrary bucket counts are compatible. Spark's bucketing hash differs from Hive's bucketing format.

### Trade-offs

- Helps repeated joins on stable keys when shuffle cost dominates.
- Requires upfront layout/write cost and maintenance.
- Hot keys remain hot buckets.
- Many appended files per bucket can cause small-file problems.
- Broadcast joins may be cheaper than exploiting a bucket layout.

**Interview answer:** Bucketing can eliminate exchanges when the planner recognizes compatible bucketed distribution. Verify the actual execution plan, not only the writer options.

---

## Concept 44 — Small-file problem and compaction

### Basic English

Reading 100,000 files of 1 MiB each can be far slower than reading the same volume in 400 larger files because file listing, metadata, open requests and scheduling add overhead.

```text
100,000 × 1 MiB → file-open/listing burden
rewrite
~391 × 256 MiB → fewer objects and larger sequential reads
```

Exact output count and sizes depend on compression, schema, partitions, writer and skew.

### Why small files occur

High-cardinality storage partitioning, frequent tiny incremental writes, excessive shuffle partitions, many tasks per directory and aggressive micro-batch writes.

### Compaction example (plain Parquet)

```python
source = str(root / "orders_sharded")
target = str(root / "orders_compacted")
original = spark.read.parquet(source)
(original.repartition(4, "year", F.pmod(F.col("id"), F.lit(2)))
 .write.partitionBy("year").parquet(target))
rewritten = spark.read.parquet(target).select(*original.columns)
assert original.exceptAll(rewritten).count() == 0
assert rewritten.exceptAll(original).count() == 0
```

Write to a separate destination, validate, then publish through a safe catalog or table-format mechanism. Plain Parquet directory replacement on object stores is not inherently an atomic transaction. Do not overwrite the same source path being read.

### Scan packing vs compaction

Spark can pack multiple small file splits into a scan task. spark.sql.files.openCostInBytes (4 MiB default) represents estimated open cost when planning file partitions. spark.sql.files.maxPartitionBytes defaults to 128 MiB. These change scan planning, not the existing number of files on storage.

### Choosing compaction strategy

| Situation | Preferred investigation |
|---|---|
| Existing millions of files | Controlled rewrite or table-format compaction |
| Too many new files | Adjust writer distribution and batch size |
| Tiny files in many directories | Redesign storage partition granularity |
| Slow listing but tasks fast | Metadata/listing metrics, catalog and layout |
| One huge unsplittable file | Split upstream or convert format |

**Interview trap:** coalesce(1) is not the standard solution to small files. It can serialize the write and create a new bottleneck.

---

## Concept 45 — Optimal partition and file sizing

### Three different sizes

1. Input split size: scan task planning.
2. Shuffle partition size: intermediate work received by a downstream task.
3. Output file size: persistent compressed file bytes.

They are not interchangeable. Spark does not enforce one universal 128 or 256 MiB cap.

### Worked calculation

Measured shuffle output: 600 GiB. Target starting shuffle partition size: 128 MiB. Cluster: 100 executors × 4 cores, one CPU per task.

```text
600 GiB = 614,400 MiB
Initial partition estimate = ceil(614,400 / 128) = 4,800
Slots = 400
Ideal task waves = ceil(4,800 / 400) = 12
```

If output after compression is 200 GiB and desired files are 256 MiB, estimate 800 files. This is a separate calculation, not a promise that repartition(800) creates 800 equal files.

```python
from math import ceil

def sizing(shuffle_gib, output_gib, slots,
           shuffle_target_mib=128, file_target_mib=256):
    p = ceil(shuffle_gib * 1024 / shuffle_target_mib)
    return p, ceil(p / slots), ceil(output_gib * 1024 / file_target_mib)

assert sizing(600, 200, 400) == (4800, 12, 800)
```

### Configuration reference (Spark 3.5.6)

| Setting | Default | Effect |
|---|---|---|
| spark.sql.files.maxPartitionBytes | 128 MiB | File scan planning |
| spark.sql.files.openCostInBytes | 4 MiB | File-open cost estimate |
| spark.sql.shuffle.partitions | 200 | Initial SQL shuffle count |
| spark.sql.adaptive.advisoryPartitionSizeInBytes | 64 MiB | AQE advisory target |
| spark.sql.adaptive.coalescePartitions.parallelismFirst | true | Prioritizes parallelism in coalescing |
| spark.sql.files.maxRecordsPerFile | 0 | No configured row-count cap |

AQE can coalesce eligible shuffle partitions; skew splitting has separate conditions. A record cap is not a byte cap.

### Tuning playbook

Start from actual stage shuffle bytes. Check median and maximum task sizes, CPU, spill, GC, scheduler delay, file counts and output distribution. Benchmark reasonable target sizes (e.g. 64, 128, 256 MiB) with comparable workloads. Memory-intensive operations may need smaller working sets. I/O-heavy jobs may benefit from larger files. No universal optimal size exists.

**Interview question:** Why can a 128 MiB target result in a 20 GiB partition? A hot key, variable row sizes, source characteristics or later row expansion can invalidate the estimate.

---

## Concept 46 — Python UDF internals

### Basic English

A built-in SQL expression is understood by Spark's optimizer. A normal Python UDF executes user-defined code in a Python worker process, separate from the JVM that coordinates Spark SQL execution.

```text
JVM executor → encode/batch input → Python worker
             ← decode returned results ← Python function
```

Traditional scalar Python UDFs usually use pickle-based batched exchange. Spark 3.5 also supports optional Arrow-optimized scalar Python UDFs. It is not accurate to say every UDF invokes a separate network request or starts a new Python process for every row.

### Example

```python
from pyspark.sql.types import LongType

@F.udf(returnType=LongType())
def fee(amount):
    return None if amount is None else amount * 2

demo = spark.createDataFrame([(10,), (None,), (25,)], "amount long")
demo.withColumn("fee", fee("amount")).explain("formatted")
```

Look for BatchEvalPython for a conventional scalar Python UDF, or ArrowEvalPython when Arrow evaluation applies. Worker reuse is common but not guaranteed across failures or task placement.

### Costs

- Encoding/decoding and Python/JVM IPC.
- Python object allocation and computation.
- Reduced Catalyst visibility into function semantics.
- Execution/codegen boundaries.
- Separate Python/native memory pressure.

UDFs are deterministic by default; mark genuine nondeterministic UDFs with asNondeterministic(). Do not assume exactly one invocation per row or short-circuit evaluation of surrounding conditions. Handle invalid inputs inside the UDF and keep it free of external side effects.

### Production scenario

100 million rows transformed using a Python regex UDF. Replace it with regexp_replace if equivalent, compare actual transformed values, and inspect CPU and Python operator timing. A count() alone may skip evaluation entirely.

---

## Concept 47 — Built-ins vs Python UDF vs Pandas UDF

### Same transformation, three implementations

```python
import pandas as pd
from pyspark.sql.functions import pandas_udf

df = spark.range(100000).withColumnRenamed("id", "amount")

@F.udf("long")
def scalar_fee(x):
    return None if x is None else x * 2

@pandas_udf("long")
def vector_fee(s: pd.Series) -> pd.Series:
    return s * 2

builtin = df.select((F.col("amount") * 2).alias("fee"))
scalar = df.select(scalar_fee("amount").alias("fee"))
vector = df.select(vector_fee("amount").alias("fee"))

for result in (builtin, scalar, vector):
    result.explain("formatted")
    assert result.agg(F.sum("fee")).first()[0] == 9999900000
```

This benchmark uses non-null, small integers. Validate null semantics, overflow, decimal precision, time zones and return types separately for production.

| Feature | Built-in | Scalar Python UDF | Pandas UDF |
|---|---|---|---|
| User logic execution | Spark expression engine | Python function per row | Python batch interface |
| Typical transfer | Internal Spark representation | Pickle batches or optional Arrow | Arrow batches |
| Optimizer visibility | High | Limited | Limited |
| Best use | Standard transformations | Irreducibly custom scalar logic | Vectorizable custom computation |
| Memory concern | Operator working set | Python objects and overhead | Arrow/pandas buffers |

Pandas UDFs are not automatically vectorized merely because they accept Series: looping over Series in Python can lose the benefit. Prefer native Spark expressions, then higher-order functions, then suitable custom APIs.

### Advanced distinction

Scalar Pandas UDF output length must match input batch length. Iterator Pandas UDFs allow initialization across batches. applyInPandas groups data and can require a whole group in memory; a hot key can OOM even if Arrow batch-size settings are small.

**Interview answer:** Built-ins are normally the first choice because Spark can optimize their execution. Pandas UDFs reduce cross-language overhead for suitable vectorizable logic but add memory and compatibility trade-offs.

---

## Concept 48 — Apache Arrow

### Basic English

Arrow is a standardized column-oriented in-memory representation that enables efficient exchange between systems such as JVM Spark and Python/Pandas.

```text
Row-style concept: (1,A), (2,B), (3,C)
Column buffers:    IDs [1,2,3], names [A,B,C], validity information
```

Arrow avoids many per-object conversions but does not guarantee zero-copy for every conversion. Strings, timestamps, nested types and pandas representations may require conversion or allocation.

### Example: conversion and ordinary scalar UDF

```python
spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
small = spark.range(1000)
pdf = small.toPandas()
roundtrip = spark.createDataFrame(pdf)
assert roundtrip.count() == 1000

# Optional Arrow-optimized ordinary scalar UDF in Spark 3.5:
@F.udf("long", useArrow=True)
def plus_one(x):
    return None if x is None else x + 1

small.select(plus_one("id")).explain("formatted")
```

The conversion flag does not globally turn every UDF into a Pandas UDF. Regular Arrow-optimized scalar UDFs have a separate setting, spark.sql.execution.pythonUDF.arrow.enabled, or per-UDF useArrow.

| Setting | Spark 3.5.6 default |
|---|---|
| spark.sql.execution.arrow.pyspark.enabled | false |
| spark.sql.execution.arrow.pyspark.fallback.enabled | true |
| spark.sql.execution.arrow.maxRecordsPerBatch | 10000 |
| spark.sql.execution.pythonUDF.arrow.enabled | false |

Fallback is not a guarantee for failures occurring mid-computation. The record-batch cap is a row cap, not a byte cap, and does not bound whole grouped applyInPandas groups.

### Memory risk

toPandas collects the full result into driver-side Python memory, even when Arrow is enabled. Never use it for an unbounded large result. A 10,000-row batch of huge strings can still occupy substantial memory. Lower the batch cap if ordinary batch memory is the bottleneck; for group-size skew, redesign group computation instead.

---

## Concept 49 — map vs flatMap vs mapPartitions

These are RDD operations; PySpark DataFrames usually offer faster and more optimizable native equivalents.

```python
rdd = sc.parallelize([1, 2, 3, 4], 2)
assert rdd.map(lambda x: x * 10).collect() == [10, 20, 30, 40]
assert rdd.flatMap(lambda x: [x, x * 10]).collect() == [
    1, 10, 2, 20, 3, 30, 4, 40]

def partition_transform(iterator):
    # Initialize once per partition attempt, not once per application.
    multiplier = 10
    for row in iterator:
        yield row * multiplier

assert rdd.mapPartitions(partition_transform).collect() == [10, 20, 30, 40]
```

| Operation | Input to function | Output |
|---|---|---|
| map | One record | One record |
| flatMap | One record | Zero or many records |
| mapPartitions | Iterator of a partition | Iterator of zero or many records |

These operations ordinarily have narrow dependencies. mapPartitions does not automatically shuffle or improve balance. If flatMap expands one record into millions, it can create downstream skew.

### Advanced pitfalls

- Do not materialize an entire iterator with list(iterator) unnecessarily.
- Initializing a client once per partition attempt can reduce setup, but retries/speculation can repeat calls.
- Do not assume a shared object across executor processes.
- Use preservesPartitioning=True only when the pair-RDD key partitioning is genuinely preserved.
- For DataFrames consider select, explode, higher-order functions, or mapInPandas when custom batch logic is needed.

**Interview scenario:** A lookup object takes 100 ms to initialize and is reused across 10,000 records per partition. Initializing it per partition can remove much repeated setup, but external service rate limits, resource cleanup and retry safety remain relevant.

---

## Concept 50 — groupByKey vs reduceByKey vs aggregateByKey

### Basic example

```text
Partition 0: (A,10), (A,20), (B,5)
Partition 1: (A,30), (B,15)

groupByKey: send values A:[10,20,30], B:[5,15]
reduceByKey: combine locally A:30, B:5 and A:30, B:15
             final A:60, B:20
```

```python
pairs = sc.parallelize([("A",10),("A",20),("B",5),
                        ("A",30),("B",15)], 2)
g = pairs.groupByKey().mapValues(sum)
r = pairs.reduceByKey(lambda a, b: a+b)
assert dict(g.collect()) == dict(r.collect()) == {"A":60,"B":20}

# Correct distributed average: keep sum AND count.
states = pairs.aggregateByKey(
    (0,0),
    lambda acc, v: (acc[0]+v, acc[1]+1),
    lambda a,b: (a[0]+b[0], a[1]+b[1]))
averages = states.mapValues(lambda s: s[0]/s[1])
assert dict(averages.collect()) == {"A":20.0,"B":10.0}
```

| API | Purpose | Local aggregation |
|---|---|---|
| groupByKey | Preserve all values per key | No reduction in number of raw values |
| reduceByKey | Merge same-type values | Yes |
| aggregateByKey | Build different accumulator type | Yes |
| combineByKey | General custom combiner | Yes when configured/supported |

groupByKey may batch or spill internally, but it cannot discard values required for the output. reduceByKey needs an associative and commutative operation. Averaging two averages without weights is incorrect. Floating-point arithmetic can differ slightly due to evaluation order.

### Hot-key nuance

Partial aggregation can dramatically shrink shuffle bytes for sum/count, but final groups still have a destination key. If the accumulator itself is huge (e.g., collect all values), local combination may not solve memory pressure.

**Interview answer:** Use reduceByKey or aggregateByKey for reducible aggregates; use groupByKey when the full value collection is genuinely necessary and bounded. Do not confuse RDD groupByKey with DataFrame groupBy().agg(), which can perform partial aggregation automatically.

---

## Concept 51 — Partial aggregation and hash aggregation

### Basic English

Spark can calculate subtotals on each input partition, shuffle those subtotals, then combine them.

```text
P0: A=10, A=20 → partial A=30
P1: A=30, A=40 → partial A=70
Exchange by A → final A=100
```

```python
tx = spark.range(100000, numPartitions=8).withColumn(
    "customer_id", F.col("id") % 100)
q = tx.groupBy("customer_id").agg(
    F.sum("id").alias("total"), F.count("*").alias("n"))
q.explain("formatted")
assert q.agg(F.sum("n")).first()[0] == 100000
```

Typical physical plan:

```text
HashAggregate(final)
  Exchange hashpartitioning(customer_id, N)
    HashAggregate(partial)
      Scan / Range
```

Physical operators and number of aggregation stages depend on aggregate functions, distinct expressions, types, and optimizer decisions.

### HashAggregate vs SortAggregate

Hash aggregation maintains state indexed by group key. Sort aggregation processes ordered groups. Spark can use different aggregation operators depending on supported expressions/types and may spill or fall back under memory pressure. ObjectHashAggregate can support certain object-valued aggregate states. Do not infer all aggregate states can spill safely.

### Worked example

100 million transactions, 100 customer groups, 1,000 input partitions. If each partition contains all keys and only a compact partial sum per key is emitted, about 100,000 intermediate states are shuffled rather than 100 million raw rows: 1,000× fewer records, not necessarily 1,000× fewer bytes or wall-clock time.

### Skew and distinct

A hot-key SUM often benefits from partial reduction. collect_list, high-cardinality groups and distinct aggregates can require much more state. For AVG, merge sum/count. For exact median or distinct count, naive averaging or adding partial distinct counts is not generally correct. Approximate functions can trade accuracy for bounded state when requirements allow.

```python
tx.groupBy("customer_id").agg(
    F.approx_count_distinct("id", rsd=0.05).alias("approx_unique")
).explain()
```

**Interview question:** Does every groupBy shuffle all source rows? No. Mergeable aggregates can be partially evaluated, and compatible existing partitioning can remove an exchange.

---

## Concept 52 — Exchange reuse and shuffle avoidance

### Basic English

An Exchange represents a required distribution change (or broadcast preparation). If two branches need the same compatible exchange, Spark may reuse its result rather than repeat it.

```text
Branch A ── Exchange X ── downstream A
Branch B ── ReusedExchange X ── downstream B
```

Reuse depends on canonicalized plan equivalence, configuration, query scope, and adaptive execution. Two independently executed actions do not automatically share shuffle outputs simply because their code looks identical.

### Lab: repeated broadcast relation

```python
dim = spark.range(100).select(F.col("id").alias("k"),
                              F.col("id").alias("label"))
left = spark.range(10000).withColumn("k", F.col("id") % 100)
right = spark.range(10000, 20000).withColumn("k", F.col("id") % 100)
joined = (left.join(F.broadcast(dim), "k")
          .unionByName(right.join(F.broadcast(dim), "k")))
joined.explain("formatted")
assert joined.count() == 20000
```

Look for ReusedExchange or reused adaptive query stages; reuse is not guaranteed. Spark SQL commonly enables exchange reuse by default (spark.sql.exchange.reuse, an internal setting). Avoid relying on internal settings as stable public APIs.

### Other ways to avoid unnecessary exchange

- Broadcast a safely small dimension.
- Preserve compatible partitioning across operators when the planner can recognize it.
- Use compatible bucketed scans for repeated joins.
- Remove redundant repartition calls and unnecessary global sorting.
- Filter and project before required exchanges.
- Reuse a materialized intermediate when multiple actions truly need it and the storage cost is justified.

```python
# Often redundant if the join itself needs to shuffle by k:
bad_candidate = left.repartition(200).join(right, "k")
better_candidate = left.join(right, "k")
bad_candidate.explain("formatted")
better_candidate.explain("formatted")
```

Catalyst may eliminate redundant operations; inspect rather than count source-level calls. Repartitioning both sides by key before a one-off join often just performs the same required work earlier. A shuffle saved in one stage can be outweighed by extra cache or layout costs elsewhere.

**Interview answer:** Exchange reuse shares equivalent distribution work within eligible query plans. Cache/persist provides a separate mechanism for reuse across actions; neither guarantees zero subsequent shuffle.

---

## Concept 53 — Predicate pushdown and column pruning

### Four ways to read less

```text
Table directories
  └─ partition pruning: skip directories
       └─ file/row-group statistics: skip eligible data blocks
            └─ column pruning: avoid unnecessary column chunks
                 └─ residual filter: enforce remaining row conditions
```

Predicate pushdown delegates eligible filters to the source. A pushed Parquet predicate can help skip row groups/pages when supported, but does not imply that only matching rows are read. Column pruning reduces required columns. These are distinct from DPP.

### Runnable example

```python
path2 = str(root / "pushdown")
(spark.range(100000)
 .withColumn("year", (2025 + F.col("id") % 2).cast("int"))
 .withColumn("amount", F.col("id") % 1000)
 .withColumn("description", F.repeat(F.lit("payload"), 20))
 .write.partitionBy("year").parquet(path2))

query = (spark.read.parquet(path2)
         .filter((F.col("year") == 2026) & (F.col("amount") > 900))
         .select("id", "amount"))
query.explain("formatted")
query.show(5)
```

Inspect PartitionFilters (year), PushedFilters (eligible amount conditions), ReadSchema (required data columns), and residual Filter operators. Scan metrics reveal actual effects. The partition column may be supplied from paths rather than read from file column chunks.

### Why pushdown fails

Python UDFs, unsupported predicates, incompatible casts, source limitations and expressions that cannot be translated can prevent pushdown. Catalyst may simplify some expressions; avoid assuming every function on a column blocks every optimization.

```python
@F.udf("boolean")
def expensive_filter(x):
    return x is not None and x > 900

source = spark.read.parquet(path2)
source.filter(expensive_filter("amount")).select("id").explain("formatted")
source.filter(F.col("amount") > 900).select("id").explain("formatted")
```

### Configurations

spark.sql.parquet.filterPushdown defaults to true; spark.sql.parquet.enableVectorizedReader defaults to true in Spark 3.5.6. Supported predicates, schema and data layout affect effectiveness. CSV and JSON do not offer Parquet-style column chunk skipping; JDBC pushdown delegates supported operations to a database and can shift load there.

### Senior scenario

A 2 TiB table has 100 columns; query needs 5 and one day. Use directory pruning first, supported predicates and projections, verify file and byte metrics. Do not claim exactly 95% less I/O merely because 5 of 100 columns are selected; column sizes differ.

---

## Integrated production case study

A 4 TiB banking transaction fact table has 400,000 small files. A query joins a filtered calendar and a customer table, then computes daily risk metrics. Spark UI shows 45 minutes scan time, large shuffle, slow Python UDFs and one 20 GiB reduce partition.

### Investigation order

1. Confirm source layout, file counts, scan bytes, selected columns and partition filters.
2. Check static or dynamic pruning and source-supported predicates.
3. Identify the skewed join/group key and compare maximum versus median task metrics.
4. Evaluate safe broadcast, AQE, targeted salting or a semantics-preserving aggregate rewrite.
5. Replace equivalent Python UDFs with built-ins; compare full transformed outputs.
6. Estimate shuffle partitions from observed bytes and available slots; measure spill and scheduler overhead.
7. Compact existing small files through a validated, safe rewrite. Prevent their recurrence through writer design.
8. Evaluate bucketing only if repeated stable joins justify the upfront cost.
9. Verify final plan, exchange reuse, result equivalence, source-to-target totals and costs.

Do not change every configuration at once. A faster query with different results is a correctness regression.

## Senior interview rapid-fire

| Question | Answer |
|---|---|
| DPP vs AQE? | DPP prunes eligible scans based on runtime-derived keys; AQE adapts physical execution using runtime statistics. |
| DPP vs predicate pushdown? | DPP targets partition selection; pushdown delegates eligible predicates to the source. |
| Hash vs range partitioning? | Hash co-locates equal keys; range groups ordered key ranges. |
| Does range partitioning sort every row? | No; sortWithinPartitions is separate. |
| Does repartition(100) guarantee 100 equal files? | No. Writer layout, empty partitions, compression and skew matter. |
| Why not partition storage by customer ID? | High cardinality can produce many tiny directories and files. |
| When does bucketing eliminate shuffle? | When recognized compatible distribution satisfies plan requirements. |
| Does compaction change execution partition count? | It changes storage files; scan planner determines execution partitions. |
| Why is a Python UDF expensive? | Cross-language data exchange, Python execution and reduced optimizer visibility. |
| Does Arrow mean no copying? | No, conversion and allocation can still occur. |
| Can Arrow make toPandas safe for huge tables? | No, the full result still reaches driver-side memory. |
| mapPartitions vs map? | Partition iterator vs individual records; setup can be amortized. |
| Why reduceByKey instead of groupByKey? | Local reduction lowers data sent for mergeable aggregates. |
| How do you calculate distributed average? | Merge sums and counts, then divide. |
| Why can collect_list OOM? | Aggregate state can grow with all values in a group. |
| Exchange reuse vs caching? | Reuse shares eligible exchange work within a plan; caching materializes reusable data. |
| PushedFilters means all filtering happened in storage? | No, residual filtering may still be needed. |
| How to verify optimization? | Compare executed physical plans, stage metrics and correct equivalent outputs. |

## Practical checklist

- [ ] Build partitioned fact and filtered dimension tables; inspect DPP.
- [ ] Compare static pruning, DPP and pushed predicates.
- [ ] Profile hash, round-robin and range partition distributions.
- [ ] Write partitioned output and count physical files.
- [ ] Create disposable bucketed tables and inspect exchanges.
- [ ] Compact small files safely and validate equivalent data.
- [ ] Calculate shuffle partitions, task waves and output file targets independently.
- [ ] Compare built-in, scalar and Pandas UDFs using a result-dependent action.
- [ ] Inspect Arrow batch behavior on wide data in a bounded test.
- [ ] Compare RDD map, flatMap and mapPartitions.
- [ ] Verify groupByKey, reduceByKey and weighted average results.
- [ ] Inspect partial/final aggregation and exchange reuse.
- [ ] Diagnose the integrated case study in under three minutes.

## Devil's advocate / top-tier engineering

Optimization is conditional. DPP adds work to discover keys; bucketing imposes layout maintenance; repartition introduces shuffle; Arrow can increase batch memory; caching competes for resources. Every optimization should have a hypothesis, observed evidence, correctness check and cost comparison. Prefer changes with repeatable benefits on representative data rather than configuration folklore.

## Official references

- [Spark 3.5.6 configuration](https://spark.apache.org/docs/3.5.6/configuration.html)
- [SQL performance tuning](https://spark.apache.org/docs/3.5.6/sql-performance-tuning.html)
- [Parquet data source](https://spark.apache.org/docs/3.5.6/sql-data-sources-parquet.html)
- [Generic load/save and bucketing](https://spark.apache.org/docs/3.5.6/sql-data-sources-load-save-functions.html)
- [Arrow and Pandas in PySpark](https://spark.apache.org/docs/3.5.6/api/python/user_guide/sql/arrow_pandas.html)
- [RDD programming guide](https://spark.apache.org/docs/3.5.6/rdd-programming-guide.html)
- [RDD reduceByKey](https://spark.apache.org/docs/3.5.6/api/python/reference/api/pyspark.RDD.reduceByKey.html)
- [PySpark API reference](https://spark.apache.org/docs/3.5.6/api/python/reference/index.html)

Verification scope: versioned documentation consulted, examples reviewed conceptually, no Spark runtime or live cluster benchmarks performed. Restore session settings between experiments and use a disposable catalog/filesystem.
