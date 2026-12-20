# Apache Spark Data Skew — PySpark Reference & Interview Guide

**Scope:** Spark SQL / PySpark DataFrames, with configuration defaults referenced to Apache Spark 3.5.6. Examples use hypothetical workloads unless explicitly described as reproducible. Actual partition IDs, row distributions, physical plans and performance depend on the runtime and data.

## 1. What is skew?

Skew is an uneven distribution of data or work across parallel tasks. A stage typically cannot complete until its slowest required task completes.

| Category | What is uneven? | Example |
|---|---|---|
| Physical partition skew | Rows or bytes per partition | One partition contains 20 GiB, others 256 MiB |
| Logical key skew | Frequency or weight of keys | 70% of transactions belong to one customer |
| Computational skew | CPU, memory or I/O work per task | Equal row counts but one task takes 20 minutes |
| Output skew | Result rows or bytes generated | A many-to-many join produces billions of matches for one key |

These categories overlap. A hot key can cause both physical shuffle skew and computational skew. A single large partition is a sign of imbalance, not proof of its root cause. A slow task alone is not proof of data skew: executor contention, garbage collection, slow disks or network problems can also cause stragglers.

## 2. Why can a partition grow beyond 256 MB?

Spark has no universal hard maximum partition size. File splits, shuffle partitions, and AQE partition targets are different concepts.

| Configuration | Spark 3.5.6 default | Meaning |
|---|---:|---|
| `spark.sql.files.maxPartitionBytes` | 128 MiB | Target maximum bytes packed into a file-reading partition; not a universal hard cap |
| `spark.sql.shuffle.partitions` | 200 | Default shuffle partition count for operations such as joins and aggregations |
| `spark.sql.adaptive.advisoryPartitionSizeInBytes` | 64 MiB | Advisory target for applicable AQE partition optimizations |
| `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes` | 256 MiB | Absolute threshold for AQE skew-join detection |
| `spark.sql.adaptive.skewJoin.skewedPartitionFactor` | 5.0 | Relative threshold: partition must also exceed 5 times the median size |

For example, a shuffle partition of 20 GiB with median shuffle partition size of 256 MiB exceeds both default AQE skew detection thresholds. Whether Spark actually splits it depends on the join plan and whether AQE's skew optimization is applicable.

A 128 MiB compressed input split can also expand into much more data in memory, especially after decoding or `explode()`. Compare like-for-like metrics: input bytes, shuffle bytes, in-memory sizes and output bytes are not interchangeable.

## 3. How repartition works

```python
from pyspark.sql import functions as F

balanced = df.repartition(4)                 # Round-robin distribution
by_key = df.repartition(4, "customer_id")    # Hash partitioning by key
```

```text
Before repartition(4):         After repartition(4):
P0  20 GiB  ################    P0  ~6 GiB  #####
P1   2 GiB  ##                  P1  ~6 GiB  #####
P2   1 GiB  #                   P2  ~6 GiB  #####
P3   1 GiB  #                   P3  ~6 GiB  #####
                     SHUFFLE -->
```

Round-robin repartitioning redistributes rows, not exactly equal numbers of bytes. The example assumes rows are similarly sized. Repartitioning normally introduces a shuffle (an Exchange in the physical plan), with serialization, network and potentially disk costs. The original large task must still read and redistribute its records; the improvement is in subsequent processing. Spark is lazy: the shuffle is executed when an action requires it.

By contrast, hash repartitioning by a key keeps identical keys together. Increasing partition count does not split a single hot key.

## 4. Different causes of skew

### 4.1 Filter skew — uneven selectivity

A filter removes different proportions of rows from existing partitions without automatically balancing them.

| Partition | Before filter | After filter | After repartition(4), ideal |
|---|---:|---:|---:|
| P0 | 1,000,000 | 900,000 | 300,000 |
| P1 | 1,000,000 | 100,000 | 300,000 |
| P2 | 1,000,000 | 50,000 | 300,000 |
| P3 | 1,000,000 | 150,000 | 300,000 |

```python
filtered = df.filter(F.col("status") == "SUCCESS")
balanced = filtered.repartition(4)
```

**Can repartition fix it?** Yes, for downstream work. Do not add it if the next operation already produces an appropriate balanced shuffle or the remaining work is trivial.

### 4.2 Explode / flatMap skew — uneven row expansion

Four partitions each have 100 customers, but their nested arrays contain different numbers of transactions.

```text
Before explode:  [100, 100, 100, 100] customers
After explode:   [100000, 2000, 3000, 3000] transactions
After shuffle:   [~27000, ~27000, ~27000, ~27000]
```

```python
expanded = df.withColumn("transaction", F.explode("transactions"))
balanced = expanded.repartition(4)
```

**Can repartition fix it?** Yes, after the expansion. It cannot eliminate the cost of expanding a giant array in its original task. For pathological arrays, consider restructuring the upstream data into smaller records.

### 4.3 Input skew — uneven source files or splits

Consider GZIP-compressed CSV files of 20, 2, 1 and 1 GiB. A single GZIP stream is ordinarily not splittable for parallel reading by Spark, so one task may be responsible for reading the large file. Source file grouping can vary.

```python
raw = spark.read.option("header", True).csv("/data/*.csv.gz")
balanced = raw.repartition(200)
```

**Can repartition fix it?** Yes, downstream only. The initial read remains constrained by source splits. Prefer manageable Parquet files and row groups, or multiple independently readable source files. Compressed file sizes do not determine the exact shuffled size.

### 4.4 Coalesce skew — merging unequal partitions

`coalesce(n)` normally reduces the number of partitions without a full shuffle. It can preserve or worsen existing imbalance.

```text
Original:             [8, 8, 2, 2, 1, 1, 1, 1] GiB
Possible coalesce(4): [16, 4, 2, 2] GiB
Ideal repartition(4): [6, 6, 6, 6] GiB
```

```python
smaller_partition_count = df.coalesce(4)
balanced = df.repartition(4)
```

**Can repartition fix it?** Yes, where data is divisible into rows. The coalesce distribution shown is hypothetical, not guaranteed. Coalesce remains useful when existing partitions are already balanced and a shuffle would be wasteful.

### 4.5 Union skew — combining datasets with different distributions

```python
combined = historical_df.unionByName(today_df)
balanced = combined.repartition(100)
```

Suppose the historical data contributes two 10 GiB partitions and today's data contributes two 100 MiB partitions. A typical union does not independently rebalance these inputs. If rows are similarly sized, 100 new partitions would average about 207 MiB each.

**Can repartition fix it?** Yes, for downstream processing. Check whether a later shuffle makes this extra shuffle redundant.

### 4.6 Variable-width row skew — unequal bytes despite equal counts

| Partition | Rows | Data size |
|---|---:|---:|
| P0 | 100,000 | 20 GiB |
| P1 | 100,000 | 1 GiB |
| P2 | 100,000 | 1 GiB |
| P3 | 100,000 | 1 GiB |

Common with nested arrays, JSON, XML, strings and binary payloads.

```python
balanced = df.repartition(100)
```

**Can repartition fix it?** Often partially, if many heavy rows can be scattered. Round-robin balances row counts, not bytes. A single giant row cannot be split by ordinary repartitioning. Project unnecessary columns early, normalize nested data and inspect serialized byte metrics.

### 4.7 Hash collision skew — distinct keys land together

Imagine eight equally frequent keys A through H. With only four hash partitions, a possible distribution is five keys in P0 and one key each in P1, P2 and P3.

```python
by_key = df.repartition(4, "customer_id")
more_buckets = df.repartition(100, "customer_id")
```

**Can repartition fix it?** More buckets can reduce collisions between distinct keys. It cannot split any individual key. A downstream exchange using a different partition count may change the distribution again.

### 4.8 Range partition skew — uneven ranges or repeated boundary values

```python
ranged = df.repartitionByRange(100, "transaction_date")
```

Range partitioning estimates boundaries using sampling. It does not simply create equal-width numeric ranges. Skew can remain when samples are unrepresentative or when many rows have the same boundary value.

**Can repartition fix it?** Round-robin may help if no range ordering is required. More accurate sampling or a suitable secondary key can help when range partitioning is needed. Adding a secondary key changes the partitioning contract. `repartitionByRange()` does not guarantee rows are sorted within each partition; use `sortWithinPartitions()` if needed.

### 4.9 Computational skew — unequal work per record

```text
P0: 100,000 rows, 20 minutes
P1: 100,000 rows,  1 minute
P2: 100,000 rows,  1 minute
P3: 100,000 rows,  1 minute
```

Examples: complex regular expressions, variable-length data parsing, expensive UDF branches, and per-record calculations of varying complexity.

```python
balanced = df.repartition(100)
# calculate_risk_udf is an application-defined UDF.
result = balanced.withColumn("risk_score", calculate_risk_udf("transaction"))
```

**Can repartition fix it?** Possibly, if expensive independent records can be spread before the computation. Inspect the physical plan to verify the exchange is before the costly operation. Prefer built-in SQL functions over Python UDFs when feasible. If a single record or a single required group dominates the workload, simple repartition will not solve it.

### 4.10 Join-key skew — one hot key

Transactions:

| Customer | Rows |
|---|---:|
| A | 7,000,000 |
| B | 1,000,000 |
| C | 1,000,000 |
| D | 1,000,000 |

```python
# This does NOT split customer A:
transactions.repartition(1000, "customer_id")

# This balances rows temporarily, but a subsequent shuffle join can recreate skew:
result = transactions.repartition(100).join(customers, "customer_id")
```

**Can repartition fix it?** Not independently. Choose a broadcast join when one side is sufficiently small, AQE skew-join optimization for eligible plans, or a correct salted join.

```python
# Only when customers is safe to broadcast:
result = transactions.join(F.broadcast(customers), "customer_id", "inner")
```

Broadcast avoids the fact-side key shuffle, but does not automatically correct existing input skew or excessive join output.

#### Targeted salted inner join

Split hot customer A across 16 logical buckets and replicate only matching dimension rows across those buckets. This example assumes non-null string customer IDs, an inner equi-join and matching key types. Duplicate dimension rows retain their normal join multiplicity.

```python
S = 16
hot_key = "A"

left = transactions.withColumn(
    "salt",
    F.when(F.col("customer_id") == hot_key,
           (F.rand(seed=42) * S).cast("int"))
     .otherwise(F.lit(0))
)

right = customers.withColumn(
    "salt",
    F.explode(F.when(F.col("customer_id") == hot_key,
                     F.sequence(F.lit(0), F.lit(S - 1)))
               .otherwise(F.array(F.lit(0))))
)

result = left.join(right, ["customer_id", "salt"], "inner").drop("salt")
```

A hot key with 7 million rows now has roughly 437,500 rows per salt bucket, assuming even random distribution. Hash collisions can still place multiple buckets in one physical partition. Set an appropriate shuffle partition count and validate output. Do not apply this exact recipe blindly to outer joins: replication can create extra unmatched rows. Avoid replicating a huge matching side without estimating its size.

### 4.11 Aggregation skew — hot groupBy key

```python
result = transactions.groupBy("customer_id").agg(F.sum("amount").alias("total"))
```

All final partial results for a customer must be combined. However, Spark often performs map-side partial aggregation for `sum`, `count`, `min` and `max`, so a hot group does not necessarily send every original row to one reducer. Inspect the actual plan before tuning.

If severe skew persists and the aggregation supports merging partial results:

```python
S = 16
salted = transactions.withColumn("salt", (F.rand(seed=42) * S).cast("int"))
partial = salted.groupBy("customer_id", "salt").agg(
    F.sum("amount").alias("partial_sum")
)
result = partial.groupBy("customer_id").agg(
    F.sum("partial_sum").alias("total")
)
```

For averages, merge sums and non-null counts rather than averaging partial averages. Exact distinct counts, medians and arbitrary UDFs need different strategies; do not blindly sum partial answers. Salting can be slower than native partial aggregation, and floating-point summation order can affect rounding.

### 4.12 NULL / default-value skew

Millions of rows may share `NULL`, empty strings, `UNKNOWN`, or `-1` as a key.

```python
# Profile missing/default keys before deciding how to handle them:
df.groupBy("customer_id").count().orderBy(F.desc("count")).show(20)
```

**Can repartition fix it?** Not if an operation groups the same value together. Filter or separate missing keys only if business semantics allow it. Standard equality joins do not match NULL to NULL; null-safe equality joins do. `groupBy` groups NULLs together. Outer joins must preserve appropriate unmatched rows. Treat meaningful default keys with targeted salting or other key-aware strategies.

### 4.13 Many-to-many join output skew — result explosion

If customer A appears 100,000 times on the left and 50,000 times on the right, a standard inner equi-join on that key can generate 5 billion matching pairs for A alone.

```python
left_counts = left_df.groupBy("customer_id").count().withColumnRenamed("count", "left_n")
right_counts = right_df.groupBy("customer_id").count().withColumnRenamed("count", "right_n")

risk = left_counts.join(right_counts, "customer_id", "inner").withColumn(
    "expected_pairs", F.col("left_n").cast("decimal(38,0)") * F.col("right_n")
)
risk.orderBy(F.desc("expected_pairs")).show(20)
```

**Can repartition fix it?** No, it cannot reduce the number of required output pairs. Confirm join grain, deduplicate only if legitimate, pre-aggregate if equivalent, or redesign the query. AQE or salting may spread necessary work but cannot remove genuine output cardinality.

### 4.14 Window skew — huge logical window group

```python
from pyspark.sql.window import Window
w = Window.partitionBy("customer_id").orderBy("transaction_time")
result = transactions.withColumn("rn", F.row_number().over(w))
```

One customer may have millions of rows. A window that requires all rows in that logical group may concentrate work in a single task and require sorting.

**Can repartition fix it?** Not by itself. Adding salt to the window key changes the window's meaning. Use a proven equivalent algorithm, a narrower business grouping, or pre-aggregation only where semantics allow. An unpartitioned global window can also force a single execution partition; replace it with a different algorithm if possible.

### 4.15 Output / write skew — imbalanced destination keys

```python
df.write.partitionBy("transaction_date").parquet("/output")
```

One date may have 90% of the data. Directory partitioning (`write.partitionBy`) is not the same as execution partitioning (`df.repartition`). Explicitly repartitioning by date alone can concentrate one hot date into a single task.

**Can repartition fix it?** Often, if multiple tasks may write independent files in the same destination directory. Round-robin or a suitable secondary distribution key can spread write work. Control file sizes and count; consider AQE with the SQL `REBALANCE` hint where appropriate. A max-records-per-file setting limits individual file row count, not necessarily task workload or bytes.

## 5. AQE: automatic skew-join optimization

```python
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
```

Spark can split qualifying skewed shuffle partitions for supported joins and replicate matching shuffle data where necessary. With the Spark 3.5.6 defaults, a partition must exceed BOTH the absolute 256 MiB threshold and five times the median partition size to be detected by the skew-join rule.

Example: median 100 MiB, largest partition 20 GiB. This qualifies by size. Actual splitting depends on the plan, available map-output blocks and optimizer constraints. A single massive shuffle block may limit how finely work can be split. AQE does not automatically solve arbitrary aggregation, window or source-file skew.

Inspect the executed adaptive plan and Spark UI instead of assuming the configuration alone fixed the problem.

## 6. Diagnosis playbook

### Step 1 — Locate the stage

In Spark UI, check the SQL, Stages and Executors tabs. Compare task duration (max versus median), input bytes/records, shuffle read/write, spill, GC time and failed/retried tasks. A single task with 20 GiB of shuffle read when peers read 256 MiB points toward shuffle skew. If input bytes are imbalanced instead, investigate the source.

### Step 2 — Inspect row distribution

```python
from pyspark.sql import functions as F

def check_partition_rows(df):
    (df.select(F.spark_partition_id().alias("pid"))
       .groupBy("pid").count()
       .orderBy(F.desc("count"))
       .show(100, truncate=False))

check_partition_rows(df)
```

This diagnostic triggers a job and reports nonempty partitions; it does not measure bytes or include empty partitions. Query optimization and AQE can affect the observed partitioning. For exact comparisons of a particular materialized intermediate, inspect the corresponding stage metrics.

### Step 3 — Profile the suspected key

```python
(df.groupBy("customer_id").count()
   .orderBy(F.desc("count"))
   .show(20, truncate=False))
```

A full key frequency profile can itself be expensive; use representative samples for exploratory diagnosis when appropriate, and verify important conclusions on full data.

### Step 4 — Inspect physical execution

```python
df.explain("formatted")
```

Look for `Exchange`, `RoundRobinPartitioning`, `hashpartitioning`, join type, partial/final aggregation and adaptive plan. Examine the executed plan after the actual action, since AQE can change the initial plan.

### Step 5 — Choose the smallest effective fix

```text
Skewed task
  |
  +-- Uneven input files? --> Improve source layout; repartition downstream if useful
  +-- Uneven rows after filter / explode / union? --> Round-robin repartition
  +-- Distinct keys collide? --> Increase hash partition count if appropriate
  +-- Hot join key? --> Broadcast (if safe), AQE, or targeted salting
  +-- Hot aggregation key? --> Inspect partial aggregate; consider two-stage salting
  +-- Window or many-to-many result explosion? --> Redesign while preserving semantics
  +-- Similar bytes but unequal runtime? --> Profile computation and executor health
```

### Step 6 — Validate against baseline

Use identical input, cluster settings and equivalent cache conditions. Compare end-to-end runtime, shuffle bytes, max/median task duration, spills, output counts and correctness. For joins and salted aggregation, also verify per-key totals and duplicate/null semantics. Do not report speedup using only the improved downstream stage while ignoring the extra shuffle.

## 7. Reproducible mini lab: filter-induced skew

Run this in a PySpark environment. The example is designed to produce the counts shown; it has not been executed as part of this guide.

```python
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("SkewLab").getOrCreate()

# Four source partitions, each with 100,000 consecutive IDs.
raw = spark.range(0, 400_000, 1, 4)

# Keep all rows in the first partition and just 1% in the others.
filtered = raw.filter((F.col("id") < 100_000) | ((F.col("id") % 100) == 0))
balanced = filtered.repartition(4)

# Inspect RDD partition sizes (classic PySpark, not Spark Connect).
def counts_by_partition(frame):
    return sorted(frame.rdd.mapPartitionsWithIndex(
        lambda pid, rows: [(pid, sum(1 for _ in rows))]
    ).collect())

print("Before:", counts_by_partition(raw))
print("Filtered:", counts_by_partition(filtered))
print("Balanced:", counts_by_partition(balanced))
balanced.explain("formatted")
```

Expected approximate output:

```text
Before:   [(0, 100000), (1, 100000), (2, 100000), (3, 100000)]
Filtered: [(0, 100000), (1, 1000), (2, 1000), (3, 1000)]
Balanced: [(0, ~25750), (1, ~25750), (2, ~25750), (3, ~25750)]
```

The diagnostic scans each DataFrame. It is for education, not a production benchmark.

## 8. Quick-reference comparison

| Skew source | Does ordinary repartition help? | Preferred first investigation |
|---|---|---|
| Filter | Yes, downstream | Selectivity by partition |
| Explode / flatMap | Yes, downstream | Array lengths / expansion ratio |
| Input files | Downstream only | File splits / compression |
| Coalesce | Yes | Existing partition sizes |
| Union | Yes | Input distribution differences |
| Variable-width rows | Partially | Bytes, not only counts |
| Hash collisions | Often, more hash buckets | Distinct keys per partition |
| Range boundaries | Sometimes | Key distribution and sampling |
| Computational skew | Sometimes | CPU/GC/I/O and per-record cost |
| Hot join key | No, not independently | Broadcast, AQE, targeted salt |
| Hot aggregation key | No, not independently | Partial aggregation / two-stage salt |
| NULL/default key | No, not independently | Business and join semantics |
| Many-to-many join | No, not for output volume | Join cardinality and grain |
| Window group | No, not independently | Equivalent window algorithm |
| Output/write skew | Often | Destination keys and file layout |

## 9. Interview questions and model answers

**Q: How can a single partition be 20 GB if the default is 256 MB?**

The 256 MiB AQE skew threshold is not a maximum. File-reading partition planning, shuffle distribution and in-memory expansion are separate. A hot hash key, an unsplittable source file or uneven row expansion can create very large partitions.

**Q: Does increasing `spark.sql.shuffle.partitions` fix skew?**

It can reduce collisions and average partition size. It cannot split a single hot key across hash partitions without changing the partitioning strategy or using a qualifying skew-aware optimization.

**Q: Why can repartition before a join be counterproductive?**

A round-robin exchange may be followed by another exchange that hashes data by join key and recreates the imbalance. You paid for an additional shuffle without solving the root problem.

**Q: What is the difference between repartition and coalesce?**

Repartition normally shuffles rows and can increase or decrease partition count. DataFrame coalesce typically reduces partition count without a full shuffle, but does not guarantee balance.

**Q: How do you fix skew in production?**

Locate the specific stage, compare task metrics, profile keys if necessary, inspect the executed plan, select a targeted fix and verify both correctness and end-to-end performance.

## 10. Devil's advocate / top-tier engineering approach

- Repartition is not free. A job with a single trivial downstream action can be slower after adding a shuffle.
- Equal row counts do not guarantee equal bytes or execution time.
- More partitions increase scheduling overhead and can produce excessive small files. Choose a count based on measured data, available task slots, memory and the workload; not a fixed universal partition size.
- Salting introduces replication, extra keys and possible extra shuffles. Verify join semantics and aggregation correctness before deployment.
- A slow task might be infrastructure-related. Do not treat every straggler as data skew.
- Prefer the minimal fix that preserves correctness and wins on a controlled end-to-end benchmark. Measure before and after.

**Golden rule:** Ordinary repartitioning balances divisible, independent rows; it does not remove logical requirements to process related records together or eliminate inherently large results.

## References

- Apache Spark 3.5.6 — [SQL performance tuning and AQE](https://spark.apache.org/docs/3.5.6/sql-performance-tuning.html)
- Apache Spark 3.5.6 — [DataFrame.repartition](https://spark.apache.org/docs/3.5.6/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.repartition.html)
- Apache Spark 3.5.6 — [DataFrame.coalesce](https://downloads.apache.org/spark/docs/3.5.6/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.coalesce.html)
- Apache Spark 3.5.6 — [DataFrame.repartitionByRange](https://spark.apache.org/docs/3.5.6/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.repartitionByRange.html)
- Apache Spark 3.5.6 — [Web UI](https://spark.apache.org/docs/3.5.6/web-ui.html)

Configuration defaults are version-specific; managed Spark distributions can override them. Verify your actual runtime with `spark.version` and `spark.conf.get(...)`.
