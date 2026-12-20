# Day 5 — Concept 10: Spark Join Strategies, Data Skew & Salting

**Senior Azure Data Engineer — Interview Notes**  
**Status:** Completed · **Quiz score:** 9.5/10


# PySpark Join Strategies — Interview and Production Guide

# PySpark: Hashing, Shuffling and Hash Shuffling

A simple-English reference for Data Engineer interviews and Spark troubleshooting.

## 1. Hashing — calculate a destination

Hashing converts a value into a number using a mathematical function. The same input, data type and hash function produce the same hash value. Different inputs can produce the same hash value or destination partition.

Imagine three partitions and these illustrative hash values:

| Customer ID | Hash | Remainder after dividing by 3 | Destination |
|---|---:|---:|---|
| A | 125 | 2 | P2 |
| B | 246 | 0 | P0 |
| C | 369 | 0 | P0 |
| D | 482 | 2 | P2 |
| E | 515 | 2 | P2 |
| A | 125 | 2 | P2 |

Conceptually, Spark SQL calculates `partition_id = pmod(hash(key), number_of_partitions)` for hash partitioning. Positive modulo keeps the partition ID nonnegative even when the hash is negative. The sample hash numbers above are invented for teaching; they are not Spark's actual hash outputs.

Hashing alone does not move any records.

## 2. Shuffling — move records

Shuffling redistributes records across partitions, possibly across executors and machines. Spark writes shuffle output on the producing side, and downstream tasks fetch the blocks intended for their partitions.

```text
Before shuffle             One possible distribution after shuffle
P0: A B C                  P0: A C B
P1: B A D       --->       P1: D A C
P2: C D A                  P2: B A D
```

```python
df_balanced = df.repartition(3)
```

For a DataFrame, `repartition(3)` without partitioning columns uses round-robin partitioning. It approximately balances row counts, not necessarily bytes or processing cost.

Shuffle costs can include network transfer, serialization, CPU usage, memory pressure, and disk I/O. Local shuffle reads need not cross the network.

## 3. Hash shuffling by ID — calculate and move

```python
df_by_customer = df.repartition(3, "customer_id")
```

Spark computes a destination partition from each customer ID, then redistributes rows to those destinations.

```text
Before                      After (illustrative destinations)
P0: A B C                   P0: A A A
P1: B A D       --->        P1: B B D D
P2: C D A                   P2: C C
```

All records for a given ID go to the same output partition. Different IDs can share a partition. Some partitions may be empty. Hash partitioning does not sort rows or guarantee balanced partition sizes.

The example preserves all nine input rows. Its partition assignments are illustrative and independent of the example hash values in section 1.

## 4. Why hash shuffle helps joins

Transactions:

| customer_id | amount |
|---|---:|
| A | 100 |
| B | 200 |
| C | 300 |
| A | 400 |

Customers:

| customer_id | name |
|---|---|
| A | Ravi |
| B | Ram |
| C | Krishna |

```python
result = transactions.join(customers, "customer_id", "inner")
```

If Spark chooses a shuffle-based join and the inputs are not already suitably partitioned, it redistributes both inputs using compatible partitioning on the join key.

```text
Transactions                  Customers
       |                          |
       +--- Hash shuffle by ID ---+
                   |
   +---------------+---------------+
   |               |               |
Partition 0     Partition 1     Partition 2
A: 100, 400     B: 200          C: 300
A: Ravi         B: Ram          C: Krishna
   |               |               |
Local join      Local join      Local join
```

The partition IDs above are illustrative. Matching keys from both inputs reach corresponding partition pairs, so each join task can work independently. A partition pair is a logical unit of work, not a permanently assigned executor.

Output:

| customer_id | amount | name |
|---|---:|---|
| A | 100 | Ravi |
| A | 400 | Ravi |
| B | 200 | Ram |
| C | 300 | Krishna |

## 5. How hash shuffling creates skew

Suppose 10 million transactions have this distribution:

| Customer | Rows |
|---|---:|
| A | 8,000,000 |
| B | 1,000,000 |
| C | 1,000,000 |

Possible distribution after hash partitioning:

```text
P0  A  ################  8 million
P1  B  ##                1 million
P2  C  ##                1 million
```

All eight million A records land in one hash partition. Other keys could share that partition too. Increasing the number of partitions alone cannot split A across multiple partitions when partitioning by customer_id only.

This can create a 20 GB shuffle partition even if most other partitions are small. The hash function may be working correctly; the hot key is the source of the imbalance.

Potential fixes depend on the operation:

- Broadcast hash join when a suitable build side is small enough; avoids the large-side key shuffle.
- AQE skew-join optimization for eligible shuffle joins.
- Salting a hot key, with corresponding changes to both join inputs to preserve correctness.
- Round-robin repartitioning for independent downstream work that does not require grouping by the same key.

## 6. Hashing versus shuffling versus sorting

| Concept | Meaning |
|---|---|
| Hashing | Convert a value into a hash number |
| Shuffling | Redistribute data across partitions |
| Hash shuffling | Redistribute according to the hash of a key |
| Sorting | Arrange records in order |
| Round-robin repartition | Distribute rows approximately evenly |
| Hash repartition | Place matching keys in the same partition |

## 7. Real-life analogy

Imagine a postal delivery company:

- Hashing: calculate the destination warehouse from the postal code.
- Shuffling: trucks transport packages to the warehouses.
- Hash shuffling: send packages according to their calculated destination.
- Sorting: arrange packages inside each warehouse.
- Skew: one warehouse receives 80% of all packages.
- Salting: split an overloaded delivery zone into smaller subzones.

## 8. Connection to join strategies

| Join strategy | Main operations |
|---|---|
| Broadcast Hash Join | Broadcast build-side hash relation, then look up matches |
| Shuffle Hash Join | Hash shuffle, build local hash table, look up matches |
| Sort Merge Join | Hash shuffle, sort each partition, merge matching keys |
| Broadcast Nested Loop Join | Broadcast one side, evaluate record pairs |
| Cartesian Product | Pair input partitions, evaluate record pairs |

Existing compatible partitioning or ordering may eliminate some shuffle or sort steps. AQE may also change an eligible strategy during execution.

**Important distinction:** hashing to choose a partition is different from hashing to build a lookup table. The former decides where a row goes; the latter helps find matching rows efficiently within a join task.

## 9. PySpark practice lab

Run in an existing Spark session:

```python
from pyspark.sql import functions as F

transactions = spark.createDataFrame([
    ("A", 100), ("B", 200), ("C", 300), ("A", 400),
    ("A", 500), ("B", 600), ("D", 700), ("C", 800),
    ("D", 900)
], ["customer_id", "amount"])

customers = spark.createDataFrame([
    ("A", "Ravi"), ("B", "Ram"), ("C", "Krishna"), ("D", "Priya")
], ["customer_id", "name"])

# Inspect hash values and their calculated destinations.
transactions.select(
    "customer_id", "amount",
    F.hash("customer_id").alias("hash_value"),
    F.pmod(F.hash("customer_id"), F.lit(3)).alias("expected_partition")
).show()

# Compare round-robin and hash partitioning.
for label, data in [
    ("Round robin", transactions.repartition(3)),
    ("Hash", transactions.repartition(3, "customer_id"))
]:
    print(label)
    data.select(
        F.spark_partition_id().alias("pid"), "customer_id", "amount"
    ).orderBy("pid", "customer_id").show()
    data.explain("formatted")

# Inspect partition sizes by row count.
transactions.repartition(3, "customer_id").groupBy(
    F.spark_partition_id().alias("pid")
).count().orderBy("pid").show()

# Compare join plans.
transactions.hint("MERGE").join(customers, "customer_id").explain("formatted")
transactions.join(F.broadcast(customers), "customer_id").explain("formatted")
```

Look for `Exchange RoundRobinPartitioning`, `Exchange hashpartitioning`, `SortMergeJoin`, `BroadcastExchange`, and `BroadcastHashJoin`. Exact output varies with Spark version, settings, optimizer decisions and AQE. A partition ID is not an executor ID.

## 10. Interview questions

**Is hashing the same as shuffling?** No. Hashing calculates a number; shuffling redistributes records.

**Why does Spark hash shuffle before some joins?** To co-locate matching keys from both inputs in corresponding partitions.

**Does hash partitioning guarantee balanced data?** No. Hot keys, hash collisions and variable row sizes can create imbalance.

**Does a broadcast hash join use hashing?** Yes, for hash-table lookup. It generally avoids a key-based shuffle of the streamed side for the join itself.

**Does increasing partitions fix hot-key skew?** No, not when partitioning by that same key alone.

**Is sorting required after every hash shuffle?** No. Shuffle Hash Join does not require sorting; Sort Merge Join requires compatible ordering.

## 11. Production troubleshooting — top 1% approach

1. Inspect `df.explain("formatted")` and find the Exchange operators.
2. In Spark UI, compare maximum and median task durations, shuffle read/write sizes, and spill.
3. Check row distribution and key frequency; remember that row count is not byte size.
4. Identify whether the imbalance originated in input data, a transformation, or a join shuffle.
5. Choose the smallest effective intervention: broadcast, AQE, salting, repartitioning, or source redesign.
6. Benchmark against the original job and verify output correctness.

**Devil's advocate:** A shuffle may be essential for correctness, and adding an extra repartition can make a job slower. A broadcast join can avoid a shuffle but cannot eliminate existing input skew or excessive many-to-many join output. Always diagnose the actual bottleneck.

## Quick memory aid

- **Hashing = Calculate**
- **Shuffling = Move**
- **Hash shuffling = Calculate + Move**
- **Sorting = Arrange**

## References and scope

- [PySpark DataFrame.repartition](https://spark.apache.org/docs/3.5.6/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.repartition.html)
- [Spark SQL performance tuning](https://spark.apache.org/docs/3.5.6/sql-performance-tuning.html)
- [Spark RDD programming guide — shuffle operations](https://spark.apache.org/docs/3.5.6/rdd-programming-guide.html#shuffle-operations)

This guide targets standard Spark 3.5 behavior. Examples and diagrams are illustrative; the practice code has not been runtime-tested in this session.


## 1. Join types versus join strategies

A join **type** determines which rows are returned (inner, left outer, right outer, full outer, left semi, left anti, cross). A join **strategy** determines how Spark executes the operation physically.

| Strategy | Join condition | Join shuffle usually needed? | Sort needed? | Typical use |
|---|---|---|---|---|
| Broadcast Hash Join (BHJ) | Equality | No | No | Large fact table, small dimension |
| Shuffled Hash Join (SHJ) | Equality | Yes | No | Build-side partitions fit in memory |
| Sort Merge Join (SMJ) | Equality on sortable keys | Yes | Yes | Large tables |
| Broadcast Nested Loop Join (BNLJ) | Arbitrary | No key shuffle | No | Small table, non-equality condition |
| Cartesian Product / Shuffle-and-Replicate NL | Inner-like, arbitrary | Partition pairing and replication | No | Cross joins, non-equality joins |

Existing partitioning and ordering can eliminate exchanges or sorts. Upstream operations can still require shuffles even when the join itself does not.

## 2. Broadcast Hash Join (BHJ)

Example: transactions = 100 GiB; customers = 5 MiB.

```text
                  Customers (5 MiB)
                          |
                       Broadcast
                /         |         \
          Executor 1  Executor 2  Executor 3
          Hash table  Hash table  Hash table
               +           +           +
          Fact data   Fact data   Fact data
               |           |           |
            Local join  Local join  Local join
```

Execution:

1. Spark prepares a hashed relation from the build-side table.
2. The relation is broadcast to participating executors.
3. Each streamed-side task probes the local broadcast relation for matches.
4. Matching rows are emitted according to the join type.

```python
from pyspark.sql import functions as F

result = transactions.join(F.broadcast(customers), "customer_id", "inner")
result.explain("formatted")
```

Expected operators: `BroadcastHashJoin`, `BroadcastExchange`.

Advantages: avoids repartitioning the large side by join key; no join sorting; often excellent for fact-to-dimension joins. Risks: broadcast preparation and transfer cost, driver/executor memory pressure, timeout, inaccurate table statistics, duplicate-key output explosion.

Apache Spark 3.5 defaults to a 10 MiB automatic broadcast threshold. This is an estimate-based planning threshold, not a memory safety guarantee. An explicit hint can exceed the threshold but cannot override unsupported join semantics or runtime limitations.

```python
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 100 * 1024 * 1024)
# Disable automatic static broadcast selection:
# spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
```

For a left outer or left semi/anti BHJ, the right side is the build side; for a right outer BHJ, the left side is the build side. Inner joins can build either side. Full outer joins are not supported by BHJ.

## 3. Shuffled Hash Join (SHJ)

Example: transactions = 100 GiB; customers = 2 GiB; 200 shuffle partitions.

```text
Transactions                     Customers
     |                               |
Hash shuffle by ID             Hash shuffle by ID
     |                               |
   P0  P1 ... P199               P0  P1 ... P199
    |                            |
    +------ Matching pair -------+
                 |
      Build local customer hash table
                 |
      Probe with transaction records
```

With uniform byte distribution, the average partition sizes are approximately 512 MiB and 10.24 MiB respectively. Actual sizes and in-memory hash table sizes may be very different.

```python
result = transactions.join(customers.hint("SHUFFLE_HASH"), "customer_id", "inner")
result.explain("formatted")
```

Expected operators: `ShuffledHashJoin`, usually `Exchange hashpartitioning` on both inputs.

Execution: hash-partition both inputs by the join key, build a hash table from one partition of each corresponding pair, and probe it with rows from the other partition. No key sorting is required.

Advantages: no sorting; only local build-side partitions need hash tables. Risks: network and disk shuffle costs; large or skewed build partitions can exhaust memory. A small average partition size does not guarantee a safe maximum partition size.

## 4. Sort Merge Join (SMJ)

Example: transactions = 500 GiB; account history = 300 GiB.

```text
Transactions                 Account history
     |                             |
Hash shuffle by ID          Hash shuffle by ID
     |                             |
Sort within partitions      Sort within partitions
     |                             |
 [1, 3, 5, 8]                  [1, 2, 5, 9]
     +------------ Merge ----------+
                     |
                 Matches 1, 5
```

```python
result = transactions.hint("MERGE").join(account_history, "account_id", "inner")
result.explain("formatted")
```

Expected operators: `SortMergeJoin`, usually `Exchange` and `Sort`.

The three steps are shuffle, sort and merge. Corresponding sorted partitions are traversed to match keys, including all matching duplicate-key combinations. The sort and matching operations can spill to disk as needed; this does not mean memory is unlimited or that large duplicate groups are free.

Advantages: robust for large equi-joins; supports full outer equi-joins; no hash table for the entire build partition. Risks: shuffle, sorting, spill and skewed keys.

## 5. Broadcast Nested Loop Join (BNLJ)

Example: match employees to salary grades using a range predicate.

| Employee | Salary |
|---|---:|
| A | 45000 |
| B | 75000 |
| C | 110000 |

| Grade | Minimum | Maximum |
|---|---:|---:|
| Junior | 0 | 49999 |
| Mid | 50000 | 99999 |
| Senior | 100000 | 150000 |

```python
result = employees.join(
    F.broadcast(grades),
    (employees.salary >= grades.min_salary) &
    (employees.salary <= grades.max_salary),
    "inner"
)
```

Expected operator: `BroadcastNestedLoopJoin`.

Each streamed row is evaluated against broadcast-side rows. For a general inner non-equi join, N rows and M broadcast rows may require N × M comparisons. One million employees and 100 grades means up to 100 million comparisons. Some join types can short-circuit.

A join with both an equality condition and an additional range condition may still use a hash or sort merge join on the equality keys, with the range condition applied as a residual predicate.

## 6. Cartesian Product / Shuffle-and-Replicate Nested Loop Join

When an inner-like join lacks usable equality keys and broadcasting is unsuitable, Spark may choose `CartesianProduct`.

```text
           B0       B1       B2
A0       A0×B0    A0×B1    A0×B2
A1       A1×B0    A1×B1    A1×B2
A2       A2×B0    A2×B1    A2×B2
```

Three partitions on each side produce nine partition pairs. This is not necessarily a conventional hash shuffle: partition pairs are evaluated and input partitions may be read repeatedly.

```python
result = df1.hint("SHUFFLE_REPLICATE_NL").join(
    df2, df1.amount > df2.threshold, "inner"
)

cross = df1.crossJoin(df2)
```

A cross join may instead use BNLJ if one side can be broadcast. A Cartesian join of 1 million rows with 10,000 rows can produce 10 billion rows. A non-equality filter may reduce the output but not necessarily the comparison cost.

## 7. How Catalyst selects a strategy

Simplified decision tree (not a complete reproduction of Catalyst):

```text
Usable equality keys?
├── Yes
│   ├── Suitable broadcast side and supported join type → BHJ
│   ├── Local hash build feasible and preferred → SHJ
│   ├── Sortable keys and supported join type → SMJ
│   └── Other eligible strategy / fallback
└── No
    ├── Suitable broadcast side → BNLJ
    ├── Inner-like join → Cartesian product candidate
    └── Other join types → BNLJ fallback where necessary
```

Selection depends on join type, key data types, estimated statistics, hints, existing partitioning, configuration and runtime AQE statistics. Spark may fall back to a nested-loop strategy even when automatic broadcast thresholds are exceeded.

## 8. Important configuration settings

Apache Spark 3.5.6 defaults (managed platforms may override these):

| Configuration | Default |
|---|---|
| `spark.sql.autoBroadcastJoinThreshold` | 10 MiB |
| `spark.sql.shuffle.partitions` | 200 |
| `spark.sql.join.preferSortMergeJoin` | true |
| `spark.sql.broadcastTimeout` | 300 seconds |
| `spark.sql.adaptive.enabled` | true |
| `spark.sql.adaptive.skewJoin.enabled` | true |
| `spark.sql.adaptive.skewJoin.skewedPartitionFactor` | 5 |
| `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes` | 256 MiB |
| `spark.sql.adaptive.advisoryPartitionSizeInBytes` | 64 MiB |
| `spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold` | 0 bytes |

The 256 MiB skew threshold is not a universal maximum partition size. AQE typically identifies skew when a partition exceeds both the configured absolute threshold and the median partition size multiplied by the configured factor.

## 9. Adaptive Query Execution (AQE)

```python
active_customers = customers.filter("status = 'ACTIVE'")
result = transactions.join(active_customers, "customer_id")
```

```text
Initial estimate: 5 GiB → SortMergeJoin
                        |
                 Runtime statistics
                        |
Actual build side: 5 MiB → possible BroadcastHashJoin
```

AQE can convert eligible SMJ plans into BHJ or SHJ, coalesce post-shuffle partitions, and split qualifying skewed join partitions while replicating corresponding data where needed. Some shuffle work may already have occurred before a strategy conversion.

## 10. Join strategies and skew

Suppose customer A accounts for 70 million transactions and all other customers account for 30 million combined.

| Strategy | Effect on skew |
|---|---|
| BHJ | Avoids introducing a large-side join-key shuffle |
| SHJ | Hot keys can overload individual partitions and hash tables |
| SMJ | Hot keys can overload individual shuffle partitions |
| BNLJ | Avoids key shuffle, but may require many comparisons |
| Cartesian | Can amplify workload and output dramatically |

BHJ does not fix pre-existing physical input skew. It also cannot eliminate the legitimate output size of a many-to-many join. For one key with N left rows and M right rows, an inner equality join returns N × M matching rows.

Possible remedies: broadcast a genuinely small dimension, AQE skew join optimization, selective salting with correct matching-side replication, pre-aggregation where semantically valid, or redesigning the query. Ordinary round-robin repartitioning before a shuffle join does not permanently fix hot-key skew.

## 11. Reading physical plans

```python
result.explain("formatted")
result.explain("cost")
```

| Operator | Meaning |
|---|---|
| `BroadcastHashJoin` | Broadcast hash join |
| `ShuffledHashJoin` | Shuffled hash join |
| `SortMergeJoin` | Sort merge join |
| `BroadcastNestedLoopJoin` | Broadcast nested loop join |
| `CartesianProduct` | Cartesian partition pairing |
| `Exchange` | Redistribution, such as a hash shuffle |
| `BroadcastExchange` | Broadcast preparation |
| `Sort` | Sorting within partitions |
| `AdaptiveSparkPlan` | AQE-managed plan |

Illustrative plan:

```text
SortMergeJoin [customer_id], [customer_id], Inner
:- Sort [customer_id ASC]
:  +- Exchange hashpartitioning(customer_id, 200)
:     +- Scan Transactions
+- Sort [customer_id ASC]
   +- Exchange hashpartitioning(customer_id, 200)
      +- Scan Customers
```

Inspect the executed query in Spark UI to see the final adaptive plan. An explain before execution may show only the initial plan. A `count()` action can prune columns and execute a different plan from a production write, so use a representative action for performance comparisons.

## 12. Join hints

```python
df.hint("BROADCAST")
df.hint("MERGE")
df.hint("SHUFFLE_HASH")
df.hint("SHUFFLE_REPLICATE_NL")
```

Priority when conflicting strategy hints are supplied:

```text
BROADCAST > MERGE > SHUFFLE_HASH > SHUFFLE_REPLICATE_NL
```

Hints are not unconditional guarantees. Spark can reject unsupported strategies. Inspect the plan rather than assuming the hint worked.

## 13. Interview scenarios

| Left table | Right table | Condition | Candidate strategy |
|---|---|---|---|
| 100 GiB | 5 MiB | Equality | BHJ |
| 100 GiB | 2 GiB | Equality | SHJ or SMJ |
| 500 GiB | 300 GiB | Equality | SMJ |
| 1 TiB | 5 MiB | Skewed equality key | BHJ |
| 100 GiB | 5 MiB | Range | BNLJ |
| 100 GiB | 100 GiB | Non-equality | Query redesign; Cartesian candidate |
| 100 GiB | 100 GiB | Full outer equality | SMJ or SHJ |

These are illustrative candidates, not guaranteed physical plans.

### Common interview questions

**Why is BHJ generally fast?** It avoids the key-based shuffle of the large side and uses hash lookups instead of sorting.

**Why not broadcast every table?** Broadcast preparation and replicated hash relations require driver and executor resources; excessive broadcasts can fail or slow execution.

**What is the difference between BHJ and SHJ?** BHJ broadcasts an entire build relation; SHJ builds a local hash table for each matching partition pair after repartitioning.

**Why is SMJ suitable for large tables?** It uses sorted partition streams instead of requiring an entire partition-sized hash table, and sorting can spill.

**Does increasing shuffle partitions fix one hot key?** No. All rows with the same unsalted key normally hash to one partition; AQE splitting or other techniques are needed.

**Can a non-equi join use BHJ?** A purely non-equality join cannot use normal equi-key BHJ. A join combining equality keys with additional inequalities may use BHJ on its equality keys.

**Can AQE change a join strategy?** Yes, eligible SMJ plans may become BHJ or SHJ based on runtime statistics.

## 14. Reproducible practice exercise

Run in a disposable Spark session. This example is designed to demonstrate operators, not realistic performance.

```python
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("JoinStrategiesLab").getOrCreate()
spark.conf.set("spark.sql.shuffle.partitions", 8)
spark.conf.set("spark.sql.adaptive.enabled", "false")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)

fact = spark.range(100_000).select(
    F.col("id").alias("transaction_id"),
    (F.col("id") % 1000).alias("customer_id")
)
dim = spark.range(1000).select(F.col("id").alias("customer_id"))

plans = {
    "BHJ": fact.join(F.broadcast(dim), "customer_id"),
    "SHJ": fact.join(dim.hint("SHUFFLE_HASH"), "customer_id"),
    "SMJ": fact.hint("MERGE").join(dim, "customer_id"),
    "BNLJ": fact.limit(100).join(
        F.broadcast(dim), fact.customer_id > dim.customer_id
    ),
    "Cartesian": fact.limit(100).hint("SHUFFLE_REPLICATE_NL").crossJoin(dim)
}

for name, query in plans.items():
    print(f"\n--- {name} ---")
    query.explain("formatted")
```

Inspect the physical operators, then re-enable AQE and compare plans. The examples have not been runtime-tested; exact plans vary with Spark versions and optimizer settings.

## 15. Production troubleshooting — top 1% approach

1. Confirm join semantics, cardinality and equality keys.
2. Filter early and project only necessary columns.
3. Inspect table statistics and frequent keys, including null-safe equality behavior.
4. Estimate output cardinality before joining large duplicate-key datasets.
5. Evaluate broadcast memory requirements and per-partition build sizes.
6. Use AQE and examine the final plan in Spark UI.
7. Compare maximum versus median task duration, shuffle reads, spill and peak execution memory.
8. Address skew with the least expensive semantically correct solution.
9. Benchmark representative workloads, including actual output writes.
10. Validate row counts and correctness before deploying changes.

**Devil's advocate:** A forced broadcast is not always faster; a well-partitioned SMJ can be more reliable for large data. Hints may hide bad statistics or introduce memory failures. Optimize based on measured execution, not table size alone.

## 16. Memory trick

- BHJ: Broadcast → Hash → Lookup.
- SHJ: Shuffle → Hash → Lookup.
- SMJ: Shuffle → Sort → Merge.
- BNLJ: Broadcast → Compare pairs.
- Cartesian: Pair partitions → Compare pairs.

## References

- [Apache Spark 3.5.6 SQL Performance Tuning](https://spark.apache.org/docs/3.5.6/sql-performance-tuning.html)
- [Apache Spark 3.5.6 Configuration](https://spark.apache.org/docs/3.5.6/configuration.html)
- [Apache Spark 3.5.6 SQL Hints](https://spark.apache.org/docs/3.5.6/sql-ref-syntax-qry-select-hints.html)
- [Apache Spark 3.5.6 Catalyst join selection source](https://github.com/apache/spark/blob/v3.5.6/sql/core/src/main/scala/org/apache/spark/sql/execution/SparkStrategies.scala)

Scope: Apache Spark 3.5.6. Examples are illustrative, not runtime-verified benchmarks. References are provided for further verification.


## 1. Why distributed joins are expensive

Matching keys may initially reside on different executors. Spark must either move a small join side to where the large side is processed, or redistribute data so matching keys are colocated. The strategy affects network traffic, sorting, memory use, shuffle spill, and runtime.

## 2. Broadcast Hash Join (BHJ)

**Best candidate:** One side is sufficiently small and the join type supports broadcasting it.

```python
from pyspark.sql.functions import broadcast

result = orders.join(broadcast(customers), "customer_id", "inner")
```

Example: **800 GB orders + 4 MB customers**. Spark broadcasts the small side to executors, builds a hash lookup, and probes it while processing partitions of the large side. The large side typically avoids a shuffle specifically for this join.

```text
Small customers table
        ↓ broadcast
Executors each access the small lookup
        +
Local orders partitions
        ↓
BroadcastHashJoin
```

**Do not force broadcast blindly.** Broadcasting a large side can cause excessive network traffic, memory pressure, timeouts, or failure. A traditional Spark automatic broadcast threshold is **10 MB**, but effective settings and decisions depend on the runtime, statistics, and join type.

## 3. Sort-Merge Join (SMJ)

**Common candidate:** Both equi-join inputs are large and cannot reasonably be broadcast.

Example: **900 GB orders + 700 GB payments**.

```text
Orders                      Payments
   ↓                           ↓
SHUFFLE by join key       SHUFFLE by join key
   ↓                           ↓
SORT within partitions    SORT within partitions
   └──────── MERGE JOIN ───────┘
```

**Critical order: SHUFFLE → SORT → MERGE.** The quiz correction was that sorting does *not* generally precede the shuffle in this strategy. If compatible distribution/order already exists, Spark may be able to avoid some exchanges or sorts.

SMJ costs can include network shuffle, sorting, disk spill, and memory pressure. It can still be the right choice for two large datasets. Other strategies (such as shuffled hash joins) also exist.

## 4. How to inspect the strategy

```python
result.explain("formatted")
```

Typical physical-plan indicators:

```text
BroadcastHashJoin
  BroadcastExchange
```

or:

```text
SortMergeJoin
  Sort
    Exchange hashpartitioning(customer_id, ...)
  Sort
    Exchange hashpartitioning(customer_id, ...)
```

`Exchange` generally signals redistribution/shuffle. Use the Spark UI to examine stage durations, shuffle read/write, spill, and straggler tasks.

## 5. Join skew and hot keys

If `customer_id = C999` occurs in 40% of rows, hash partitioning by `customer_id` routes those rows to the same destination partition on a given join side.

```text
300 join tasks
299 tasks → ~3 minutes, ~500 MB shuffle read each
  1 task → 47 minutes, 120 GB shuffle read
```

This strongly suggests **data skew**. Adding executors alone does not divide a single oversized task. Likewise:

```python
orders.repartition(1000, "customer_id")
```

**does not automatically split a hot key**, because the identical key still hashes to one destination.

Investigate key frequencies, task size disparities, the physical plan, and whether AQE skew handling is effective.

## 6. Salting: splitting a hot key

Salting introduces an extra value so one original key can be processed through several join-key combinations:

```text
C999 → (C999,0), (C999,1), (C999,2), ...
```

**Both sides must have compatible salted join keys.** In a skewed fact-to-smaller-dimension join, assign one salt bucket to each fact row and replicate the matching dimension row across buckets.

Illustrative PySpark example (three buckets):

```python
from pyspark.sql import functions as F

orders_salted = orders.withColumn(
    "salt", (F.rand() * 3).cast("int")
)

customers_salted = customers.withColumn(
    "salt", F.explode(F.array(F.lit(0), F.lit(1), F.lit(2)))
)

result = orders_salted.join(
    customers_salted,
    ["customer_id", "salt"],
    "inner"
)
```

This demonstrates the technique, **not** a recommendation to salt every key or replicate an enormous table. In production, consider salting only identified hot keys and validate join correctness. If the smaller side is already tiny, broadcasting may be simpler.

**Costs:** Additional replicated data, shuffle, and complexity. Replicating a 200 GB table 10× could create ~2 TB of data.

## 7. AQE before manual salting

Adaptive Query Execution can use runtime shuffle statistics to adjust certain join decisions and, where supported, split skewed shuffle partitions. Before manual salting:

1. Inspect Spark UI and physical plan.
2. Identify skewed keys and check join cardinality.
3. Check whether AQE skew handling is enabled/effective.
4. Consider early filters, pre-aggregation, or broadcasting a suitable small side.
5. Use selective salting only when justified.

## 8. Many-to-many explosion

Even a perfectly optimized join cannot make an intrinsically huge result small. If one key has **1 million** matches on each side, an unrestricted equi-join may generate **1 trillion** pairs. Check business requirements, deduplication, filtering, and aggregation before tuning infrastructure.

## 9. Join troubleshooting checklist

| Check | Why |
|---|---|
| One side genuinely small? | Broadcast candidate |
| Actual physical join strategy? | Confirm with `explain()` |
| Large shuffle read/write? | Network and disk costs |
| Few very slow tasks? | Possible skew |
| Hot join keys? | Hash partition concentration |
| Unnecessary columns/rows? | Avoid moving extra data |
| AQE effective? | Runtime skew mitigation |
| Output cardinality unexpectedly high? | Many-to-many explosion |
| Broadcast side too large? | Memory/timeout risk |

## 10. Interview-ready answers

**Broadcast Hash Join:** “When one side is small enough, Spark can broadcast it to executors for hash-based matching, typically avoiding a shuffle of the large side for the join.”

**Sort-Merge Join:** “For two large equi-join inputs, Spark commonly shuffles by join key, sorts within partitions, and merges matching records. The costs are shuffle, sorting, and possible spill.”

**Detect skew:** “Look for one or a few tasks with far larger shuffle reads and runtimes than the rest; then inspect join-key frequencies and the physical plan.”

**Fix skew:** “Investigate AQE, join strategy, filtering/pre-aggregation, and possible broadcast first. If a hot key still dominates, consider selective salting with compatible keys on both sides.”

## 11. Completed quiz — answers and correction

**A. Orders 800 GB, Customers 4 MB. Which join?**  
**Answer:** Broadcast Hash Join. The customers side is small enough to be a good broadcast candidate.

**B. Orders 900 GB, Payments 700 GB. Which join and expensive operations?**  
**Answer:** Sort-Merge Join is common. **Correction:** The typical sequence is **shuffle → sort → merge**, not “shuffle after sorting.”

**C. 299 tasks finish in 3 minutes, one in 47 minutes with 120 GB shuffle read. Diagnosis?**  
**Answer:** Strong indication of data skew. Hash-partitioned hot keys concentrate in one partition; more executors alone do not split that task.

**D. Does `repartition(1000, "customer_id")` split hot key C999?**  
**Answer:** No. Same key hashes to the same destination. Salting can introduce multiple key/bucket combinations, with compatible salts on both sides of the join.

**Score: 9.5/10.** The only correction was the Sort-Merge Join operation order.

---

**Day 5 progress: 10/12 concepts completed.**  
**Next:** Concept 11 — AQE, predicate pushdown, partition pruning, and UDF optimization.
