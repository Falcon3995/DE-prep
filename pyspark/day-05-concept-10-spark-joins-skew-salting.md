# Day 5 — Concept 10: Spark Join Strategies, Data Skew & Salting

**Senior Azure Data Engineer — Interview Notes**  
**Status:** Completed · **Quiz score:** 9.5/10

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
