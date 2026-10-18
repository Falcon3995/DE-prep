# Day 5 — Concept 11: AQE & Spark Optimizations

**Senior Azure Data Engineer | Interview Preparation**  
**Result: 9.5/10 | Concept 11 of 12 completed**

## 1. Adaptive Query Execution (AQE)

AQE adjusts supported parts of a Spark physical plan **during execution**, using statistics collected at query-stage/shuffle boundaries. Catalyst's initial plan is based on information available before execution; AQE can adapt when runtime data differs from estimates.

```python
spark.conf.set("spark.sql.adaptive.enabled", "true")
print(spark.conf.get("spark.sql.adaptive.enabled"))
```

AQE's three headline capabilities:

1. **Coalesce post-shuffle partitions:** combine small partitions to reduce downstream scheduling overhead.
2. **Adapt join strategy:** potentially switch a sort-merge join to a broadcast hash join when runtime data shows one side is small enough.
3. **Optimize skewed joins:** split unusually large shuffle partitions for supported joins, reducing straggler tasks.

AQE cannot undo already completed shuffle work, remove legitimate join output, or solve every skew pattern. Check the Spark UI and executed adaptive plan rather than assuming it worked.

## 2. Shuffle Partition Coalescing

**Scenario:** 400 planned shuffle partitions, but only 6 GB after filtering.

```text
6 GB / 400 ≈ 15 MB per partition
Many small downstream tasks → scheduling overhead
AQE may combine adjacent shuffle partitions → fewer, larger tasks
```

This is different from explicitly calling `df.coalesce(n)`: AQE adapts the grouping of shuffle partitions based on observed statistics and configuration. It does not guarantee a particular number of partitions.

## 3. Runtime Join Strategy Changes

**Scenario:** Spark initially plans a sort-merge join, but one side becomes 3 MB after filtering.

```text
Initial: Sort-Merge Join → shuffle → sort → merge
Possible AQE adaptation: Broadcast Hash Join
```

Broadcasting the small side can avoid some downstream shuffle/sort work. A shuffle already executed before the adaptation cannot be undone. Actual conversion depends on join type, thresholds, configuration, and plan eligibility.

## 4. AQE Skew Optimization vs Manual Salting

**Scenario:** 299 tasks finish in 3 minutes; one task takes 47 minutes because a shuffle partition contains a hot key.

- **AQE:** for supported joins, Spark may split oversized shuffle partitions into smaller join tasks without modifying join keys.
- **Manual salting:** developer distributes hot-key rows over `(join_key, salt)` and replicates corresponding rows on the smaller side across matching salt values. This introduces extra work and should be used when justified.

Check AQE first. Neither method can eliminate a genuine many-to-many join explosion. If one key has 1 million rows on each side, an equality join may legitimately produce 1 trillion matching pairs.

## 5. Predicate Pushdown

A supported filter is passed toward the data source so its reader can avoid some unnecessary work.

```python
from pyspark.sql import functions as F
orders = spark.read.parquet('/data/orders')
filtered = orders.filter(F.col('amount') > 1000)
```

Parquet row-group statistics may permit skipping groups with `max(amount) <= 1000`. A pushed filter **does not guarantee** that only matching rows are physically read. Inspect `PushedFilters` and actual scan metrics.

## 6. Partition Pruning

If data is physically laid out as:

```text
/orders/year=2024/
/orders/year=2025/
/orders/year=2026/
```

then:

```python
filtered = orders.filter(F.col('year') == 2026)
```

can skip unrelated **storage partitions**. This is distinct from predicate pushdown inside files. A filter on `customer_id` alone generally cannot prune directories partitioned by `year`. Over-partitioning by high-cardinality fields can cause small-file problems.

## 7. Column Pruning

Columnar formats such as Parquet can read only required columns:

```python
selected = orders.select('customer_id', 'amount')
```

Inspect `ReadSchema` in the physical plan. Spark can sometimes prune columns even when an earlier transformation selected more than the final output needs; don't assume `select('*')` forces every column to be scanned.

## 8. Spark Built-in Functions vs Python UDFs

**Avoid a Python UDF for simple uppercase conversion:**

```python
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

@udf(StringType())
def convert_upper(name):
    return name.upper() if name is not None else None
```

**Prefer the Spark built-in expression:**

```python
from pyspark.sql import functions as F
result = df.withColumn('upper_name', F.upper(F.col('customer_name')))
```

Spark understands built-in expressions and can optimize their execution. Ordinary Python UDFs involve Python/JVM data-transfer and serialization overhead and offer less optimizer visibility. Pandas UDFs may be useful for genuinely custom vectorizable logic, but are not automatically faster than equivalent Spark built-ins.

**Terminology:** `F.upper()` is a **Spark built-in function**, not a Python built-in function.

## 9. End-to-End Production Example

```python
from pyspark.sql import functions as F

orders = (
    spark.read.parquet('/orders')
    .filter((F.col('year') == 2026) & (F.col('amount') > 1000))
    .select('customer_id', 'amount', 'year')
)

customers = spark.read.parquet('/customers').select('customer_id', 'name')

result = orders.join(F.broadcast(customers), 'customer_id', 'inner')
result.explain('formatted')
```

Potential optimizations:

| Evidence | Mechanism |
|---|---|
| `year=2026` and data partitioned by `year` | Partition pruning |
| `amount > 1000` on supported source | Predicate pushdown |
| Only a few columns needed | Column pruning |
| Small dimension side | Broadcast Hash Join |
| Many tiny post-shuffle partitions | AQE coalescing |
| Oversized join shuffle partition | AQE skew optimization, where supported |
| Simple string conversion | Spark built-in instead of Python UDF |

### Physical-plan clues

```python
result.explain('formatted')
result.explain('extended')
```

- `AdaptiveSparkPlan`: adaptive plan involved; initial explain output may not be the final executed plan.
- `BroadcastHashJoin`, `BroadcastExchange`: broadcast strategy.
- `SortMergeJoin`: sort-merge strategy.
- `Exchange`: redistribution/shuffle.
- `PartitionFilters`: storage partition filters.
- `PushedFilters`: source-pushed predicates.
- `ReadSchema`: fields read by the scan.

## 10. Interview Q&A — Your Answers and Feedback

**A. 400 shuffle partitions, 6 GB after filtering. What can AQE do?**  
Your answer: AQE observes tiny shuffle partitions and coalesces them into larger, more efficient partitions for the next read.  
**Grade: 10/10.** Correct. Fewer downstream tasks can reduce scheduling overhead; exact count depends on settings and statistics.

**B. Sort-Merge Join planned, but one side is 3 MB. What could AQE do?**  
Your answer: Switch to broadcast join and avoid costly sort-merge operations (`shuffle → sort → merge`).  
**Grade: 10/10.** Correct. Previously completed shuffles cannot be undone.

**C. Data physically partitioned by year; filters `year == 2026` and `amount > 1000`. Which optimization?**  
Your answer: `year == 2026` → partition pruning; `amount > 1000` → predicate pushdown.  
**Grade: 10/10.** Exactly right, subject to source support.

**D. Python UDF uppercase over 500 million rows. What replace it with?**  
Your answer: A built-in function because Spark runs it more efficiently.  
**Grade: 9/10.** Correct idea; say **Spark built-in** `F.upper(F.col('name'))`, not “built-in Python.”

**Overall: 9.5/10.**

## 11. Five Interview Takeaways

1. **AQE** adapts supported execution decisions using runtime statistics; it is not the same as predicate pushdown or pruning.
2. **Coalescing** addresses too many tiny shuffle tasks.
3. **Broadcast adaptation** may avoid sorting and later shuffle costs when a join side is actually small.
4. **Partition pruning** skips directories/physical partitions; **predicate pushdown** delegates filters to the source reader; **column pruning** avoids unneeded columns.
5. Prefer **Spark built-in expressions** to ordinary Python UDFs for operations Spark already supports.

**Next: Day 5 — Concept 12: `explain()` Plans, OOM, and Production Spark Troubleshooting.**
