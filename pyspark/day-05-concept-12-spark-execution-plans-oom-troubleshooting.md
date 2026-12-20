# Day 5 — Concept 12: Spark Execution Plans, OOM & Production Troubleshooting

**Senior Azure Data Engineer — C2C interview preparation**  
**Status:** Complete · **Assessment:** 9.5/10 · **Day 5:** 12/12 concepts complete

## 1. Diagnose before tuning

When a Databricks job grows from 20 to 90 minutes, first compare input volume, file count, code/runtime/cluster changes, then locate the slow job, stage, and tasks in **Spark UI**. Inspect the **physical plan** to understand the chosen operators. Do not immediately increase executors, executor memory, or shuffle partitions.

**Troubleshooting sequence:**
1. Establish baseline and identify what changed.
2. Find slow SQL execution / job / stage in Spark UI.
3. Compare task durations, shuffle read/write, spills, GC time, failures and executor metrics.
4. Read the physical plan to locate scans, exchanges, joins and aggregations.
5. Form a root-cause hypothesis and make one targeted change.
6. Re-run; compare performance **and** validate row counts, totals, duplicates and correctness.

## 2. Reading Spark execution plans

```python
result.explain("formatted")  # readable physical plan + details
result.explain("extended")   # logical plans + physical plan
```

| Operator / detail | Interpretation / action |
|---|---|
| `FileScan parquet` | Read source; inspect bytes/files and scan metrics |
| `PartitionFilters` | Filter on physical storage partition columns; check pruning |
| `PushedFilters` | Supported filters passed toward reader; skipping depends on source/metadata |
| `ReadSchema` | Columns actually requested from source; check column pruning |
| `Exchange hashpartitioning(key, N)` | Data redistribution / typically shuffle; inspect volume and skew |
| `SortMergeJoin` | Typically shuffle → sort → merge for large equi-join inputs |
| `BroadcastHashJoin` / `BroadcastExchange` | Small side broadcast; may avoid large-side join shuffle |
| `HashAggregate` before and after `Exchange` | Partial aggregation then final aggregation; not necessarily redundant |
| `AdaptiveSparkPlan` | AQE plan; pre-action `explain()` may show initial rather than final plan |
| `InMemoryTableScan` | Reading cached data |

**Example:**

```text
AdaptiveSparkPlan
  HashAggregate
    Exchange hashpartitioning(customer_id, 200)
      HashAggregate
        SortMergeJoin
          Sort                      Sort
            Exchange                Exchange
              FileScan parquet        FileScan parquet
```

`Exchange` is not automatically bad: some redistribution is necessary. The question is whether its cost and volume are justified.

## 3. Spark UI — where to look

| View | Questions |
|---|---|
| Jobs | Which job slowed or failed? |
| Stages | Which stage is slow? Are tasks uneven? |
| SQL | Which operator has high time, rows, shuffle or spill? |
| Executors | GC, failures, memory pressure, resource imbalance? |
| Storage | Which datasets are cached and how much storage do they consume? |

### Data skew

**Evidence:** 249 tasks finish in 3 minutes, one takes 52 minutes; normal shuffle read 400 MB, straggler reads 110 GB. Investigate hot join keys, join cardinality and AQE skew handling. Adding executors alone does not split one huge partition. If AQE is insufficient, consider targeted salting, pre-aggregation or a join redesign.

```python
from pyspark.sql import functions as F
orders.groupBy("customer_id").count().orderBy(F.desc("count")).show(20)
```

This diagnostic query can itself be expensive on a huge dataset.

### Excessive shuffle

High shuffle read/write and multiple `Exchange` operators may indicate expensive joins, groupings, sorts or unnecessary repartitions. Reduce rows/columns before wide operations where possible, inspect broadcast eligibility, and avoid redundant shuffles. Catalyst may already push filters, so **verify the optimized plan** rather than assuming a code rewrite helped.

## 4. Driver OOM vs executor OOM

| | Driver OOM | Executor OOM |
|---|---|---|
| Typical trigger | `collect()`, `toPandas()` on huge result | Oversized task, skewed join, sort/aggregate, cache pressure |
| What fails | Driver process | Executor / tasks |
| First evidence | Driver logs, driver-side materialization | Executor logs, spills, GC, shuffle and task metrics |
| Typical action | Keep work distributed; `show()` for samples, distributed write for full data | Reduce data, fix skew/join/partitioning, review caching/concurrency; size memory if justified |

```python
# Risk: all records returned to driver
rows = df.collect()

# Inspection only
df.show(20)

# Persist full output without collecting to driver
df.write.mode("overwrite").parquet("/output")
```

`toLocalIterator()` streams by partition, but wrapping it in `list(...)` still accumulates data on the driver.

### Spill and garbage collection

**Disk spill** occurs when intermediate execution structures exceed available memory and Spark spills to disk. Some spilling is expected; excessive spill and GC indicate costly memory pressure. Check sort, aggregation, join, partition sizes, caching and number of concurrent memory-heavy tasks before changing memory settings.

## 5. Too few vs too many partitions

- **Too few:** 8 executors × 4 cores = **32 potential task slots**, but a stage with **8 partitions** can run **at most 8 tasks concurrently**; 24 slots may be idle. Consider increasing useful parallelism if the benefit outweighs repartition shuffle cost.
- **Too many:** 2 GB across 10,000 partitions ≈ 0.2 MB per partition. Scheduling overhead may dominate. Consider `coalesce()` for suitable existing partitions or AQE coalescing for eligible shuffle stages.
- **Storage files ≠ execution partitions:** Hundreds of thousands of tiny Parquet files cause metadata, file-open and scheduling overhead. Delta `OPTIMIZE` or a controlled rewrite can compact files. Changing `spark.sql.shuffle.partitions` does **not** compact existing files.

## 6. Join selection and memory

**Example:** Orders 700 GB, Customers 5 MB, plan shows `SortMergeJoin` and `Exchange`. Investigate whether a **Broadcast Hash Join** is eligible and whether broadcasting avoids a large-side shuffle. Confirm filtered/serialized size, executor memory and join-type support; do not blindly force a broadcast.

```python
from pyspark.sql.functions import broadcast
result = orders.join(broadcast(customers), "customer_id")
```

If a hot key creates a many-to-many output explosion, salting or AQE cannot remove the legitimate output cardinality. Revisit business requirements, deduplication and pre-aggregation.

## 7. Cache selectively

Caching every intermediate can increase executor storage pressure, eviction and recomputation. Cache/persist only when reuse and recomputation cost justify it; free resources afterward.

```python
filtered = spark.read.parquet("/orders").filter(F.col("year") == 2026)
filtered.persist()
# ... multiple downstream actions ...
filtered.unpersist()
```

`persist()` is lazy until an action materializes the DataFrame.

## 8. Production scenario — sample senior answer

**Prompt:** “A Databricks pipeline increased from 25 minutes to two hours. How would you troubleshoot?”

> I'd compare data volumes, files, code and cluster changes, then use Spark UI to identify the slow SQL execution and stage. I'd inspect task duration distribution, shuffle read/write, spill, GC and executor failures. Next I'd review the physical plan for `Exchange`, join strategy, filters and AQE behavior. If one task has disproportionately large shuffle input, I'd investigate hot keys and AQE skew optimization; if memory pressure is widespread, I'd inspect joins, aggregation, caching and task concurrency. I'd apply a targeted change and validate both runtime and output correctness.

## 9. Final quiz — your answers and feedback

### A. `collect()` on 80 million rows
**Your answer:** Driver OOM; `collect()` brings results to driver; use `show()` for inspection or filter data. **Correct.** For full output, write from executors rather than collecting.

### B. 249 tasks at 3 min, one at 52 min; 110 GB vs 400 MB shuffle read
**Your answer:** Skew; adding executors does not automatically fix; check AQE, then manual salting. **Correct.**

### C. `SortMergeJoin` + `Exchange`; Orders 700 GB, Customers 5 MB
**Your answer:** `Exchange` means shuffle; investigate broadcast for small table. **Correct.** Confirm actual broadcast eligibility and memory.

### D. 8 executors × 4 cores, stage has 8 partitions
**Your answer:** 32 slots; 32 concurrent capacity; only 8 tasks run, others idle. **Correct with distinction:** cluster supports 32 slots, but **this stage has a maximum of 8 concurrent tasks**.

### E. High disk spill, GC and executor memory pressure, no obvious skew
**Your answer:** Memory issue; examine large shuffle, join strategy, predicate pushdown and partition pruning; identify root cause before increasing memory. **Good.** Strengthen by explicitly checking **executor logs, memory/spill metrics, task concurrency, caching and memory-intensive operators**.

**Final Concept 12 assessment: 9.5/10.**

---

## Day 5 completion checklist

1. Driver / executors / cores
2. Transformations, actions, lazy evaluation
3. Catalyst and query planning
4. DAG, jobs, stages, tasks
5. Narrow vs wide transformations
6. Partitions and parallelism
7. Shuffle internals
8. `repartition()` vs `coalesce()`
9. `cache()` vs `persist()`
10. Join strategies, skew, salting
11. AQE and scan/expression optimizations
12. Execution plans, OOM and troubleshooting

**Day 5: COMPLETE (12/12). Next: Day 6 — Azure Data Factory Core.**
