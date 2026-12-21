# Solutions — window functions

Run from the coding folder using the shared fixture. SQL column names and expressions below are solution directions, not complete SQL statements. Inspect explain("formatted") for the actual execution plan.

## P021 — Latest transaction per customer

```python
result = tx.withColumn("rn",F.row_number().over(Window.partitionBy("customer").orderBy(F.desc("day"),F.desc("id")))).filter("rn=1").select("id")
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[3],[5],[6]]`. SQL direction: ROW_NUMBER OVER customer ORDER BY day DESC,id DESC. Compare all row multiplicities; don't rely on display order. Window grouping and ordering may require Exchange and Sort; deterministic ties matter.

## P022 — Earliest transaction per customer

```python
result = tx.withColumn("rn",F.row_number().over(w)).filter("rn=1").select("id")
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1],[4],[6]]`. SQL direction: ROW_NUMBER ordered ascending. Compare all row multiplicities; don't rely on display order. Window grouping and ordering may require Exchange and Sort; deterministic ties matter.

## P023 — Exactly top two amounts per customer

```python
result = tx.withColumn("rn",F.row_number().over(Window.partitionBy("customer").orderBy(F.desc_nulls_last("amount"),"id"))).filter("rn<=2").select("id")
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[2],[3],[4],[5],[6]]`. SQL direction: ROW_NUMBER with stable tie-break. Compare all row multiplicities; don't rely on display order. Window grouping and ordering may require Exchange and Sort; deterministic ties matter.

## P024 — Highest amount including ties

```python
result = tx.filter("amount IS NOT NULL").withColumn("r",F.rank().over(Window.partitionBy("customer").orderBy(F.desc("amount")))).filter("r=1").select("id")
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[2],[3],[5]]`. SQL direction: RANK. Compare all row multiplicities; don't rely on display order. Window grouping and ordering may require Exchange and Sort; deterministic ties matter.

## P025 — Second distinct amount

```python
result = tx.filter("amount IS NOT NULL").withColumn("r",F.dense_rank().over(Window.partitionBy("customer").orderBy(F.desc("amount")))).filter("r=2").select("id")
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1],[4]]`. SQL direction: DENSE_RANK. Compare all row multiplicities; don't rely on display order. Window grouping and ordering may require Exchange and Sort; deterministic ties matter.

## P026 — Rank amounts including gaps for A

```python
result = tx.filter("customer='A'").select("id",F.rank().over(Window.orderBy(F.desc("amount"))).alias("r"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,3],[2,1],[3,1]]`. SQL direction: RANK OVER ORDER BY amount DESC. Compare all row multiplicities; don't rely on display order. Window grouping and ordering may require Exchange and Sort; deterministic ties matter.

## P027 — Dense ranks for A

```python
result = tx.filter("customer='A'").select("id",F.dense_rank().over(Window.orderBy(F.desc("amount"))).alias("r"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,2],[2,1],[3,1]]`. SQL direction: DENSE_RANK. Compare all row multiplicities; don't rely on display order. Window grouping and ordering may require Exchange and Sort; deterministic ties matter.

## P028 — Previous amount

```python
result = tx.select("id",F.lag("amount").over(w).alias("prev"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,null],[2,50],[3,200],[4,null],[5,25],[6,null]]`. SQL direction: LAG. Compare all row multiplicities; don't rely on display order. Window grouping and ordering may require Exchange and Sort; deterministic ties matter.

## P029 — Next amount

```python
result = tx.select("id",F.lead("amount").over(w).alias("next"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,200],[2,200],[3,null],[4,100],[5,null],[6,null]]`. SQL direction: LEAD. Compare all row multiplicities; don't rely on display order. Window grouping and ordering may require Exchange and Sort; deterministic ties matter.

## P030 — Difference from previous amount

```python
result = tx.select("id",(F.col("amount")-F.lag("amount").over(w)).alias("diff"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,null],[2,150],[3,0],[4,null],[5,75],[6,null]]`. SQL direction: amount-LAG(amount). Compare all row multiplicities; don't rely on display order. Window grouping and ordering may require Exchange and Sort; deterministic ties matter.

## P031 — Running sum by row

```python
result = tx.select("id",F.sum("amount").over(w.rowsBetween(Window.unboundedPreceding,0)).alias("running"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,50],[2,250],[3,450],[4,25],[5,125],[6,null]]`. SQL direction: ROWS UNBOUNDED PRECEDING. Compare all row multiplicities; don't rely on display order. Window grouping and ordering may require Exchange and Sort; deterministic ties matter.

## P032 — Trailing two records

```python
result = tx.select("id",F.sum("amount").over(w.rowsBetween(-1,0)).alias("total"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,50],[2,250],[3,400],[4,25],[5,125],[6,null]]`. SQL direction: ROWS BETWEEN 1 PRECEDING AND CURRENT ROW. Compare all row multiplicities; don't rely on display order. Window grouping and ordering may require Exchange and Sort; deterministic ties matter.

## P033 — Customer total on every row

```python
result = tx.select("id",F.sum("amount").over(Window.partitionBy("customer")).alias("total"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,450],[2,450],[3,450],[4,125],[5,125],[6,null]]`. SQL direction: SUM OVER PARTITION. Compare all row multiplicities; don't rely on display order. Window grouping and ordering may require Exchange and Sort; deterministic ties matter.

## P034 — Customer row count on every row

```python
result = tx.select("id",F.count("*").over(Window.partitionBy("customer")).alias("n"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,3],[2,3],[3,3],[4,2],[5,2],[6,1]]`. SQL direction: COUNT OVER PARTITION. Compare all row multiplicities; don't rely on display order. Window grouping and ordering may require Exchange and Sort; deterministic ties matter.

## P035 — First amount in customer sequence

```python
result = tx.select("id",F.first("amount").over(w.rowsBetween(Window.unboundedPreceding,Window.unboundedFollowing)).alias("first"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,50],[2,50],[3,50],[4,25],[5,25],[6,null]]`. SQL direction: FIRST_VALUE with complete frame. Compare all row multiplicities; don't rely on display order. Window grouping and ordering may require Exchange and Sort; deterministic ties matter.

## P036 — Last amount in customer sequence

```python
result = tx.select("id",F.last("amount").over(w.rowsBetween(Window.unboundedPreceding,Window.unboundedFollowing)).alias("last"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,200],[2,200],[3,200],[4,100],[5,100],[6,null]]`. SQL direction: LAST_VALUE with complete frame. Compare all row multiplicities; don't rely on display order. Window grouping and ordering may require Exchange and Sort; deterministic ties matter.

## P037 — Calendar-day peer running sum

```python
result = tx.select("id",F.sum("amount").over(Window.partitionBy("customer").orderBy("day").rangeBetween(Window.unboundedPreceding,0)).alias("total"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,50],[2,450],[3,450],[4,25],[5,125],[6,null]]`. SQL direction: RANGE UNBOUNDED PRECEDING. Compare all row multiplicities; don't rely on display order. Window grouping and ordering may require Exchange and Sort; deterministic ties matter.

## P038 — Trailing two calendar dates

```python
result = tx.select("id",F.sum("amount").over(Window.partitionBy("customer").orderBy(F.datediff("day",F.lit("1970-01-01"))).rangeBetween(-1,0)).alias("total"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,50],[2,450],[3,450],[4,25],[5,100],[6,null]]`. SQL direction: RANGE on numeric day. Compare all row multiplicities; don't rely on display order. Window grouping and ordering may require Exchange and Sort; deterministic ties matter.

## P039 — Assign two tiles to A

```python
result = tx.filter("customer='A'").select("id",F.ntile(2).over(Window.orderBy("day","id")).alias("tile"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,1],[2,1],[3,2]]`. SQL direction: NTILE(2). Compare all row multiplicities; don't rely on display order. Window grouping and ordering may require Exchange and Sort; deterministic ties matter.

## P040 — Find new maximum amounts in sequence

```python
result = tx.withColumn("prior_max",F.max("amount").over(w.rowsBetween(Window.unboundedPreceding,-1))).filter(F.col("amount").isNotNull() & (F.col("prior_max").isNull() | (F.col("amount")>F.col("prior_max")))).select("id")
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1],[2],[4],[5]]`. SQL direction: MAX over preceding rows. Compare all row multiplicities; don't rely on display order. Window grouping and ordering may require Exchange and Sort; deterministic ties matter.
