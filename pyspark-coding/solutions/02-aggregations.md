# Solutions — aggregations

Run from the coding folder using the shared fixture. SQL column names and expressions below are solution directions, not complete SQL statements. Inspect explain("formatted") for the actual execution plan.

## P011 — Count rows per customer

```python
result = tx.groupBy("customer").count()
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[["A",3],["B",2],["C",1]]`. SQL direction: GROUP BY customer, COUNT(*). Compare all row multiplicities; don't rely on display order. Inspect partial/final aggregation and shuffle by group key.

## P012 — Sum amount by customer

```python
result = tx.groupBy("customer").agg(F.sum("amount").alias("total"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[["A",450],["B",125],["C",null]]`. SQL direction: SUM(amount). Compare all row multiplicities; don't rely on display order. Inspect partial/final aggregation and shuffle by group key.

## P013 — Count non-null amounts

```python
result = tx.groupBy("customer").agg(F.count("amount").alias("n"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[["A",3],["B",2],["C",0]]`. SQL direction: COUNT(amount). Compare all row multiplicities; don't rely on display order. Inspect partial/final aggregation and shuffle by group key.

## P014 — Maximum per customer

```python
result = tx.groupBy("customer").agg(F.max("amount").alias("max"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[["A",200],["B",100],["C",null]]`. SQL direction: MAX(amount). Compare all row multiplicities; don't rely on display order. Inspect partial/final aggregation and shuffle by group key.

## P015 — Minimum per customer

```python
result = tx.groupBy("customer").agg(F.min("amount").alias("min"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[["A",50],["B",25],["C",null]]`. SQL direction: MIN(amount). Compare all row multiplicities; don't rely on display order. Inspect partial/final aggregation and shuffle by group key.

## P016 — Average per customer

```python
result = tx.groupBy("customer").agg(F.avg("amount").alias("avg"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[["A",150],["B",62.5],["C",null]]`. SQL direction: AVG(amount). Compare all row multiplicities; don't rely on display order. Inspect partial/final aggregation and shuffle by group key.

## P017 — Count distinct amounts per customer

```python
result = tx.groupBy("customer").agg(F.countDistinct("amount").alias("n"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[["A",2],["B",2],["C",0]]`. SQL direction: COUNT(DISTINCT amount). Compare all row multiplicities; don't rely on display order. Inspect partial/final aggregation and shuffle by group key.

## P018 — Conditional successful total

```python
result = tx.groupBy("customer").agg(F.sum(F.when(F.col("status")=="OK",F.col("amount")).otherwise(0)).alias("total"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[["A",250],["B",125],["C",null]]`. SQL direction: SUM(CASE WHEN status='OK' THEN amount ELSE 0 END). Compare all row multiplicities; don't rely on display order. Inspect partial/final aggregation and shuffle by group key.

## P019 — Customers with at least two records

```python
result = tx.groupBy("customer").count().filter("count>=2")
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[["A",3],["B",2]]`. SQL direction: HAVING COUNT(*)>=2. Compare all row multiplicities; don't rely on display order. Inspect partial/final aggregation and shuffle by group key.

## P020 — Global count and total

```python
result = tx.agg(F.count("*").alias("n"),F.sum("amount").alias("total"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[6,575]]`. SQL direction: SELECT COUNT(*),SUM(amount). Compare all row multiplicities; don't rely on display order. Inspect partial/final aggregation and shuffle by group key.
