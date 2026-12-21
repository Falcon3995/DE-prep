# Solutions — joins and set operations

Run from the coding folder using the shared fixture. SQL column names and expressions below are solution directions, not complete SQL statements. Inspect explain("formatted") for the actual execution plan.

## P041 — Inner join to known customers

```python
result = tx.join(dim,"customer").select("id")
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1],[2],[3],[4],[5]]`. SQL direction: INNER JOIN. Compare all row multiplicities; don't rely on display order. Check join cardinality and NULL matching; the planner chooses the physical strategy.

## P042 — Left join preserves transactions

```python
result = tx.join(dim,"customer","left").select("id","region")
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,"East"],[2,"East"],[3,"East"],[4,"West"],[5,"West"],[6,null]]`. SQL direction: LEFT JOIN. Compare all row multiplicities; don't rely on display order. Check join cardinality and NULL matching; the planner chooses the physical strategy.

## P043 — Find transactions without dimension

```python
result = tx.join(dim,"customer","left_anti").select("id")
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[6]]`. SQL direction: LEFT ANTI JOIN. Compare all row multiplicities; don't rely on display order. Check join cardinality and NULL matching; the planner chooses the physical strategy.

## P044 — Find transactions with dimension

```python
result = tx.join(dim,"customer","left_semi").select("id")
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1],[2],[3],[4],[5]]`. SQL direction: LEFT SEMI JOIN. Compare all row multiplicities; don't rely on display order. Check join cardinality and NULL matching; the planner chooses the physical strategy.

## P045 — Find dimension without transactions

```python
result = dim.join(tx,"customer","left_anti").select("customer")
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[["D"]]`. SQL direction: LEFT ANTI JOIN. Compare all row multiplicities; don't rely on display order. Check join cardinality and NULL matching; the planner chooses the physical strategy.

## P046 — Full join distinct customer keys

```python
result = tx.select("customer").distinct().join(dim.select("customer"),"customer","full")
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[["A"],["B"],["C"],["D"]]`. SQL direction: FULL JOIN. Compare all row multiplicities; don't rely on display order. Check join cardinality and NULL matching; the planner chooses the physical strategy.

## P047 — Right join dimension coverage

```python
result = tx.join(dim,"customer","right").select("id","customer")
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,"A"],[2,"A"],[3,"A"],[4,"B"],[5,"B"],[null,"D"]]`. SQL direction: RIGHT JOIN. Compare all row multiplicities; don't rely on display order. Check join cardinality and NULL matching; the planner chooses the physical strategy.

## P048 — Cross join customers and currencies

```python
result = dim.select("customer").crossJoin(spark.createDataFrame([("USD",),("EUR",)],"currency string"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[["A","USD"],["A","EUR"],["B","USD"],["B","EUR"],["D","USD"],["D","EUR"]]`. SQL direction: CROSS JOIN. Compare all row multiplicities; don't rely on display order. Check join cardinality and NULL matching; the planner chooses the physical strategy.

## P049 — Union all ID subsets

```python
result = tx.filter("id<=2").select("id").union(tx.filter("id=2").select("id"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1],[2],[2]]`. SQL direction: UNION ALL. Compare all row multiplicities; don't rely on display order. Check join cardinality and NULL matching; the planner chooses the physical strategy.

## P050 — Union by name reordered columns

```python
result = tx.filter("id=1").select("id","customer").unionByName(tx.filter("id=2").select("customer","id"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,"A"],[2,"A"]]`. SQL direction: align columns before UNION ALL. Compare all row multiplicities; don't rely on display order. Check join cardinality and NULL matching; the planner chooses the physical strategy.

## P051 — Intersect customer lists

```python
result = tx.select("customer").intersect(dim.select("customer"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[["A"],["B"]]`. SQL direction: INTERSECT. Compare all row multiplicities; don't rely on display order. Check join cardinality and NULL matching; the planner chooses the physical strategy.

## P052 — Except distinct customer lists

```python
result = tx.select("customer").subtract(dim.select("customer"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[["C"]]`. SQL direction: EXCEPT. Compare all row multiplicities; don't rely on display order. Check join cardinality and NULL matching; the planner chooses the physical strategy.

## P053 — Except all multiplicities

```python
result = tx.select("customer").exceptAll(dim.select("customer"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[["A"],["A"],["B"],["C"]]`. SQL direction: EXCEPT ALL. Compare all row multiplicities; don't rely on display order. Check join cardinality and NULL matching; the planner chooses the physical strategy.

## P054 — Intersect all multiplicities

```python
result = tx.select("customer").intersectAll(dim.select("customer"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[["A"],["B"]]`. SQL direction: INTERSECT ALL. Compare all row multiplicities; don't rely on display order. Check join cardinality and NULL matching; the planner chooses the physical strategy.

## P055 — Null-safe self match on amount

```python
result = tx.alias("a").join(tx.alias("b"),F.col("a.amount").eqNullSafe(F.col("b.amount"))).select(F.col("a.id").alias("a"),F.col("b.id").alias("b"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,1],[2,2],[2,3],[3,2],[3,3],[4,4],[5,5],[6,6]]`. SQL direction: JOIN ON a.amount <=> b.amount. Compare all row multiplicities; don't rely on display order. Check join cardinality and NULL matching; the planner chooses the physical strategy.
