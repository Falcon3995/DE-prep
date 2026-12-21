# Solutions — basic transformations

Run from the coding folder using the shared fixture. SQL column names and expressions below are solution directions, not complete SQL statements. Inspect explain("formatted") for the actual execution plan.

## P001 — Filter successful transactions

```python
result = tx.filter("status = 'OK'").select("id")
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1],[2],[4],[5],[6]]`. SQL direction: WHERE status='OK'. Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P002 — Select high-value IDs

```python
result = tx.filter("amount >= 100").select("id")
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[2],[3],[5]]`. SQL direction: WHERE amount >= 100. Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P003 — Project and rename

```python
result = tx.select(F.col("id").alias("transaction_id"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1],[2],[3],[4],[5],[6]]`. SQL direction: SELECT id AS transaction_id. Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P004 — Calculate doubled amounts

```python
result = tx.select("id",(F.col("amount")*2).alias("value"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,100],[2,400],[3,400],[4,50],[5,200],[6,null]]`. SQL direction: SELECT id,amount*2. Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P005 — Classify transaction amount

```python
result = tx.select("id",F.when(F.col("amount")>=100,"high").otherwise("other").alias("band"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,"other"],[2,"high"],[3,"high"],[4,"other"],[5,"high"],[6,"other"]]`. SQL direction: CASE WHEN amount>=100 THEN 'high' ELSE 'other' END. Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P006 — Replace missing amounts with zero

```python
result = tx.select("id",F.coalesce("amount",F.lit(0)).alias("value"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,50],[2,200],[3,200],[4,25],[5,100],[6,0]]`. SQL direction: COALESCE(amount,0). Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P007 — Filter two customers

```python
result = tx.filter(F.col("customer").isin("A","C")).select("id")
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1],[2],[3],[6]]`. SQL direction: WHERE customer IN ('A','C'). Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P008 — Select non-null amount

```python
result = tx.filter(F.col("amount").isNotNull()).select("id")
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1],[2],[3],[4],[5]]`. SQL direction: WHERE amount IS NOT NULL. Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P009 — Filter by amount range inclusive

```python
result = tx.filter(F.col("amount").between(25,100)).select("id")
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1],[4],[5]]`. SQL direction: WHERE amount BETWEEN 25 AND 100. Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P010 — Add fixed source label

```python
result = tx.select("id",F.lit("bank").alias("source"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,"bank"],[2,"bank"],[3,"bank"],[4,"bank"],[5,"bank"],[6,"bank"]]`. SQL direction: SELECT id,'bank'. Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.
