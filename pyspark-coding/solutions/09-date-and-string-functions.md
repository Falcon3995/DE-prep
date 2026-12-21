# Solutions — date and string functions

Run from the coding folder using the shared fixture. SQL column names and expressions below are solution directions, not complete SQL statements. Inspect explain("formatted") for the actual execution plan.

## P096 — Extract year

```python
result = tx.select("id",F.year("day").alias("year"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,2026],[2,2026],[3,2026],[4,2026],[5,2026],[6,2026]]`. SQL direction: year(day). Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P097 — Extract day of month

```python
result = tx.select("id",F.dayofmonth("day").alias("d"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,1],[2,2],[3,2],[4,1],[5,3],[6,3]]`. SQL direction: dayofmonth. Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P098 — Add one day

```python
result = tx.select("id",F.date_format(F.date_add("day",1),"yyyy-MM-dd").alias("d"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,"2026-01-02"],[2,"2026-01-03"],[3,"2026-01-03"],[4,"2026-01-02"],[5,"2026-01-04"],[6,"2026-01-04"]]`. SQL direction: date_add. Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P099 — Days since January first

```python
result = tx.select("id",F.datediff("day",F.lit("2026-01-01")).alias("n"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,0],[2,1],[3,1],[4,0],[5,2],[6,2]]`. SQL direction: datediff. Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P100 — Month-end date

```python
result = tx.select(F.date_format(F.last_day("day"),"yyyy-MM-dd").alias("month_end")).distinct()
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[["2026-01-31"]]`. SQL direction: last_day. Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P101 — Concatenate customer and ID

```python
result = tx.select("id",F.concat_ws("-", "customer",F.col("id").cast("string")).alias("key"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,"A-1"],[2,"A-2"],[3,"A-3"],[4,"B-4"],[5,"B-5"],[6,"C-6"]]`. SQL direction: concat_ws. Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P102 — Extract account digits

```python
result = dirty.select("id",F.regexp_extract("account","([0-9]+)",1).alias("digits"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,"001"],[2,"002"],[3,"003"],[4,"004"]]`. SQL direction: regexp_extract. Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P103 — Replace leading zeros for display only

```python
result = dirty.select("id",F.regexp_replace("account","^0+","").alias("display"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,"1"],[2,"2"],[3,"3"],[4,"4"]]`. SQL direction: regexp_replace. Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P104 — Name length after trim

```python
result = dirty.select("id",F.length(F.trim("name")).alias("n"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,4],[2,0],[3,null],[4,3]]`. SQL direction: length(trim(name)). Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P105 — Format date as year-month

```python
result = tx.select(F.date_format("day","yyyy-MM").alias("month")).distinct()
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[["2026-01"]]`. SQL direction: date_format. Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.
