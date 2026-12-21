# Solutions — complex data types

Run from the coding folder using the shared fixture. SQL column names and expressions below are solution directions, not complete SQL statements. Inspect explain("formatted") for the actual execution plan.

## P056 — Get first array element

```python
result = nested.select("id",F.get("tags",0).alias("value"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,"red"],[2,null],[3,null]]`. SQL direction: get(tags,0). Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P057 — Count array elements with null preserved

```python
result = nested.select("id",F.when(F.col("tags").isNotNull(),F.size("tags")).alias("n"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,2],[2,0],[3,null]]`. SQL direction: CASE WHEN tags IS NOT NULL THEN size(tags) END. Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P058 — Explode tags

```python
result = nested.select("id",F.explode("tags").alias("tag"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,"red"],[1,"blue"]]`. SQL direction: explode(tags). Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P059 — Explode outer tags

```python
result = nested.select("id",F.explode_outer("tags").alias("tag"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,"red"],[1,"blue"],[2,null],[3,null]]`. SQL direction: explode_outer(tags). Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P060 — Position and tag

```python
result = nested.select("id",F.posexplode("tags").alias("pos","tag"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,0,"red"],[1,1,"blue"]]`. SQL direction: posexplode(tags). Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P061 — Extract struct city

```python
result = nested.select("id",F.col("address.city").alias("city"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,"Cleveland"],[2,"Akron"],[3,null]]`. SQL direction: address.city. Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P062 — Read map USD value

```python
result = nested.select("id",F.element_at("balances",F.lit("USD")).alias("usd"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,10],[2,null],[3,null]]`. SQL direction: element_at(balances,'USD'). Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P063 — Uppercase array entries

```python
result = nested.select("id",F.transform("tags",lambda x:F.upper(x)).alias("tags"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,["RED","BLUE"]],[2,[]],[3,null]]`. SQL direction: transform(tags,x -> upper(x)). Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P064 — Keep tags beginning with b

```python
result = nested.select("id",F.filter("tags",lambda x:x.startswith("b")).alias("tags"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,["blue"]],[2,[]],[3,null]]`. SQL direction: filter(tags,x -> startswith(x,'b')). Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.

## P065 — Test membership in tags

```python
result = nested.select("id",F.array_contains("tags","red").alias("found"))
result.show(truncate=False)
result.explain("formatted")
```

Expected unordered rows: `[[1,true],[2,false],[3,null]]`. SQL direction: array_contains(tags,'red'). Compare all row multiplicities; don't rely on display order. Inspect the plan for unnecessary exchanges and test missing or empty values.
