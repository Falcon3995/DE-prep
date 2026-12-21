# PySpark DataFrame Operations — Concepts 54–77

**Basics to advanced | Apache Spark 3.5.6 | Senior Data Engineer coding and interview guide**

Continuation of [Advanced Spark Optimization](day-05-concepts-39-53-advanced-spark-optimization.md). Focus: classic PySpark DataFrames and Spark SQL. Examples use small deterministic datasets; production choices depend on data volume, schemas, runtime configuration and business semantics. Code has not been executed in a Spark runtime.

## Contents

| Concept | Topic |
|---|---|
| 54 | Advanced window functions |
| 55 | rowsBetween vs rangeBetween |
| 56 | rank vs dense_rank vs row_number |
| 57 | lag, lead and running aggregations |
| 58 | Logical join types |
| 59 | Null-safe joins and NULL semantics |
| 60 | Union, unionByName, intersect and except |
| 61 | distinct vs dropDuplicates |
| 62 | Deterministic deduplication |
| 63 | Pivot and unpivot |
| 64 | Rollup, cube and grouping sets |
| 65 | Array, Struct and Map |
| 66 | explode, explode_outer, posexplode and inline |
| 67 | Nested JSON flattening |
| 68 | Higher-order functions |
| 69 | Schema inference vs explicit schema |
| 70 | Schema evolution and casting |
| 71 | NULL vs NaN vs empty strings |
| 72 | Date, timestamp and time zones |
| 73 | String and regular expression functions |
| 74 | collect vs collect_list vs collect_set |
| 75 | take, head, first, limit and show |
| 76 | sort, orderBy and sortWithinPartitions |
| 77 | Spark SQL vs DataFrame API |

## Lab setup

```python
from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.window import Window

spark = (SparkSession.builder.master("local[4]")
         .appName("DataFrameOperationsLab").getOrCreate())
spark.conf.set("spark.sql.session.timeZone", "UTC")

transactions = spark.createDataFrame([
    ("A", "t1", "2026-01-01", 100),
    ("A", "t2", "2026-01-02", 200),
    ("A", "t3", "2026-01-02", 200),
    ("A", "t4", "2026-01-04", 50),
    ("B", "t5", "2026-01-01", 80),
    ("B", "t6", "2026-01-03", 120),
], "customer_id string, txn_id string, txn_date string, amount long")
transactions = transactions.withColumn("txn_date", F.to_date("txn_date"))
```

DataFrames have no guaranteed row order unless explicitly ordered for the final result. The expected outputs below describe values, not implicit display order. Examples are independent except where they use shared setup or explicitly refer to an earlier example.

---

## Concept 54 — Advanced window functions

### Basic English

A groupBy combines many records into one result per group. A window function computes over related records while retaining individual rows.

```text
Input customer A: 100, 200, 200, 50
groupBy SUM:      A → 550
window SUM:       100→550, 200→550, 200→550, 50→550
```

```python
w = Window.partitionBy("customer_id")
q = transactions.withColumn("customer_total", F.sum("amount").over(w))
q.orderBy("customer_id", "txn_id").show()
```

Expected totals: A=550 for each of its four transactions; B=200 for each of its two transactions.

### Three components

- partitionBy: logical groups, e.g. customer.
- orderBy: ordering within each logical group.
- frame: which rows in the group contribute to the current calculation.

```python
ordered = Window.partitionBy("customer_id").orderBy("txn_date", "txn_id")
running = ordered.rowsBetween(Window.unboundedPreceding, Window.currentRow)
q = transactions.withColumn("running_total", F.sum("amount").over(running))
q.orderBy("customer_id", "txn_date", "txn_id").show()
```

Expected A totals: 100, 300, 500, 550. B: 80, 200.

### Internal execution

A window generally requires the same logical group to be co-located and, for ordered calculations, sorted.

```text
Scan → Exchange hashpartitioning(customer_id)
     → Sort(customer_id, txn_date, txn_id)
     → Window
```

Compatible existing distribution/order may remove exchanges or sorts. A window without partitionBy can move all data into one execution partition. Huge customer groups can cause skew even with many shuffle partitions.

### Senior optimization

Combine compatible window expressions so Spark can reuse ordering where possible. Project unused columns and filter only where doing so preserves window semantics. Do not filter out earlier transactions before a running total if they must contribute. Pre-aggregation can help only when it preserves the requested output grain.

**Interview:** Window partitioning is a logical grouping requirement, not a guarantee that there is one physical partition per customer. Several customers can share a physical partition.

---

## Concept 55 — rowsBetween vs rangeBetween

### Difference

ROWS counts physical positions in a window's ordering. RANGE uses values of the ordering expression and includes peers with equal values when applicable.

```python
base = Window.partitionBy("customer_id").orderBy("txn_date", "txn_id")
last_two = base.rowsBetween(-1, 0)
q = transactions.withColumn("last_two_total", F.sum("amount").over(last_two))
```

For A: 100, 300, 400, 250.

To express a trailing seven calendar dates (current date plus six prior dates), convert date to an integer day index:

```python
days = transactions.withColumn(
    "day_num", F.datediff("txn_date", F.lit("1970-01-01")))
w = Window.partitionBy("customer_id").orderBy("day_num").rangeBetween(-6, 0)
q = days.withColumn("trailing_7d", F.sum("amount").over(w))
```

Both A transactions on January 2 have trailing sum 500, including each other. January 4 has 550.

| Feature | ROWS | RANGE |
|---|---|---|
| Boundary | Row offset | Ordering value offset |
| Ties | May require tie-breaker | Peers included if within range |
| Last N transactions | Appropriate | Not necessarily |
| Last N calendar dates | Not necessarily | Appropriate with day index |

Finite numeric RANGE offsets normally require one numeric ordering expression. Unbounded/current-row boundaries have additional supported cases. Use appropriate date/time units; a timestamp cast to seconds and a date index are different semantics.

### Default-frame trap

For aggregate window expressions with orderBy but no explicit frame, Spark commonly uses RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW. Without orderBy, the default is the entire partition. Ranking and offset functions have their own frame requirements.

**Interview:** Why did two transactions on the same date get identical running sums? The default RANGE frame includes peers; specify ROWS and deterministic ordering if row-by-row totals are required.

---

## Concept 56 — rank vs dense_rank vs row_number

Input scores: 200, 200, 100, 50.

| Amount | rank | dense_rank | row_number (one ordering) |
|---:|---:|---:|---:|
| 200 | 1 | 1 | 1 |
| 200 | 1 | 1 | 2 |
| 100 | 3 | 2 | 3 |
| 50 | 4 | 3 | 4 |

```python
by_amount = Window.partitionBy("customer_id").orderBy(F.desc("amount"))
deterministic = Window.partitionBy("customer_id").orderBy(
    F.desc("amount"), F.asc("txn_id"))

ranked = (transactions
    .withColumn("rank", F.rank().over(by_amount))
    .withColumn("dense_rank", F.dense_rank().over(by_amount))
    .withColumn("row_number", F.row_number().over(deterministic)))
ranked.orderBy("customer_id", "row_number").show()
```

Second highest distinct transaction amount per customer:

```python
second = ranked.filter(F.col("dense_rank") == 2)
# A: 100; B: 80
```

Top two transactions per customer (exactly two where available):

```python
top2 = ranked.filter(F.col("row_number") <= 2)
```

If the business wants all transactions tied within the top two distinct amounts, use dense_rank instead. Do not add a unique tie-breaker to the rank ordering unless you intend to break ties for ranking itself.

**Interview:** row_number selects an exact number of rows; rank leaves gaps; dense_rank has no gaps.

---

## Concept 57 — lag, lead and running aggregations

```python
w = Window.partitionBy("customer_id").orderBy("txn_date", "txn_id")
q = (transactions
    .withColumn("previous_amount", F.lag("amount").over(w))
    .withColumn("next_amount", F.lead("amount").over(w))
    .withColumn("change", F.col("amount") - F.col("previous_amount"))
    .withColumn("running_total", F.sum("amount").over(
        w.rowsBetween(Window.unboundedPreceding, 0))))
q.orderBy("customer_id", "txn_id").show()
```

For A, changes: NULL, +100, 0, -150. First row has no previous transaction. lag and lead use row offsets, not calendar dates. The optional default applies when the offset row does not exist, not when that row contains NULL.

### Advanced interview problem: consecutive login streaks

```python
logins = spark.createDataFrame([
    ("A","2026-01-01"),("A","2026-01-02"),("A","2026-01-04"),
    ("A","2026-01-05"),("A","2026-01-06"),("B","2026-01-01")
], "user_id string, day string").withColumn("day", F.to_date("day"))
unique_days = logins.dropDuplicates(["user_id","day"])
w = Window.partitionBy("user_id").orderBy("day")
islands = (unique_days.withColumn("rn", F.row_number().over(w))
           .withColumn("island", F.expr("date_sub(day, rn)")))
streaks = islands.groupBy("user_id","island").agg(
    F.min("day").alias("start"), F.max("day").alias("end"),
    F.count("*").alias("days"))
streaks.orderBy("user_id","start").show()
# A: streaks of 2 and 3 days; B: 1 day.
```

Deduplicate dates before applying the gaps-and-islands technique. Sessionization by time gap uses lag, a gap flag and cumulative sum; define the boundary (>= vs >) explicitly.

---

## Concept 58 — Logical join types

Logical join types define returned rows; physical strategies define execution (broadcast hash, sort merge, etc.).

```python
left = spark.createDataFrame([(1,"L1"),(2,"L2"),(2,"L3"),(4,"L4")],
                             "id int, l string")
right = spark.createDataFrame([(2,"R2"),(3,"R3"),(4,"R4")],
                              "id int, r string")
```

| Join | Rows returned | Expected count |
|---|---|---:|
| inner | Matching pairs only | 3 |
| left | All left rows plus matching right | 4 |
| right | All right rows plus matching left | 4 |
| full | Matched and unmatched rows on both sides | 5 |
| left_semi | Left rows having a match, left columns only | 3 |
| left_anti | Left rows having no match, left columns only | 1 |
| cross | Cartesian pairs | 12 |

```python
for how, n in [("inner",3),("left",4),("right",4),("full",5),
               ("left_semi",3),("left_anti",1)]:
    assert left.join(right, "id", how).count() == n
assert left.crossJoin(right).count() == 12
```

### Self join and ambiguity

```python
employees = spark.createDataFrame([(1,None,"CEO"),(2,1,"Engineer")],
    "employee_id int, manager_id int, name string")
e, m = employees.alias("e"), employees.alias("m")
org = e.join(m, F.col("e.manager_id") == F.col("m.employee_id"), "left")
org.select(F.col("e.name").alias("employee"),
           F.col("m.name").alias("manager")).show()
```

### Range join

```python
grades = spark.createDataFrame([("low",0,99),("high",100,1000)],
                               "grade string, lo int, hi int")
q = transactions.join(F.broadcast(grades),
    F.col("amount").between(F.col("lo"),F.col("hi")), "left")
```

Non-equi joins may use nested-loop strategies; overlapping ranges can create multiple matches.

### Cardinality and correctness

For one key with L left and R right records, an inner equi-join produces L×R matched rows. A duplicated dimension key can multiply fact rows. Validate uniqueness before joining where one-to-one or many-to-one is required. Semi joins preserve left duplicates but do not multiply them by right match count.

**Interview:** A left join returning more rows than the left input often indicates multiple matches, not an inherently incorrect join operator.

---

## Concept 59 — Null-safe joins and NULL semantics

SQL uses three-valued logic: TRUE, FALSE and UNKNOWN. NULL represents missing/unknown information.

| Expression | Result |
|---|---|
| NULL = NULL | UNKNOWN |
| NULL = 5 | UNKNOWN |
| NULL <=> NULL | TRUE |
| NULL <=> 5 | FALSE |
| NULL IS NULL | TRUE |

```python
a = spark.createDataFrame([(1,), (None,)], "id int").alias("a")
b = spark.createDataFrame([(1,), (None,)], "id int").alias("b")
assert a.join(b, F.col("a.id") == F.col("b.id")).count() == 1
assert a.join(b, F.col("a.id").eqNullSafe(F.col("b.id"))).count() == 2
```

A filter retains TRUE only; FALSE and UNKNOWN are removed. In a left outer join, filtering a right-side column after the join can remove unmatched rows and effectively change the intended result.

```python
# Keeps all left rows, only matches eligible right rows.
q = left.join(right.filter(F.col("r") == "R2"), "id", "left")
# Different semantics: unmatched rows do not satisfy the post-join filter.
q2 = left.join(right, "id", "left").filter(F.col("r") == "R2")
```

### NOT IN vs NOT EXISTS

SQL NOT IN with a NULL in the subquery can yield UNKNOWN for nonmatching keys. NOT EXISTS and ordinary left anti equi-join have different null behavior. Do not mechanically rewrite without checking semantics. Spark may use a specialized null-aware anti join for eligible SQL NOT IN patterns.

### Production warning

Replacing all missing IDs with -1 or UNKNOWN before joining can create a huge shared key and many-to-many explosion. Null-safe equality is useful only if the business intends unknown keys to match.

---

## Concept 60 — Union, unionByName, intersect and except

```python
a = spark.createDataFrame([(1,"A"),(1,"A"),(2,"B")], "id int, label string")
b = spark.createDataFrame([(1,"A"),(3,"C")], "id int, label string")
assert a.union(b).count() == 5
assert a.intersect(b).count() == 1
assert a.intersectAll(b).count() == 1
assert a.subtract(b).count() == 1
assert a.exceptAll(b).count() == 2
```

| API | Duplicate behavior | Column matching |
|---|---|---|
| union | Retains duplicates (UNION ALL) | Position |
| unionByName | Retains duplicates | Name |
| intersect | Distinct common rows | Position |
| intersectAll | Minimum multiplicity | Position |
| subtract | EXCEPT DISTINCT | Position |
| exceptAll | Subtract multiplicities | Position |

```python
reordered = b.select("label","id")
safe = a.unionByName(reordered)
assert safe.count() == 5

extra = b.withColumn("source", F.lit("new"))
combined = a.unionByName(extra, allowMissingColumns=True)
```

Missing supported fields are filled with NULL. Incompatible types still need explicit reconciliation. Set operations generally treat NULLs as equal for row comparison; this differs from ordinary equality joins. Distinct set operations often shuffle; simple union normally concatenates inputs without redistributing them.

**Interview:** To compare two datasets including duplicates, check exceptAll in both directions, using compatible schemas and aligned column order.

---

## Concept 61 — distinct vs dropDuplicates

```python
d = spark.createDataFrame([
    (1,"A",10),(1,"A",10),(1,"A",20),(2,"B",30)
], "id int, name string, amount int")
assert d.distinct().count() == 3
assert d.dropDuplicates().count() == 3
assert d.dropDuplicates(["id"]).count() == 2
```

distinct removes duplicate full rows. dropDuplicates(subset) removes duplicates by selected columns and keeps one representative row. The representative is not guaranteed to be the latest or deterministic when other columns differ.

Physical execution often involves aggregation and shuffle by deduplication keys. Wide rows and high cardinality increase cost.

**Interview trap:** Sorting before dropDuplicates is not a reliable guarantee that Spark keeps the latest record across distributed execution. Use an ordered window for deterministic selection.

---

## Concept 62 — Deterministic deduplication

### Latest record per business key

```python
updates = spark.createDataFrame([
    (1,"2026-01-01 09:00:00",1,"old"),
    (1,"2026-01-02 09:00:00",2,"new"),
    (1,"2026-01-02 09:00:00",3,"correction"),
    (2,None,4,"unknown_time")
], "id int, updated_at string, event_id int, value string")
updates = updates.withColumn("updated_at", F.to_timestamp("updated_at"))

w = Window.partitionBy("id").orderBy(
    F.col("updated_at").desc_nulls_last(), F.col("event_id").desc())
latest = (updates.withColumn("rn", F.row_number().over(w))
          .filter(F.col("rn") == 1).drop("rn"))
assert latest.filter("id=1").first()["value"] == "correction"
```

Define a total ordering with reliable tie-breakers (source sequence, CDC offset, event ID). If the ordering columns can still tie with different payloads, the selection is not fully deterministic. Do not use monotonically_increasing_id as a persistent business ordering key; it depends on execution partitioning.

### Alternative for mergeable selection

max_by can select a value associated with a maximum ordering expression; ties remain nondeterministic unless ordering is unique. An ordered struct can encode multiple comparable fields. Check null handling and types.

```python
q = updates.groupBy("id").agg(
    F.max_by(F.struct("updated_at","event_id","value"),
             F.struct("updated_at","event_id")).alias("winner"))
```

Compare its ordering semantics to the explicit window, especially for NULLs. Avoid using max on each field independently, which can construct a record that never existed.

---

## Concept 63 — Pivot and unpivot

Pivot converts distinct category values into columns; unpivot converts columns into rows.

```python
sales = spark.createDataFrame([
    ("A","Jan",10),("A","Feb",20),("B","Jan",30)
], "customer string, month string, amount long")
wide = sales.groupBy("customer").pivot("month", ["Jan","Feb"]).sum("amount")
wide.orderBy("customer").show()
# A: Jan=10, Feb=20; B: Jan=30, Feb=NULL
long = wide.unpivot(["customer"], ["Jan","Feb"], "month", "amount")
long.orderBy("customer","month").show()
```

Without explicit pivot values, Spark may eagerly discover distinct values to determine the schema. Supply known categories when possible. spark.sql.pivotMaxValues defaults to 10000 for that discovery. High-cardinality pivots create extremely wide schemas, memory pressure and expensive aggregation.

Unpivot requires compatible value-column types and is not always the mathematical inverse of pivot: aggregation may have lost original records. Missing combinations and real NULLs can be indistinguishable in the pivot result. Do not fill NULL with zero unless the business meaning is equivalent.

**Interview:** For a fixed set of metrics, conditional aggregation can be simpler and more predictable than dynamic pivoting.

---

## Concept 64 — Rollup, cube and grouping sets

```python
s = spark.createDataFrame([
    ("East","Card",10),("East","Loan",20),("West","Card",30)
], "region string, product string, amount long")
roll = s.rollup("region","product").agg(
    F.sum("amount").alias("total"), F.grouping_id().alias("gid"))
cube = s.cube("region","product").agg(
    F.sum("amount").alias("total"), F.grouping_id().alias("gid"))
s.createOrReplaceTempView("sales_grouping_lab")
sets = spark.sql("""
SELECT region, product, SUM(amount) AS total, GROUPING_ID() AS gid
FROM sales_grouping_lab
GROUP BY GROUPING SETS ((region, product), (product), ())
""")
```

Rollup produces hierarchical subtotals: (region, product), (region), (). Cube produces every combination: (region, product), (region), (product), (). Grouping sets specify only desired combinations.

Grand total = 60; region totals East=30, West=30; product totals Card=40, Loan=20.

| Operation | Number of grouping sets for N dimensions |
|---|---:|
| Rollup | N+1 |
| Cube | 2^N |
| Explicit grouping sets | Number requested |

Grouping ID distinguishes aggregation-generated NULLs from real missing dimension values. Internally Spark can expand each input into multiple grouping-set rows before aggregating; large cubes can be very expensive.

---

## Concept 65 — Array, Struct and Map data types

| Type | Meaning | Example |
|---|---|---|
| ArrayType | Ordered sequence | ["food","travel"] |
| StructType | Named fields, possibly different types | {city:"Berea", zip:44017} |
| MapType | Key/value entries with consistent types | {"USD":100,"EUR":50} |

```python
complex_df = spark.range(1).select(
    F.array(F.lit("food"), F.lit("travel")).alias("tags"),
    F.struct(F.lit("Berea").alias("city"), F.lit(44017).alias("zip")).alias("address"),
    F.create_map(F.lit("USD"), F.lit(100), F.lit("EUR"), F.lit(50)).alias("balances"))
complex_df.select(
    F.col("tags")[0].alias("first_tag"),
    F.col("address.city").alias("city"),
    F.col("balances")["USD"].alias("usd"),
    F.size("tags").alias("tag_count")).show()
```

Array bracket indexing is zero-based; element_at uses one-based array indices and negative indices from the end. Map keys cannot be NULL. Missing keys/invalid array indices depend on function and ANSI behavior; use suitable safe functions where available.

Use structs for known nested schemas, maps for dynamic keys of consistent type, arrays for repeated items. Avoid converting all complex data to JSON strings prematurely; native fields allow more optimizer-aware operations.

---

## Concept 66 — explode, explode_outer, posexplode and inline

```python
arrays = spark.createDataFrame([
    ("A",[10,20]),("B",[]),("C",None),("D",[None])
], "id string, items array<int>")

assert arrays.select("id", F.explode("items").alias("item")).count() == 3
assert arrays.select("id", F.explode_outer("items").alias("item")).count() == 5
arrays.select("id", F.posexplode_outer("items").alias("pos","item")).show()
```

| Function | Output | Empty/NULL input |
|---|---|---|
| explode | Element (or map key/value) | No rows |
| explode_outer | Element | One NULL row |
| posexplode | Zero-based position + element | No rows |
| posexplode_outer | Position + element | One NULL row |
| inline | Fields from array of structs | No rows |
| inline_outer | Struct fields | One NULL row |

```python
items = spark.createDataFrame([("t1", [(1,10),(2,20)])],
    "txn_id string, lines array<struct<sku:int,price:int>>")
items.select("txn_id", F.inline("lines")).show()
```

Exploding two independent arrays sequentially creates a Cartesian multiplication within each input row. If the arrays represent aligned positions, use arrays_zip (which pads shorter arrays with NULLs), then explode the zipped structures.

```python
x = spark.createDataFrame([([1,2],[10,20])], "sku array<int>, price array<int>")
x.select(F.inline(F.arrays_zip("sku","price"))).show()
```

Spark 3.5 commonly restricts multiple generator expressions in one SELECT. Use sequential projections or SQL lateral views with deliberate semantics. Check expansion ratio and repartition downstream if output becomes skewed.

---

## Concept 67 — Nested JSON flattening

### Realistic example

```python
raw = spark.createDataFrame([(
    '{"txn_id":"t1","customer":{"id":"A","city":"Berea"},'
    '"items":[{"sku":"x","qty":2},{"sku":"y","qty":1}]}',
)], "payload string")
schema = "txn_id string, customer struct<id:string,city:string>, items array<struct<sku:string,qty:int>>"
parsed = raw.withColumn("doc", F.from_json("payload", schema))
flat = (parsed.select("doc.txn_id", F.col("doc.customer.id").alias("customer_id"),
                      F.col("doc.customer.city").alias("city"),
                      F.explode_outer("doc.items").alias("item"))
        .select("txn_id","customer_id","city","item.*"))
flat.show()
# t1, A, Berea, x, 2
# t1, A, Berea, y, 1
```

### Production considerations

- Use an explicit schema and retain original payload for replay/quarantine.
- from_json can yield NULL or partially populated structures on malformed/mismatched input depending on mode and schema.
- Parse success does not prove required business fields are present.
- schema_of_json infers a schema from an eligible literal sample, not an entire arbitrary evolving dataset.
- spark.read.json normally expects JSON Lines; multiLine=true supports multi-line documents and changes splitting behavior.
- Choose one-to-many output grain deliberately and keep parent business keys.

```python
valid = parsed.filter(F.col("doc.txn_id").isNotNull())
invalid = parsed.filter(F.col("doc.txn_id").isNull())
```

A required-field check is only an example, not full JSON validation. Record malformed input counts, validate types and distinguish missing vs optional fields.

**Interview:** Flatten structs by projection; explode arrays only if one output row per element is required. Do not explode merely to access nested data.

---

## Concept 68 — Higher-order functions

Higher-order functions operate on arrays/maps using Spark expressions without exploding rows or ordinary Python UDFs.

```python
a = spark.createDataFrame([("A",[10,20,None,30])], "id string, amounts array<int>")
q = a.select(
    "id",
    F.transform("amounts", lambda x: x * 2).alias("double"),
    F.filter("amounts", lambda x: x.isNotNull() & (x > 15)).alias("large"),
    F.aggregate("amounts", F.lit(0),
                lambda acc,x: acc + F.coalesce(x,F.lit(0))).alias("total"),
    F.exists("amounts", lambda x: x > 25).alias("has_large"),
    F.forall("amounts", lambda x: x.isNotNull()).alias("all_present"))
q.show(truncate=False)
# double=[20,40,NULL,60], large=[20,30], total=60,
# has_large=true, all_present=false
```

| Function | Purpose |
|---|---|
| transform | Map elements |
| filter | Keep matching elements |
| aggregate | Fold to accumulator |
| exists / forall | Any / all predicate checks |
| zip_with | Combine aligned arrays |
| transform_values | Transform map values |
| map_filter | Filter map entries |

Python lambdas in these APIs construct Spark Column expressions; they are not row-by-row Python UDF calls. Ordinary Python UDFs are not supported inside these higher-order lambdas. NULL arrays and NULL predicate results follow SQL semantics; test empty and NULL cases explicitly.

**Optimization:** If you only need per-row array totals, aggregate the array directly rather than explode, shuffle and regroup. This avoids changing row grain and often avoids a shuffle.

---

## Concept 69 — Schema inference vs explicit schema

### Why schemas matter

Schema specifies column names, data types and nullability metadata. Incorrect inference can change identifiers, leading zeros, decimals or timestamps.

```python
schema = T.StructType([
    T.StructField("account_id", T.StringType(), True),
    T.StructField("amount", T.DecimalType(18,2), True),
    T.StructField("event_time", T.TimestampType(), True)
])
# Example: replace with actual input path.
# df = spark.read.schema(schema).option("header", True).csv("/input/accounts.csv")
```

| Approach | Benefits | Risks |
|---|---|---|
| Inference | Convenient exploration | Extra scan/sampling, unstable types |
| Explicit schema | Predictable contract, less inference work | Must maintain schema and validate input |
| Parquet metadata | Existing typed schema | Conflicting files/schema evolution |

CSV inference usually needs extra work when inferSchema=true. JSON infers from input samples when no schema is specified. Parquet stores schema metadata.

Nullability flags are not a complete business constraint enforcement system. File sources may produce nullable fields despite supplied schema declarations. Validate mandatory fields, uniqueness and valid ranges separately.

**Interview:** A banking account number should usually be a string, not an integer, because leading zeros and identifiers must be preserved.

---

## Concept 70 — Schema evolution and type casting

### Safe schema reconciliation

```python
old = spark.createDataFrame([("001",10)], "id string, amount int")
new = spark.createDataFrame([("002",20,"web")],
                             "id string, amount long, channel string")
def canonical(df):
    return df.withColumn("amount", F.col("amount").cast("long"))
merged = canonical(old).unionByName(canonical(new), allowMissingColumns=True)
merged.printSchema()
```

Additive fields are usually easier to handle than renaming, removing or incompatible type changes. Parquet mergeSchema can reconcile compatible schemas but requires extra metadata reads; incompatible changes may fail. It is not a universal automatic migration.

### ANSI and safe casts

```python
values = spark.createDataFrame([("12",),("bad",),(None,)], "raw string")
safe = values.select("raw", F.expr("try_cast(raw AS INT)").alias("parsed"))
safe.show()
# 12→12, bad→NULL, NULL→NULL
```

Spark 3.5 upstream spark.sql.ansi.enabled defaults to false; Spark 4 and managed platforms can differ. With ANSI enabled, malformed casts and overflow can raise errors. try_cast returns NULL for many invalid conversions when the source/target cast is supported. Do not silently convert invalid values into legitimate missing business data: distinguish raw non-NULL conversion failures.

```python
bad = safe.filter(F.col("raw").isNotNull() & F.col("parsed").isNull())
assert bad.count() == 1
```

For currency, prefer DecimalType with intentional precision/scale and validate overflow and rounding. Floating point is often inappropriate for exact financial totals.

---

## Concept 71 — NULL vs NaN vs empty strings

```python
d = spark.createDataFrame([
    (None,None),(float("nan"),""),(0.0,"  "),(12.0,"valid")
], "number double, text string")
d.select("number","text", F.col("number").isNull().alias("is_null"),
         F.isnan("number").alias("is_nan"),
         (F.trim("text") == "").alias("is_blank")).show()
```

| Value | Meaning | Typical check |
|---|---|---|
| NULL | Missing/unknown | isNull / isNotNull |
| NaN | Floating-point special value | isnan |
| "" | Present but empty string | col == "" |
| "  " | Whitespace string | trim(col) == "" |
| 0 | Numeric zero | col == 0 |

Spark SQL has special NaN semantics: NaN compares equal to NaN in Spark SQL, is grouped together, and is ordered after ordinary numeric values for ascending order. Do not assume Python/IEEE comparison behavior applies identically.

```python
clean = d.withColumn("number", F.when(F.isnan("number"), None)
                    .otherwise(F.col("number")))
clean = clean.withColumn("text", F.when(F.trim("text") == "", None)
                         .otherwise(F.col("text")))
```

count("*") counts rows; count(column) counts non-NULL values, including NaN. Many aggregates ignore NULL but may propagate NaN. coalesce returns the first non-NULL expression; NaN is not NULL. DataFrame na.fill can replace missing values including NaN for supported numeric types.

**Interview:** Never replace NULL with zero unless zero is truly the intended business meaning.

---

## Concept 72 — Date, timestamp and time zone handling

### Basic operations

```python
d = spark.createDataFrame([("2026-01-31","2026-01-31 15:30:00")],
                           "day string, ts string")
q = d.select(
    F.to_date("day","yyyy-MM-dd").alias("date"),
    F.to_timestamp("ts","yyyy-MM-dd HH:mm:ss").alias("timestamp"),
    F.date_add(F.to_date("day"),1).alias("next_day"),
    F.add_months(F.to_date("day"),1).alias("next_month"),
    F.last_day(F.to_date("day")).alias("month_end"))
q.show()
# next_day=2026-02-01; next_month=2026-02-28
```

DateType is a calendar date. TimestampType represents an instant with session-zone interpretation/display; TimestampNTZType represents local date-time without time-zone semantics. Pin the session zone for reproducibility.

```python
spark.conf.set("spark.sql.session.timeZone","UTC")
z = spark.createDataFrame([("2026-01-15 09:00:00",)], "local_time string")
utc = z.select(F.to_utc_timestamp(F.to_timestamp("local_time"),
                                  "America/New_York").alias("utc"))
# Under UTC session, expected display: 2026-01-15 14:00:00
```

Avoid double-shifting strings that already contain offsets. Parse offset-bearing timestamps as instants and convert for presentation deliberately. Daylight-saving transitions can create nonexistent or ambiguous local times; preserve source offsets or explicit policy. A calendar day is not always 24 elapsed hours.

### Advanced: fill missing dates

```python
bounds = transactions.groupBy("customer_id").agg(
    F.min("txn_date").alias("start"), F.max("txn_date").alias("end"))
calendar = bounds.select("customer_id",
    F.explode(F.sequence("start","end")).alias("txn_date"))
daily = transactions.groupBy("customer_id","txn_date").agg(F.sum("amount").alias("total"))
filled = calendar.join(daily, ["customer_id","txn_date"], "left").fillna({"total":0})
```

Bound the date range to avoid huge expansions. Use zero only when absent transactions imply zero activity.

---

## Concept 73 — String and regular expression functions

```python
s = spark.createDataFrame([("  Acct-001  ","john@example.com","A,B,C")],
                           "account string, email string, tags string")
q = s.select(
    F.trim("account").alias("clean"),
    F.lower(F.trim("account")).alias("normalized"),
    F.regexp_extract("account", r"([0-9]+)", 1).alias("number"),
    F.regexp_replace("account", r"[^A-Za-z0-9]", "").alias("alphanumeric"),
    F.split("tags", ",").alias("tag_array"),
    F.substring_index("email","@",-1).alias("domain"))
q.show(truncate=False)
```

Spark regex uses Java regular-expression syntax. Python raw strings help avoid Python-level escaping, but SQL string literal escaping is a separate layer. regexp_extract returns an empty string for no match (non-NULL input); distinguish it from NULL. substring indexes are generally one-based.

### Production normalization

```python
names = spark.createDataFrame([("  Ravi   Kumar ",), (None,)], "name string")
clean = names.withColumn("normalized",
    F.lower(F.regexp_replace(F.trim("name"), r"\s+", " ")))
```

Normalization can merge genuinely different business identifiers. Preserve original values, define Unicode/case rules and test collision rates before joining normalized keys. Use native expressions instead of Python UDFs when equivalent. Avoid logging raw sensitive identifiers.

---

## Concept 74 — collect vs collect_list vs collect_set

```python
# Tiny bounded example only.
rows = transactions.select("txn_id").limit(3).collect()
summary = transactions.groupBy("customer_id").agg(
    F.collect_list("amount").alias("all_amounts"),
    F.collect_set("amount").alias("unique_amounts"))
summary.show()
```

| API | Output location | Behavior |
|---|---|---|
| DataFrame.collect() | Driver Python list | All rows |
| collect_list | Distributed aggregate result | Values with duplicates |
| collect_set | Distributed aggregate result | Distinct values |

collect_list and collect_set generally ignore NULL inputs and do not guarantee order after shuffle. They may create very large aggregate states. collect_set does not necessarily save much memory when all values are unique.

```python
ordered = transactions.groupBy("customer_id").agg(
    F.sort_array(F.collect_list(F.struct("txn_date","txn_id","amount"))).alias("events"))
```

Sorting an array of structs after collecting gives deterministic order if sort fields form a total order. It still retains the full group in aggregate state. For large groups, return a bounded top-N using windows before collecting, or store child rows separately.

**Interview:** collect_list is not the same as collect(): it is a distributed aggregation, but a single huge group can still exhaust executor memory.

---

## Concept 75 — take, head, first, limit and show

```python
transactions.show(3, truncate=False)
sample_rows = transactions.take(3)
one_row = transactions.first()
same_kind = transactions.head(3)
small_df = transactions.limit(3)
```

| Method | Return | Execution |
|---|---|---|
| show(n) | None; displays rows | Action-like result retrieval |
| take(n) | List of Row | Action |
| head() | Row or None | Action |
| head(n) | List of Row | Action |
| first() | Row or None | Action |
| limit(n) | DataFrame | Lazy transformation |
| collect() | List of every Row | Action |

A limit restricts result cardinality, not necessarily source work. An upstream aggregation, sort or join may still need to process much/all input. show does not guarantee the same sample each time without ordering.

```python
top = transactions.orderBy(F.desc("amount"), F.asc("txn_id")).limit(3)
top.show()
```

For deterministic top-N, specify total ordering. For a random sample, use sample with a seed and understand partition/layout dependence. Never treat first() as "latest" without a business ordering.

---

## Concept 76 — sort, orderBy and sortWithinPartitions

```python
global_sorted = transactions.orderBy(F.desc("amount"), "txn_id")
local_sorted = transactions.repartition(4).sortWithinPartitions("amount","txn_id")
global_sorted.explain("formatted")
local_sorted.explain("formatted")
```

sort and orderBy are aliases for global ordering. sortWithinPartitions orders independently within physical partitions.

```text
Local sort:   P0 [1,9] P1 [2,8]  (not globally sorted)
Global sort:  P0 [1,2] P1 [8,9]  (ordered result)
```

Global sort typically requires range partitioning and local sorts. Top-N may be planned using TakeOrderedAndProject or another optimized operator instead of a complete global sort. Local sort itself does not require an exchange, but an earlier repartition does.

```python
transactions.orderBy(F.col("txn_date").desc_nulls_last(),
                     F.col("txn_id").asc()).show()
```

Writing a sorted DataFrame does not guarantee later readers observe the same global order across files. Always apply orderBy when the consumer requires ordered query results.

**Interview:** Sort Merge Join sorts within corresponding shuffle partitions, not necessarily globally across the whole dataset.

---

## Concept 77 — Spark SQL vs DataFrame API

### Same logic, two interfaces

```python
transactions.createOrReplaceTempView("transactions_lab")
api = transactions.filter(F.col("amount") >= 100).groupBy("customer_id").agg(
    F.sum("amount").alias("total"))
sql = spark.sql("""
SELECT customer_id, SUM(amount) AS total
FROM transactions_lab
WHERE amount >= 100
GROUP BY customer_id
""")
assert api.exceptAll(sql).count() == 0
assert sql.exceptAll(api).count() == 0
api.explain("formatted")
sql.explain("formatted")
```

Expected A=500, B=120.

Both interfaces build plans processed by Catalyst and physical execution. Equivalent queries often have equivalent plans and performance. SQL is not inherently faster than DataFrames; different expressions, UDFs and query formulation can produce different plans.

### CTE and correlated subquery

```python
q = spark.sql("""
WITH customer_totals AS (
  SELECT customer_id, SUM(amount) AS total
  FROM transactions_lab
  GROUP BY customer_id
)
SELECT customer_id, total
FROM customer_totals
WHERE total > 300
""")
# A, 550

above_avg = spark.sql("""
SELECT t.*
FROM transactions_lab t
WHERE t.amount > (
  SELECT AVG(s.amount)
  FROM transactions_lab s
  WHERE s.customer_id = t.customer_id
)
""")
```

CTEs improve readability but do not guarantee materialization or caching. Catalyst may decorrelate supported subqueries into joins/aggregations. Inspect plans.

### Reusable DataFrame functions

```python
def high_value(df, threshold):
    return df.filter(F.col("amount") >= F.lit(threshold))

def customer_totals(df):
    return df.groupBy("customer_id").agg(F.sum("amount").alias("total"))

result = transactions.transform(high_value, 100).transform(customer_totals)
```

Use Column expressions or supported SQL parameter binding for user values rather than concatenating untrusted strings into SQL. Temporary views are session-scoped; global temporary views are application-scoped through global_temp. Persistent catalog tables have separate lifecycles.

---

## Integrated banking coding case study

**Goal:** Produce one current account record per account and a daily transaction summary with customer enrichment. Inputs can contain duplicate updates, missing customer IDs, malformed amounts and late records.

### Reference implementation on lab data

```python
accounts = spark.createDataFrame([
    ("A","2026-01-01",1,"active"),
    ("A","2026-01-02",2,"active"),
    ("B","2026-01-01",3,"closed")
], "customer_id string, updated_day string, event_id int, status string")
w = Window.partitionBy("customer_id").orderBy(
    F.desc("updated_day"),F.desc("event_id"))
current = accounts.withColumn("rn",F.row_number().over(w)).filter("rn=1").drop("rn")
assert current.groupBy("customer_id").count().filter("count>1").count() == 0

enriched = transactions.join(F.broadcast(current), "customer_id", "left")
assert enriched.count() == transactions.count()
daily = enriched.groupBy("customer_id","txn_date","status").agg(
    F.count("*").alias("transaction_count"),
    F.sum("amount").alias("daily_amount"))
w = Window.partitionBy("customer_id").orderBy("txn_date").rowsBetween(
    Window.unboundedPreceding,0)
daily = daily.withColumn("running_amount",F.sum("daily_amount").over(w))
assert daily.agg(F.sum("daily_amount")).first()[0] == 750
assert daily.agg(F.sum("transaction_count")).first()[0] == 6
daily.orderBy("customer_id","txn_date").show()
```

This uses current account status for all transactions. A historical as-of enrichment requires effective-date logic, not this current snapshot join. The sample amounts are integers; use decimals for real monetary amounts. Reject/quarantine malformed values explicitly, validate duplicate transaction IDs and define rerun semantics separately.

## Coding interview exercises (with solution direction)

| Exercise | Solution direction / expected insight |
|---|---|
| Second highest distinct salary per department | dense_rank over department, descending salary, filter rank=2 |
| Exactly three highest transactions per customer | row_number, deterministic tie-breaker |
| All ties at third distinct salary | dense_rank <= 3 |
| Seven-day trailing total with missing dates | rangeBetween(-6,0) on day number |
| Previous transaction difference | lag and subtraction |
| Consecutive login streaks | Deduplicate dates, date minus row_number |
| Customers without orders | left_anti, check NULL semantics |
| Identify nonunique dimension keys | groupBy key, count > 1 |
| Compare two datasets including duplicates | exceptAll both directions |
| Latest update with tied timestamps | row_number ordered by timestamp and stable sequence |
| Monthly metrics as columns | pivot with explicit values |
| Regional and grand totals | rollup and grouping_id |
| Extract JSON item rows | from_json with schema, explode_outer |
| Sum array values without shuffle | aggregate higher-order function |
| Pair product IDs and quantities | arrays_zip, then inline/explode |
| Detect invalid numeric strings | try_cast plus raw non-NULL check |
| Count missing vs NaN | isNull and isnan separately |
| Fill missing calendar days | sequence, explode, left join |
| Collect ordered events | collect_list(struct(...)), sort_array, bounded groups |
| Return deterministic top 10 | orderBy with tie-breaker, limit |
| Explain SQL vs API equivalence | Compare plans and exceptAll |
| Avoid UDF for regex cleaning | regexp_replace / trim / lower |
| Calculate weighted mean | sum(value*weight)/sum(weight), define zero denominator |
| Find many-to-many explosion | Compare multiplicities and expected L×R |

## Senior-level rapid-fire questions

1. Why is a window without partitionBy dangerous? It may force single-partition execution.
2. Why do equal dates share a running sum? RANGE peer semantics.
3. How do you select exactly N rows when values tie? row_number with total ordering.
4. Why can a left join increase row count? Multiple matching right rows per left key.
5. Is NULL equal to NULL in a normal join? No; null-safe equality explicitly matches them.
6. Does union remove duplicates? No, it is UNION ALL semantics.
7. Why not sort then dropDuplicates? Distributed aggregation does not guarantee retained row.
8. What is the cost of a cube with 10 dimensions? Up to 1024 grouping sets.
9. Why can two explodes multiply records? Independent arrays generate combinations.
10. Does a higher-order lambda execute as ordinary Python UDF? No, it builds Spark expressions.
11. Does explicit schema enforce all business constraints? No.
12. Why is NaN not NULL? NaN is a floating-point value with special SQL semantics.
13. Does Arrow make collect safe? No, driver still holds full result.
14. Does limit guarantee little source I/O? No, upstream work may still be required.
15. Is SQL faster than DataFrames? Equivalent plans generally perform similarly.
16. Can a CTE guarantee caching? No.
17. Why can collect_list OOM? Entire group state may grow unbounded.
18. Why preserve timestamp offsets? Local times can be ambiguous around DST.
19. How do you check deterministic deduplication? Ensure ordering fields uniquely select the winner.
20. How do you validate an optimization? Check equivalent outputs and representative executed metrics.

## Production review checklist

- Define output grain, primary/business keys and allowed duplicates.
- Use explicit schemas and decimal types where required.
- Check NULL, NaN, invalid values and overflow.
- Verify join cardinality before and after joining.
- Choose ranking and frame semantics deliberately.
- Use deterministic tie-breakers and explicit null ordering.
- Avoid unnecessary explode, pivot, global sort and Python UDFs.
- Keep driver results bounded and aggregate state manageable.
- Inspect physical plans and executed metrics.
- Assert row counts, financial totals, uniqueness and result equivalence.
- Test empty datasets, all-NULL groups, ties, duplicate keys and malformed inputs.
- Separate event time, processing time and ingestion time.

## Devil's advocate / top-tier engineering

A query that looks concise can be wrong: dropDuplicates may pick stale records, a left join can multiply money, a default RANGE window can include tied rows, and a fillna can erase unknown values. Optimize only after defining semantics. Practice each exercise without notes, explain the physical plan, test adverse inputs, then measure performance on representative data.

## Official references

- [PySpark API reference](https://spark.apache.org/docs/3.5.6/api/python/reference/index.html)
- [Spark SQL window functions](https://spark.apache.org/docs/3.5.6/sql-ref-syntax-qry-select-window.html)
- [Spark SQL joins](https://spark.apache.org/docs/3.5.6/sql-ref-syntax-qry-select-join.html)
- [NULL semantics](https://spark.apache.org/docs/3.5.6/sql-ref-null-semantics.html)
- [Built-in functions](https://spark.apache.org/docs/3.5.6/sql-ref-functions-builtin.html)
- [ANSI compliance](https://spark.apache.org/docs/3.5.6/sql-ref-ansi-compliance.html)
- [Data types](https://spark.apache.org/docs/3.5.6/sql-ref-datatypes.html)
- [JSON data source](https://spark.apache.org/docs/3.5.6/sql-data-sources-json.html)
- [SQL performance tuning](https://spark.apache.org/docs/3.5.6/sql-performance-tuning.html)

Verification scope: examples are designed for Spark 3.5.6 and expected outputs were reasoned from the small input datasets. No live Spark execution or performance benchmarks were performed. The official links are provided for version-specific verification.
