# Day 5 — Concept 10 Addendum: Spark Join Salting Explained

## Why salting is needed

A join on `customer_id` may create **data skew** when one customer has far more rows than others. Hash partitioning sends records with the same join key to the same shuffle partition on each side. A hot key can therefore create a huge partition and one slow task.

Increasing the number of partitions with `repartition(1000, "customer_id")` does **not** split the hot customer's records: the same key still hashes to the same destination.

## Step 1: Original tables

**Orders**

| order_id | customer_id | amount |
|---|---|---:|
| 101 | C1 | 100 |
| 102 | C1 | 200 |
| 103 | C1 | 300 |
| 104 | C1 | 400 |
| 105 | C1 | 500 |
| 106 | C2 | 600 |

**Customers**

| customer_id | name |
|---|---|
| C1 | John |
| C2 | Sarah |

Normal join:

```python
orders.join(customers, "customer_id", "inner")
```

Five C1 orders all share the same join key. In a production dataset, this could mean hundreds of millions of rows routed to one shuffle partition.

## Step 2: Add a salt to the large/skewed side

Assign one of three salt values (`0`, `1`, `2`) to each order.

| order_id | customer_id | amount | salt |
|---|---|---:|---:|
| 101 | C1 | 100 | 0 |
| 102 | C1 | 200 | 1 |
| 103 | C1 | 300 | 2 |
| 104 | C1 | 400 | 0 |
| 105 | C1 | 500 | 1 |
| 106 | C2 | 600 | 0 |

The join keys are now composite keys:

```text
(C1, 0)
(C1, 1)
(C1, 2)
```

These keys **can** hash to different shuffle partitions, allowing multiple tasks to process the hot customer. Distinct salt values are not guaranteed to map to distinct partitions.

## Step 3: Expand the matching rows on the smaller side

If Customers contains only `(C1, John, 0)`, orders salted with `1` or `2` will not match in a join on both `customer_id` and `salt`.

Therefore, expand the smaller side across all salt values:

| customer_id | name | salt |
|---|---|---:|
| C1 | John | 0 |
| C1 | John | 1 |
| C1 | John | 2 |
| C2 | Sarah | 0 |
| C2 | Sarah | 1 |
| C2 | Sarah | 2 |

This replication is **essential**: the smaller-side row must be available for every possible salt assigned to its matching orders.

## Step 4: Join using both columns

```python
result = orders_salted.join(
    customers_salted,
    ["customer_id", "salt"],
    "inner"
)
```

**Result** (excluding the helper salt column):

| order_id | customer_id | amount | name |
|---|---|---:|---|
| 101 | C1 | 100 | John |
| 102 | C1 | 200 | John |
| 103 | C1 | 300 | John |
| 104 | C1 | 400 | John |
| 105 | C1 | 500 | John |
| 106 | C2 | 600 | Sarah |

All six orders are preserved. The skewed customer's work can now be spread across multiple join partitions.

## Complete PySpark example

```python
from pyspark.sql import functions as F

orders = spark.createDataFrame(
    [
        (101, "C1", 100),
        (102, "C1", 200),
        (103, "C1", 300),
        (104, "C1", 400),
        (105, "C1", 500),
        (106, "C2", 600),
    ],
    ["order_id", "customer_id", "amount"]
)

customers = spark.createDataFrame(
    [("C1", "John"), ("C2", "Sarah")],
    ["customer_id", "name"]
)

salt_buckets = 3

# Each order gets exactly one salt: 0, 1, or 2.
orders_salted = orders.withColumn(
    "salt", (F.rand() * salt_buckets).cast("int")
)

# Each customer row is copied for every possible salt.
customers_salted = customers.withColumn(
    "salt", F.explode(F.sequence(F.lit(0), F.lit(salt_buckets - 1)))
)

result = (
    orders_salted
    .join(customers_salted, ["customer_id", "salt"], "inner")
    .drop("salt")
)

result.show()
```

**Note:** Random salts mean the exact salt assignments vary by execution. This is an educational example of a one-to-many join where the smaller side has one row per customer. For production, selectively salt hot keys and ensure replication and join semantics preserve correct row multiplicities.

## Quick test: Why replication matters

**Salted Orders**

| order_id | customer_id | salt |
|---|---|---:|
| 101 | C1 | 0 |
| 102 | C1 | 1 |
| 103 | C1 | 2 |

**Incomplete Customers**

| customer_id | name | salt |
|---|---|---:|
| C1 | John | 0 |

Joining on `customer_id` and `salt` returns **only order 101**.

**Fix:** Add `(C1, John, 1)` and `(C1, John, 2)`. Then all **three orders** match. This was the completed practice question, answered correctly.

## When to use salting — and when not to

- **Use:** A large join has a severe hot-key skew; a few tasks process huge shuffle partitions while most finish quickly; and the cost of replicating the smaller side is manageable.
- **Check first:** Physical join plan, Spark UI, key frequencies, and Adaptive Query Execution (AQE) skew-join handling.
- **Avoid blindly:** Salting adds complexity, extra data replication, and potentially more shuffle work.
- **Prefer broadcast when suitable:** If the other side is genuinely tiny, a Broadcast Hash Join may avoid the large-side shuffle and be simpler.
- **Beware many-to-many joins:** Replication must preserve intended matching pairs; salting does not solve an inherently enormous join output.

## Interview-ready answer

> Salting is a technique to reduce join skew caused by a hot key. I add a salt value to rows on the large skewed side and replicate matching rows from the smaller side across all salt values. Then I join on both the original key and salt. This can distribute one hot key across multiple shuffle partitions while preserving matches. I would first inspect the Spark UI, physical plan, and AQE before adding manual salting.

## Final mental model

```text
WITHOUT SALTING:
C1 → one hash destination → one oversized task

WITH SALTING:
(C1,0) ─┐
(C1,1) ─┼→ potentially different partitions/tasks
(C1,2) ─┘

Replicate matching smaller-side rows for salts 0, 1, 2
→ join on customer_id AND salt
→ preserve valid matches
```
