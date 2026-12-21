# PySpark Testing and Production Troubleshooting — Concepts 89–98

**Basics to advanced | Apache Spark 3.5.6 | Senior Data Engineer interview and production guide**

Continuation of [Data Reading and Writing](day-05-concepts-78-88-data-reading-writing.md). This final guide completes the planned 98-concept batch PySpark curriculum. It covers correctness, observability, performance measurement and failure diagnosis. Structured Streaming, Delta Lake and broader ETL architecture remain separate subjects.

Examples target classic PySpark 3.5.6. Local labs are not substitutes for production-scale measurements. All incident metrics and timelines in this guide are synthetic examples.

## Contents

| Concept | Topic |
|---|---|
| 89 | PySpark unit testing with pytest |
| 90 | DataFrame equality and correctness testing |
| 91 | Spark UI practical walkthrough |
| 92 | Spark event logs and History Server |
| 93 | Spark performance benchmarking |
| 94 | Configuration troubleshooting |
| 95 | Executor lost and container killed errors |
| 96 | Broadcast timeout and broadcast OOM |
| 97 | Driver bottleneck troubleshooting |
| 98 | End-to-end performance case studies |

## Lab environment

Use an isolated local environment with compatible Python and Java versions, PySpark 3.5.6 and pytest. PySpark testing utilities may need optional pandas/PyArrow dependencies in this version.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install "pyspark==3.5.6" pytest "pandas>=1.5,<3" "pyarrow>=4,<16"
java -version
python -c "import pyspark; print(pyspark.__version__)"
```

Select a Python version compatible with the installed dependency versions; Python 3.11 and Java 17 are reasonable lab choices. Pin and review dependency versions for an actual CI environment. Keep Spark UI, event logs and test datasets private.

---

## Concept 89 — PySpark unit testing with pytest

### Basic English

A unit test gives a transformation known input and checks whether the output is what the business expects. It protects against regressions when code is changed.

Example: a customer has three valid transactions and one cancelled transaction. A daily revenue calculation must include only valid transactions.

```text
Input fixture → transformation function → actual output
                                          ↕ compare
                                      expected output
```

Do not test only whether Spark ran without throwing an exception. A successful job may produce incorrect totals, duplicate records or missing values.

### Project structure

```text
spark_lab/
├── transformations.py
├── tests/
│   ├── conftest.py
│   ├── test_transformations.py
│   └── test_quality.py
└── requirements.txt
```

### Step 1 — Write a reusable transformation

File: transformations.py

```python
from pyspark.sql import functions as F

def customer_totals(df):
    return (df.filter((F.col("status") == "SUCCESS")
                      & F.col("amount").isNotNull()
                      & F.col("customer_id").isNotNull())
            .groupBy("customer_id")
            .agg(F.sum("amount").alias("total"),
                 F.count("*").alias("transaction_count")))
```

Separate transformations from source paths, database credentials, orchestration and writes. Accept DataFrames as inputs and return DataFrames when possible. This makes small deterministic tests straightforward.

### Step 2 — Create a shared Spark fixture

File: tests/conftest.py

```python
import pytest
from pyspark.sql import SparkSession

@pytest.fixture(scope="session")
def spark():
    session = (SparkSession.builder
        .master("local[2]")
        .appName("PySparkUnitTests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")
        .getOrCreate())
    yield session
    session.stop()
```

A session-scoped fixture avoids starting a new JVM for every test. Do not run several concurrent SparkContexts inside one process. If using parallel pytest workers, isolate JVMs, ports, directories and resources.

### Step 3 — Write expected-output tests

File: tests/test_transformations.py

```python
from decimal import Decimal
from pyspark.testing import assertDataFrameEqual
from transformations import customer_totals

INPUT_SCHEMA = "customer_id string, status string, amount decimal(18,2)"
OUTPUT_SCHEMA = "customer_id string, total decimal(28,2), transaction_count long"

def test_successful_totals(spark):
    df = spark.createDataFrame([
        ("A", "SUCCESS", Decimal("10.25")),
        ("A", "SUCCESS", Decimal("20.75")),
        ("A", "CANCELLED", Decimal("100.00")),
        ("B", "SUCCESS", Decimal("5.00")),
        ("B", "SUCCESS", None),
        (None, "SUCCESS", Decimal("99.00")),
    ], INPUT_SCHEMA)
    expected = spark.createDataFrame([
        ("A", Decimal("31.00"), 2),
        ("B", Decimal("5.00"), 1)
    ], OUTPUT_SCHEMA)

    assertDataFrameEqual(customer_totals(df), expected)

def test_empty_input(spark):
    df = spark.createDataFrame([], INPUT_SCHEMA)
    expected = spark.createDataFrame([], OUTPUT_SCHEMA)
    assertDataFrameEqual(customer_totals(df), expected)
```

Run from the project directory:

```bash
python -m pytest -q
```

The expected output explicitly reflects the business rule that missing customer IDs and amounts are excluded. If the intended rule is quarantine instead, test that outcome rather than silently filtering.

### Advanced — Parameterized tests

```python
import pytest

@pytest.mark.parametrize("status,expected_count", [
    ("SUCCESS", 1),
    ("CANCELLED", 0),
    (None, 0),
])
def test_status_filter(spark, status, expected_count):
    df = spark.createDataFrame(
        [("A", status, Decimal("1.00"))], INPUT_SCHEMA)
    assert customer_totals(df).count() == expected_count
```

### Testing levels

| Test type | Purpose | Typical execution |
|---|---|---|
| Unit | Validate one transformation | Small local Spark fixture |
| Integration | Validate reader/writer and connectors | Disposable filesystem or test database |
| Contract | Check schemas, grain and constraints | Representative input |
| Regression | Compare known correct behavior after changes | Controlled baseline |
| Performance | Measure runtime and resource trends | Representative cluster/data |
| End-to-end | Validate complete job and safe reruns | Staging environment |

### Common mistakes

- Mocking Spark so extensively that no actual Spark expressions are tested.
- Testing only happy-path records.
- Assuming output order without orderBy.
- Sharing mutable temporary views and configuration across unrelated tests.
- Using production customer records as fixtures.
- Treating local mode as a proof of distributed performance.

**Interview answer:** Test business logic using small explicit DataFrames, assert expected values and schema, include edge cases, then test connectors and distributed behavior separately.

---

## Concept 90 — DataFrame equality and correctness testing

### Basic English

Two DataFrames can have the same count but different values. Even the same total amount can hide duplicate or missing transactions.

```text
Expected: A=100, B=200
Actual:   A=150, B=150

Count: both 2
Total: both 300
Correctness: FAIL
```

### Small fixture equality

Spark 3.5 introduced assertDataFrameEqual and assertSchemaEqual.

```python
from pyspark.testing import assertDataFrameEqual, assertSchemaEqual

actual = spark.createDataFrame([(2, "B"), (1, "A")], "id int, label string")
expected = spark.createDataFrame([(1, "A"), (2, "B")], "id int, label string")

assertDataFrameEqual(actual, expected)
assertSchemaEqual(actual.schema, expected.schema)

assertDataFrameEqual(actual.orderBy("id"), expected.orderBy("id"),
                     checkRowOrder=True)
```

The default row-order check is false. For Spark 3.5.6, do not assume newer Spark 4 assertion parameters are available. The assertion can collect rows to the driver: use it for bounded test fixtures, not huge production comparisons. The 3.5 schema utility ignores nullability differences; use direct schema comparison or explicit field checks when nullability and metadata are contract requirements.

```python
# Strict schema contract, including nullability and metadata:
assert actual.schema == expected.schema
```

### Floating-point vs exact money

```python
a = spark.createDataFrame([(0.1 + 0.2,)], "value double")
b = spark.createDataFrame([(0.3,)], "value double")
assertDataFrameEqual(a, b, rtol=1e-9, atol=1e-12)
```

Tolerance is a numerical policy. Do not use approximate floating-point comparison to mask material financial reconciliation differences. Use decimals or integer minor currency units with an approved scale and rounding policy.

### Distributed multiset comparison

For larger DataFrames, compare all rows and their multiplicities rather than collecting them.

```python
def assert_same_rows(left, right):
    assert left.schema == right.schema, "Schema mismatch"
    # exceptAll resolves columns by position, so align them explicitly.
    right = right.select(*left.columns)
    assert left.exceptAll(right).limit(1).count() == 0, "Unexpected/missing multiplicities"
    assert right.exceptAll(left).limit(1).count() == 0, "Unexpected/missing multiplicities"
```

This comparison can require expensive distributed shuffles, and some complex data types are unsupported in set operations. Normalize schemas and nested values according to the business contract, not arbitrary string conversions. A one-row limit does not guarantee the upstream comparison is cheap.

### Data quality assertions

```python
from pyspark.sql import functions as F

def validate_transactions(df):
    assert df.filter(F.col("txn_id").isNull()).limit(1).count() == 0
    assert (df.groupBy("txn_id").count()
            .filter(F.col("count") > 1).limit(1).count() == 0)
    assert df.filter(F.col("amount").isNull()).limit(1).count() == 0
```

For recurring production checks, consider a combined aggregation instead of many separate full scans.

```python
def quality_summary(df):
    return df.agg(
        F.count("*").alias("rows"),
        F.count("txn_id").alias("nonnull_ids"),
        F.countDistinct("txn_id").alias("distinct_nonnull_ids"),
        F.sum(F.when(F.col("amount").isNull(), 1).otherwise(0)).alias("null_amounts"),
        F.sum("amount").alias("amount_total")
    )
```

Handle empty input explicitly: SUM on an empty relation can return NULL. countDistinct ignores NULL. Approximate distinct counts cannot prove uniqueness.

### Testing an intentional failure

```python
bad = spark.createDataFrame([
    (1, 100), (1, 200), (2, 50)
], "txn_id long, amount long")

dups = bad.groupBy("txn_id").count().filter("count > 1")
assert dups.first()["txn_id"] == 1
```

### What to test in senior interviews

| Edge case | Why it matters |
|---|---|
| Empty input | Aggregation and publication semantics |
| Duplicate keys | Join multiplication and idempotency |
| Equal timestamps | Deterministic tie-breakers |
| NULL/NaN | Different missing-data semantics |
| Invalid amounts | Safe conversion and quarantine |
| Time-zone changes | Day boundaries and DST |
| Very large values | Decimal precision/overflow |
| Missing dimension | Outer-join and rejection policy |

**Interview trap:** Equal counts and checksums alone are not proof of identical data. Exact distributed comparison is costly but can be necessary for high-risk changes. Use an appropriate verification strategy for the required assurance.

---

## Concept 91 — Spark UI practical walkthrough

### Basic English

The Spark UI is the application dashboard. It helps answer four questions:

1. What is Spark executing?
2. Where is it spending time?
3. Which tasks are slow or failing?
4. Which resource or operator explains the problem?

For a live application the UI typically starts on driver port 4040; another port may be used when occupied. Cluster-managed applications often expose it through a proxy. Use approved access controls rather than exposing it publicly.

### UI map

| Tab | What to inspect |
|---|---|
| Jobs | Job duration, status, DAG and linked stages |
| Stages | Task counts, duration distribution, input, shuffle, spill, failures |
| SQL / DataFrame | Physical plan, operator metrics, adaptive execution |
| Executors | Active/dead executors, task counts, memory and GC metrics |
| Storage | Cached datasets and persisted partitions |
| Environment | Explicit Spark configuration and runtime environment |

Not every metric is populated in every application or deployment.

### Step-by-step lab: deliberately create skew

```python
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.master("local[4]")
         .appName("SparkUISkewLab")
         .config("spark.sql.adaptive.enabled", "false")
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())

source = spark.range(200000, numPartitions=8)
skewed = source.withColumn(
    "key", F.when(F.col("id") < 180000, F.lit("HOT"))
    .otherwise(F.concat(F.lit("K"), (F.col("id") % 100).cast("string"))))

hashed = skewed.repartition(8, "key")
distribution = (hashed.groupBy(F.spark_partition_id().alias("pid"))
                .count().orderBy(F.desc("count")))
distribution.show()
hashed.explain("formatted")
print(spark.sparkContext.uiWebUrl)
input("Inspect the Spark UI, then press Enter to stop: ")
spark.stop()
```

Expected: one hash destination contains at least 180,000 records. Other keys can collide with it. The exact task and partition IDs depend on the hash and runtime.

### Reading the Stages tab

Synthetic stage:

| Metric | Median task | Maximum task |
|---|---:|---:|
| Duration | 20 s | 900 s |
| Shuffle read | 180 MiB | 18 GiB |
| Disk spill | 0 | 25 GiB |
| Records | 400,000 | 40,000,000 |

The largest task reads approximately 102.4 times the median bytes (18 × 1024 / 180). This is strong evidence of an imbalanced workload, but inspect the key distribution and plan before choosing a fix.

### Distinguishing different symptoms

| Evidence | Likely explanation | Next step |
|---|---|---|
| One task much larger in bytes/records | Data skew | Profile keys and upstream operation |
| One task same bytes but slow on one host | Straggler / host issue | Compare executor, CPU, disk, network |
| All tasks high GC and spill | Memory pressure / oversized working set | Reduce per-task work or concurrency |
| Many tasks finish in milliseconds | Excessive scheduling granularity | Reduce tiny tasks / review AQE |
| Very few tasks, many idle cores | Low parallelism or serial operation | Inspect scans, global windows, coalesce |
| High remote shuffle fetch wait | Slow shuffle producer or network/I/O | Correlate host and fetch metrics |

Metrics must be read together. A large spill amount alone is not proof of a failure, and low executor CPU may indicate I/O or scheduling limits rather than insufficient cores.

### SQL plan walkthrough

```text
AdaptiveSparkPlan
  SortMergeJoin
    Sort
      Exchange hashpartitioning(customer_id, 200)
        FileScan parquet
    Sort
      Exchange hashpartitioning(customer_id, 200)
        FileScan parquet
```

Inspect both branches:

- Scan: files read, bytes, rows, pushed and partition filters.
- Exchange: shuffle data volume and partition distribution.
- Sort: spill and sort metrics.
- Join: output row count and strategy.
- AQE: whether final plan changed from initial plan.

Use the executed query's SQL UI after the representative action. An explain before execution may show only the initial adaptive plan.

### Timing nuance

Stage duration is wall-clock time, not the sum of all task durations. If 100 tasks take 10 seconds each on 100 available slots, total task time is roughly 1,000 seconds but the ideal stage wall-clock time is roughly 10 seconds. Actual overhead and dependencies matter.

**Interview:** Begin with the slow stage, examine maximum versus median task metrics, correlate operator and executor evidence, then select an intervention. Do not start by changing random configuration settings.

---

## Concept 92 — Spark event logs and History Server

### Basic English

The live Spark UI is tied to a running application. Event logs persist information about application execution so the History Server can reconstruct a historical view after the application finishes.

```text
Spark driver → scheduler/query events → durable event log directory
                                        ↓
                                  History Server
                                        ↓
                          Historical Jobs / Stages / SQL UI
```

Event logs are different from driver and executor stdout/stderr. They do not automatically contain every exception detail, machine metric or business record. Preserve complementary logs and cluster-manager diagnostics.

### Enable event logging

Local example:

```bash
mkdir -p /tmp/spark-study-events
spark-submit --master 'local[4]' \
  --conf spark.eventLog.enabled=true \
  --conf spark.eventLog.dir=file:///tmp/spark-study-events \
  job.py
```

On a real cluster use a durable approved filesystem URI accessible to the driver and History Server. Do not use driver-local storage if it will disappear with the container.

### Start a local History Server

For a full Spark binary distribution:

```bash
export SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=file:///tmp/spark-study-events"
"$SPARK_HOME/sbin/start-history-server.sh"
```

The default History Server web port is 18080. Startup scripts may not be available in every pip-only installation. Stop it when the lab is complete using the corresponding stop-history-server script. Configure authentication/authorization and secure network access in production.

### Relevant configuration

| Property | Spark 3.5.6 default / meaning |
|---|---|
| spark.eventLog.enabled | false |
| spark.eventLog.dir | file:///tmp/spark-events |
| spark.eventLog.compress | false |
| spark.eventLog.rolling.enabled | false |
| spark.history.fs.logDirectory | file:/tmp/spark-events |
| spark.history.ui.port | 18080 |

Rolling logs can help manage long-running applications. History Server rolling-log compaction can be lossy: it may discard certain historical events, so evaluate audit and troubleshooting requirements before enabling retention/compaction policies.

### REST API

The monitoring REST API is typically rooted at /api/v1 on live application and History Server endpoints.

```bash
curl -fsS http://localhost:18080/api/v1/applications
# Substitute actual application ID and attempt path if required.
curl -fsS http://localhost:18080/api/v1/applications/APP_ID/stages
```

Use the cluster's authenticated/proxied endpoint where required. Do not expose credentials or raw event logs in public issue reports.

### Incident workflow

Capture:

- Application ID and attempt ID.
- Job/stage/task IDs and failure timestamps.
- Driver and executor logs.
- Effective configuration and Spark/runtime version.
- Executed physical plan and operator metrics.
- Input volume, file counts and data distribution.
- Cluster-manager events, node health and resource usage.

Archive relevant evidence according to retention and privacy rules. Event logs may include query plans, paths and configuration, so treat them as potentially sensitive.

**Interview:** Why can a History Server show incomplete information? Event logging might be disabled, logs may be missing/incomplete/compacted, retained UI state can be limited, and executor logs are a separate source.

---

## Concept 93 — Spark performance benchmarking

### Basic English

Benchmarking measures whether a change actually improves performance without changing business results.

A good experiment holds the input, resources, configuration and output requirements constant except for the variable being tested.

```text
Baseline → measure → change one factor → measure → compare
          ↘ verify correctness before accepting change ↗
```

### Lazy evaluation trap

```python
from time import perf_counter

start = perf_counter()
df = spark.range(1000000).filter("id > 100")
print(perf_counter() - start)
```

This mainly measures plan construction, not full execution. A representative action is needed.

Another trap: count() can prune unused expressions. If you compare a costly Python UDF with a built-in and call count() without requiring the computed column, Spark may eliminate the work you intend to benchmark.

### Local benchmark lab

```python
from statistics import median
from time import perf_counter
from pyspark.sql import functions as F

base = spark.range(1_000_000, numPartitions=8)
baseline_partitions = spark.conf.get("spark.sql.shuffle.partitions")

def build_query(n):
    spark.conf.set("spark.sql.shuffle.partitions", str(n))
    return (base.withColumn("key", F.col("id") % 10000)
            .groupBy("key").agg(F.sum("id").alias("total")))

def run_once(n):
    start = perf_counter()
    q = build_query(n)
    # This scalar action requires the aggregate results.
    result = q.agg(F.sum("total").alias("grand_total")).first()[0]
    return perf_counter() - start, result

try:
    for n in (16, 64):
        run_once(n)  # warm-up; not included
    samples = {16: [], 64: []}
    # Alternate variants to reduce simple time-order bias.
    for trial in range(4):
        order = (16,64) if trial % 2 == 0 else (64,16)
        for n in order:
            elapsed, total = run_once(n)
            assert total == 499999500000
            samples[n].append(elapsed)
    for n, values in samples.items():
        print(n, "seconds", values, "median", median(values))
finally:
    spark.conf.set("spark.sql.shuffle.partitions", baseline_partitions)
```

AQE may coalesce both configurations to similar effective partition counts; inspect final plans. For an isolated initial-partition experiment, temporarily disable AQE and restore it afterward. A total assertion validates one invariant, not full row equality; add a two-way output comparison before adopting the optimization.

### Metrics to report

| Metric | Why it matters |
|---|---|
| Elapsed time | SLA and user latency |
| Executor/core-hours | Resource usage |
| Input bytes/files | Scan efficiency |
| Shuffle read/write bytes | Data movement |
| Maximum and median task duration | Skew/stragglers |
| Disk and memory spill | Working-set pressure |
| GC time | JVM pressure |
| Output rows, file count and bytes | Correctness/layout |
| Failure/retry count | Stability |

Memory bytes spilled and disk bytes spilled are distinct measures, often reflecting different representations; do not add them as though they represent unique lost data.

### Worked cost comparison

Synthetic benchmark:

| Variant | Runtime | Average executors | Executor-hours |
|---|---:|---:|---:|
| A | 60 min | 20 | 20 |
| B | 40 min | 25 | 16.67 |
| C | 25 min | 60 | 25 |

B is 33.3% faster in elapsed time and uses approximately 16.7% fewer executor-hours than A. C is fastest but consumes more executor-hours than A. Actual cloud billing depends on node/compute pricing, autoscaling, shared infrastructure and other resources.

### Benchmark hygiene

- Use identical immutable inputs and equivalent outputs.
- Record runtime versions and actual resource allocation.
- Separate cold starts from warm-cache results.
- Repeat trials; report median and variability.
- Do not clear shared production caches for experiments.
- Benchmark skewed and representative days, not only a tiny clean sample.
- Avoid claiming statistical significance from a single run.

**Interview:** A 30% runtime improvement is not automatically a cost improvement. Compare both resource consumption and SLA, then verify correctness.

---

## Concept 94 — Spark configuration troubleshooting

### Basic mental model

A setting can be valid but ineffective because it was applied at the wrong time, overridden, unsupported by the runtime, or irrelevant to the bottleneck.

```text
Configuration → actual effective value → executed plan → measured effect
```

### Check effective configuration

```python
keys = [
    "spark.sql.shuffle.partitions",
    "spark.sql.adaptive.enabled",
    "spark.sql.adaptive.skewJoin.enabled",
    "spark.sql.autoBroadcastJoinThreshold",
    "spark.sql.files.maxPartitionBytes",
]
for key in keys:
    print(key, spark.conf.get(key))

sc = spark.sparkContext
for key in ("spark.executor.memory", "spark.executor.cores",
            "spark.dynamicAllocation.enabled"):
    print(key, sc.getConf().get(key, "(not explicitly set)"))
```

SparkContext getConf may not show implicit defaults. SQL runtime settings can differ from application startup configuration. Avoid printing all properties if they could expose secrets.

### Startup vs runtime

| Setting | Typical application point |
|---|---|
| Driver JVM heap | Before launch |
| Executor memory/cores | Deployment/startup |
| Dynamic allocation enabled | Application startup |
| SQL shuffle partitions | Before relevant query execution |
| AQE settings | Before relevant query execution |
| SQL time zone | Before parsing/calculation |

A programmatic SparkConf generally has precedence over submit and defaults, but deployment-time settings must be supplied before the relevant processes start. Managed runtime policies can enforce different values.

### Common problems and remedies

| Complaint | Investigation |
|---|---|
| Setting shuffle partitions=1000 still yields fewer tasks | AQE coalescing, existing distribution, physical plan |
| Executor memory change has no effect | Already-running JVMs; restart with correct submit options |
| Broadcast threshold set to -1 but broadcast remains | Explicit hints or other eligible broadcast planning; inspect plan and adaptive threshold |
| DPP enabled but no pruning | Unsupported scan/join, cost/statistics, key expressions |
| Dynamic allocation max=100 but only 10 executors | Queue/quota/node availability, backlog, resource requests |
| 256 MiB target yet one huge partition | Skew; target is not a hard partition-size limit |
| Cache declared but Storage tab empty | Cache may not have been materialized by an action |

### Configuration decision exercise

A job uses 16 executors × 4 cores, one CPU per task and 200 shuffle partitions. Measured shuffle size is 800 GiB.

```text
Slots = 64
Average shuffle bytes per partition = 800/200 = 4 GiB
Ideal target at 128 MiB = 800 × 1024/128 = 6400 partitions
Ideal task waves at 64 slots = 100
```

6400 is a starting calculation, not an automatic recommendation. If large aggregate states or hot keys dominate, simply increasing partitions can fail. Inspect median/max sizes and operator requirements first. Use AQE and benchmark appropriate targets.

### Production change checklist

1. Record baseline and error evidence.
2. Identify the configuration's scope and version-specific default.
3. Set it at the correct lifecycle phase.
4. Verify the effective value and executed plan.
5. Compare representative runs and correctness.
6. Document rollback and deployment policy.

**Interview:** The best configuration is not a universal list of magic numbers. It is a measured, reproducible response to the workload's actual bottleneck.

---

## Concept 95 — Executor lost and container killed errors

### Basic English

Executors are worker processes. If an executor disappears, the driver may report ExecutorLostFailure or related task errors. The label tells you what happened, not necessarily why it happened.

### JVM heap vs container memory

```text
Executor container
├── JVM heap
│   ├── execution memory
│   ├── cached data
│   └── other JVM objects
├── native / JVM non-heap / process overhead
├── Python worker processes
└── separately configured memory allocations
```

For applicable YARN/Kubernetes resource accounting, requested memory includes executor heap, memory overhead, enabled configured off-heap memory and separately configured PySpark memory when set. Do not double count ordinary Python worker memory that is already covered by overhead.

### Failure classification

| Evidence | Possible cause |
|---|---|
| java.lang.OutOfMemoryError: Java heap space | JVM heap exhausted |
| GC overhead limit exceeded | Excessive GC with little reclaimable memory |
| Kubernetes termination reason OOMKilled | Container/process memory limit event |
| Exit code 137 | SIGKILL; can indicate OOM but not proof by itself |
| Python worker exited unexpectedly | Python/native error, memory, crash or environment |
| Heartbeat timeout | Host trouble, long GC, networking, overloaded executor |
| Disk full / no space left | Shuffle/local storage exhausted |
| Preempted / evicted executor | Manager or infrastructure resource policy |

YARN and Kubernetes diagnostics differ. Read the earliest cause from logs and manager events rather than inferring it solely from a generic Spark exception.

### Worked memory case

Executor heap: 12 GiB. Overhead: 2 GiB. No explicit off-heap/PySpark allocations. Container request: 14 GiB.

Illustrative resident footprint:

- JVM heap used: 10 GiB.
- JVM/native memory: 1.2 GiB.
- Four Python workers: 0.9 GiB each.
- Combined simplified total: 14.8 GiB.

Even though the JVM heap is not full, the overall process/container footprint can exceed 14 GiB. Actual OS accounting is more complex than adding individual RSS values because of shared memory and accounting rules.

### Diagnose before fixing

- Does one partition or all partitions fail?
- Is the failure associated with a join, sort, aggregate, cache or Python operation?
- Are Python workers growing while heap metrics remain normal?
- Are executor cores too high for the working set?
- Did the same host repeatedly fail?
- Was the executor preempted, decommissioned or killed due to disk/node pressure?
- Did the driver see a later shuffle fetch failure because the producer disappeared?

### Interventions

| Root cause | Possible response |
|---|---|
| Hot join key | Safe broadcast, AQE skew splitting, targeted salting |
| Large build-side hash table | Alternative join strategy, smaller eligible partitions |
| High task concurrency | Fewer cores/tasks per executor or more appropriate memory shape |
| Python/native pressure | Built-ins, bounded batches, suitable overhead and worker memory |
| Excessive caching | Unpersist unnecessary intermediates |
| Disk exhausted | Provision/monitor local storage, reduce shuffle/spill |
| Node failure/preemption | Manager policies, retries, reliable shuffle preservation |

Never deliberately trigger production OOM to test recovery. Use bounded sandbox failure injection under controlled resources.

### Interview incident

A reduce stage reports FetchFailed after several executor OOMs. The first problem is the lost producer executor. Increasing fetch retry counts may repeat the symptom without solving the memory issue.

**Interview answer:** Differentiate heap OOM, total container memory, Python worker failure and infrastructure termination. Tie evidence to the responsible operator and resource, then tune the actual cause.

---

## Concept 96 — Broadcast timeout and broadcast OOM

### Basic English

Broadcast hash join builds a hashed relation from one side and distributes it to executors. Broadcast avoids a key-based shuffle of the other side, but building, serializing, transferring and storing the relation consumes resources.

```text
Build-side scan → execute/collect build relation → prepare hash relation
                                             → broadcast blocks
                                             → executor-side lookup
```

The build process can stress the driver and executors. A compressed 300 MiB Parquet table may decode into a much larger in-memory relation.

### Relevant defaults (Spark 3.5.6)

| Setting | Default | Meaning |
|---|---|---|
| spark.sql.autoBroadcastJoinThreshold | 10 MiB | Static automatic size threshold |
| spark.sql.broadcastTimeout | 300 s | Broadcast wait timeout |
| spark.sql.adaptive.autoBroadcastJoinThreshold | Unset | Adaptive threshold falls back to static threshold when unset |

An explicit broadcast hint can override automatic thresholds, but it does not override memory or implementation limits. Not every join type supports building either side. Spark 3.5 includes hard broadcast relation limits; even without them, practical memory limits can be much lower.

### Safe small-table example

```python
from pyspark.sql import functions as F

fact = spark.range(100000).withColumn("key", F.col("id") % 100)
dim = spark.range(100).select(
    F.col("id").alias("key"), F.concat(F.lit("K"), F.col("id")).alias("label"))

q = fact.join(F.broadcast(dim), "key", "left")
q.explain("formatted")
assert q.count() == 100000
```

Inspect BroadcastExchange and BroadcastHashJoin. Validate dimension uniqueness before assuming the join preserves fact-row count.

### Why broadcast timeout occurs

The timeout can include waiting for upstream build-side computation, preparation and broadcast availability; it is not necessarily a slow network transfer alone.

| Evidence | Investigation |
|---|---|
| Build-side scan is slow | Source I/O, partition pruning, small files |
| Build-side has heavy upstream aggregation | Shuffle, skew, spill |
| Driver memory increases sharply | Build relation size and driver pressure |
| Executors fail after receiving broadcast | Broadcast footprint plus concurrent tasks |
| Network errors during distribution | Connectivity and cluster health |
| Unexpected broadcast on large relation | Hints, inaccurate statistics, adaptive selection |

### Troubleshooting playbook

1. Identify which relation is broadcast in the executed plan.
2. Inspect BroadcastExchange metrics, upstream stages and errors.
3. Filter/project unused rows and columns if semantics permit.
4. Check actual build relation size and available driver/executor memory.
5. Remove unnecessary broadcast hints and allow a shuffle join if appropriate.
6. Raise timeout only if legitimate build work is slow and the broadcast is otherwise safe.
7. Validate result cardinality and compare end-to-end performance.

### Disable automatic broadcast for comparison

```python
old_static = spark.conf.get("spark.sql.autoBroadcastJoinThreshold")
# Adaptive setting may be unset; preserve it if explicitly present.
try:
    old_adaptive = spark.conf.get("spark.sql.adaptive.autoBroadcastJoinThreshold")
except Exception:
    old_adaptive = None

try:
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
    alternative = fact.join(dim, "key")
    alternative.explain("formatted")
    assert alternative.count() == 100000
finally:
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", old_static)
    if old_adaptive is None:
        spark.conf.unset("spark.sql.adaptive.autoBroadcastJoinThreshold")
    else:
        spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", old_adaptive)
```

This disables automatic threshold-based selection for the experiment, not all possible broadcasts (e.g. explicit hints or nested-loop fallback for certain joins).

### Senior calculation

A prepared broadcast relation occupies approximately 800 MiB on each participating executor. With 80 executors, the aggregate replicated footprint can be roughly 62.5 GiB across the cluster. Per-executor availability, serialized/deserialized representation, task working memory and reuse matter. The footprint is not necessarily multiplied by the number of task slots within each executor.

**Interview:** Increasing broadcastTimeout does not make an oversized relation safe. Use actual relation size, driver/executor headroom and alternative plans.

---

## Concept 97 — Driver bottleneck troubleshooting

### Basic English

The driver coordinates Spark. It builds and optimizes plans, schedules work, tracks execution state and receives results requested by the application. Even with many idle executors, the job can be limited by the driver.

### Common driver bottlenecks

| Pattern | Effect |
|---|---|
| collect() on huge data | Driver JVM/Python memory pressure |
| toPandas() on huge data | Full result collected into Python-side memory |
| Millions of tiny tasks/files | Scheduling and metadata pressure |
| Repeated withColumn in loops | Excessively large logical plans |
| Long chains of unions | Deep/large planning trees |
| Large broadcast build side | Driver preparation/serialization pressure |
| Many simultaneous jobs | Scheduling and status metadata overhead |
| Large local objects captured in closures | Task serialization and distribution cost |

### Driver result limit

spark.driver.maxResultSize defaults to 1g in Spark 3.5.6. It limits serialized results returned by an action; it is not a guarantee that deserialized objects will fit in driver memory.

Setting it to 0 disables the limit, potentially allowing a driver OOM. Increasing executor memory does not solve a driver-side collect problem.

### Replace dangerous patterns

```python
# Risk: collecting the entire distributed dataset
# rows = large_df.collect()

# Bounded inspection only
large_df = spark.range(100000)
print(large_df.limit(5).collect())

# Distributed processing
summary = large_df.agg(F.sum("id").alias("total")).first()
print(summary)
```

Use distributed writes for large outputs. toLocalIterator can reduce peak result collection compared with collect, but may still require memory for a large partition and can be unsuitable for huge serial processing. Prefetching can increase partition memory requirements.

### Excessive logical plan example

```python
base = spark.range(10)

# Repeated projection layers can create a large plan:
loop_df = base
for i in range(50):
    loop_df = loop_df.withColumn(f"c{i}", F.col("id") + i)

# Prefer one projection when expressions are independent:
single = base.select("*", *[
    (F.col("id") + i).alias(f"c{i}") for i in range(50)
])
assert loop_df.exceptAll(single).count() == 0
```

Catalyst can collapse some projections; plan construction/analysis overhead can still matter. If expressions depend on newly generated columns, group compatible projections deliberately instead of blindly combining them.

### How to identify the driver problem

- Long delay before stages appear: investigate analysis, planning, file listing and submission.
- Driver CPU high, executors idle: inspect driver logs, thread dumps where authorized, and query plan size.
- Failure after collect/toPandas: inspect result size, driver JVM heap and Python process memory.
- Huge number of tasks: inspect scheduling delay, file count and partition count.
- Repeated query actions: inspect whether a reusable materialization is justified.

Checkpointing can truncate lineage and logical plans in appropriate cases, but adds materialization I/O and recovery requirements. Cache is not automatically a substitute for a durable checkpoint.

### Interview scenario

A job reads 500 GiB, computes a small aggregation, and then calls collect on the aggregate. The source volume alone does not determine driver safety: the actual returned result matters. Conversely, collecting a 10 GiB result can be dangerous even when the source is only 10 GiB.

**Interview answer:** Identify whether time and memory are consumed in driver planning, scheduling, broadcast preparation or result collection. Reduce unnecessary metadata/work and keep results distributed or bounded.

---

## Concept 98 — End-to-end Spark performance case studies

These cases combine concepts 1–98. Metrics are illustrative, not observations from a live production environment.

### Case 1 — 700 GiB fact join with a 5 MiB dimension

**Symptoms**

- SortMergeJoin with Exchange on both sides.
- Large fact-side shuffle and sort.
- Dimension estimated at 5 MiB after filtering.
- Dimension has one row per customer key.

**Diagnosis**

The small dimension may be a candidate for safe broadcast. Check actual prepared size, available memory, join type and dimension uniqueness.

```python
from pyspark.sql import functions as F

# lab-scale equivalent
fact = spark.range(100000).withColumn("customer_id", F.col("id") % 100)
dimension = spark.range(100).select(
    F.col("id").alias("customer_id"), F.lit("active").alias("status"))

assert dimension.groupBy("customer_id").count().filter("count > 1").count() == 0
candidate = fact.join(F.broadcast(dimension), "customer_id", "left")
candidate.explain("formatted")
assert candidate.count() == fact.count()
```

**Acceptance:** correct matched/unmatched records, reduced shuffle and no broadcast/heap pressure. Do not promise a particular speedup before measurement.

### Case 2 — One 20 GiB partition, median 200 MiB

**Symptoms**

- 199 tasks finish rapidly; one task runs for 40 minutes.
- Maximum shuffle read is 20 GiB; median 200 MiB.
- Same task spills heavily.

```text
Max/median ratio = 20 × 1024 / 200 = 102.4
```

**Diagnosis:** likely skew. Identify whether the partition came from a hot key, input file, row expansion or another transformation.

**Fix selection:**

- Physical imbalance without required key grouping: repartition.
- Hot join key with small dimension: broadcast if safe.
- Eligible shuffle join: AQE skew optimization.
- Persistent hot-key join: targeted salting with matching-side expansion.
- Many-to-many explosion: correct business grain/cardinality rather than only redistributing unavoidable output.

Increasing hash partition count does not split a single hot key by itself.

### Case 3 — 400,000 small files, slow scan

**Symptoms**

- Files average 1 MiB.
- Long listing and metadata time.
- Many tiny scan tasks.
- Subsequent transformation is relatively fast.

**Diagnosis:** small-file and metadata overhead rather than join skew.

```text
400,000 MiB / 256 MiB ≈ 1563 target files
```

This is a global estimate; choose per-storage-partition counts based on measured compressed output.

**Fix:** controlled rewrite to separate staging, validate, publish safely, and prevent tiny writes. Adjust scan packing as a separate improvement. Never assume changing shuffle.partitions compacts existing files.

### Case 4 — Frequent executor loss followed by FetchFailed

**Symptoms**

- Container killed errors appear before final-stage fetch failures.
- High Python worker memory and several concurrent UDF tasks.
- JVM heap is not fully utilized.

**Diagnosis:** possible container overhead pressure. Confirm with cluster-manager memory events and process metrics.

**Fix:** replace equivalent UDFs with built-ins; reduce per-task batch/working-set pressure; adjust executor concurrency and overhead where justified; verify shuffle preservation and disk health. Do not blindly increase retries.

### Case 5 — Cluster utilization is only 5%

**Symptoms**

- 40 executors × 4 cores = 160 task slots.
- Stage has 8 runnable tasks.
- Most executors idle.

```text
Maximum ordinary task-slot utilization for this stage = 8 / 160 = 5%
```

Actual CPU utilization can be lower if tasks wait for I/O.

**Diagnosis:** source split count or a transformation creates insufficient parallel work. Inspect unsplittable input files, global windows, coalesce(1), output writer requirements or oversized partitions.

**Fix:** improve parallelism at the earliest safe stage; if the scan is intrinsically unsplittable, fix the source layout. More executors alone cannot create more independent tasks.

### Case 6 — Job is fast but financial totals are wrong

**Symptoms**

- Runtime improved by 40% after a join rewrite.
- Output amount sum increased by 15%.
- Fact rows now join multiple dimension records.

**Diagnosis:** correctness regression. The join may have changed from intended many-to-one to many-to-many.

```python
f = spark.createDataFrame([(1, "A", 100), (2, "B", 200)],
                           "txn_id long, customer_id string, amount long")
d = spark.createDataFrame([("A","old"),("A","new"),("B","new")],
                           "customer_id string, status string")
wrong = f.join(d, "customer_id", "left")
assert f.agg(F.sum("amount")).first()[0] == 300
assert wrong.agg(F.sum("amount")).first()[0] == 400
```

**Fix:** choose the correct effective record with a deterministic business rule, or perform an as-of join when historical status is required. Reject the optimization until outputs are validated.

### Case 7 — Driver OOM with healthy executors

**Symptoms**

- All distributed stages finish.
- Driver crashes during toPandas.
- Executor memory and spill are normal.

**Diagnosis:** result collection, not cluster compute.

**Fix:** retain processing in Spark, aggregate before collecting or write distributed output. Use bounded samples for inspection. Increasing executor memory or disabling maxResultSize is not the primary solution.

### Case 8 — Production regression after configuration change

**Symptoms**

- shuffle.partitions increased from 200 to 10,000.
- Runtime worsens despite lower average partition sizes.
- Most tasks are extremely short; scheduler delay increases.

**Diagnosis:** excess task granularity. Compare effective AQE partition counts, scheduler overhead and previous stage distribution.

**Fix:** restore known-good settings, select a measured target from shuffle volume and working-set pressure, then rerun a controlled benchmark.

---

## Integrated incident response playbook

```text
Job slow / failed / output incorrect
    |
    +-- Output incorrect? → stop publication; reconcile grain, counts, values
    |
    +-- Application failed? → find earliest driver/executor/manager error
    |
    +-- Application slow? → locate critical stage in Spark UI
                             |
                             +-- Scan bottleneck → pruning, files, splits, codecs
                             +-- Shuffle bottleneck → join, aggregation, distribution
                             +-- Skew → max/median, key frequencies, source expansion
                             +-- Memory → heap, Python, overhead, spill, concurrency
                             +-- Scheduling → task count, slots, queues, startup
                             +-- Driver → planning, metadata, collect, broadcast
    |
    +-- Make smallest justified change
    +-- Verify equivalent output
    +-- Benchmark, record costs, document rollback
```

### Evidence template for production incidents

| Field | Record |
|---|---|
| Application ID / attempt | |
| Spark and platform version | |
| Input snapshot and size | |
| Failed/slow stage and operator | |
| Median/max task duration | |
| Median/max input or shuffle bytes | |
| Driver/executor logs and earliest error | |
| Effective resource and SQL settings | |
| Root-cause hypothesis | |
| Candidate change and expected metric | |
| Correctness validation | |
| Measured before/after and cost | |
| Rollback plan | |

## Senior interview rapid-fire questions

| Question | Strong answer |
|---|---|
| Why unit-test PySpark transformations? | Validate business logic and prevent regressions independently of production connectors. |
| Can assertDataFrameEqual compare billion-row production tables safely? | It can collect data; use bounded fixtures and distributed validation for large inputs. |
| Do equal row counts prove equality? | No; values and duplicate multiplicities can differ. |
| How do you verify unordered DataFrames? | Use unordered assertions on small fixtures or two-way exceptAll for supported aligned schemas. |
| Why test exact schema separately? | Utility comparisons may ignore nullability; the business contract can require strict equality. |
| Where do you start with a slow Spark job? | SQL and Stages tabs; identify the critical stage and operator. |
| What metric reveals skew? | Compare max/median task bytes, records and duration. |
| Are high spill bytes always a failure? | No; spill can be normal, but excessive spill may indicate pressure. |
| What is the History Server? | Reconstructs historical application information from persisted event logs. |
| Are event logs the same as executor logs? | No; preserve both where required. |
| Why benchmark with a result-dependent action? | Lazy evaluation and projection pruning may skip the work being tested. |
| Does faster mean cheaper? | Not always; compare executor/node time and other costs. |
| Why does a configuration change appear ineffective? | Wrong scope, timing, managed policies, AQE or irrelevant bottleneck. |
| What does exit 137 mean? | SIGKILL; inspect manager events before concluding OOM. |
| Can executor OOM cause FetchFailed? | Yes, required producer shuffle blocks may disappear. |
| Does increasing broadcastTimeout fix broadcast OOM? | No. It only changes wait behavior. |
| Why can a compressed table be unsafe to broadcast? | Decoded/hash representation can be much larger. |
| Why is driver.maxResultSize not a memory guarantee? | Serialized results can expand in memory. |
| Can more executors fix an eight-task stage? | No; task parallelism limits usable slots. |
| What is the best optimization rule? | Diagnose, preserve semantics, benchmark and verify. |

## Hands-on capstone checklist

- [ ] Create pytest fixtures and test successful, empty, NULL and duplicate inputs.
- [ ] Compare two DataFrames that have equal counts but different values.
- [ ] Demonstrate deterministic ranking/deduplication with tie-breakers.
- [ ] Run a local skew lab and inspect the Spark UI.
- [ ] Save event logs and open the History Server.
- [ ] Retrieve stage data using the local monitoring REST API.
- [ ] Benchmark two shuffle configurations with repeated trials and equivalent outputs.
- [ ] Inspect initial and final adaptive plans.
- [ ] Diagnose a synthetic executor loss / FetchFailed timeline.
- [ ] Compare a safe broadcast join with an automatic shuffle alternative.
- [ ] Replace an unbounded collection pattern with distributed output.
- [ ] Write a complete incident report using the evidence template.
- [ ] Explain all eight case studies aloud without notes.

## Curriculum completion — 98 concepts

| Section | Concepts | Documentation |
|---|---|---|
| Spark fundamentals | 1–13 | Existing |
| Spark internals | 14–26 | [Guide](day-05-concepts-14-26-spark-internals.md) |
| Cluster management | 27–38 | [Guide](day-05-concepts-27-38-cluster-management-configuration.md) |
| Advanced optimization | 39–53 | [Guide](day-05-concepts-39-53-advanced-spark-optimization.md) |
| DataFrame operations | 54–77 | [Guide](day-05-concepts-54-77-dataframe-operations.md) |
| Reading and writing | 78–88 | [Guide](day-05-concepts-78-88-data-reading-writing.md) |
| Testing and troubleshooting | 89–98 | This guide |

Documentation completion does not imply individual mastery, runtime validation or coverage of every possible Spark topic.

## Devil's advocate / top 1% engineering approach

An engineer who memorizes all 98 concepts but cannot investigate an actual failed job is not yet production-ready. Conversely, an engineer who changes configurations without understanding the physical plan may introduce subtle data loss.

Prioritize three competencies:

1. **Correctness:** write reliable transformations, deterministic tests and reconciliation checks.
2. **Diagnosis:** connect evidence from Spark UI, plans, event logs and manager diagnostics to a root cause.
3. **Measurement:** prove improvement on representative data with reproducible performance and cost metrics.

The next practical step is a timed mock interview and a hands-on benchmark/failure-diagnosis lab. Practice explaining why rejected alternatives are unsuitable, not only why the selected solution works.

## Official references (Apache Spark 3.5.6)

- [PySpark testing utilities](https://spark.apache.org/docs/3.5.6/api/python/reference/pyspark.testing.html)
- [assertDataFrameEqual](https://spark.apache.org/docs/3.5.6/api/python/reference/api/pyspark.testing.assertDataFrameEqual.html)
- [Testing utility source](https://spark.apache.org/docs/3.5.6/api/python/_modules/pyspark/testing/utils.html)
- [Spark Web UI](https://spark.apache.org/docs/3.5.6/web-ui.html)
- [Monitoring and Instrumentation / History Server / REST API](https://spark.apache.org/docs/3.5.6/monitoring.html)
- [Spark configuration](https://spark.apache.org/docs/3.5.6/configuration.html)
- [SQL performance tuning](https://spark.apache.org/docs/3.5.6/sql-performance-tuning.html)
- [Spark tuning guide](https://spark.apache.org/docs/3.5.6/tuning.html)
- [Spark on YARN](https://spark.apache.org/docs/3.5.6/running-on-yarn.html)
- [Spark on Kubernetes](https://spark.apache.org/docs/3.5.6/running-on-kubernetes.html)
- [Job scheduling](https://spark.apache.org/docs/3.5.6/job-scheduling.html)

Verification scope: versioned testing, monitoring, configuration and performance documentation consulted. The examples and arithmetic are illustrative and reviewed conceptually; no Spark runtime execution or actual production benchmark was performed. Adapt optional dependencies, deployment commands, authentication and resource settings to your environment.
