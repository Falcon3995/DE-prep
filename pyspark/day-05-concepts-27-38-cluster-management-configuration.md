# PySpark — Cluster Management and Configuration (Concepts 27–38)

**Basics to advanced | Senior Data Engineer interview and production reference**

Scope: Apache Spark 3.5.6, classic PySpark, principally YARN and Kubernetes. Managed platforms may change defaults and restrict configuration. All numerical workloads below are illustrative, not measured benchmarks. Continue after [Spark Internals 14–26](day-05-concepts-14-26-spark-internals.md).

## Curriculum

| Concept | Topic | Core question |
|---|---|---|
| 27 | Executor sizing | How much CPU and memory should an executor have? |
| 28 | Cluster capacity calculations | How many executors, slots and task waves can fit? |
| 29 | Dynamic resource allocation | How does Spark request and release executors? |
| 30 | Static vs dynamic allocation | Which model fits my workload? |
| 31 | Speculative execution | How can redundant attempts reduce straggler latency? |
| 32 | Data locality | Why does Spark prefer processing close to data? |
| 33 | Client vs cluster deploy mode | Where does the driver run? |
| 34 | spark-submit and configuration precedence | Where and when do settings take effect? |
| 35 | FIFO vs FAIR scheduling | How do simultaneous jobs share task slots? |
| 36 | Task, stage and executor recovery | What happens when execution fails? |
| 37 | Shuffle fetch failures | Why can a reduce task fail to read map outputs? |
| 38 | Configuration deep dive | How should a production job be tuned systematically? |

---

## Concept 27 — Executor sizing: cores and memory

### Basic mental model

A worker node is a machine (or virtual machine). An executor is an application-specific process running on a worker. A core allocation is a scheduling resource, not necessarily a physically dedicated CPU. A task processes a partition for a stage.

```text
Worker node
├── Executor 1 (4 cores, 12 GiB heap)
│   ├── Task A
│   ├── Task B
│   ├── Task C
│   └── Task D
└── Executor 2 (4 cores, 12 GiB heap)
    ├── Task E
    ├── Task F
    ├── Task G
    └── Task H
```

For ordinary CPU-only tasks:

```text
slots per executor = floor(executor.cores / spark.task.cpus)
total slots = sum of slots across available executors
```

With 4 cores and spark.task.cpus=1, four ordinary tasks can run simultaneously. If spark.task.cpus=2, only two can run. Custom resource requirements, resource profiles and scheduler constraints can reduce concurrency.

### Memory is more than executor heap

For typical YARN/Kubernetes executor resource accounting:

```text
executor container memory =
    JVM heap (spark.executor.memory)
  + memory overhead (spark.executor.memoryOverhead)
  + configured Spark off-heap allocation (when enabled)
  + separately configured PySpark memory (when set)
```

Without a separate PySpark memory allocation, Python workers compete within the non-heap/container overhead budget alongside native memory and other processes. Off-heap memory and memory overhead are not interchangeable. Manager-specific enforcement matters.

Example: 12 GiB heap + 3 GiB overhead + 0 explicit off-heap + 0 separate Python allocation = 15 GiB requested per executor. Four tasks share that executor; each does NOT own 12 GiB.

### Unified memory calculation

Approximate Spark 3.5 unified on-heap memory:

```text
M = (heap - 300 MiB reserved) * spark.memory.fraction
R = M * spark.memory.storageFraction
```

With 12 GiB heap, default fraction 0.6 and storageFraction 0.5:

- Heap = 12,288 MiB.
- M = (12,288 - 300) * 0.6 = 7,192.8 MiB.
- R = 3,596.4 MiB (storage region protected from execution eviction).
- Four concurrent memory-heavy tasks might compete for roughly 1.76 GiB each if execution could use all M and usage were evenly distributed. This is NOT a fixed task limit or guarantee.
- Execution can evict storage above R; storage cannot evict execution. Actual available memory depends on cache occupancy, operator behavior and allocation.

A 2 GiB input partition can occupy considerably more memory after decompression, decoding, hashing or expanding rows. Some operators spill; others may fail when allocations cannot be satisfied.

### Choosing cores per executor

| Choice | Advantage | Risk |
|---|---|---|
| 1–2 cores | Small failure domain, less task contention | More JVMs, overhead and connections |
| 3–5 cores | Reasonable starting point for many CPU workloads | Not universally optimal |
| 8+ cores | Fewer executor processes | More simultaneous memory-heavy tasks, potential GC/I/O contention |

There is no mandatory five-core rule. Tune for workload and infrastructure. One huge executor is not automatically better than several moderate executors.

### Production example

Job has 20 executors, 8 cores each, 16 GiB heap, high spill and frequent GC. Reducing to 4 cores per executor while keeping comparable aggregate CPU capacity may help if contention inside executors is the cause, but it may require additional containers and overhead. First confirm stage metrics; a single hot key will not disappear when cores change.

### Interview questions

**Why can a 16 GiB executor OOM on a 4 GiB partition?** Input bytes differ from in-memory representation, other tasks and caches compete for heap, and Python/native overhead may independently exceed the container limit.

**Does increasing executor cores always improve performance?** No. It increases potential concurrency but not memory per task, disk bandwidth or network capacity.

**Driver memory vs executor memory?** Driver memory supports planning, scheduling and results collected to it; executor memory supports distributed computation. Increasing one does not repair failures in the other.

---

## Concept 28 — Cluster capacity calculations

### Step 1: Determine allocatable resources

Suppose a dedicated cluster has 10 worker nodes, each with 32 vCPUs and 128 GiB RAM. Reserve 4 vCPUs and 16 GiB on each for OS, daemons and headroom. Assume the resource manager actually advertises the remaining resources and no other application uses them.

Available per worker: 28 vCPUs and 112 GiB. Choose 4 cores, 12 GiB heap, 3 GiB overhead per executor.

```text
CPU limit per worker = floor(28/4) = 7
RAM limit per worker = floor(112/15) = 7
Executors per worker = min(7,7) = 7
Theoretical total executors = 10*7 = 70
Total task slots = 70*4 = 280
Total executor heap = 840 GiB
Total executor container memory = 1050 GiB
```

If the driver is placed on these same workers, reserve its resource request and recalculate placement. Queue quotas, pod requests, YARN memory rounding, heterogeneous nodes, disk capacity and other workloads can reduce the achievable count.

### Step 2: Estimate partitions and task waves

Assume a measured 1 TiB shuffle output and a starting target of 128 MiB per partition.

```text
1 TiB = 1,048,576 MiB
initial partitions = ceil(1,048,576 / 128) = 8192
ideal task waves = ceil(8192 / 280) = 30
```

At 10 seconds per task, 30 ideal waves would take around 300 seconds, excluding setup, imbalance, shuffle transfer and dependencies. This is a model, not an SLA forecast. Source file size is not necessarily shuffle size, and a target partition size is not a hard limit.

### Runnable Python sizing calculator (no Spark required)

```python
from math import ceil

def capacity(nodes, node_cores, node_gib, reserved_cores,
             reserved_gib, executor_cores, heap_gib, overhead_gib,
             shuffle_gib, target_mib=128, task_cpus=1,
             offheap_gib=0, pyspark_gib=0):
    container = heap_gib + overhead_gib + offheap_gib + pyspark_gib
    per_node = min(
        (node_cores - reserved_cores) // executor_cores,
        int((node_gib - reserved_gib) // container)
    )
    executors = nodes * per_node
    slots = executors * (executor_cores // task_cpus)
    partitions = ceil(shuffle_gib * 1024 / target_mib)
    return {
        "executors": executors,
        "slots": slots,
        "shuffle_partitions": partitions,
        "ideal_waves": ceil(partitions / slots) if slots else None,
    }

print(capacity(10, 32, 128, 4, 16, 4, 12, 3, 1024))
# Expected: 70 executors, 280 slots, 8192 partitions, 30 waves
```

### Advanced scenarios

| Observation | Likely bottleneck | First experiment |
|---|---|---|
| 280 slots, 8 tasks | Insufficient parallelism | Inspect input splits and partition count |
| 8192 tasks, most run 100 ms | Scheduling overhead | Coalesce appropriately / AQE |
| One task 30 minutes, median 20 sec | Skew or straggler | Compare bytes, records, host, spill |
| All tasks spill heavily | Working set per task too big | Smaller partitions / less concurrency / memory |
| CPU low, network saturated | Shuffle or remote input | Reduce bytes, optimize join and layout |
| CPU high, little I/O | Compute-bound | Profile expressions, consider more cores |

**Interview trap:** 1 TB of data does not imply 1 TB of RAM is required. Spark processes partitions in waves and spills supported working sets. Conversely, 1 TB RAM does not guarantee a skewed job succeeds.

---

## Concept 29 — Dynamic resource allocation

### Basic idea

Rather than fixing the executor count for the entire application, Spark can adjust the requested executor population as runnable tasks appear or disappear.

```text
Small scan → 5 executors
Large shuffle → pending tasks → request more executors
Work completes → idle executors → release eligible executors
```

The driver requests resources; the cluster manager grants them subject to capacity, policy and startup delay. A request is not a guarantee.

### How scale-out works

1. Pending tasks remain unscheduled beyond the backlog timeout.
2. Spark requests additional executors, subject to the target and maximum.
3. Sustained backlog can trigger increasing requests (commonly exponential rounds).
4. Available executors register with the driver and receive tasks.

Scale-in considers executor idleness, cached data and the ability to preserve or recover shuffle files. Spark 3.5 supports mechanisms including an external shuffle service, shuffle tracking, decommission-based shuffle migration, or a compatible reliable shuffle storage implementation. Which is usable depends on deployment.

### Configuration example (YARN, shuffle tracking)

```bash
spark-submit --master yarn --deploy-mode cluster \
  --executor-cores 4 --executor-memory 8g \
  --conf spark.executor.memoryOverhead=2048 \
  --conf spark.dynamicAllocation.enabled=true \
  --conf spark.dynamicAllocation.shuffleTracking.enabled=true \
  --conf spark.dynamicAllocation.minExecutors=5 \
  --conf spark.dynamicAllocation.initialExecutors=10 \
  --conf spark.dynamicAllocation.maxExecutors=50 \
  --conf spark.dynamicAllocation.executorIdleTimeout=60s \
  job.py
```

With task.cpus=1, these settings permit approximately 20–200 slots if executors are granted. The initial count can be influenced by executor.instances/--num-executors when larger than the configured initial count. A configured maximum is not a reserved entitlement.

### Common settings (upstream 3.5.6)

| Setting (spark.dynamicAllocation.*) | Default |
|---|---|
| enabled | false |
| minExecutors | 0 |
| initialExecutors | minExecutors (subject to instances override) |
| maxExecutors | effectively unbounded |
| executorIdleTimeout | 60s |
| cachedExecutorIdleTimeout | infinity |
| schedulerBacklogTimeout | 1s |
| sustainedSchedulerBacklogTimeout | backlog timeout |
| executorAllocationRatio | 1.0 |
| shuffleTracking.enabled | true |

Cached or shuffle-holding executors may remain longer than a simple idle timeout suggests. Review the relevant manager's shuffle preservation requirements before enabling dynamic allocation.

### Advanced: dynamic allocation vs autoscaling

Dynamic allocation controls executor demand inside an application. Infrastructure autoscaling adds/removes worker machines or nodes. They interact but are separate feedback loops. A pod pending for CPU may not start until the cluster autoscaler provisions a node; a queue quota may block it indefinitely.

**Interview scenario:** Job requests 50 executors but only gets 12. Check pending requests, YARN queue capacity/Kubernetes pod scheduling events, resource shapes, quotas and node capacity. Increasing maxExecutors alone does not create resources.

---

## Concept 30 — Static vs dynamic allocation

| Dimension | Static | Dynamic |
|---|---|---|
| Resource target | Fixed for application | Changes with backlog/idleness |
| Predictability | More predictable resource footprint | Variable availability/startup |
| Bursty stages | Can waste resources between stages | Can adapt to changing demand |
| Long-lived cache | Stable executors often simpler | Cache retention may hinder release |
| Shared cluster | Fixed footprint competes with peers | Can release unused capacity |
| Short job | Avoids scale-up delay | Scale-up delay can dominate |

Static allocation does not promise every requested executor will be granted or never lost.

### Fixed example

```bash
spark-submit --master yarn --deploy-mode cluster \
  --num-executors 20 --executor-cores 4 --executor-memory 8g \
  --conf spark.dynamicAllocation.enabled=false job.py
```

### Cost illustration

A 60-minute job uses 40 executors for 10 minutes and needs only 5 for 50 minutes.

- Fixed 40 executors: 40 * 60 = 2400 executor-minutes.
- Ideal elastic allocation: 40 * 10 + 5 * 50 = 650 executor-minutes.
- Ideal difference: 72.9% fewer executor-minutes.

This assumes instant resource changes and identical runtime; actual billing may be by worker node, not executor, and idle resources may still cost money.

### Decision rule

For a predictable dedicated batch with strict latency, benchmark fixed resources. For heterogeneous or bursty work on shared infrastructure, benchmark dynamic allocation with realistic min/max and idle timeout. Never choose solely by theoretical savings.

**Interview question:** Why might dynamic allocation make a job slower? Executor startup, queue waits, churn, lost cache locality, and insufficient minimum resources can all increase elapsed time.

---

## Concept 31 — Speculative execution

### Basic idea

A straggler is an unusually slow task. If an otherwise comparable task is slow due to a degraded host, Spark may run another attempt of the same logical task elsewhere and use the successful completion.

```text
Task 0: finishes 10s
Task 1: finishes 11s
Task 2: finishes 9s
Task 3: still running 90s on slow host
       └─ speculative attempt on another executor
          finishes first → original attempt can be cancelled
```

This is redundant computation, not partition splitting. The scheduler uses task duration and other eligibility rules; Spark 3.5 also supports efficiency-aware speculation.

### Example configuration (explicit tuning, not defaults)

```bash
spark-submit --master yarn --deploy-mode cluster \
  --conf spark.speculation=true \
  --conf spark.speculation.quantile=0.75 \
  --conf spark.speculation.multiplier=2 \
  --conf spark.speculation.interval=100ms job.py
```

Defaults for Spark 3.5.6 include speculation=false, quantile=0.9, multiplier=3, interval=100ms. Eligibility can also depend on minimum runtime and efficiency settings.

### Straggler vs skew

| Case | Task 3 compared with peers | Speculation likely useful? |
|---|---|---|
| Degraded host | Similar bytes, slow disk or CPU | Possibly |
| Hot key | 20 GiB vs 200 MiB | Usually not; duplicate still reads same huge partition |
| Global downstream bottleneck | Every task slow | No |
| External API latency | Variable response latency | Risky if calls have side effects |

### Side effects warning

Task retries and speculation can execute user functions more than once. Do not use an ordinary UDF or foreachPartition to send irreversible payments, emails or non-idempotent writes. Use transactional/deduplicated sinks and supported commit protocols.

**Interview answer:** Speculation addresses some slow attempts by launching another attempt of the same task. It is not a solution for deterministic skew and can consume extra resources.

---

## Concept 32 — Data locality

### Basic idea

Moving computation near data can be cheaper than moving data across the network. Spark can wait briefly for a preferred execution location.

| Locality level | Meaning |
|---|---|
| PROCESS_LOCAL | Data available in the same executor process |
| NODE_LOCAL | Data on same machine, possibly another process |
| NO_PREF | Task has no preferred location |
| RACK_LOCAL | Data available in same rack |
| ANY | Task can run at another location |

NO_PREF is a lack of preference, not a distinct physical distance.

### HDFS example

```text
Block 1 replica: Node A, Node B
Block 2 replica: Node B, Node C
Executor on Node A can read Block 1 locally
Executor on Node C can read Block 2 locally
```

Spark may delay scheduling to obtain a more local slot. spark.locality.wait defaults to 3s in Spark 3.5.6; more specific locality waits can override it. If waiting costs more than a remote read, lower waiting may help, but benchmark rather than assuming.

### Object storage

S3 and ADLS objects are normally accessed over a network regardless of which worker reads them. HDFS block locality intuition does not map directly to object stores. Focus on request latency, scan parallelism, file size, throughput and cache where applicable.

### Practical diagnosis

Spark UI Stages → tasks → locality level, input bytes, duration. Compare with executor distribution and remote shuffle reads. Shuffle reads and source data locality are related but different metrics: a locally scheduled task may still fetch shuffle blocks remotely.

**Interview question:** Why is locality important? It can reduce data movement and improve throughput, particularly for HDFS and cached partitions. Waiting for locality can also delay otherwise runnable work.

---

## Concept 33 — Client vs cluster deployment mode

### Driver location

```text
CLIENT MODE                         CLUSTER MODE
Laptop/gateway                      Laptop/gateway
  └─ Driver                           └─ Submit request
       │                                   │
       └─ Cluster manager                  └─ Cluster manager
          ├─ Executor A                      ├─ Driver
          └─ Executor B                      ├─ Executor A
                                             └─ Executor B
```

Both can execute distributed tasks. The difference is where the driver lives. Client mode is not local mode: local[*] runs Spark locally, while client mode can connect to a real cluster.

| Dimension | Client mode | Cluster mode |
|---|---|---|
| Driver | Submitting process/host | Inside managed cluster |
| Logs | Often directly on submit host | Cluster logs / pod / application UI |
| Interactive debugging | Convenient | Usually less direct |
| Gateway disconnection | Driver may terminate or become unreachable | Submission client generally need not remain alive |
| Network | Executors must reach external driver | Driver usually near executors |
| Production batch | Possible | Common choice |

Cluster mode does not automatically recover arbitrary driver failures or make writes exactly once.

### Commands

```bash
# Local learning
spark-submit --master 'local[4]' job.py

# YARN client
spark-submit --master yarn --deploy-mode client job.py

# YARN cluster
spark-submit --master yarn --deploy-mode cluster job.py
```

YARN cluster mode places the driver within its application master. In YARN client mode, the application master coordinates resources while the driver runs in the client. Kubernetes cluster mode uses a driver pod and executor pods. Spark standalone 3.5 does not support cluster deploy mode for Python applications.

### Kubernetes conceptual template

```bash
spark-submit --master k8s://https://API_SERVER:443 \
  --deploy-mode cluster \
  --conf spark.kubernetes.container.image=YOUR_SPARK_IMAGE \
  --conf spark.kubernetes.authenticate.driver.serviceAccountName=YOUR_SERVICE_ACCOUNT \
  --conf spark.executor.instances=5 \
  local:///opt/spark/app/job.py
```

Replace placeholders and ensure image, permissions, dependencies, networking and input access are configured. This is a template, not a runnable environment.

**Interview scenario:** A laptop running a YARN client-mode job disconnects from VPN. The driver may become unreachable; executors alone cannot continue coordinating the application. For scheduled jobs use a reliable driver location and durable orchestration.

---

## Concept 34 — spark-submit and configuration precedence

### Basic syntax

```bash
spark-submit \
  --master yarn \
  --deploy-mode cluster \
  --name daily-transactions \
  --driver-memory 4g \
  --executor-memory 8g \
  --executor-cores 4 \
  --num-executors 12 \
  --conf spark.sql.shuffle.partitions=400 \
  --conf spark.sql.adaptive.enabled=true \
  --py-files helpers.zip \
  job.py --date 2026-12-20
```

Spark options go before the application file; arguments after it belong to the application. --py-files distributes supported Python files/packages, not arbitrary native dependencies or a complete environment. Use manager-supported archives or images where appropriate.

### Precedence and timing

For general Spark properties the precedence is programmatic SparkConf, then spark-submit options, then defaults. This does not mean every property can be changed after launch.

| Setting | When to set |
|---|---|
| Driver heap | Before JVM starts; use submit options (especially client mode) |
| Executor cores/heap | Deployment time |
| Dynamic allocation enablement | Application startup |
| SQL shuffle partitions | Can generally set before relevant query |
| SQL timezone | Session runtime before relevant operations |

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("ConfigurationLab").getOrCreate()
spark.conf.set("spark.sql.shuffle.partitions", "120")
spark.conf.set("spark.sql.session.timeZone", "UTC")

print(spark.conf.get("spark.sql.shuffle.partitions"))
print(spark.sparkContext.getConf().getAll())
print(spark.sparkContext.defaultParallelism)
```

SparkContext configuration and SQL session runtime configuration are different views. getAll() may not include every implicit default. Spark UI Environment shows explicitly supplied properties; consult documentation for unset defaults. Avoid printing secrets or sensitive configuration in production.

### Advanced: precedence exercise

Assume spark-defaults.conf sets shuffle partitions=200, submit --conf sets 400, and the application sets spark.conf.set(..., "120") before constructing/executing the relevant query. The session setting is 120 for that query, subject to AQE changing actual partition counts. Setting executor.memory after context creation does not resize existing executors.

**Interview question:** Why does setting spark.driver.memory inside Python often not work? The JVM may already be running with a fixed heap; startup configuration must be supplied before launch.

---

## Concept 35 — FIFO vs FAIR scheduling

### Two levels of scheduling

1. Cluster manager shares workers/resources across applications (YARN queues, Kubernetes quotas, standalone allocations).
2. Spark schedules jobs and tasks within a single SparkContext.

Do not confuse Spark FAIR scheduler with YARN's scheduler.

### FIFO (default)

Earlier submitted jobs receive scheduling preference. If one job uses all available slots, another may wait. Smaller jobs may still use available capacity.

### FAIR

Concurrent jobs can share slots rather than all waiting behind the first job. Pools can have weights, minimum shares and scheduling modes. Running tasks are not generally preempted merely because another pool needs capacity.

```text
8 task slots, two concurrent jobs
FIFO: A A A A A A A A → B waits if all occupied
FAIR: as slots become free → A A A A B B B B (illustrative)
```

Fair allocation is not necessarily exactly 50/50.

### Allocation file example: fairscheduler.xml

```xml
<?xml version="1.0"?>
<allocations>
  <pool name="interactive">
    <schedulingMode>FAIR</schedulingMode>
    <weight>2</weight>
    <minShare>2</minShare>
  </pool>
  <pool name="batch">
    <schedulingMode>FIFO</schedulingMode>
    <weight>1</weight>
    <minShare>0</minShare>
  </pool>
</allocations>
```

```bash
spark-submit --conf spark.scheduler.mode=FAIR \
  --conf spark.scheduler.allocation.file=/accessible/fairscheduler.xml job.py
```

Ensure the file is accessible to the driver in its deploy environment.

```python
# Set in the thread that submits the action.
sc = spark.sparkContext
sc.setLocalProperty("spark.scheduler.pool", "interactive")
try:
    result = spark.range(100000).count()
finally:
    sc.setLocalProperty("spark.scheduler.pool", None)
```

To observe competition, submit actions concurrently from appropriate threads (PySpark thread-local properties need care; consider InheritableThread in classic PySpark). Sequential actions do not demonstrate FAIR scheduling.

**Interview scenario:** A multi-user Spark service runs a long report and short interactive queries. FAIR pools may reduce waiting for short queries; they cannot fix cluster-wide resource exhaustion or eliminate a running task's resource usage.

---

## Concept 36 — Task, stage and executor failure recovery

### Failure hierarchy

```text
Application
└── Job
    ├── Shuffle map stage → writes map output blocks
    └── Result stage → reads blocks and produces result
        ├── Task 0, attempt 0 → success
        └── Task 1, attempt 0 → failure
            └── Task 1, attempt 1 → retry
```

A logical task can have multiple attempts. Spark retries recoverable failures; repeated failure can abort a stage/job. A stage can also be retried if upstream shuffle output is lost.

### Failure types

| Failure | Typical reaction | What to inspect |
|---|---|---|
| Transient task exception | Retry task | Task exception and attempt logs |
| Deterministic bad input | Repeated retries may fail | Schema, parsing, application code |
| Executor lost | Reschedule affected tasks; recover lost blocks as needed | Executor/container logs |
| Lost shuffle output | Recompute necessary upstream map tasks | Fetch failure and executor loss |
| Driver failure | Application usually fails; external manager may restart | Driver logs and orchestration |

spark.task.maxFailures defaults to 4 consecutive failures of a particular task (normally initial attempt + up to 3 retries for counted failures). Not every termination counts the same way. spark.stage.maxConsecutiveAttempts defaults to 4. Different failure classes have specialized handling.

### Example: lost executor

Executor E1 processes 10 partitions and stores cached RDD/DataFrame data and shuffle output locally. E1 dies.

- Completed durable outputs are a separate concern governed by the sink/committer.
- Lost cached partitions can be recomputed from lineage when requested.
- Lost shuffle files may require upstream recomputation unless preserved by a suitable shuffle service or other mechanism.
- Running tasks can be scheduled on surviving/replacement executors.

### Failure demonstration (local sandbox only)

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.master("local[2]").appName("FailureLab").getOrCreate()

def parse_number(x):
    return int(x)

try:
    spark.sparkContext.parallelize(["1", "bad", "3"], 2).map(parse_number).collect()
except Exception as exc:
    print(type(exc).__name__, "Inspect task logs for the bad record")

# Fix the root cause rather than increase retries.
good = spark.sparkContext.parallelize(["1", "3"], 2).map(parse_number).collect()
assert good == [1, 3]
```

Local mode has different retry behavior depending on master settings; this lab demonstrates deterministic failure, not a production retry count.

### Idempotency

Retries are about computation availability, not end-to-end exactly-once business side effects. A task may write external data and then fail before Spark observes success. Reruns or speculative attempts may repeat that operation. Use transactional sinks, stable business keys, deduplication and appropriate commit protocols.

**Interview answer:** Spark handles many executor and task failures using retries and lineage. Driver failure is a different failure domain and generally needs application-level restart/recovery. Durable checkpoints and idempotent outputs support safe recovery.

---

## Concept 37 — Shuffle fetch failures

### How shuffle reads work

```text
Map task 0 → local shuffle blocks for reducers 0, 1, 2
Map task 1 → local shuffle blocks for reducers 0, 1, 2
Map task 2 → local shuffle blocks for reducers 0, 1, 2
                       │
Reducer 1 fetches its block from every required map output
```

The driver tracks map output locations. A reduce task may fail if a required block cannot be fetched. Local shuffle files may disappear when an executor or worker is lost. An external shuffle service may preserve files across executor termination on a surviving node, but not necessarily across node/disk loss.

### Root causes and evidence

| Symptom | Possible cause | Correct next action |
|---|---|---|
| FetchFailed after executor OOM | Producer died | Inspect original OOM and memory usage |
| Connection refused | Executor/shuffle service gone | Inspect service and node health |
| Timeout / connection reset | Congestion, GC pauses, network issue | Correlate network, GC and service logs |
| No space left on device | Shuffle disk exhausted | Free/provision disk, reduce shuffle/spill |
| Missing map output | Producer output lost | Inspect executor removal/decommission |
| Large single fetch | Skew or oversized block | Inspect map/reduce distribution |

A fetch error is often a downstream symptom. Find the earliest failure in the timeline.

### Configurations

| Setting | Spark 3.5.6 default | Meaning |
|---|---|---|
| spark.shuffle.io.maxRetries | 3 | Retries for certain transient I/O fetch failures |
| spark.shuffle.io.retryWait | 5s | Wait between retries |
| spark.reducer.maxSizeInFlight | 48m | Limit for simultaneous map-output fetch data per reduce task |
| spark.network.timeout | 120s | General network timeout fallback |
| spark.executor.heartbeatInterval | 10s | Executor heartbeat interval |

A larger timeout may mask failure and prolong recovery; a larger fetch buffer can increase memory pressure. Heartbeat interval should be substantially shorter than network timeout. Do not blindly increase retries.

### Production investigation exercise

A 2 TiB join fails at 80%. Spark UI shows FetchFailed in the final stage. Executor logs show exit due to container memory limit shortly before fetch errors. The stage repeatedly retries.

1. Identify the producer executor killed before the fetch error.
2. Compare max/median shuffle partition size, memory spill and task concurrency.
3. Determine whether JVM heap, Python/native overhead, or container limit triggered termination.
4. Fix the underlying resource or skew problem.
5. Re-run representative data and verify stable executor count, lower failure rate and correct results.

**Interview trap:** FetchFailed does not necessarily mean a network outage. A missing block caused by an executor OOM can look like a network fetch problem.

---

## Concept 38 — Spark configuration parameters: deep dive

### Configuration reference (upstream Spark 3.5.6)

Unset and manager-specific settings must not be confused with universal defaults.

| Property | Default / scope | Primary use |
|---|---|---|
| spark.driver.memory | 1g | Driver JVM heap |
| spark.executor.memory | 1g | Executor JVM heap |
| spark.executor.cores | 1 on YARN/K8s; standalone differs | Executor scheduling capacity |
| spark.task.cpus | 1 | CPU resources per task |
| spark.executor.memoryOverhead | manager-dependent; commonly max(384 MiB, heap × factor) | Non-heap/container budget |
| spark.executor.memoryOverheadFactor | 0.10 generally; K8s non-JVM jobs commonly 0.40 | Automatic overhead calculation |
| spark.executor.pyspark.memory | unset | Optional separate Python memory budget |
| spark.memory.fraction | 0.6 | Unified execution/storage fraction |
| spark.memory.storageFraction | 0.5 | Protected storage region fraction |
| spark.memory.offHeap.enabled | false | Explicit off-heap memory |
| spark.memory.offHeap.size | 0 | Explicit off-heap allocation |
| spark.driver.maxResultSize | 1g | Serialized results from an action to driver |
| spark.default.parallelism | context-dependent | Default RDD parallelism |
| spark.sql.files.maxPartitionBytes | 128 MiB | File scan planning |
| spark.sql.files.openCostInBytes | 4 MiB | Estimated file-open cost for scan packing |
| spark.sql.shuffle.partitions | 200 | Initial SQL shuffle partition count |
| spark.sql.autoBroadcastJoinThreshold | 10 MiB | Static auto-broadcast size threshold |
| spark.sql.broadcastTimeout | 300s | Broadcast wait |
| spark.sql.adaptive.enabled | true | Runtime query adaptation |
| spark.sql.adaptive.coalescePartitions.enabled | true | Coalescing shuffle partitions |
| spark.sql.adaptive.advisoryPartitionSizeInBytes | 64 MiB | AQE advisory target |
| spark.sql.adaptive.skewJoin.enabled | true | Eligible skew join optimization |
| spark.sql.adaptive.skewJoin.skewedPartitionFactor | 5 | Relative skew detection |
| spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes | 256 MiB | Absolute skew detection |
| spark.dynamicAllocation.enabled | false | Executor elasticity |
| spark.speculation | false | Redundant attempts for eligible stragglers |
| spark.scheduler.mode | FIFO | Intra-context scheduling |
| spark.task.maxFailures | 4 | Consecutive counted task failures |
| spark.stage.maxConsecutiveAttempts | 4 | Consecutive stage attempts |
| spark.eventLog.enabled | false | Persistent Spark event logging |

The skew-join threshold requires both the absolute threshold and the relative factor criterion. AQE advisory size is not a hard maximum; parallelism-first coalescing can choose a different target. Check actual runtime values, especially in Databricks/EMR.

### Example baseline (not a universal recommendation)

Suppose measured shuffle output is roughly 100 GiB and 20 executors × 4 cores are available. A 128 MiB initial target implies around 800 shuffle partitions, about 10 ideal waves at 80 slots.

```bash
spark-submit --master yarn --deploy-mode cluster \
  --driver-memory 4g \
  --num-executors 20 \
  --executor-cores 4 \
  --executor-memory 12g \
  --conf spark.executor.memoryOverhead=3072 \
  --conf spark.dynamicAllocation.enabled=false \
  --conf spark.sql.shuffle.partitions=800 \
  --conf spark.sql.adaptive.enabled=true \
  --conf spark.sql.adaptive.coalescePartitions.enabled=true \
  --conf spark.sql.adaptive.skewJoin.enabled=true \
  --conf spark.eventLog.enabled=true \
  --conf spark.eventLog.dir=hdfs:///spark-events \
  job.py
```

This requires a writable, existing event-log location and capacity for the driver plus executor resources. Event logs can be served by a configured History Server and should be protected according to security requirements.

### Match metric to tuning action

| Evidence | First response | Avoid |
|---|---|---|
| One massive task | Profile skew; AQE/salting/redesign | Just adding executors |
| All tasks spill | Reduce working set per task; tune partitions/concurrency | Blindly raising broadcast threshold |
| Few tasks, idle cores | Inspect source splitting and partitions | Buying more nodes first |
| Many tiny tasks | AQE/coalesce/file compaction | Raising partitions further |
| Driver OOM on collect | Distributed writes or bounded results | Unlimited maxResultSize |
| Container OOM, JVM heap fine | Check native/Python overhead | Assuming heap is the only memory |
| Fetch failure | Investigate producer loss and I/O | Infinite retries |
| CPU high in Python UDF | Replace with native expression where possible | More workers without profiling |
| Broadcast timeout | Check size, driver, network and plan | Force broadcast unconditionally |

### Hands-on Spark lab

Run locally using Spark 3.5.6 and compatible Python/Java versions. Set configuration before actions. The aim is to see how tasks and plans change, not to extrapolate local timing to a cluster.

```python
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder
         .master("local[4]")
         .appName("ClusterConfigLab")
         .config("spark.sql.adaptive.enabled", "false")
         .getOrCreate())

df = spark.range(0, 1_000_000, numPartitions=8).withColumn("key", F.col("id") % 1000)
spark.conf.set("spark.sql.shuffle.partitions", "16")
a = df.groupBy("key").agg(F.sum("id").alias("total"))
a.explain("formatted")
assert a.count() == 1000

spark.conf.set("spark.sql.shuffle.partitions", "64")
b = df.groupBy("key").agg(F.sum("id").alias("total"))
b.explain("formatted")
assert b.count() == 1000

# Validate equivalence without relying on ordering.
assert a.exceptAll(b).count() == 0
assert b.exceptAll(a).count() == 0
# Inspect the SQL and Stages tabs while the session remains alive.
```

Inspect Exchange hashpartitioning, task counts, scheduler delay and shuffle metrics. A count may allow pruning of some work, so use a materializing write or result action that requires the actual aggregation when benchmarking. With AQE enabled repeat the experiment and inspect the final adaptive plan in the SQL UI. Configuration and plan construction timing can affect which settings apply; materialize each independent benchmark before changing configuration.

---

## Integrated senior interview case study

**Scenario:** A banking batch has 1 TiB input, 10 nodes, each 32 vCPUs/128 GiB. The job uses 8 executors × 8 cores × 16 GiB heap. Most tasks finish in 25 seconds, one takes 35 minutes. Several executors are killed; reduce stage reports FetchFailed.

### Strong answer

1. Identify the slow stage and earliest error. Inspect maximum vs median input/shuffle bytes, task duration, spill and executor logs.
2. Distinguish hot-key skew from a bad machine. If one partition is 20 GiB, speculation merely duplicates the oversized computation.
3. Check whether executor failure is JVM heap OOM or container memory limit. Inspect Python workers, concurrency and native memory.
4. Inspect join plan and key frequencies. Try safe broadcast if the dimension fits, or AQE and targeted salting if necessary.
5. Calculate usable cluster capacity using actual allocatable resources. Consider moderate-core executors and sufficient overhead; leave room for driver and other applications.
6. Estimate initial shuffle partition count from measured shuffle output, not source file size alone.
7. Verify upstream producer loss explains FetchFailed; fix the original issue rather than only increase timeouts.
8. Run comparable input with changes individually; verify row counts, key uniqueness, financial totals and output equivalence.
9. Record runtime, executor-hours, spill, shuffle bytes, peak memory and failure rate. Roll out gradually.

## Rapid-fire interview questions

| Question | Answer |
|---|---|
| Does one executor equal one node? | No; multiple executors can run on a worker. |
| Can a 4-core executor run 8 CPU-only tasks concurrently with task.cpus=1? | Not as ordinary scheduled Spark tasks; it has four slots. |
| Is heap equal to container memory? | No; include overhead and separate enabled allocations. |
| Is more executor memory always better? | No; GC, skew, I/O or overhead can be limiting. |
| Can dynamic allocation guarantee maxExecutors? | No; resources depend on manager capacity and quotas. |
| Can speculation split a skewed partition? | No; it repeats the same logical task. |
| Is client mode the same as local mode? | No; client driver can coordinate remote executors. |
| Can cluster mode guarantee driver recovery? | No; restart depends on manager and application recovery design. |
| Can executor heap be changed using spark.conf.set at runtime? | It is a deployment setting, not a live resize. |
| Does FAIR scheduling share resources between applications? | Spark FAIR pools share within a SparkContext; manager handles applications. |
| Why can a fetch error follow OOM? | The lost producer may have held required shuffle blocks. |
| Does lineage guarantee external writes happen once? | No; retries may repeat side effects. |
| Is 256 MiB a universal partition maximum? | No; scan planning and AQE skew thresholds are separate controls. |
| Why not set shuffle partitions to 10,000 for every job? | Too many tiny tasks add scheduling and shuffle overhead. |
| What matters more than config memorization? | Connecting evidence to bottlenecks and proving fixes with correct outputs. |

## Practice checklist

- [ ] Calculate executor count and slots for three resource shapes, including driver reservation.
- [ ] Explain why 4 GiB compressed input does not imply 4 GiB working memory.
- [ ] Compare static vs dynamic allocation using workload timeline and cost.
- [ ] Distinguish speculation-worthy stragglers from hot-key skew.
- [ ] Draw client and cluster deployment modes from memory.
- [ ] Explain configuration precedence and deployment-time constraints.
- [ ] Configure a FAIR pool in a sandbox and observe concurrent jobs.
- [ ] Reproduce a deterministic task error and identify its cause.
- [ ] Read a shuffle failure timeline and locate the earliest producer error.
- [ ] Benchmark 16 vs 64 shuffle partitions and AQE using equivalent outputs.
- [ ] Practice explaining the integrated case study in under three minutes.

## Devil's advocate and top-tier engineering approach

More executors, memory, partitions, retries and timeout values can all make a job more expensive without fixing its bottleneck. A cluster that finishes quickly by silently dropping data is not an optimized cluster.

Start with correctness and a baseline; locate the limiting stage; form a measurable hypothesis; change one factor at a time; compare representative runs and costs; validate outputs; document the rollback plan. Prefer configuration that is explainable and supported by measurements over memorized magic numbers.

## Official references

- [Spark 3.5.6 configuration](https://spark.apache.org/docs/3.5.6/configuration.html)
- [Cluster mode overview](https://spark.apache.org/docs/3.5.6/cluster-overview.html)
- [Job scheduling and dynamic allocation](https://spark.apache.org/docs/3.5.6/job-scheduling.html)
- [Submitting applications](https://spark.apache.org/docs/3.5.6/submitting-applications.html)
- [Tuning guide](https://spark.apache.org/docs/3.5.6/tuning.html)
- [SQL performance tuning](https://spark.apache.org/docs/3.5.6/sql-performance-tuning.html)
- [Running on YARN](https://spark.apache.org/docs/3.5.6/running-on-yarn.html)
- [Running on Kubernetes](https://spark.apache.org/docs/3.5.6/running-on-kubernetes.html)
- [Standalone mode](https://spark.apache.org/docs/3.5.6/spark-standalone.html)

Verification scope: illustrative calculations and examples, version-specific documentation references, no live cluster tests. Shell examples require deployment-specific adaptation.
