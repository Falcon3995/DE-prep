# Day 01 — Databricks fundamentals and architecture

**Beginner → advanced | ASD-STE100-inspired simplified technical English**

This lesson assumes you know basic SQL and have seen ADF Copy Activity. You do not need to know Databricks. We start with a small business problem, then introduce one component at a time. Spark tuning, Delta internals, streaming and detailed security are covered on later days.

## How to study this revised edition

Read the beginner walkthrough before technical definitions. Predict intermediate results before executing code. For difficult architecture, parameterization and security topics, study A (beginner), B (implementation) and C (production) in that order. Keep the production details for a second pass if needed. All original numbered sections and examples remain.

## Learning route

| Level | Learn | Outcome |
|---|---|---|
| 1 | Platform and storage basics | Explain why Databricks exists |
| 2 | Account, workspace and notebooks | Find where code and data live |
| 3 | Compute and architecture | Explain where code executes |
| 4 | Compute selection and administration | Select suitable compute |
| 5 | Notebook inputs and dependencies | Build reusable code |
| 6 | Azure storage and governance | Explain secure data access |
| 7 | Hands-on project and incidents | Explain and troubleshoot the complete workflow |

All examples are synthetic. Production stories are hypothetical interview exercises. No live Azure deployment or notebook execution was performed when preparing this lesson.

# Level 1 — Why Databricks exists

## 1. Start with a business problem

### Beginner — Follow a single record
ADF moves transaction 101 from the source to ADLS. At this point its amount and status are unchanged. Databricks reads the stored record and applies the business rule. A reporting tool reads the resulting summary.

| Stage | What happens to transaction 103 (FAILED)? |
|---|---|
| Source | Exists |
| ADF Copy | Copied to raw storage |
| ADLS raw | Retained as received |
| Databricks filter | Excluded from successful transactions |
| Report | Does not contribute to successful totals |

Copying and transforming are different responsibilities. Keeping the raw record allows investigation later.


Imagine a bank receives transaction files every day. ADF copies them from a Linux edge node or SQL Server into ADLS Gen2.

The file contains:

| transaction_id | customer_id | amount | status |
|---|---|---:|---|
| 101 | C1 | 100 | SUCCESS |
| 102 | C1 | 200 | SUCCESS |
| 103 | C2 | 300 | FAILED |
| 104 | C2 | 400 | SUCCESS |
| 105 | C1 | 500 | SUCCESS |

The reporting team wants the total successful transaction amount per customer.

Expected result:

| customer_id | total_amount |
|---|---:|
| C1 | 800 |
| C2 | 400 |

ADF has already moved the file. We now need to filter, group and calculate totals. Databricks is one platform that can execute this work. ADF Mapping Data Flow or SQL can also be appropriate. We choose Databricks here because the project uses programmable PySpark transformations.

```mermaid
flowchart LR
 S["Source system"] --> A["ADF Copy"]
 A --> L["ADLS raw files"]
 L --> D["Databricks transformations"]
 D --> T["Curated tables"]
 T --> R["Reports"]
```

**Remember:** ADF can orchestrate. ADLS stores bytes. Databricks provides an environment to develop and execute data processing. These responsibilities can overlap; this diagram is one common architecture, not a mandatory design.

## 2. What is Databricks? How is it different from Spark?

### Beginner — Connect this to Hadoop
In a traditional Hadoop environment, you might submit PySpark to YARN and store data in HDFS. In an Azure lakehouse, Databricks supplies a managed development and execution platform, while ADLS can supply durable storage. This is a conceptual comparison, not an exact one-to-one mapping.

| Familiar concept | Azure Databricks equivalent or related component |
|---|---|
| PySpark application | PySpark notebook or Python task |
| Cluster resources | Supported Databricks compute |
| HDFS | ADLS cloud storage in this architecture |
| Hive-style named tables | Governed tables, often with Unity Catalog |
| External scheduler | Databricks Jobs or ADF orchestration |

You do not need to relearn PySpark just because you move to Databricks.


Apache Spark is a distributed processing engine. It can divide a large data processing task across several machines.

Databricks is a managed data and AI platform. It provides Spark-based processing, SQL, notebooks, compute management, scheduled workloads, governance and other capabilities.

Imagine you need to travel:

- Spark is the engine that performs work.
- Databricks provides the vehicle, controls and supporting services.
- Azure provides cloud infrastructure and services that the platform uses.

The analogy is simplified. Databricks includes more than Spark, including Photon and managed services.

| Component | Responsibility |
|---|---|
| PySpark | Python API for Spark |
| Spark | Distributed data processing |
| Databricks | Managed platform for developing, executing and operating workloads |
| ADLS | Durable cloud object storage |
| Delta Lake | Transactional table technology; Day 2 explains it |
| Unity Catalog | Governance of data and other assets; introduced on Day 1, detailed on Day 5 |

**Checkpoint:** Databricks is not another programming language. PySpark and SQL are languages/APIs you can use inside it.

## 3. Data warehouse versus data lake versus lakehouse

### Beginner — One file, three ways to use it
Imagine a CSV arrives with customer transactions. A lake can retain the CSV. A warehouse can load structured rows for reporting. A lakehouse can retain raw files and expose governed transactional tables on lake storage. These are design patterns, not exclusive categories.

**Check:** Does moving a CSV into ADLS automatically create a lakehouse? No. Table management and governance are additional capabilities.


First understand storage.

A data warehouse is designed for organized analytical data and SQL reporting. A data lake stores data in cloud object storage, including files of many types. A lakehouse combines lake storage with table management, governance and analytical capabilities.

| Feature | Data warehouse | Data lake | Lakehouse |
|---|---|---|---|
| Typical data | Curated analytical tables | Raw and curated files | Governed analytical tables and files |
| Typical use | Reporting and analytics | Flexible storage and processing | Data engineering and analytics together |
| Transaction management | Usually built in | Depends on format/system | Table formats such as Delta provide transactions |

Modern products overlap. These are architecture patterns, not strict mutually exclusive product categories.

```mermaid
flowchart TD
 A["CSV / JSON / database changes"] --> L["Data lake storage"]
 L --> T["Transactional tables + governance"]
 T --> Q["SQL analytics"]
 T --> P["Data engineering"]
```

A folder of Parquet files alone is not the same as a Delta table. Delta adds transaction metadata and table operations. We study this in Day 2.

# Level 2 — Find your way around Databricks

## 4. Account, workspace and metastore

### A. Beginner — Separate the office from the library
A workspace is where you work; the catalog namespace is where you find governed data. Two people can work in different workspaces while accessing the same authorized table.

```text
Workspace: DEV
  Notebook: TransformTransactions
Data namespace:
  training (catalog)
    banking (schema)
      transactions (table)
```

### B. Implementation — Read a three-part name
In training.banking.transactions, training is the catalog, banking is the schema, transactions is the table. This resembles a database namespace, not a literal folder path.

### C. Production — Why separate DEV and PROD?
The developer should test with approved non-production data. The production job should use its own permitted identity and configuration. Workspace separation alone does not guarantee data isolation; catalog bindings and grants matter.


Imagine a company with two engineering teams. They need a shared platform but separate development environments.

An account is the top-level organization construct. A workspace is the environment where users develop and run workloads. A Unity Catalog metastore manages governance metadata for linked workspaces within its supported scope.

```mermaid
flowchart TD
 A["Databricks account"] --> W1["DEV workspace"]
 A --> W2["PROD workspace"]
 A --> M["Unity Catalog metastore"]
 W1 -. linked .-> M
 W2 -. linked .-> M
 M --> C["Catalogs, schemas, tables and volumes"]
```

The diagram illustrates a possible same-region arrangement. Actual workspace bindings and permissions determine which data users can access. Separate workspaces do not automatically isolate all data if they share a metastore.

| Term | What to remember |
|---|---|
| Account | Organization-level administration |
| Workspace | Place to develop, collaborate and run work |
| Metastore | Governance metadata and permissions |
| Catalog | Top-level data namespace below metastore |
| Schema | Group of data objects within a catalog |
| Table | Named structured data |
| Volume | Governed access to files |

Example table name:

```sql
SELECT * FROM training.banking.transactions;
```

training is the catalog. banking is the schema. transactions is the table. You will learn how to create and use these in the practical exercise.

## 5. Workspace navigation

### Beginner — Where do I click?
If you want to edit code, go to Workspace. If you need execution resources, go to Compute where available. If you want to find a table, go to Catalog. If you want to schedule work, go to Jobs. Do not search ADLS for notebook source code simply because your notebook reads ADLS.


Open an approved Databricks workspace. In the left navigation, find the areas for Workspace, Compute (if available), Catalog, Jobs and SQL. Labels and visibility depend on your workspace edition and permissions.

| Area | What you use it for |
|---|---|
| Workspace | Notebooks and code files |
| Compute | Compute resources and configuration |
| Catalog | Browse governed data |
| Jobs / Workflows | Schedule and manage work |
| SQL | SQL queries and analytical compute |

A notebook is a document containing executable code cells, results and explanatory text.

A folder organizes workspace assets. A Git folder links a working copy to a Git repository. A workspace file is a code or other supported file stored in the workspace.

Do not confuse a workspace folder with an ADLS directory or a Unity Catalog volume.

```text
Workspace/
  DE-training/
    01_explore_transactions
    02_transform_transactions
    helpers.py

ADLS/
  raw/transactions/
  processed/customer_summary/
```

The first tree is code. The second is business data.

## 6. Your first notebook

### Beginner — What happens when a cell runs?
A notebook cell is an instruction, not a separate machine. Running print produces text. Running createDataFrame creates a Spark DataFrame. Running display requests a result. A later cell can use an earlier variable in the same session; a new job should initialize its own inputs.

For the example below, filtering SUCCESS keeps IDs 101, 102, 104 and 105. Grouping C1 combines 100+200+500=800. Grouping C2 gives 400. Predict these outputs before running the SQL.


Create a Python notebook in an authorized workspace. Select supported compute. In Free Edition, use the available serverless notebook compute instead of trying to create a classic cluster.

Create a cell:

```python
print("Hello Databricks")
```

Run the cell. Expected output:

```text
Hello Databricks
```

Now create a tiny Spark DataFrame without downloading files:

```python
transactions = spark.createDataFrame(
    [(101, "C1", 100, "SUCCESS"),
     (102, "C1", 200, "SUCCESS"),
     (103, "C2", 300, "FAILED"),
     (104, "C2", 400, "SUCCESS"),
     (105, "C1", 500, "SUCCESS")],
    "transaction_id INT, customer_id STRING, amount INT, status STRING"
)
display(transactions)
```

Line by line:
- spark is the SparkSession supplied in a supported Databricks notebook.
- createDataFrame creates a distributed table-like object from the example rows.
- The second argument defines the column names and types.
- display shows the data in the notebook.

The expected output contains five rows. It has no guaranteed order unless you explicitly sort it.

Use a Markdown cell to explain the business rule. In a Python notebook, a cell starting with %sql can execute SQL. A cell starting with %md can contain Markdown. Magic commands are notebook features, not regular Python syntax.

Example:

```python
transactions.createOrReplaceTempView("transactions_demo")
```

In a separate SQL cell:

```sql
%sql
SELECT customer_id, SUM(amount) AS total_amount
FROM transactions_demo
WHERE status = 'SUCCESS'
GROUP BY customer_id
ORDER BY customer_id
```

Expected output: C1 = 800 and C2 = 400. The temporary view is session-scoped, not a persistent table for other jobs.

# Level 3 — Where does the code execute?

## 7. What is compute?

### Beginner — Code without compute is just text
Imagine saving a Python script on your laptop but never running it. The file exists; the calculation has not happened. Databricks notebooks are similar. Compute provides execution resources. Cloud storage holds durable input and output independently of those resources.

**Check:** If compute stops after a successful durable table write, is that table erased? No.


A notebook stores instructions. Compute supplies CPU, memory and execution services to run them.

A cluster is a group of machines working together. Classic Spark compute commonly has a driver and one or more workers. Some configurations use a single node.

Imagine the bank has 1 TB of data. One computer may not be the most efficient way to process it. Distributed compute divides the work into smaller units.

```mermaid
flowchart TD
 N["Notebook: PySpark code"] --> D["Driver: coordinates work"]
 D --> W1["Worker: tasks for partitions"]
 D --> W2["Worker: tasks for partitions"]
 D --> W3["Worker: tasks for partitions"]
 W1 --> S["Read/write shared durable storage"]
 W2 --> S
 W3 --> S
```

The diagram is a logical classic Spark model. Serverless hides much of the underlying infrastructure.

## 8. Driver, workers, executors and tasks

### A. Beginner — Driver, worker, executor and task
Imagine 12 equal boxes must be counted. A supervisor assigns work; three workers have four available work slots each. The supervisor is analogous to the driver, the machines to workers, the execution processes to executors, and the counting assignments to tasks.

| Stage tasks | Available slots | Idealized waves |
|---|---:|---:|
| 6 | 12 | 1, with spare slots |
| 12 | 12 | 1 |
| 24 | 12 | 2 |

### B. Implementation — Follow a groupBy
Workers can calculate partial totals for partitions. A shuffle may move data so related customer keys are grouped. The driver coordinates the work. It does not need to hold every transaction in its own memory for a distributed aggregate.

### C. Production — Why driver OOM can occur
If a developer collects a huge DataFrame into Python, the result can exceed driver memory. Adding workers does not automatically enlarge driver memory. Inspect the actual failure and avoid unbounded driver collections.


A driver plans and coordinates Spark work. A worker is a machine that can host execution processes. An executor executes tasks and can hold intermediate data in memory or on disk. A task processes one unit of work, typically a partition within a stage.

Example: a classic compute resource has one driver and three workers. For a simplified calculation, assume each worker has four available task slots. The theoretical capacity is 12 concurrent tasks. Actual concurrency depends on resources, configuration and stage partitions.

If a stage has only six tasks, it cannot use all 12 slots at once. If it has 24 similarly sized tasks, the work may complete in multiple waves.

Driver memory is not the same as executor memory. Collecting a huge result into the driver can cause an out-of-memory failure even when workers have spare memory.

```python
# Suitable for inspecting a tiny sample
display(transactions.limit(5))
```

Avoid collect() or toPandas() on unbounded large results. Use distributed transformations instead. Day 4 teaches the Spark UI and memory troubleshooting.

## 9. Control plane versus compute plane

### A. Beginner — Management versus execution
Think of ordering food: the ordering system accepts and coordinates the request; the kitchen performs the work. In this analogy, the ordering system is the control plane, the kitchen is the compute plane.

| Action | Main responsibility |
|---|---|
| Submit a job | Management/orchestration |
| Schedule its tasks | Coordination |
| Read ADLS and execute Spark transformations | Compute |
| Persist results | Authorized storage, written by compute |

### B. Architecture — Where are the machines?
Classic compute runs in customer-subscription infrastructure. Serverless compute is managed by Databricks. These are alternative execution models, not two consecutive stages that every job must pass through.

### C. Production — Troubleshoot by layer
A failure submitting a job differs from a failure reading an ADLS file during execution. Identify whether the error concerns management, provisioning, runtime code, storage permissions or network connectivity. Do not assume data placement or security guarantees solely from the plane name.


First separate management from execution.

The control plane contains platform management services. It supports operations such as workspace management, coordinating jobs and managing compute. The compute plane executes workloads.

```mermaid
flowchart TD
 U["Engineer using browser / API"] --> C["Databricks control plane"]
 C -. coordinates .-> K["Classic compute plane: customer Azure subscription"]
 C -. coordinates .-> V["Serverless compute plane: Databricks-managed"]
 K --> L["Authorized storage"]
 V --> L
```

Classic and serverless are alternative compute deployment models. Both can access authorized data with the correct governance and networking configuration.

For classic Azure Databricks compute, the compute infrastructure runs in the customer Azure subscription. For serverless, Databricks manages the compute plane. The control plane is operated by Databricks. Exact networking and storage arrangements depend on workspace architecture.

Do not say that data never leaves a compute plane or that the control plane stores no data. Platform features can process metadata and other information according to documented architecture and controls.

**Interview answer:** The control plane manages and coordinates the platform. The compute plane runs the actual data workloads. Classic compute runs in the customer subscription; serverless compute is managed by Databricks.

## 10. Follow one notebook execution

### Beginner — Predict when the work happens
Consider df = spark.read.parquet(path), filtered = df.filter("amount > 100"), then filtered.write.saveAsTable(target). Spark can access metadata while constructing the DataFrame, but distributed transformations are generally lazy. The write action triggers required data processing. A variable named filtered is not a durable output table.


| Frame | What happens |
|---|---|
| 1 | Engineer opens a notebook |
| 2 | Engineer selects supported compute and runs a cell |
| 3 | Platform coordinates execution |
| 4 | Spark builds and optimizes a plan for distributed transformations |
| 5 | When an action runs, Spark schedules tasks |
| 6 | Compute reads source data and performs calculations |
| 7 | Results are displayed or written to durable storage |

Spark transformations are generally lazy. Defining a filter does not necessarily read and process all data immediately. An action such as a write triggers execution of the required plan.

Notebook results and process memory are not your durable business data store. Persist outputs to a governed table or approved file location.

# Level 4 — Choose suitable compute

## 11. All-purpose compute versus job compute

### A. Beginner — Choose by purpose
You are testing code at 2 PM: interactive compute. The bank runs a daily pipeline at 1 AM: job compute or supported serverless job compute. Power BI needs SQL: SQL warehouse.

### B. Implementation — Trace the nightly job
```mermaid
flowchart LR
 A["1 AM schedule"] --> J["Databricks Job"]
 J --> T["Notebook task"]
 T --> C["Configured job compute"]
 C --> S["Read and write durable tables"]
```

The Job is the schedule and task definition, not a machine. Compute executes the task. A Spark job is a different lower-level execution concept.

### C. Production — Why not share everything?
An interactive developer can consume resources while production needs predictable completion. Dedicated workload compute or supported serverless options may improve isolation. Compare actual cost, startup time and workload requirements.


Consider two situations.

A developer is testing a notebook throughout the afternoon. A production process must run every night at 1 AM.

| Compute use | Typical choice |
|---|---|
| Interactive development | All-purpose classic compute or serverless notebook compute |
| Scheduled production work | Job compute or supported serverless job compute |
| SQL queries and BI | SQL warehouse |

Classic job compute can be created for a run and terminated when the work completes. A job may share job compute across tasks within its configured lifecycle. Existing all-purpose compute can also be used where supported, but consider isolation and cost.

Do not confuse a Databricks Job with a Spark job. A Databricks Job is an orchestration object containing tasks. A Spark job is a lower-level execution unit.

```mermaid
flowchart LR
 N["Interactive notebook"] --> A["Interactive compute"]
 J["Scheduled Databricks Job"] --> B["Job compute"]
 Q["BI / SQL query"] --> C["SQL warehouse"]
```

Day 3 teaches job tasks, dependencies, retries and repair runs.

## 12. Classic versus serverless

### Beginner — Two ways to obtain compute
With classic compute, an approved configuration may specify instance types, worker limits and runtime. With serverless, the platform abstracts much of this infrastructure. Both execute workloads, and both require compatible features and authorization. Serverless does not mean there are no servers or no cost.

**Check:** Must you create a classic cluster to use a Free Edition notebook? No.


Classic compute gives administrators more direct control over supported instance types, runtime, networking and configuration. Serverless compute abstracts much of the provisioning and management.

| Question | Classic | Serverless |
|---|---|---|
| Who manages underlying provisioning? | Databricks with customer-side compute resources | Databricks-managed compute |
| Select VM types directly? | Where policy permits | Generally abstracted |
| Runtime and configuration choices | More configurable | Managed environment with supported options |
| Operational overhead | More decisions | Fewer infrastructure decisions |
| Availability | Depends on workspace and policy | Depends on workload, region and edition |

Serverless is not a guarantee of zero startup time, unlimited capacity or lower cost. Compare measured performance, requirements and pricing. Some Spark APIs, libraries, networking patterns and workload types have different support.

Databricks Free Edition uses serverless compute and quotas. It cannot reproduce every Azure enterprise networking or classic compute exercise.

## 13. Single-node versus multi-node

### Beginner — Small versus distributed work
A tiny five-row lab does not need a large multi-node configuration. A large shuffle-heavy join may require more resources. More nodes are not automatically faster: distributing work adds coordination and communication. Measure representative workloads.


A single-node compute resource runs supported work on one node. Multi-node compute distributes work over a driver and workers.

Example: 500 rows for a tutorial can fit on a small compute resource. A 1 TB join may benefit from distributed workers, depending on data, storage and transformations.

Do not select compute based solely on the number of rows. Row width, shuffle volume, memory, concurrency and latency matter.

For classic compute, choose a supported single-node configuration only for appropriate small or non-distributed work. Serverless may choose infrastructure on your behalf.

## 14. Autoscaling and auto-termination

### Beginner — Scaling is not termination
At 1 PM work begins with two workers. During the workload it may scale toward six workers. After demand falls it may scale down. Once eligible compute is idle for the configured period it can terminate. Scaling changes capacity while running; termination stops eligible compute. Neither deletes durable tables.


Autoscaling changes available worker capacity within supported limits when demand changes. Auto-termination stops eligible idle compute after a configured period.

Example classic configuration for discussion only:

| Setting | Illustrative value |
|---|---|
| Minimum workers | 2 |
| Maximum workers | 6 |
| Idle termination | 20 minutes |

```mermaid
flowchart LR
 A["Small workload: 2 workers"] --> B["Demand increases: scale toward 6"]
 B --> C["Demand drops: scale down"]
 C --> D["Idle compute: terminate when policy permits"]
```

Actual scaling is not immediate and depends on workload and capacity. Adding workers does not automatically repair skew, a slow source, or a driver memory problem. Termination does not remove durable Delta tables; it does end relevant process/session state.

For production jobs, use the lifecycle appropriate to the workload. Do not keep interactive compute running unnecessarily.

## 15. Databricks Runtime (DBR)

### Beginner — Runtime is the software environment
Think of two machines running different Python and Spark versions. Code working on one can fail on the other because a library or feature differs. A Databricks Runtime packages a supported software stack. An LTS version is a candidate baseline, not an automatic guarantee of compatibility. Test upgrades.


A runtime is a tested software environment containing Spark and supporting components/libraries. Different runtime versions can have different features and compatibility.

A Long Term Support (LTS) release is often a sensible baseline for classic production workloads. Check supported features and lifecycle before selecting a version. Serverless uses managed environments rather than exposing all classic DBR configuration choices.

A runtime upgrade can change Python, Spark or library behavior. Test representative transformations, dependencies and output before deploying it.

Example diagnostic:

```python
import sys
print(sys.version)
print(spark.version)
```

These show Python and Spark versions. They are not a complete description of the Databricks runtime. Inspect the configured compute/environment as well.

## 16. Compute access modes and policies

### Beginner — Three independent permissions
| Question | Control |
|---|---|
| May I create or attach to compute? | Compute permissions |
| What configuration may I select? | Compute policy and supported access mode |
| May I read customer data? | Data privileges and authorized storage access |

An engineer can have permission to run a notebook without permission to read a governed table. A compute policy does not grant storage access.


Now that you know compute, ask who may use it.

Access modes govern how users and workloads access compute and data. Standard and Dedicated are common modern access modes for classic compute. Supported features vary.

| Access mode | Concept |
|---|---|
| Standard | Shared compute with supported user isolation |
| Dedicated | Assigned to a designated user or supported group for compatible workloads |
| Auto | Platform chooses an appropriate mode according to configuration |

Do not confuse access mode with data permission. An engineer can have permission to attach to compute and still lack permission to read a table.

A compute policy constrains settings an administrator wants to control, such as instance types, maximum workers, tags or runtime. A policy is not a storage permission.

### Classic compute creation walkthrough (authorized environment only)

1. Open Compute and choose creation of a compute resource if permitted.
2. Select the approved policy.
3. Select a supported runtime, access mode and node configuration.
4. Set appropriate scaling and termination options where available.
5. Review cost and permissions; create compute only with approval.
6. Attach a notebook and test a tiny workload.
7. Stop unused interactive compute.

Free Edition is serverless-only; do not try to recreate these controls there or bypass a workspace policy.

## 17. SQL warehouses

### Beginner — A warehouse is compute, not a table
A Power BI query asks for the sum of amount. A SQL warehouse runs the query against the authorized table and returns the result. Stopping the warehouse does not delete the table. Do not confuse SQL warehouse compute with the data warehouse architectural pattern.


A SQL warehouse is compute designed to execute SQL workloads, including analytical queries and BI connections. It is not the location where the table's business data is stored.

```mermaid
flowchart LR
 B["Power BI or SQL editor"] --> W["SQL warehouse"]
 W --> T["Governed Delta table"]
 T --> S["Cloud storage"]
```

A notebook using PySpark and a SQL warehouse can access the same governed table when authorized. A SQL warehouse is not a general-purpose Python notebook cluster.

Use SQL warehouses for SQL analytics where appropriate. Choose supported warehouse type and size, configure access and auto-stop, and monitor query performance. Day 4 covers SQL query profiles.

# Level 5 — Make notebooks reusable

## 18. Notebook widgets and parameters

### A. Beginner — Why parameterize?
Without parameters, today's code might contain a hardcoded date. Tomorrow someone must edit and redeploy the notebook. Instead, let the pipeline provide the business date. This also supports replaying a previous date.

### B. Implementation — Follow the exact value
| Step | Where | Name | Value |
|---|---|---|---|
| 1 | ADF Pipeline Parameters | p_batchDate | 2026-12-24 |
| 2 | Notebook Activity Base parameters | batch_date | @pipeline().parameters.p_batchDate |
| 3 | Notebook widget | batch_date | 2026-12-24 |
| 4 | Python variable | batch_date | 2026-12-24 |
| 5 | Resolved folder | target_folder | transactions/2026-12-24 |

The activity explicitly maps the pipeline parameter to the notebook parameter. The notebook widget name must match the activity's parameter name. The Python variable receives the widget string; it does not automatically receive an ADF variable.

Change only p_batchDate to 2026-12-25. The notebook receives 2026-12-25 and resolves transactions/2026-12-25 without changing the transformation code.

### C. Production — Validate before writing
An invalid date should fail before a write. A historical rerun must reuse the intended business date, not the machine's current date. The parameter specifies what to process; it does not prove the batch has successfully completed. Persist checkpoints separately.


This is similar to ADF parameterization.

A notebook should not require code edits every time the business date changes.

In a Python notebook named TransformTransactions:

```python
dbutils.widgets.text("batch_date", "2026-12-24")
batch_date = dbutils.widgets.get("batch_date")
print(batch_date)
```

Line 1 declares a text widget with a default. Line 2 reads its current string value into a Python variable. Line 3 displays it.

Unlike ADF pipeline parameters, a Python variable can be reassigned. A widget is an input mechanism, not a durable checkpoint.

### Where does the value come from?

```mermaid
flowchart TD
 A["ADF pipeline parameter: p_batchDate"] --> B["Notebook activity base parameter: batch_date"]
 B --> C["Notebook widget: batch_date"]
 C --> D["Python variable: batch_date"]
 D --> E["Use value in query or storage path"]
```

| Location | Configuration |
|---|---|
| ADF Pipeline Parameters | p_batchDate |
| ADF Notebook Activity Base parameters | Name batch_date, value @pipeline().parameters.p_batchDate |
| Databricks Notebook | dbutils.widgets.get("batch_date") |
| Python transformation | Use batch_date |

The name sent to the notebook must match the widget name. The ADF parameter name can differ. The value is explicitly forwarded, just like the ADF pipeline-to-dataset mapping.

Databricks Jobs can also supply notebook task parameters. Day 3 covers job-level parameters and task values.

Validate inputs before using them:

```python
from datetime import date

batch_date = dbutils.widgets.get("batch_date")
date.fromisoformat(batch_date)
if len(batch_date) != 10:
    raise ValueError("Expected YYYY-MM-DD")

target_folder = f"transactions/{batch_date}"
print(target_folder)
```

Expected output for the default date: transactions/2026-12-24.

A business date must be explicit for historical reruns. Do not use the current execution date automatically for every batch.

## 19. Notebook-to-notebook communication

### A. Beginner — Pass instructions, not millions of rows
Notebook A validates a batch. Notebook B transforms it. A can return a small status or identifier such as OK or B001. For actual data, persist a governed table and let B read it.

### B. Implementation — Distinguish the mechanisms
| Mechanism | What it does |
|---|---|
| Python import | Reuse functions from a code module |
| %run | Execute another notebook inline |
| dbutils.notebook.run | Invoke a notebook run and return a small string |
| Job task dependency | Orchestrate separate tasks explicitly |

### C. Production
A returned OK string is not proof that all business records were written correctly. Verify durable outputs. Prefer explicit task dependencies and reusable tested functions for complex pipelines.


Imagine one notebook validates incoming files and another transforms them.

You can organize reusable functions into Python modules, use notebook task dependencies in Jobs, or invoke another notebook with supported notebook workflow utilities.

### Option A — Python module

Workspace/Git file helpers.py:

```python
from pyspark.sql import functions as F

def successful_transactions(df):
    return df.filter(F.col("status") == "SUCCESS")
```

Import this function from an appropriately configured module path:

```python
from helpers import successful_transactions
clean = successful_transactions(transactions)
```

This keeps the transformation testable and reusable. Import path support depends on workspace/runtime/environment.

### Option B — Notebook invocation

Where supported, a parent can call a child notebook using dbutils.notebook.run:

```python
result = dbutils.notebook.run(
    "./ChildNotebook", 300,
    {"batch_date": "2026-12-24"}
)
print(result)
```

The child defines/reads batch_date, performs its work and returns a small status:

```python
dbutils.widgets.text("batch_date", "")
batch_date = dbutils.widgets.get("batch_date")
if not batch_date:
    raise ValueError("Missing date")
# Perform real validated work here.
dbutils.notebook.exit("OK")
```

This is an illustrative parent/child setup; create both notebooks first. The result is a string, not a DataFrame. The timeout is in seconds. Feature availability can differ with compute type.

%run is another notebook mechanism that executes a referenced notebook inline. It differs from dbutils.notebook.run, which invokes a separate notebook run. For a production multi-step pipeline, prefer explicit job tasks and reusable modules where appropriate.

Do not pass millions of records as notebook parameters. Write data to a durable governed table or file location and pass the table name, batch ID or path instead.

## 20. Libraries and dependencies

### Beginner — Why libraries fail
A notebook imports a package during development. Production uses another environment without that package, so the import fails. Pin approved dependencies and configure them in the production environment too. A successful installation in one interactive session does not establish that every future job has the package.


A library is reusable code that adds functionality. Examples include Python packages for parsing or validation.

Databricks Runtime already includes many libraries. In supported notebooks, notebook-scoped installation can use %pip. For example:

```python
%pip install "humanize==4.12.1"
```

In a separate cell, when required by the environment, restart the Python process using the documented mechanism. Restarting clears Python variable state.

```python
import humanize
print(humanize.intcomma(1000000))
```

Expected result: 1,000,000. This optional example requires network access to an approved package repository and package installation permission. Skip it when restricted. It is not needed for the core lab.

For production:
- Pin approved dependency versions.
- Store dependency definitions in Git.
- Use supported compute/job or serverless environment dependency configuration.
- Test against the target runtime.
- Do not install unreviewed packages or put secrets in library configuration.

A library that works on your laptop might not work on the selected Databricks compute. Driver and executor environments also matter.

# Level 6 — Connect to storage securely

## 21. Storage is separate from compute

### Beginner — Same file, different identity
ADF writes raw/transactions/file.parquet. Databricks tries reading it. ADF's success only proves ADF had suitable access. Databricks must have its own approved identity, data privileges and network route. Storage remains separate from compute.


Your earlier ADF lab wrote a Parquet file to ADLS. Databricks could read the same file if the workspace has authorized connectivity and permissions.

```mermaid
flowchart LR
 A["ADF Copy Activity"] --> L["ADLS raw container"]
 L --> D["Databricks compute"]
 D --> P["Curated Delta tables"]
```

ADF's successful write does not automatically grant Databricks permission to read. They can use different identities.

## 22. ABFS and ABFSS paths

### Beginner — Read the URI like an address
In abfss://raw@adfdetraining2026.dfs.core.windows.net/states/usa_states.parquet, raw identifies the container, adfdetraining2026 identifies the account, and states/usa_states.parquet identifies the file. The URI says where to go; credentials and permissions decide whether access is allowed.

A path typo can cause a missing-file error even if authentication is correct. Verify the real path before changing security settings.


ABFS is an Azure Blob File System driver used to access ADLS Gen2. ABFSS specifies the secure scheme using TLS.

Example:

```text
abfss://raw@adfdetraining2026.dfs.core.windows.net/states/usa_states.parquet
```

| Part | Meaning |
|---|---|
| abfss:// | Secure filesystem scheme |
| raw | Container / file system |
| adfdetraining2026 | Storage account |
| dfs.core.windows.net | ADLS endpoint |
| states/usa_states.parquet | File path |

This is the intended path from our earlier ADF exercise, not a verified accessible file for your current Databricks workspace.

With properly configured access and a supported compute:

```python
path = "abfss://raw@adfdetraining2026.dfs.core.windows.net/states/usa_states.parquet"
df = spark.read.parquet(path)
display(df.limit(5))
```

A correct URL alone does not grant access. The storage identity, Unity Catalog permissions and approved network path must permit the operation. Do not run against an expired sandbox or unauthorized company data.

## 23. Unity Catalog — basic storage access

### A. Beginner — Why all these objects?
ADF has placed a file in ADLS. We want Databricks to read it without putting account keys inside notebooks. First distinguish four questions: which identity accesses Azure, how Databricks represents it, which storage path is authorized, and which governed file name the engineer uses.

| Object | Simple role |
|---|---|
| Access connector / managed identity | Who accesses Azure storage |
| Storage credential | Unity Catalog representation of authorized identity |
| External location | Which cloud path is associated with the credential |
| External volume | Governed file access under a catalog and schema |

### B. Implementation — Follow a concrete example
Assume an administrator has approved these illustrative objects:

| Layer | Example |
|---|---|
| Azure access connector | ac-training |
| Storage credential | cred_training |
| External location | loc_raw_transactions |
| Azure path | abfss://raw@mystorage.dfs.core.windows.net/transactions/ |
| External volume | training.banking.landing |
| Notebook file path | /Volumes/training/banking/landing/file.parquet |

The engineer reads the volume path. Unity Catalog checks the required user/job privileges. The external location associates the authorized storage path with the credential. The configured managed identity must have appropriate Azure data access. The network must also allow the connection. The volume does not copy the underlying file.

```mermaid
flowchart TD
 A["Notebook: read /Volumes/.../file.parquet"] --> B["Unity Catalog checks privileges"]
 B --> C["Volume maps governed files"]
 C --> D["External location: path + credential"]
 D --> E["Managed identity accesses Azure storage"]
 E --> F["ADLS file"]
```

### C. Production — Find the failing layer
| Symptom | Investigate |
|---|---|
| Volume permission denied | User/job UC grants and parent namespace privileges |
| Azure storage authorization error | Actual storage identity and scoped Azure permissions |
| Connection timeout | Network, DNS, firewall and endpoint configuration |
| File not found | Actual volume mapping, directory and filename |

These are investigation starting points, not guaranteed root causes. Do not grant broad permissions or disable firewalls to make a test pass. The full administrator setup below requires an authorized Azure environment.


Unity Catalog gives the platform a governed way to manage tables, files, privileges and related metadata.

First understand four objects:

| Object | Meaning |
|---|---|
| Azure access connector | Azure resource that provides a supported managed identity for storage access |
| Storage credential | Unity Catalog object representing an authorized storage identity |
| External location | Cloud storage path associated with a storage credential |
| Volume | Governed file access within a catalog and schema |

```mermaid
flowchart TD
 U["Engineer / job identity"] --> G["Unity Catalog privileges"]
 G --> V["External volume"]
 V --> E["External location"]
 E --> C["Storage credential"]
 C --> I["Azure access connector managed identity"]
 I --> S["Authorized ADLS directory"]
```

This is a conceptual access chain. The engineer does not manually receive the storage identity's secret.

### Enterprise setup — administrator responsibilities

1. Create or select an authorized Azure access connector.
2. Assign its managed identity the required scoped storage permissions.
3. Create a Unity Catalog storage credential using the supported identity.
4. Create an external location for the intended ADLS path.
5. Verify approved network access and credential/location validation.
6. Create an external volume or external table as appropriate.
7. Grant the job/user only the required catalog, schema and object permissions.

For read-only ingestion, prefer read-only access where supported. Write permissions are not automatically needed. Day 5 explains detailed grants, network design and identity separation.

Illustrative authorized external volume creation:

```sql
CREATE EXTERNAL VOLUME training.banking.landing
LOCATION 'abfss://raw@mystorage.dfs.core.windows.net/transactions/';
```

Requires existing catalog/schema, an authorized external location, privileges and a valid non-overlapping storage path. mystorage is a placeholder. Do not execute without administrator approval.

Then a permitted notebook could read:

```python
df = spark.read.parquet(
    "/Volumes/training/banking/landing/"
)
```

The volume path resolves through Unity Catalog. The path is not another copy of the files.

## 24. Volumes, tables, DBFS and local disk

### Beginner — Choose the right place
A Python helper belongs in a workspace/Git file. A raw CSV can belong in a governed volume. A structured transaction dataset can belong in a table. A disposable scratch file may use local disk. Legacy DBFS mounts may appear in older projects, but are not the preferred new design. Stopping compute can remove local process state, not committed durable data.


A table represents structured data with metadata. A volume provides governed access to files. A workspace file stores code or supported small assets. Driver-local storage is temporary.

| Storage option | Example | Use |
|---|---|---|
| Unity Catalog table | training.banking.transactions | Query structured data |
| Unity Catalog volume | /Volumes/training/banking/landing/file.csv | Governed files |
| External cloud path | abfss://raw@account.dfs.core.windows.net/file.csv | Authorized cloud storage access |
| Workspace/Git file | helpers.py | Code and dependencies |
| Driver-local disk | /tmp/example | Temporary process files |
| Legacy DBFS root/mount | /mnt/raw | Existing legacy architectures |

DBFS means Databricks File System. Legacy DBFS root and mounts are deprecated patterns. New workspaces may not expose them. Do not confuse the deprecated root/mount patterns with the supported dbfs:/Volumes/ path scheme where required by a tool.

A mount historically maps cloud storage into a familiar path, such as /mnt/raw. It is not a recommended new Unity Catalog storage design. Understand it for interviews involving older projects; use governed volumes and external locations for new designs.

Driver-local files can disappear when compute stops and are not a reliable shared store for distributed tasks.

# Level 7 — Hands-on project and production stories

## 25. Project — Banking transaction summary

### Beginner — Predict every intermediate result
| Step | Expected result |
|---|---|
| Create input | 5 transactions |
| Filter SUCCESS | 101, 102, 104, 105 |
| Group C1 | 100 + 200 + 500 = 800 |
| Group C2 | 400 |
| Add business date | Two rows with the supplied date |
| Write table | Two persisted rows |
| Validate | Total 1200, transaction count 4 |

Run one cell at a time. Inspect the intermediate DataFrame using display with a small limit. The final assertions compare persisted results, not just the in-memory DataFrame.


Goal: create data, transform it and persist a small result, then verify it. No external source, file upload, Azure subscription or Databricks classic cluster is required for the synthetic notebook exercise. It needs an authorized workspace with compatible notebook compute and table-write privileges.

Free Edition has quotas and feature restrictions. Do not use commercial or sensitive data in it.

### Step 1 — Create a notebook and input

Use the five-row DataFrame from section 6. Verify:

```python
assert transactions.count() == 5
transactions.printSchema()
```

Expected: five rows, integer transaction_id and amount, string customer_id and status.

### Step 2 — Parameterize the processing

```python
dbutils.widgets.text("batch_date", "2026-12-24")
batch_date = dbutils.widgets.get("batch_date")
from datetime import date
date.fromisoformat(batch_date)
if len(batch_date) != 10:
    raise ValueError("Expected YYYY-MM-DD")
```

### Step 3 — Transform

```python
from pyspark.sql import functions as F

summary = (
    transactions
    .filter(F.col("status") == "SUCCESS")
    .groupBy("customer_id")
    .agg(
        F.sum("amount").alias("total_amount"),
        F.count("*").alias("transaction_count")
    )
    .withColumn("batch_date", F.lit(batch_date).cast("date"))
)
display(summary.orderBy("customer_id"))
```

| customer_id | total_amount | transaction_count | batch_date |
|---|---:|---:|---|
| C1 | 800 | 3 | 2026-12-24 |
| C2 | 400 | 1 | 2026-12-24 |

The filter keeps four records. The groupBy combines records sharing the same customer. The aggregate calculates the total and count. The new column records the business date.

### Step 4 — Select a permitted training schema

In a SQL cell, inspect your available context:

```sql
%sql
SELECT current_catalog(), current_schema();
```

Choose a sandbox-only catalog and schema where you have permission to create tables. If permitted, create a dedicated training schema using the actual catalog name. Do not write to a shared business schema.

In Python, set the table name using that authorized catalog/schema:

```python
# Replace these example names with your actual permitted training namespace.
table_name = "training.banking.day01_customer_summary"
```

### Step 5 — Write a Delta table

```python
summary.write.format("delta").mode("errorifexists").saveAsTable(table_name)
```

errorifexists protects an existing table from accidental replacement in this initial lab. Use a new training-only table name for another first-run exercise. Day 2 teaches safe updates and idempotent reruns; do not replace a production table with overwrite casually.

### Step 6 — Verify the saved result

```python
saved = spark.table(table_name)
display(saved.orderBy("customer_id"))

assert saved.count() == 2
assert saved.agg(F.sum("total_amount")).first()[0] == 1200
assert saved.agg(F.sum("transaction_count")).first()[0] == 4
```

The aggregate results are tiny, so retrieving these scalar values is safe for this example.

Expected: two customer rows, total successful amount 1200, four successful transactions. The failed transaction is excluded by the exercise rule.

### Step 7 — Explain the architecture aloud

```mermaid
flowchart LR
 N["Notebook with synthetic rows"] --> C["Databricks compute"]
 C --> F["Filter successful records"]
 F --> A["Aggregate by customer"]
 A --> T["Governed Delta table"]
 T --> V["Validate counts and totals"]
```

The lab demonstrates compute, notebook parameters and durable table writes. It does not demonstrate external Azure network integration, real CDC or production-scale performance.

## 26. Production story 1 — Compute does not start

Situation: a nightly transaction job cannot start. The reporting deadline is approaching.

Investigation:
- Open the job run details and inspect the actual error.
- Determine whether compute failed to start or the notebook itself failed.
- Check compute policy, supported configuration, capacity, quotas, runtime and permitted network settings.
- Check whether an approved alternative compute configuration exists.

Suppose the actual error confirms a regional VM capacity problem for classic job compute. Coordinate an approved compatible instance or capacity change. Do not assume every provisioning failure is capacity.

Validate by starting the workload, processing a controlled batch and checking output. Record the incident and review capacity planning.

Interview answer: I distinguish provisioning failures from application failures. I investigate the compute error and dependencies first, use an approved targeted fix and verify the job's data outcome.

## 27. Production story 2 — Storage access denied

Situation: ADF successfully writes a Parquet file. Databricks fails when reading it.

```mermaid
flowchart TD
 A["Databricks cannot read ADLS"] --> B["Verify actual path and error"]
 B --> C{"What is missing?"}
 C --> I["Identity / token"]
 C --> P["UC privilege / Azure storage permission"]
 C --> N["Network / DNS / endpoint"]
 I --> V["Approved fix and small read"]
 P --> V
 N --> V
```

Check the container, account, directory and file format. Check the job's actual identity, volume/table privileges, storage credential and access connector authorization. Check approved firewall, routing and DNS. A 403 is not proof that a specific role is missing.

Suppose investigation confirms the job lacks READ VOLUME on the appropriate volume. Have an authorized administrator grant the minimum required access, including required parent namespace privileges. Retest the intended file. Do not expose account keys or disable security controls as a shortcut.

## 28. Production story 3 — Notebook works manually, fails in a scheduled job

Situation: the developer can run a notebook interactively but its job run fails.

Possible differences:
- Job compute and interactive compute use different runtimes or libraries.
- The job runs as another identity.
- A parameter is missing or has a different value.
- The notebook depends on an interactive temporary view or earlier cell execution.
- The job has a different environment or module path.

Inspect the actual failure. Suppose batch_date is missing in the job. Configure the notebook task parameter with the expected name, validate input and rerun from a safe point.

A notebook must not depend on manual cell history. It should initialize inputs and dependencies explicitly and produce deterministic, validated outputs.

## 29. Interview questions and answers

<details>
<summary>1. What is Databricks?</summary>

A managed platform for data engineering, analytics and AI. It provides compute, development tools, governance and orchestration. Spark is one underlying processing technology.

</details>

<details>
<summary>2. Why use Databricks instead of ADF Copy Activity?</summary>

Copy moves and maps data. Databricks is useful for programmable complex transformations, transactional table processing and larger engineering workloads. ADF can orchestrate both.

</details>

<details>
<summary>3. What is the difference between data lake and lakehouse?</summary>

A lake stores files. A lakehouse combines lake storage with table transactions, governance and analytical capabilities.

</details>

<details>
<summary>4. What is the control plane versus compute plane?</summary>

The control plane manages the platform and coordinates workloads. The compute plane executes them. Classic compute uses customer-subscription infrastructure; serverless uses a Databricks-managed compute plane.

</details>

<details>
<summary>5. What is the driver?</summary>

The Spark process that coordinates execution. Workers host execution processes that run tasks. Large collections to the driver can cause memory failure.

</details>

<details>
<summary>6. All-purpose compute versus job compute?</summary>

All-purpose classic compute supports interactive development. Job compute is configured for automated workload execution and its lifecycle. Serverless alternatives exist for supported workloads.

</details>

<details>
<summary>7. What is a SQL warehouse?</summary>

Compute for executing SQL analytical workloads. It is not the durable data storage itself.

</details>

<details>
<summary>8. What is a Databricks Runtime?</summary>

A tested software environment with Spark and compatible components. Choose a supported version and test dependencies before upgrades.

</details>

<details>
<summary>9. How do autoscaling and auto-termination differ?</summary>

Autoscaling adjusts available compute capacity. Auto-termination stops eligible idle compute.

</details>

<details>
<summary>10. What is a compute policy?</summary>

An administrative control that restricts or supplies compute configuration options, such as allowed instance sizes and runtimes.

</details>

<details>
<summary>11. How do you pass an ADF parameter to Databricks?</summary>

Define an ADF pipeline parameter, map it to the Notebook Activity base parameter, and read that matching name with dbutils.widgets.get in the notebook. Validate it before use.

</details>

<details>
<summary>12. How do two notebooks exchange data?</summary>

Persist large data to an authorized table or storage path and pass small identifiers or parameters. Use job dependencies or supported notebook invocation for orchestration.

</details>

<details>
<summary>13. How do you connect Azure Databricks to ADLS?</summary>

For a modern governed design, use an approved Azure access connector identity, Unity Catalog storage credential and external location. Create a table or volume and grant scoped access. Verify networking.

</details>

<details>
<summary>14. What is an ABFSS path?</summary>

A secure ADLS filesystem URI containing container, account endpoint and path. It does not itself provide authentication.

</details>

<details>
<summary>15. What is the difference between Unity Catalog volumes and DBFS mounts?</summary>

Volumes provide governed file access. DBFS mounts are a legacy storage access pattern and are deprecated for new designs.

</details>

<details>
<summary>16. Why might a job fail when the notebook works interactively?</summary>

Check the actual run's identity, parameters, compute/runtime, dependencies, file paths and session assumptions. Correct the confirmed difference.

</details>

## 30. Day 1 assessment

Answer without notes:
1. Draw ADF → ADLS → Databricks → reporting and explain each component.
2. Explain Spark versus Databricks.
3. Explain control plane versus classic and serverless compute planes.
4. Explain why a driver can run out of memory even when workers have free memory.
5. Select compute for interactive development, a nightly job and Power BI SQL queries.
6. Pass a business date from ADF to a notebook widget.
7. Explain the parts of an ABFSS URI.
8. Explain access connector → credential → external location → volume.
9. Explain why ADF can write a file but Databricks cannot read it.
10. Explain why DBFS mounts are not the preferred new architecture.

## Revision card

| Term | Remember |
|---|---|
| Databricks | Managed data and AI platform |
| Spark | Distributed execution engine |
| Workspace | Where engineers collaborate |
| Notebook | Executable code and explanation |
| Control plane | Management and coordination |
| Compute plane | Workload execution |
| Driver | Coordinates Spark |
| Worker | Hosts execution resources |
| Executor | Executes Spark tasks |
| Job compute | Compute lifecycle for automated work |
| Serverless | Databricks-managed compute |
| SQL warehouse | SQL query compute |
| Runtime | Software environment |
| Policy | Compute configuration constraints |
| Widget | Notebook input |
| ABFSS | Secure ADLS filesystem URI |
| Unity Catalog | Governance |
| Volume | Governed files |
| External location | Authorized cloud path and credential |

## References

Official documentation links for architecture, compute configuration, storage and Free Edition limitations (retained from the original lesson; this teaching revision does not independently revalidate every platform-specific claim):

- [Azure Databricks high-level architecture](https://learn.microsoft.com/en-us/azure/databricks/getting-started/high-level-architecture)
- [Azure Databricks compute configuration](https://learn.microsoft.com/en-us/azure/databricks/compute/configure)
- [Standard compute](https://learn.microsoft.com/en-us/azure/databricks/compute/standard-overview)
- [Connect ADLS to Unity Catalog](https://learn.microsoft.com/azure/databricks/getting-started/starter-journey/access-your-data/cloud-object-storage/azure)
- [Unity Catalog volumes](https://learn.microsoft.com/en-us/azure/databricks/volumes/)
- [DBFS and legacy mounts](https://learn.microsoft.com/en-us/azure/databricks/dbfs/)
- [Databricks Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
- [Notebook widgets](https://learn.microsoft.com/en-us/azure/databricks/notebooks/widgets)
- [Notebook workflows](https://learn.microsoft.com/en-us/azure/databricks/notebooks/notebook-workflows)
- [ADF notebook activity](https://learn.microsoft.com/en-us/azure/data-factory/transform-data-databricks-notebook)

**Day 1 completion standard:** Explain the architecture and parameter forwarding without notes, select suitable compute, and execute the small notebook exercise in an authorized environment. Reading alone is not proof of mastery.

Next: Day 2 — Delta Lake and Medallion Architecture. We will explain Parquet versus Delta from scratch before introducing transaction logs, MERGE, time travel, SCD and recovery.
