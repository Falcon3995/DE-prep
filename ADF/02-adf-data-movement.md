# 02 — Data movement and control flow

**Beginner to advanced | ASD-STE100-inspired simplified technical English**

Read module 01 first. You do not need to know coding to start this lesson. Learn one section at a time. Do not memorize the expressions before you understand what they do.

## Learning path

| Level | What you learn |
|---|---|
| 1 — Beginner | Copy one file |
| 2 — Beginner | Make the file name dynamic |
| 3 — Intermediate | Copy multiple files with a loop |
| 4 — Intermediate | Make decisions and schedule work |
| 5 — Advanced | Handle failures, performance and different file formats |
| 6 — Advanced | Connect to databases and Databricks |

We use the same example throughout: a company receives customer CSV files and must store them as Parquet files in ADLS. All data in this lesson is synthetic. The examples describe expected behavior, not results from an executed lab.

# Level 1 — Copy one file

## 1. Understand data movement

Suppose you receive a file named customers.csv.

```csv
customer_id,name,city
101,Ana,Cleveland
102,Sam,Columbus
103,Ravi,Chicago
```

Your manager asks you to copy this file into the data lake. The original file is CSV. The new file must be Parquet.

```mermaid
flowchart LR
 A["Source: customers.csv"] --> B["ADF Copy Activity"]
 B --> C["Sink: customers.parquet"]
```

- **Source:** where the data comes from.
- **Sink:** where the data goes.
- **Copy Activity:** the ADF operation that reads and writes the data.
- **Integration Runtime (IR):** the infrastructure that executes the supported data movement.
- **Linked service:** how to connect to the storage.
- **Dataset:** which file or table to use, and its format.

CSV is text separated by commas. Parquet stores data in a column-oriented format with a schema. Copy Activity can read CSV and write Parquet. It is not a general-purpose business transformation engine; complex joins and calculations usually belong in Mapping Data Flow, SQL or Databricks.

### ADF Studio walkthrough

Use an approved sandbox and an existing permitted source. If local upload is blocked, use the HTTP source from our guided lab instead of uploading a CSV. For that lab, the source was 2014_usa_states.csv and the successful Copy run reported 52 rows read and 52 written.

1. Open **Manage → Linked services**. Create or select the source and sink connections. Test each connection.
2. Open **Author → Datasets**. Create a DelimitedText dataset for the CSV and a Parquet dataset for the destination.
3. For CSV, set the comma delimiter, UTF-8 encoding and first row as header. Keep the correct row delimiter and quote character.
4. For the destination, specify the file system, directory and file name. For example: raw/customers/customers.parquet.
5. Create a pipeline called PL_CopyFile.
6. Drag **Copy data** to the canvas. Name it CopyFile.
7. Select the source dataset on the Source tab. Select the destination dataset on the Sink tab.
8. Review Mapping. Import schemas if supported and needed. Check names and types.
9. Click Debug. Inspect the activity output and verify the destination.

Expected result for the teaching CSV: three data records, not four. The first line is a header. No download is required to inspect ADF metrics.

### Why a connection test is not enough

A connection test checks connectivity in its test context. The actual copy might still fail because the path is wrong, the query lacks permissions, the CSV is malformed or the source is overloaded. A successful run plus data validation provides stronger evidence.

**Checkpoint:** Which component identifies customers.csv? The dataset. Which component contains the authentication configuration? The linked service.

# Level 2 — Make the pipeline reusable

## 2. Why hardcoded values are a problem

Imagine we receive three files: customers.csv, orders.csv and products.csv. We could create three pipelines. They would contain nearly identical Copy activities. If we change the destination format later, we would need to edit all three.

A better starting point is a single pipeline with inputs. An input is called a **parameter**.

```mermaid
flowchart LR
 A["Input: customers.csv"] --> P["One reusable pipeline"]
 B["Input: orders.csv"] --> P
 C["Input: products.csv"] --> P
 P --> D["Different output per run"]
```

Each arrow represents a separate example run, not three simultaneous inputs to one Copy activity.

## 3. Pipeline parameters, step by step

Click an empty area of the pipeline canvas. Open Parameters. Add:

| Name | Type | Default |
|---|---|---|
| sourceFileName | String | customers.csv |
| targetFolder | String | customers |
| targetFileName | String | customers.parquet |

A parameter is read-only during a pipeline run. A different run can receive a different value.

Run 1 inputs: customers.csv, customers, customers.parquet.
Run 2 inputs: orders.csv, orders, orders.parquet.

The pipeline definition stays the same. Only its inputs change.

**Important:** Creating pipeline parameters alone does not change the source or destination. You must connect the parameters to the datasets.

## 4. Dataset parameters — the missing connection

A dataset can also have its own inputs. A pipeline parameter belongs to the pipeline. A dataset parameter belongs to the dataset. They are separate.

### Step A — Create source dataset parameter

1. Open the source dataset.
2. Open its Parameters tab.
3. Create a String parameter named fileName.
4. Open its Connection tab.
5. Replace the fixed file name (or HTTP relative URL) with dynamic content:

```text
@dataset().fileName
```

This means: use the fileName value received by this dataset.

### Step B — Connect pipeline to dataset

1. Open PL_CopyFile.
2. Select CopyFile.
3. Open Source.
4. Select the parameterized source dataset.
5. In Dataset properties, set fileName to:

```text
@pipeline().parameters.sourceFileName
```

This means: read sourceFileName from the current pipeline run and pass its value to the dataset.

### Step C — Repeat for destination

Create two String parameters in the sink dataset: folder and fileName. Keep file system raw fixed for this example. Set the Directory field to @dataset().folder and the File name field to @dataset().fileName.

In the Copy Activity Sink tab, bind folder to @pipeline().parameters.targetFolder and fileName to @pipeline().parameters.targetFileName.

```mermaid
flowchart TD
 P["Pipeline input: sourceFileName = orders.csv"] --> A["Copy Source dataset binding"]
 A --> D["Dataset input: fileName = orders.csv"]
 D --> F["Connection field: orders.csv"]
```

### Execution storyboard

| Frame | What ADF does |
|---|---|
| 1 | Starts a pipeline run with sourceFileName = orders.csv |
| 2 | Evaluates the expression in Copy Activity |
| 3 | Passes orders.csv into the dataset's fileName parameter |
| 4 | Resolves the actual source path |
| 5 | Reads orders.csv and writes the specified output |

Test with a permitted existing file. Change the parameter value in the Debug dialog and run again. Verify that the output path changed. A second run cannot read a file that does not exist.

## 5. What are dynamic expressions?

An expression tells ADF how to calculate a value during execution. The @ indicates expression syntax.

Example:

```text
@concat('raw/', 'customers')
```

Result: raw/customers.

Now replace the fixed word customers with a parameter:

```text
@concat('raw/',pipeline().parameters.targetFolder)
```

If targetFolder is orders, the result is raw/orders.

**Path warning:** When raw is already selected as the file system, do not add raw/ again to the directory unless you actually want a nested raw folder.

### More examples

Assume batchDate is 2026-01-15T00:00:00Z and targetFolder is transactions.

| Expression | Result |
|---|---|
| @pipeline().parameters.targetFolder | transactions |
| @formatDateTime(pipeline().parameters.batchDate,'yyyy/MM/dd') | 2026/01/15 |
| @concat('transactions/',formatDateTime(pipeline().parameters.batchDate,'yyyy/MM/dd')) | transactions/2026/01/15 |
| @equals('OK','OK') | Boolean true |
| @coalesce(null,'unknown') | unknown |
| @pipeline().RunId | Current pipeline run identifier |

A complete expression can return a Boolean, array or number. String interpolation with @{...} returns text. For example @equals(1,1) returns a Boolean; writing the result inside a text interpolation produces a string. If Condition needs a Boolean. ForEach needs an array.

For historical reruns, use a business date supplied by the trigger or operator, not utcNow(), which returns current execution time. RunId changes on a new run; it is useful for audit/attempt IDs, not necessarily a stable batch ID.

## 6. Parameters versus variables

Imagine a restaurant order. The order number is an input. The order status changes from received to prepared to delivered.

| Feature | Parameter | Variable |
|---|---|---|
| Purpose | Input to the run | Temporary state within the run |
| Changes during a run? | No | Yes |
| Example | sourceFileName | status |
| Read expression | @pipeline().parameters.sourceFileName | @variables('status') |

Create a String variable named status. Use Set Variable to set it to READY. A later activity can read it with @variables('status').

Append Variable adds an element to an array variable. Set Variable cannot directly reference the variable it is setting; if you need to increment a counter, calculate the next value into a temporary variable first, then assign it to the original counter.

Variables do not persist after the run. Use a database control table or other durable state for watermarks. Do not modify shared pipeline variables in parallel ForEach iterations; pass each item's values directly to an activity or child pipeline.

**Checkpoint:** If I want to choose the file at run time, use a parameter. If I want to change a temporary status within the run, use a variable.

# Level 3 — Process multiple files

## 7. ForEach — a loop

You already know how to copy one file. Now imagine that you have three files and do not want to create three Copy activities.

Create a pipeline parameter named files of type Array. Example value:

```json
["customers.csv","orders.csv","products.csv"]
```

Add a ForEach activity. In Settings, set Items to:

```text
@pipeline().parameters.files
```

Open the inner activities of ForEach. Add CopyFile. In the source dataset's fileName binding use:

```text
@item()
```

During each iteration, item() represents the current file name.

| Iteration | @item() |
|---|---|
| 1 | customers.csv |
| 2 | orders.csv |
| 3 | products.csv |

Use a separate output name for every input. Example sink fileName binding:

```text
@replace(item(),'.csv','.parquet')
```

For this exercise use a shared destination folder such as training. Assume the input names are trusted CSV names with one .csv suffix.

```mermaid
flowchart TD
 A["Array: customers, orders, products"] --> F["ForEach"]
 F --> C["Copy current item"]
 C --> N{"More items?"}
 N -- Yes --> F
 N -- No --> E["Finish"]
```

Start with Sequential enabled. It processes one item at a time. When you understand the result, you can disable Sequential and set batchCount. ADF supports up to 50 concurrent ForEach iterations; the actual concurrency can be lower. Increasing concurrency can overload the source.

## 8. Lookup — read a small configuration

ForEach solves repeated work. But where should the file list come from? Instead of manually typing the array every day, store configuration in a small table or file.

Example JSON configuration stored in a permitted source:

```json
[
  {"sourceFile":"customers.csv","targetFile":"customers.parquet"},
  {"sourceFile":"orders.csv","targetFile":"orders.parquet"},
  {"sourceFile":"products.csv","targetFile":"products.parquet"}
]
```

Or use a SQL configuration table with the same columns.

Lookup reads a small result and returns it to ADF. It does not copy a large business dataset into the lake.

Add LookupFiles. Select a supported configuration dataset or query. Disable First row only. For a supported tabular result, the output has a value array, for example:

```json
{
  "count": "3",
  "value": [
    {"sourceFile":"customers.csv","targetFile":"customers.parquet"},
    {"sourceFile":"orders.csv","targetFile":"orders.parquet"},
    {"sourceFile":"products.csv","targetFile":"products.parquet"}
  ]
}
```

Set ForEach Items to:

```text
@activity('LookupFiles').output.value
```

Inside ForEach, bind the source dataset fileName to @item().sourceFile and the sink dataset fileName to @item().targetFile. Keep the sink folder as a pipeline parameter or add a folder field to each config row.

The shape of item() is now an object, not a plain string. That is why we use .sourceFile.

If First row only is enabled, Lookup returns firstRow instead. Example:

```text
@activity('LookupFiles').output.firstRow.sourceFile
```

Inspect actual Lookup output before selecting the expression. Lookup has a 5,000-row and 4 MB output limit. For larger configuration, split it into smaller groups or query pages.

```mermaid
flowchart LR
 L["Lookup: read config"] --> F["ForEach: one row at a time"]
 F --> C["Copy: use sourceFile and targetFile"]
 C --> V["Validate results"]
```

This is the beginning of a **metadata-driven pipeline**. Metadata is information that describes the work to do. Module 03 teaches a production framework with per-table checkpoints and audit.

## 9. Get Metadata — inspect a file or folder

Lookup retrieves configuration records. Get Metadata retrieves properties about a supported dataset.

Examples:

| Property | What it tells you |
|---|---|
| exists | Whether a supported file or folder exists |
| size | File size in bytes |
| lastModified | Last modified timestamp |
| childItems | Immediate children of a supported folder |

Supported properties depend on the connector. For example, configure Get Metadata on an ADLS folder and request childItems.

Example output:

```json
{
  "childItems": [
    {"name":"customers.csv","type":"File"},
    {"name":"orders.csv","type":"File"},
    {"name":"archive","type":"Folder"}
  ]
}
```

ForEach can consume @activity('ListFiles').output.childItems. Use @item().name for the current name. Do not blindly copy folders as though they were CSV files. Filter the array first.

## 10. Filter — select array elements

Add FilterFiles after ListFiles.

Items:

```text
@activity('ListFiles').output.childItems
```

Condition:

```text
@and(equals(item().type,'File'),endsWith(item().name,'.csv'))
```

Expected output.value contains customers.csv and orders.csv, not archive. Set ForEach Items to @activity('FilterFiles').output.value.

Filter Activity selects array elements in orchestration. It is different from filtering millions of database rows with SQL WHERE or Spark filter.

# Level 4 — Decisions, dependencies and schedules

## 11. If Condition — choose between two paths

Suppose a required file must arrive before the pipeline can copy it.

Add Get Metadata named CheckFile. Point it at the required file and request exists where supported. Add If Condition with:

```text
@activity('CheckFile').output.exists
```

```mermaid
flowchart TD
 A[Check file] --> B{File exists?}
 B -- True --> C[Copy file]
 B -- False --> D[Log missing file and Fail]
```

A missing mandatory file is a failure, not automatically a valid empty batch. If a file is optional, the business rules might permit a logged skip instead.

## 12. Switch — choose among multiple paths

If Condition has two branches. Switch selects one case from several choices.

Example: a String parameter loadMode can be full, incremental or cdc. Set Switch expression to @pipeline().parameters.loadMode. Create three cases with these exact values. Put appropriate work in each. Add Fail in the default case for unsupported modes.

```mermaid
flowchart TD
 A{loadMode} -- full --> B[Full extraction]
 A -- incremental --> C[Watermark extraction]
 A -- cdc --> D[Change feed extraction]
 A -- other --> E[Fail invalid input]
```

The Switch selects a branch; it does not implement incremental loading or CDC automatically.

## 13. Execute Pipeline — call a reusable child pipeline

A parent pipeline coordinates work. A child pipeline performs a smaller reusable workflow.

Example: PL_Master calls PL_CopyFile for each configuration row. Define input parameters in PL_CopyFile. In the parent, add Execute Pipeline, select the child and bind its parameters using the current item.

```mermaid
flowchart LR
 A["Parent: Lookup and ForEach"] --> B["Execute Pipeline"]
 B --> C["Child: Copy and validate one file"]
 C --> D["Return execution status"]
```

Set waitOnCompletion to true when the parent must wait for the child to finish before continuing. Otherwise a successful invocation is not proof that the child finished.

For nested loops, call a child pipeline that contains the inner loop instead of directly nesting ForEach activities. Use child pipeline parameters to isolate values.

## 14. Until and Wait — poll an external process

Suppose an API starts an external job and returns a job ID. The job may take several minutes.

- Until repeats activities until its condition becomes true, or its timeout is reached.
- Wait pauses the workflow for a configured number of seconds.

Example: Inside Until, call a status endpoint, store its returned state in a sequential variable named jobStatus, and Wait for 30 seconds when the job is still running. The Until condition can check for either SUCCESS or FAILED. After the loop, explicitly check the terminal result; fail if it is not SUCCESS. Set a bounded timeout and handle activity errors. An HTTP request that starts a job is not proof that the job succeeded.

## 15. Activity dependencies — when does the next activity run?

Connect activities using dependency conditions.

| Condition | Meaning |
|---|---|
| Succeeded | Predecessor succeeded |
| Failed | Predecessor failed |
| Completed | Predecessor finished with success or failure |
| Skipped | Predecessor was skipped |

```mermaid
flowchart TD
 C[Copy] -->|Succeeded| V[Validate data]
 C -->|Failed| L[Log error]
 L --> F[Fail pipeline]
 V --> P[Publish]
```

Use the green success connector for normal downstream processing. Use the failure path for error handling. A successful error handler can make a pipeline appear successful depending on dependency topology. Use Fail Activity when terminal failure must be propagated. Test the failure paths, not only the success path.

## 16. Triggers — how does a pipeline start?

Until now you clicked Debug manually. In production, a trigger starts the pipeline automatically.

| Trigger | Simple example | Key distinction |
|---|---|---|
| Schedule | Every day at 1 AM | Time-based execution |
| Tumbling window | Process each one-hour interval | Tracks fixed windows; supports window dependencies and reruns |
| Storage event | A new blob arrives | Starts on supported storage events |

A schedule does not automatically guarantee that the data is ready. Add readiness checks if necessary. A tumbling window gives an explicit business interval, useful for replay. Storage events can be duplicated; use a stable batch ID or another idempotent processing strategy.

**Debug:** runs unpublished changes for testing and can write real data.
**Publish all:** makes definitions live.
**Trigger Now:** runs the published pipeline manually.
**Scheduled trigger:** runs published definitions when the trigger is active.

In a sandbox, use Debug first. Do not leave unnecessary triggers running.

# Level 5 — Production data movement

## 17. File formats, paths and schema mapping

| Choice | Meaning |
|---|---|
| Binary | Copy bytes without parsing them |
| DelimitedText | Parse text columns, for example CSV |
| Parquet | Read or write column-oriented data with typed schema |
| Exact path | Select a particular file |
| Wildcard | Select matching files where supported |
| Recursive | Include subfolders where supported |
| Supported file list | Copy explicitly listed source files where the connector supports it |

For CSV, verify delimiter, header, encoding, quote and null handling. Copy can convert compatible types; it does not infer every business meaning correctly.

Example source: customer_id, name, amount.
Example destination: id, customer_name, amount.

In Mapping, explicitly map customer_id to id and name to customer_name. Check decimal precision and dates. A CSV amount may initially be read as text; verify target type rather than assuming Parquet automatically makes it numeric.

### Copy behavior when moving multiple files

Source:

```text
incoming/
  north/orders.csv
  south/orders.csv
```

PreserveHierarchy keeps north/ and south/ relative folder structure in the target. FlattenHierarchy puts output files at one target level; generated names and collision behavior depend on connector/configuration. MergeFiles combines supported input files into a single output. Use it only where supported and compatible with the desired data format. Check output names, collisions, file counts and performance.

## 18. Full load versus incremental load

Full load means copy all required source records. Incremental load means copy only new or changed records.

Example: 100 million existing rows and 100,000 changes today. Repeatedly extracting all rows may waste source capacity. A reliable incremental mechanism can reduce data movement.

A watermark is a durable progress marker. SQL example:

```sql
SELECT transaction_id, amount, last_modified
FROM dbo.Transactions
WHERE last_modified > @old
  AND last_modified <= @new;
```

These are conceptual SQL parameters, not automatically bound ADF pipeline expressions. Use a connector-supported typed query/procedure mechanism or strictly validated inputs.

Persist the watermark only at the agreed durable commit boundary. Timestamps can miss late commits and hard deletes. Module 03 explains CDC, reliable extraction and recovery.

For a SQL sink, insert creates rows; upsert updates matching keys and inserts new keys where supported. Define correct keys. Use staging and controlled publication for full replacement instead of blindly truncating production data.

## 19. Monitor and troubleshoot performance

Open Monitor → Pipeline runs → Activity runs → Copy output/details. ADF can report the following metrics depending on connector:

| Metric | What it means |
|---|---|
| rowsRead / rowsCopied | Records read and copied |
| dataRead / dataWritten | Data volume |
| filesRead / filesWritten | File counts |
| copyDuration | Copy execution time |
| throughput | Reported transfer rate |
| usedDataIntegrationUnits | Azure IR compute resources used |
| usedParallelCopies | Copy concurrency used |

### Real learning-lab observation

Our HTTP-to-ADLS lab reported 52 records read and written, one output file, 16 seconds, 4 DIUs and one parallel copy. ADF ran in East US and the runtime executed in South Central US, near the storage. Startup/queue overhead mattered more than the tiny data size. These metrics came from the lab output; independent content verification was not shown.

### Beginner explanation: DIU versus parallel copies

DIUs describe resources for supported Azure IR copy execution. They do not control SHIR capacity. Parallel copies describe concurrent copy work. Think of a stronger worker versus more simultaneous workers; neither guarantees improvement.

SQL partitioned reads can divide a supported extraction into parallel ranges. Choose a suitable partition column and supported connector setting. Verify range coverage and source capacity.

Example: a Copy normally takes 20 minutes but now takes 90. SQL query takes 75 minutes; SHIR CPU is 20%; network is mostly idle. The source is the likely bottleneck. Check SQL execution plan, blocking and query changes first. Increasing parallel copies when SQL CPU is 95% can make things worse.

```mermaid
flowchart TD
 A[Slow Copy] --> B[Inspect metrics]
 B --> C{Likely bottleneck}
 C --> S[Source query or CPU]
 C --> I[IR capacity or queue]
 C --> N[Network]
 C --> D[Sink throttling]
 S --> V[Targeted fix and retest]
 I --> V
 N --> V
 D --> V
```

## 20. Failure and safe recovery

Suppose Copy Activity must write 10 million records. It fails after writing 6 million to an append-based destination. If you rerun the entire batch into the same folder without cleanup, you might process 16 million records.

Two approaches:

1. **Cleanup and reload:** delete only the isolated failed, unpublished batch and rerun using the original reliable extraction boundaries.
2. **Attempt folders:** write the retry into a separate attempt location; publish only the validated attempt through a manifest or durable batch status.

Cleanup is safe only if no consumer processed the partial files, no other writer uses the folder, retention rules permit deletion, and the batch is reproducible. Deleting source files does not roll back downstream Delta tables.

Use a stable logical batch ID and an attempt ID for tracing. Make downstream publication idempotent: replay must not cause unintended additional effects. Never assume Copy automatically rolls back writes.

### Retry, timeout and fault tolerance

Retry transient failures with bounded attempts. Do not keep retrying bad credentials or invalid paths. Coordinate Copy retries with cleanup; an automatic retry is not necessarily a fresh clean destination. Resume from failed copy is supported only for certain scenarios; do not assume SQL row-level resume.

Some connectors allow incompatible rows/files to be skipped and logged. Use a quality threshold. Check read, accepted and rejected records. A green Copy status is not proof that every record was valid.

Staged copy uses temporary storage for supported loading paths. It can improve specific bulk-loading scenarios but adds storage cost, cleanup and permission requirements.

# Level 6 — Other activities and Databricks

## 21. Database and HTTP activities

| Activity | What it does | Example |
|---|---|---|
| Script | Executes supported SQL statements and can return small results | Run validation query |
| Stored Procedure | Invokes a supported database procedure | Update a watermark |
| Web | Calls an HTTP endpoint | Start an external job or notify a service |
| Webhook | Invokes an endpoint and waits for a callback | External asynchronous process |
| Validation | Waits for a supported dataset to meet configured availability conditions | Wait for required input |
| Delete | Deletes supported files or folders | Clean an unpublished failed batch |
| Fail | Marks an activity as failed with an error | Required file missing |

Use Lookup or Script for supported query outputs; Stored Procedure Activity is not a general result-set retrieval mechanism. Web Activity is for small HTTP operations, not bulk API ingestion. Use REST Copy for supported bulk REST ingestion and pagination.

For Delete, restrict the exact path, log deletions and check permissions/retention. Never use an untested broad wildcard on a production directory.

## 22. ADF invokes Databricks

ADF copies the source data into ADLS. Databricks then reads the data from ADLS. ADF does not pass the whole dataset as a notebook parameter.

```mermaid
flowchart LR
 A["ADF Copy"] --> B["ADLS files"]
 A --> N["ADF Notebook Activity"]
 B --> S["Databricks Spark"]
 N -. invokes .-> S
 S --> D["Delta tables"]
```

Create an authorized Databricks workspace linked service. Add Databricks Notebook Activity named RunNotebook after successful Copy. Select the notebook path. Under Base parameters, set batchDate to @pipeline().parameters.batchDate.

Notebook code:

```python
dbutils.widgets.text("batchDate", "")
batch_date = dbutils.widgets.get("batchDate")
if not batch_date:
    raise ValueError("Missing batch date")
# Perform actual validated processing here.
dbutils.notebook.exit("OK")
```

ADF reads the small result with:

```text
@activity('RunNotebook').output.runOutput
```

Inspect actual output type before parsing JSON. Return a small status or counts, not an entire DataFrame. Raise an exception on processing failure; returning "ERROR" text alone does not necessarily fail the activity.

ADF IR performs supported copy operations. Databricks compute runs Spark. The identities and storage permissions can be different. Module 07 explains integration, Bronze/Silver/Gold, Jobs, Delta MERGE and recovery. Our Pluralsight sandbox denied Databricks workspace creation; do not attempt to bypass that restriction.

## 23. Put it all together

```mermaid
flowchart TD
 T[Trigger with business date] --> L[Lookup configuration]
 L --> F[ForEach configuration row]
 F --> E[Execute child pipeline]
 E --> C[Copy to isolated landing]
 C --> V{Validate output}
 V -- Passed --> D[Run processing]
 D --> A[Audit and commit progress]
 V -- Failed --> X[Log and fail]
 C -. Failed .-> X
 D -. Failed .-> X
```

Read the diagram from top to bottom. Every loop item has its own parameters and batch state. The child pipeline handles one file/table. Critical failures must be logged and propagated; the diagram omits some operational details for readability.

## 24. Interview practice — explain in your own words

<details>
<summary>1. What is Copy Activity?</summary>

It reads data from a configured source and writes it to a sink through an Integration Runtime. It supports mapping and compatible format conversion.

</details>

<details>
<summary>2. How do you make one pipeline work for multiple files?</summary>

Create pipeline and dataset parameters, bind them through Copy Activity, and pass different values for each run or ForEach iteration.

</details>

<details>
<summary>3. Parameter versus variable?</summary>

A parameter is a read-only input during a run. A variable is temporary mutable state. Do not use a variable as a durable checkpoint or mutate shared variables in parallel iterations.

</details>

<details>
<summary>4. Lookup versus Get Metadata?</summary>

Lookup reads a small configuration or query result. Get Metadata reads supported file/dataset properties such as exists or childItems.

</details>

<details>
<summary>5. How do you copy 100 tables?</summary>

Read a configuration table with Lookup, pass its value array into bounded ForEach, and invoke a parameterized child pipeline. Store separate checkpoints and audit records.

</details>

<details>
<summary>6. What if SQL CPU is already 95%?</summary>

Do not blindly increase parallel copies. Inspect query plans, blocking, source load and throughput. Choose a targeted fix and measure again.

</details>

<details>
<summary>7. Schedule versus tumbling window?</summary>

Schedule is time-based. Tumbling window represents tracked fixed intervals and supports window dependencies and reruns.

</details>

<details>
<summary>8. Why can a connection test succeed but Copy fail?</summary>

The actual data path, query permissions, parsing, timeout or source capacity can differ from what the connection test exercises.

</details>

<details>
<summary>9. How do you recover a partial write?</summary>

Inspect the failed batch and downstream state. Clean only isolated unpublished output if safe, or use a new attempt path. Replay reliably, validate and commit progress at the agreed boundary.

</details>

<details>
<summary>10. How does ADF run Databricks?</summary>

ADF invokes an authorized notebook or job and passes small parameters such as batch ID and input path. Databricks reads storage using its own compute and appropriate permissions.

</details>

## 25. Practice in this order

1. Recreate the successful HTTP-to-ADLS copy.
2. Add source and sink parameters. Run twice with different valid inputs or destinations.
3. Use a small Array parameter and sequential ForEach.
4. Use Get Metadata and Filter on existing permitted files. Add If Condition.
5. Practice Lookup and Execute Pipeline with approved configuration storage if available.
6. Introduce a wrong file name. Inspect the failed activity, restore the correct input, and rerun safely.
7. Explain the metrics and failure recovery aloud.

Do not attempt all six levels in one sandbox session. Complete one level and explain it before progressing. No local file upload or download is necessary for the HTTP lab. Some exercises require additional permitted source/configuration data.

## Revision card

| Term | Remember |
|---|---|
| Copy | Move data |
| Parameter | Input |
| Variable | Temporary state |
| Expression | Calculate a value |
| Lookup | Read small configuration |
| ForEach | Repeat work |
| Get Metadata | Inspect file properties |
| Filter | Select array items |
| If / Switch | Choose a path |
| Execute Pipeline | Call a child |
| Until / Wait | Repeat and delay |
| Trigger | Start a run |
| DIU | Azure IR copy resources |
| Parallel copies | Concurrent copy work |
| Idempotency | Safe replay without unintended effects |

## Next modules and references

- [Production patterns](03-adf-production-patterns.md)
- [Dynamic expression exercises](08-adf-dynamic-expressions-exercises.md)
- [ADF and Databricks integration](07-adf-databricks-end-to-end-ingestion.md)
- [Production troubleshooting](09-adf-production-troubleshooting.md)
- [Microsoft: Copy Activity](https://learn.microsoft.com/en-us/azure/data-factory/copy-activity-overview)
- [Microsoft: Expression language](https://learn.microsoft.com/en-us/azure/data-factory/control-flow-expression-language-functions)
- [Microsoft: Schema and type mapping](https://learn.microsoft.com/en-us/azure/data-factory/copy-activity-schema-and-type-mapping)
- [Microsoft: Lookup](https://learn.microsoft.com/en-us/azure/data-factory/control-flow-lookup-activity)
- [Microsoft: ForEach](https://learn.microsoft.com/en-us/azure/data-factory/control-flow-for-each-activity)
- [Microsoft: Databricks Notebook Activity](https://learn.microsoft.com/en-us/azure/data-factory/transform-data-databricks-notebook)

This is simplified technical English inspired by ASD-STE100, not a formally compliant aerospace document. Mermaid diagrams and execution storyboards provide visual explanations. The new examples have not been tested in a live Azure environment.
