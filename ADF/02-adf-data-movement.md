# 02 — Data movement and control flow
Start with module 01. Goal: build a reusable copy pipeline.
## 1. Copy Activity
Source means where data comes from. Sink means where data goes. Copy Activity reads, maps and writes data using an Integration Runtime. It can convert CSV to Parquet; use Databricks or Mapping Data Flow for complex transformations.
```mermaid
flowchart LR
 S[(SQL)] --> IR[Integration Runtime] --> D[(ADLS Parquet)]
 P[Pipeline] -. controls .-> IR
```
Example: select transaction_id, amount and transaction_date from dbo.Transactions. Write to raw/transactions/. Preview source data and check column mapping. A dataset describes the location and format; a source query belongs to the activity.
## 2. Parameters, variables and expressions
A parameter is an input that does not change during a run. A variable is mutable pipeline state. Define a string parameter tableName and pass it into a dataset parameter. In the dataset use `@dataset().tableName`; in the pipeline use `@pipeline().parameters.tableName`. Use `@concat('raw/',pipeline().parameters.tableName)` for a folder. Use `@item().tableName` inside ForEach. Do not modify shared pipeline variables in parallel ForEach iterations.
## 3. Control flow
| Activity | Purpose | Example |
|---|---|---|
| Lookup | Read small configuration result | Table list |
| ForEach | Iterate over array | Copy each table |
| Get Metadata | Inspect supported file metadata | childItems |
| If Condition | Choose true or false branch | File exists |
| Switch | Choose one of several cases | Source type |
| Execute Pipeline | Invoke reusable child workflow | Load one table |
| Until | Repeat until condition is true | Poll job status |
| Wait | Delay execution | Polling interval |
Lookup with firstRowOnly disabled returns an array at `@activity('LookupTables').output.value`. With firstRowOnly enabled use output.firstRow. Lookup has a 5,000-row and 4 MB output limit. ForEach supports up to 50 concurrent iterations; select a lower batch count when source capacity is limited.
```mermaid
flowchart TD
 L[Lookup] --> F[ForEach]
 F --> C[Copy with item parameters]
 C --> V[Validate]
```
## 4. Dependencies and triggers
Success, failure, completion and skipped dependencies control downstream activities. Debug runs unpublished changes; published definitions are used by normal triggered runs. Schedule triggers run at configured times; tumbling window triggers track fixed windows and support dependencies and reruns; storage event triggers respond to supported blob events. An event can be delivered more than once; design for duplicates.
## 5. Performance basics
Inspect Monitor > pipeline run > activity run > Copy output. Compare rows, bytes, duration, throughput and execution details. DIUs apply to Azure IR copy capacity, not SHIR. Parallel copies increase concurrency where supported. SQL partitioned reads require a supported partition option. More concurrency can overload SQL or storage.
## 6. Failure example
Copy writes 6 million of 10 million rows then fails. An append rerun may duplicate rows. Use a run-specific staging path, validate, then publish with an idempotent design. Never assume rollback.
## Quiz
1. Which expression reads a pipeline parameter?
2. How do you copy 100 similar tables without 100 pipelines?
3. SQL CPU is 95%. Should you increase parallel copies?
4. How does a tumbling window differ from a schedule?
5. Why can a successful connection test still lead to copy failure?
Answers: pipeline().parameters; Lookup + ForEach + parameterized datasets; no, investigate source saturation; tracked fixed windows versus time schedule; query permissions, timeouts or source load.
[Next: production patterns](03-adf-production-patterns.md)

## 7. Dynamic content practice
Suppose pipeline parameter batchDate = 2026-01-15 and folder = transactions.
| Expression | Result or meaning |
|---|---|
| `@concat('raw/',pipeline().parameters.folder)` | raw/transactions |
| `@formatDateTime(pipeline().parameters.batchDate,'yyyy/MM/dd')` | 2026/01/15 |
| `@pipeline().RunId` | Unique execution identifier |
| `@equals(variables('status'),'OK')` | Boolean |
| `@coalesce(null,'unknown')` | unknown |
A whole expression can return an array, number or Boolean. String interpolation with @{...} returns text. Keep ForEach items as an array, not a string. Pass scheduled window time from the trigger to pipeline parameters; utcNow() is execution time, not necessarily the business date.
### Parameter flow
```mermaid
flowchart LR
 T[Trigger input] --> P[Pipeline parameter]
 P --> A[Activity dataset binding]
 A --> D[Dataset parameter]
 D --> S[Actual table or file path]
```
Set Variable changes a variable; Append Variable adds an item to an array. Use a temporary variable if an increment expression needs the previous value; Set Variable cannot self-reference. For nested loops call a child pipeline rather than directly nesting ForEach.
## 8. Other important activities
Filter selects elements of an array, not rows of a large source database. Script executes supported SQL statements and can return small result sets; Stored Procedure executes database procedures. Use Lookup or Script when you need supported query outputs. Web calls an HTTP endpoint; Webhook waits for a callback. Validation waits for a dataset to meet configured availability conditions. Delete removes files: restrict the path, log deletions and never use broad wildcards without testing.
Execute Pipeline passes parameters to a child; use waitOnCompletion when the parent must wait for the result.
## 9. Copy file and table behavior
Choose exact path, wildcard or supported file list. Recursive copy can read subfolders. PreserveHierarchy preserves relative paths; FlattenHierarchy puts files at one level; MergeFiles combines supported files. Check filename collisions and file counts. Binary copy transfers bytes without parsing; format-aware copy parses data. CSV needs correct delimiter, header, quote, encoding and null rules. Parquet preserves typed columns.
Explicit mapping renames or selects columns; verify conversions, decimal precision and date types. SQL sink insert versus upsert is connector-specific. Check keys before upsert. Use staging and controlled publish for full replacement.
Fault tolerance can skip certain incompatible rows/files and log them. Count skipped records and fail when they exceed your quality threshold. Resume from failed copy is supported only in specific scenarios; do not assume SQL row-level resume. Staged copy through temporary storage can help supported loading paths, but adds cost and another permission boundary.
## 10. Databricks integration
Configure workspace linked service and notebook path. Pass batchDate as a base parameter. Notebook reads widget value and returns small status:
```python
dbutils.widgets.text("batchDate", "")
batch_date = dbutils.widgets.get("batchDate")
# Perform validated processing here.
dbutils.notebook.exit("OK")
```
ADF reads `@activity('RunNotebook').output.runOutput`. Return a small result, not a DataFrame. Raise an exception for processing failure; returning "ERROR" alone does not necessarily fail the activity.
References: https://learn.microsoft.com/en-us/azure/data-factory/how-to-expression-language-functions
https://learn.microsoft.com/en-us/azure/data-factory/copy-activity-schema-and-type-mapping
https://learn.microsoft.com/en-us/azure/data-factory/copy-activity-overview
https://learn.microsoft.com/en-us/azure/data-factory/transform-data-databricks-notebook
