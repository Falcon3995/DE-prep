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
