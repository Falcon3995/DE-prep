# 04 — Advanced production engineering

**Beginner to senior Data Engineer | ASD-STE100-inspired simplified technical English**

Read modules 01–03 first. You already know how to copy data, pass parameters and build incremental pipelines. Now learn how to keep those pipelines working in a real company.

Do not memorize every setting. Start with the business problem, understand the architecture, identify the evidence, and then choose a fix.

All incidents, metrics and company names in this module are illustrative unless specifically identified as observations from the earlier learning lab. They are not claims of personal production experience.

## Learning path

| Level | Topic | Question you will be able to answer |
|---|---|---|
| 1 | Production architecture and troubleshooting | Why did my pipeline become slow? |
| 2 | Performance and capacity | Should I increase DIUs, parallel copies or SHIR nodes? |
| 3 | Reliability and recovery | How do I recover without losing or duplicating data? |
| 4 | Security and networking | Why does QA work but PROD fail? |
| 5 | Monitoring and alerting | How do I know a pipeline is healthy? |
| 6 | Git and CI/CD | How does code move from DEV to QA to PROD? |
| 7 | Cost, high availability and disaster recovery | How do I keep the platform affordable and recover from outages? |

# Level 1 — Understand a production pipeline

## 1. The banking project

Imagine a bank needs to move transaction data from an on-premises SQL Server into Azure every night. Reports must be ready by 6 AM.

```mermaid
flowchart LR
 S["On-premises SQL Server"] --> I["Windows host: SHIR"]
 I --> L["ADLS: raw data"]
 A["ADF: orchestration"] -. controls .-> I
 A -. invokes .-> D["Databricks"]
 L --> D
 D --> G["Delta tables"]
 G --> R["Reporting"]
 K["Key Vault"] -. secrets where required .-> A
 A -. diagnostic logs .-> M["Azure Monitor / Log Analytics"]
```

| Component | Simple explanation |
|---|---|
| SQL Server | Original business data |
| SHIR | Executes supported data movement from the private network |
| ADF | Decides what work runs, when it runs and in what order |
| ADLS | Stores extracted files |
| Databricks | Runs transformations using Spark |
| Delta | Stores transactional analytical tables |
| Key Vault | Stores required secrets securely |
| Azure Monitor | Collects monitoring signals and sends configured alerts |

A production pipeline must deliver correct data, on time, securely and at reasonable cost. A successful Copy Activity is only one part of this requirement.

An SLA is an agreed service-level requirement. In our teaching example, the delivery deadline is 6 AM.

## 2. Four places where Copy can become slow

Think of a truck moving goods from one warehouse to another. The first warehouse must prepare goods, workers load them, the road carries them, and the second warehouse unloads them.

```mermaid
flowchart LR
 S["Source: read data"] --> I["IR: execute copy"]
 I --> N["Network: transfer"]
 N --> D["Sink: write data"]
```

| Place | Example problem |
|---|---|
| Source | SQL query is slow or blocked |
| Integration Runtime | Too many queued activities, CPU or memory pressure |
| Network | Limited bandwidth, high latency or interrupted connection |
| Sink | Storage or database throttling, slow writes |

The slowest part can limit the whole pipeline. Adding more workers does not fix a blocked database query.

## 3. How to investigate a failed or slow Copy

Open ADF Studio → Monitor → Pipeline runs. Select the affected run. Open Activity runs and select the Copy Activity. Inspect its error, input, output and execution details where available. Secure input/output settings may hide sensitive details.

| Metric | Meaning |
|---|---|
| rowsRead | Records read, where reported |
| rowsCopied | Records copied, where reported |
| dataRead / dataWritten | Data volume |
| filesRead / filesWritten | File counts |
| copyDuration | Reported copy duration |
| throughput | Reported transfer rate |
| usedDataIntegrationUnits | Azure IR copy capacity used, where applicable |
| usedParallelCopies | Concurrent copy work used, where reported |

Compare with a successful run of a similar size. Missing metrics are unknown, not zero. Some execution phases overlap and do not necessarily add up to total duration.

```mermaid
flowchart TD
 A["Slow or failed pipeline"] --> B["Open Monitor and collect evidence"]
 B --> C{"Which component is affected?"}
 C --> S["Source: query plan, locks, CPU"]
 C --> I["IR: queue, CPU, memory, connectivity"]
 C --> N["Network: bandwidth, latency, errors"]
 C --> D["Sink: throttling, write capacity"]
 S --> V["Make a targeted fix and validate"]
 I --> V
 N --> V
 D --> V
```

## 4. Production story 1 — Copy takes 90 minutes instead of 20

The reporting deadline is at risk.

| Observation | Normal | Incident |
|---|---:|---:|
| Copy duration | 20 min | 90 min |
| SQL query elapsed time | 12 min | 75 min |
| SHIR CPU | 35% | 20% |
| Network utilization | Moderate | Low |

These are hypothetical measurements. The SQL time is a separate observed query metric, not an assumed breakdown of Copy duration.

### Investigation

The runtime is not obviously saturated. The network is mostly idle. SQL takes much longer than before. Therefore, investigate the source first.

Ask the database team to check the query execution plan, blocking, indexes, statistics and changed data volume. Check whether the pipeline's incremental filter is still selective.

Illustrative SQL filter:

```sql
SELECT transaction_id, amount, last_modified
FROM dbo.Transactions
WHERE last_modified > @old
  AND last_modified <= @new;
```

These are SQL parameters, not automatically bound ADF values. Use an approved typed query mechanism.

A possible problem is an inefficient query plan or missing suitable index. Do not create an index in production without reviewing its effect on writes and obtaining the required approval.

### Fix and validation

Suppose the DBA confirms blocking from a conflicting workload. Coordinate a scheduling or database-side fix. Retest the same representative workload and compare duration, CPU, records and business totals. Do not claim the cause is fixed until measurements confirm it.

**Interview answer:** I first isolate the bottleneck using activity metrics and source monitoring. In this case SQL elapsed time increased while SHIR and network utilization remained low. I investigate the source query before increasing copy capacity.

# Level 2 — Performance and capacity

## 5. DIUs versus parallel copies

These two settings are often confused.

A Data Integration Unit (DIU) represents resources for supported Azure Integration Runtime copy execution. It is not an exact count of CPU cores. DIUs do not configure Self-hosted IR capacity.

Parallel copies control concurrent copy work within a supported Copy Activity. Think of DIUs as the resources available to workers, and parallel copies as how many pieces of work may proceed concurrently.

| Control | Scope | Example |
|---|---|---|
| DIUs | Azure IR Copy Activity | Increase available copy resources where supported |
| parallelCopies | One Copy Activity | Request more concurrent transfer work |
| SHIR scale up | Runtime host | More CPU or memory |
| SHIR scale out | Runtime installation | Add supported nodes |

The actual parallelism and DIUs used depend on the connector, source/sink and workload. More is not always faster.

In our earlier HTTP-to-ADLS learning lab, Copy reported 52 rows read and written, 4 DIUs, one parallel copy and 16 seconds. Small workloads can spend more time on startup and queue overhead than on transferring data. The lab did not independently verify file contents.

## 6. Three different concurrency controls

Imagine one pipeline loads several source tables. It can run more than once at the same time.

```mermaid
flowchart TD
 P["Pipeline concurrency: simultaneous runs"] --> R1["Run 1"]
 P --> R2["Run 2"]
 R1 --> F1["ForEach: concurrent tables"]
 R2 --> F2["ForEach: concurrent tables"]
 F1 --> C1["Copy: parallel transfer work"]
 F2 --> C2["Copy: parallel transfer work"]
```

| Setting | Where to configure | What it limits |
|---|---|---|
| Pipeline concurrency | Pipeline settings/properties | Concurrent runs of that pipeline |
| ForEach batchCount | ForEach Settings, when not sequential | Concurrent loop iterations |
| Copy parallelCopies | Copy Settings | Parallel copy work where supported |

Example: allow five runs at once. Each run has a ForEach batchCount of ten. Each iteration starts one Copy. The design could issue roughly 50 simultaneous Copy activities before other limits intervene. If each copy requests four-way parallel work, source pressure could increase further, but this does not guarantee 200 actual connections or workers.

Start with one pipeline run, sequential ForEach and default Copy settings. Increase one control at a time. Measure actual source utilization and completion time.

**Checkpoint:** If SQL CPU is 95%, increasing ForEach concurrency from 10 to 50 can make the problem worse.

## 7. SQL partitioned reads

A single query may read a large table. Some connectors support partitioned extraction, which divides the work into ranges.

Illustrative example: transaction IDs 1 to 1,000,000.

| Work unit | ID range |
|---|---|
| A | 1–250,000 |
| B | 250,001–500,000 |
| C | 500,001–750,000 |
| D | 750,001–1,000,000 |

These are conceptual ranges, not automatically generated ADF settings. Use the connector's supported partition option and required query syntax. Preserve the original incremental filter. Validate that ranges do not skip or double-count rows.

Equal ID ranges do not guarantee equal row counts. Choose a suitable partition column and avoid saturating the source. Do not split small workloads just because partitioning exists.

## 8. Self-hosted IR capacity and connectivity

SHIR runs on a supported Windows host. A Linux edge node can be a source through SFTP; it is not where the standard Windows SHIR installation runs.

If SHIR is offline or cannot reach SQL Server, check in this order:

1. Is the host running?
2. Is the integration runtime service running and registered?
3. Does DNS resolve the source hostname?
4. Does the host have the approved route and firewall access?
5. Can it reach the configured SQL port?
6. Are credentials valid and does the identity have query permissions?
7. Is the source healthy?

From an authorized Windows SHIR host, a diagnostic example:

```powershell
Test-NetConnection SQLPROD01 -Port 1433
```

Use the real configured hostname and port. A successful TCP test does not prove that authentication or SQL queries succeed. Test an approved connection and query as well.

Scale up the Windows host when measured resource limits justify it. Add supported SHIR nodes for capacity or resilience. Check the common network and source dependencies; multiple nodes do not fix a shared firewall outage.

## 9. Mapping Data Flow performance

Mapping Data Flow uses managed Spark compute. It is different from Copy Activity. Databricks has its own separate compute and monitoring.

A Data Flow can spend time starting a cluster, reading inputs, transforming data and writing outputs.

```mermaid
flowchart LR
 A["Cluster startup"] --> B["Read"]
 B --> C["Transform: joins and aggregates"]
 C --> D["Write sink"]
```

| Symptom | Investigate |
|---|---|
| Long delay before processing | Compute startup or queue |
| One partition takes much longer | Data skew: uneven distribution of rows |
| Join or aggregate is slow | Shuffle: moving data across workers |
| Final write is slow | Sink capacity, partitioning and file sizes |

Skew means one worker has much more work than others. Shuffle means records move between workers to group or join related data. Inspect stage metrics before changing partitions. Too many partitions can add overhead; too few can limit parallelism.

Avoid leaving debug compute running unnecessarily. A Data Flow debug preview is not a full performance benchmark.

# Level 3 — Reliability and safe recovery

## 10. Retry and timeout

A retry is another attempt after an activity fails. A timeout limits how long an attempt may wait or execute according to the activity's policy.

Example teaching configuration, not universal production defaults:

| Setting | Example |
|---|---|
| Retry | 2 additional attempts |
| Retry interval | 60 seconds |
| Timeout | 30 minutes per activity attempt policy |

Configure the activity policy in ADF Studio. Choose values based on the workload, expected failure duration and SLA. Total elapsed time can include multiple attempts and wait intervals.

| Error | Should we retry? |
|---|---|
| Temporary network interruption | Often, with bounded retries |
| Temporary service throttling | Often, using supported rate-limit handling |
| Expired or incorrect credentials | Fix authentication first |
| Invalid source path | Fix configuration first |
| Schema mismatch | Investigate and correct the data contract |

ADF retry does not necessarily clean partial output or implement adaptive exponential backoff. Design recovery for the actual connector and sink.

## 11. Production story 2 — Partial Copy writes

Expected data: 2 million rows. Copy fails after writing 1.2 million. The watermark has not advanced.

```mermaid
flowchart TD
 A["Copy fails"] --> B["Restore source connectivity"]
 B --> C{"Is failed output isolated and unpublished?"}
 C -- Yes --> D["Approved cleanup of failed batch"]
 C -- No --> E["Isolate new attempt and reconcile downstream"]
 D --> F["Replay logical batch"]
 E --> F
 F --> G["Validate counts, keys and totals"]
 G --> H["Publish and commit checkpoint"]
```

You can delete the failed batch directory and rerun if the output is isolated, reproducible, not consumed downstream, has no other writer, and deletion is allowed by retention rules. Otherwise use a separate attempt path and controlled publication. Never delete a shared production directory blindly.

A retry uses the same logical batch identity and reliable extraction boundaries. An execution attempt has its own run ID. If downstream tables already consumed partial data, deleting Blob files does not roll them back.

Idempotency means replay does not create unintended additional effects. Key-based Delta MERGE can help for current-state data when keys and change ordering are correct. It does not automatically make every downstream action idempotent.

## 12. Failure paths and pipeline status

ADF activities can depend on success, failure, completion or skipped conditions.

```mermaid
flowchart TD
 A["Copy"] -->|Succeeded| B["Validate"]
 A -->|Failed| C["Log failure"]
 C --> D["Send alert or record notification"]
 D --> E["Fail activity"]
 B -->|Succeeded| F["Publish"]
 B -->|Failed| G["Log and fail"]
```

A handled failure can result in an overall successful pipeline depending on dependency topology. Do not assume that a successful logging activity preserves the failure status. Add appropriate Fail activities and test the full failure paths, including logging failures.

Rerun from a failed activity only if required dependencies, inputs and side effects remain safe. ADF rerun is not a transaction rollback. Check whether previous activities wrote data or advanced progress.

### Incident: checkpoint update fails after publication

The target already contains the batch, but the control table still shows the previous checkpoint. A new run may replay that interval. Use durable batch evidence to reconcile the target, then recover the checkpoint or safely replay. Do not blindly append or skip the interval.

# Level 4 — Security and networking

## 13. Three questions before connecting to storage

Imagine ADF tries to write a file to ADLS.

1. **Authentication:** Who is making the request?
2. **Authorization:** Is that identity allowed to write?
3. **Networking:** Can the runtime reach the storage endpoint?

```mermaid
flowchart TD
 A["ADF requests access"] --> B{"Authentication valid?"}
 B -- No --> X["Fix identity or credentials"]
 B -- Yes --> C{"Authorized for data operation?"}
 C -- No --> Y["Review RBAC / ACL"]
 C -- Yes --> D{"Approved network path reachable?"}
 D -- No --> Z["Review DNS, firewall, endpoint"]
 D -- Yes --> E["Read or write data"]
```

This is a conceptual troubleshooting sequence, not a guarantee that Azure evaluates these checks in this exact order.

A valid identity alone is not enough. A correct role assignment alone is not enough if the network is blocked.

## 14. Managed identity versus service principal

A managed identity is an Azure-managed identity for a resource. It can obtain supported access tokens without the engineer storing a password.

| Identity | Simple explanation |
|---|---|
| System-assigned managed identity | Tied to one Azure resource, such as an ADF factory |
| User-assigned managed identity | Separate Azure resource that can be assigned to supported resources |
| Service principal | Application identity, using an approved credential or federation where supported |

Prefer managed identity where the connector and environment support it. Use approved service principal authentication where necessary. Do not store passwords or tokens in Git or pipeline parameters that expose them.

### Example: ADF writes to ADLS

1. Enable or select the supported managed identity for ADF.
2. Configure the storage linked service to use that identity.
3. Have an authorized administrator grant the minimum necessary data-plane access, scoped to the required resource.
4. Verify network access.
5. Test the linked service and an approved small write.

Storage Blob Data Contributor is a common built-in role for permitted blob writes and includes other data operations such as deletion. Scope it carefully; it may be broader than your exact requirement.

## 15. RBAC versus ACL

RBAC (role-based access control) assigns permissions at Azure scopes. ADLS Gen2 ACLs (access control lists) provide file/directory-level permissions when applicable.

Example: an identity can manage an ADF factory in the Azure portal but cannot read a blob. Factory authoring permission is not automatically storage data-plane permission.

A storage data role and ACLs are not always both mandatory. A sufficient applicable Azure RBAC data grant can authorize a request without relying on ACLs; where access relies on ACLs, configure required traversal and file/directory permissions. Network restrictions still apply.

Use least privilege. Verify the identity actually configured in the linked service, not just your own interactive account.

## 16. Key Vault — where secrets belong

Suppose an API needs a client secret. Do not put the secret in a Markdown file, Git repository, notebook or plain pipeline JSON.

```mermaid
flowchart LR
 A["ADF linked service"] --> K["Key Vault reference"]
 K --> S["Approved secret"]
 A --> D["Authenticate to source"]
```

Store the secret in an approved Key Vault. Grant the factory's relevant identity appropriate secret access. Configure a supported Key Vault secret reference in the linked service. Review secret rotation and network connectivity.

Use secure input/output activity policies where appropriate to prevent sensitive values appearing in monitoring output. These policies are not a replacement for credential management and access control.

## 17. Public endpoints, private endpoints and managed VNet

A public endpoint is reachable through public addressing subject to service firewall and authorization controls. A private endpoint uses a private IP in a virtual network to access a supported Azure service privately.

Two different concepts are commonly confused:

```mermaid
flowchart TD
 U["Approved corporate client"] --> P["Private endpoint for ADF access"]
 P --> A["ADF service"]
 A --> I["Managed VNet Integration Runtime"]
 I --> M["Managed private endpoint to storage"]
 M --> S["Storage account"]
 H["Windows SHIR host"] --> R["Its own approved network route to source or sink"]
```

The private endpoint used for access to ADF is not the same as the managed private endpoint used by managed VNet IR to connect to a data store. SHIR uses its host's network path, not the managed VNet IR path.

Check endpoint approval, DNS resolution, firewall rules, routing, connector support and identity. Do not disable a production firewall as a shortcut.

## 18. Production story 3 — QA works but PROD returns access denied

The same pipeline works in QA. In PROD the Copy Activity cannot write to ADLS.

| Check | QA example | PROD example |
|---|---|---|
| Factory identity | QA identity | Different PROD identity |
| Storage endpoint | QA storage | PROD storage |
| Linked service | QA configuration | PROD configuration |
| Network | QA approved | PROD must be verified |
| Data-plane role | QA granted | PROD may be missing |

First read the actual error. A 403 can have multiple causes; do not assume a role assignment is always the cause.

Suppose investigation confirms that the PROD factory identity lacks the required blob data permission. Ask the authorized administrator to grant the scoped role. Retest with a synthetic file, verify the actual destination and confirm that no extra access was granted unnecessarily.

**Interview answer:** I compare identity, endpoints, IR, networking, permissions and environment parameters. I use the specific error and logs to identify the mismatch rather than changing production security broadly.

# Level 5 — Monitoring and alerting

## 19. ADF Monitor versus Azure Monitor

ADF Monitor lets you inspect pipeline runs, activity runs and trigger runs.

Azure Monitor collects supported monitoring signals and can evaluate alerts. Log Analytics is a workspace where configured diagnostic logs can be retained and queried.

```mermaid
flowchart LR
 A["ADF executions"] --> B["ADF Monitor: recent runs"]
 A --> C["Diagnostic settings"]
 C --> D["Log Analytics workspace"]
 D --> E["Alert rule"]
 E --> F["Action group: notify support"]
```

Diagnostic settings must be configured. Logs are not automatically present in every workspace. Retention and ingestion charges depend on configuration.

## 20. What should we monitor?

| Metric | Why it matters |
|---|---|
| Failed runs | Technical problems |
| Duration and queue time | Performance deterioration |
| Throughput | Transfer efficiency |
| Source/target record counts | Data reconciliation |
| Freshness | How recent published data is |
| SLA deadline | Whether business delivery is on time |
| SHIR health | Availability of private connectivity infrastructure |
| Error rate | Reliability over time |
| Cost per batch | Efficiency |

A batch can succeed technically while still delivering old or incomplete data. Monitor business freshness and quality separately from activity status.

Use pipeline run ID to identify one ADF execution. Use stable batch ID to link attempts, files, notebooks, audit and reports. Capture related Databricks run IDs where applicable.

## 21. Log Analytics example

KQL (Kusto Query Language) is used to query supported Azure Monitor logs.

Example for a workspace configured with resource-specific ADF pipeline logs:

```kusto
ADFPipelineRun
| where TimeGenerated > ago(24h)
| where Status == "Failed"
| project TimeGenerated, PipelineName, RunId, Status
| order by TimeGenerated desc
```

Read it line by line:

- ADFPipelineRun: select the pipeline-run log table.
- where: filter rows to the last 24 hours and failed status.
- project: choose the columns to show.
- order by: show recent results first.

Check the actual workspace table, column names and diagnostic configuration before running. Other configurations can use different schemas, including AzureDiagnostics. This query has not been executed in a live workspace.

## 22. Production story 4 — Pipeline succeeds but the report is late

The ingestion pipeline succeeds at 5:50 AM. The Databricks transformation is still running at 6 AM.

A failure-only alert does not catch this problem.

Create alerts or operational checks for expected completion time, freshness and missing batches. Correlate the ADF and Databricks runs with the same batch ID. Assign an owner, define escalation and document the recovery runbook.

An action group can send notifications through configured supported channels. A notification is not a recovery action. Confirm who responds, what evidence they need and what changes they are authorized to make.

# Level 6 — Git and CI/CD

## 23. Why do companies have DEV, QA and PROD?

| Environment | Purpose | Data |
|---|---|---|
| DEV | Build and test changes | Synthetic or approved development data |
| QA | Validate release behavior | Synthetic or approved test data |
| PROD | Run the business workload | Authorized production data |

A developer must not directly experiment with a production pipeline. A change should be reviewed, tested and deployed in a controlled way.

CI means continuous integration: validate and package changes. CD means continuous delivery or deployment: promote the validated artifact through environments.

## 24. Follow one change from DEV to PROD

Imagine a developer adds a targetFolder parameter to a Copy pipeline.

```mermaid
flowchart TD
 A["DEV: create feature branch"] --> B["Edit pipeline in ADF Studio"]
 B --> C["Save and test with approved data"]
 C --> D["Pull request and review"]
 D --> E["Merge to DEV collaboration branch"]
 E --> F["Validate and export ARM artifact"]
 F --> G["Deploy same artifact to QA with QA parameters"]
 G --> H["QA smoke and regression tests"]
 H --> I["Approval"]
 I --> J["Deploy same artifact to PROD with PROD parameters"]
 J --> K["Smoke test and restore intended triggers"]
```

### Step 1 — Git integration

Configure supported Git integration in the development factory. Create a feature branch. Make pipeline changes. Commit and open a pull request. A reviewer checks functionality, security and recovery.

A Git commit is not the same as publication to the live factory. ADF Debug can test unpublished changes, and may write real data. Use approved destinations.

### Step 2 — Build a deployment artifact

An ARM template (Azure Resource Manager template) describes deployable Azure resources and their configuration. ADF Publish can generate ARM deployment templates in an adf_publish branch in supported Git workflows. Alternatively, CI can validate and export templates using Microsoft's ADF utilities.

A simplified conceptual artifact contains pipeline definitions, datasets, linked services, triggers and supported factory resources. It does not contain the business data itself.

### Step 3 — Deploy to QA

Use an authorized deployment identity. Supply QA environment overrides. Test linked services and run a synthetic smoke copy. Check expected record counts, parameters, paths, failure handling and relevant trigger configuration.

### Step 4 — Promote to PROD

After approval, deploy the same validated artifact with PROD-specific configuration. Do not rebuild different code for PROD without testing it again.

QA and PROD normally receive deployment artifacts rather than direct edits. If emergency changes are permitted, reconcile them with source control.

## 25. Environment parameterization versus runtime parameterization

These are two different concepts.

| Type | Example | When evaluated |
|---|---|---|
| Pipeline runtime parameter | batchDate, sourceFileName | During pipeline run |
| Dataset runtime parameter | folder, table name | When activity uses dataset |
| Deployment parameter | PROD storage URL, Key Vault name | During environment deployment |

Imagine the same pipeline writes to different storage accounts.

| Setting | DEV | QA | PROD |
|---|---|---|---|
| Storage URL | devstorage endpoint | qastorage endpoint | prodstorage endpoint |
| Key Vault | kv-dev | kv-qa | kv-prod |
| Business date | Runtime input | Runtime input | Runtime input |

The deployment artifact can remain the same. Environment overrides select the correct connection properties. The run still receives its own business date.

Do not confuse ARM deployment parameters with ADF expressions such as @pipeline().parameters.batchDate.

Provision network resources, identities and permissions separately through approved infrastructure-as-code and access-management processes. Maintain compatible IR names, types and subtypes across environments as required by ADF deployment.

## 26. Why stop triggers during deployment?

Suppose the old pipeline runs at 1 AM while a deployment changes its datasets and linked services. A scheduled run could encounter an inconsistent configuration or compete with validation.

Use appropriate ADF pre/post deployment scripts to manage affected triggers. Record the intended trigger state. Stop affected triggers where required, coordinate active runs, deploy, test and restore only the triggers meant to be active.

Stopping a trigger prevents future scheduled invocations; it does not automatically cancel already running pipelines.

Use supported deployment handling for removed resources. Deleting a pipeline from Git does not guarantee that every deployed resource is automatically deleted by an incremental ARM deployment. Review deletion behavior deliberately.

## 27. Production story 5 — Deployment breaks PROD

A new deployment changes the storage linked service. PROD Copy fails because an incorrect endpoint was supplied.

Recovery:

1. Stop affected new executions according to the runbook and coordinate active runs.
2. Identify the deployed artifact and environment override.
3. Confirm the incorrect endpoint from actual configuration and logs.
4. Correct and redeploy the validated configuration, or roll back to the previous approved artifact.
5. Verify linked services and a synthetic smoke run.
6. Reconcile partial data and failed batches separately.
7. Restore intended trigger state and monitor the next run.

Rollback restores definitions/configuration. It does not automatically undo data written by earlier runs. Data recovery may require scoped cleanup, replay, reconciliation or a separately approved table recovery procedure.

Databricks notebooks and jobs have their own deployment lifecycle. Coordinate compatible notebook versions, dependencies, job configuration and ADF references. Deploy compatible dependencies before ADF invokes them.

## 28. Production deployment checklist

- Validate definitions in CI and package the release artifact.
- Review environment parameter overrides.
- Confirm least-privilege deployment identity.
- Confirm runtime identities, IR references, network and secret access.
- Handle changed triggers and removed resources deliberately.
- Test linked services and a synthetic smoke run.
- Verify counts, destination and business-date handling.
- Run regression and recovery checks.
- Coordinate compatible Databricks release.
- Preserve prior artifact and a separate data recovery plan.
- Restore intended triggers and monitor the first production run.

Never copy production credentials or customer data into QA without approved controls and authorization.

# Level 7 — Cost, availability and disaster recovery

## 29. Where ADF cost comes from

Costs can include orchestration activity runs, data movement, integration runtime compute, Data Flow compute and other Azure services. SHIR also requires underlying host infrastructure, even when its billing model differs from Azure IR.

Do not assume ADF is free because the source is on-premises. Do not assume a fixed price per row. Pricing depends on region, service, runtime and usage; use the applicable Azure pricing information for estimates.

| Waste | Improvement |
|---|---|
| Repeated full load of huge tables | Reliable incremental extraction |
| Thousands of unnecessary activity loops | Group compatible work where safe |
| Excessive parallelism | Tune against source capacity |
| Idle Data Flow debug or SSIS IR compute | Stop unnecessary compute according to workload needs |
| Excess retained temporary files | Approved lifecycle and retention policy |

Use separate pipelines when ownership, SLA or failure isolation differs. Use reusable child pipelines for common behavior. A single giant metadata-driven pipeline is not always the best design.

## 30. High availability versus disaster recovery

HA (high availability) reduces interruptions when a component fails.

DR (disaster recovery) restores service after a larger outage.

```mermaid
flowchart TD
 A["ADF orchestration"] --> I["Self-hosted IR"]
 I --> N1["Node 1"]
 I --> N2["Node 2"]
 N1 --> S["Approved source and sink"]
 N2 --> S
 N1 -. host fails .-> F["Node 2 can continue eligible work"]
```

Multiple SHIR nodes can reduce single-host failure risk when configured correctly. A running transfer may still fail and need safe replay. Both nodes may depend on the same source, firewall or network, so node redundancy is not complete disaster recovery.

## 31. RPO and RTO

RPO (recovery point objective) is the maximum acceptable data loss measured in time.

RTO (recovery time objective) is the target time to restore service after an outage.

Example: an approved business requirement specifies RPO of 15 minutes and RTO of two hours.

| Objective | Meaning |
|---|---|
| RPO = 15 minutes | Recovery design must limit acceptable lost data to 15 minutes |
| RTO = 2 hours | Target restoration within two hours |

These are illustrative objectives, not promises or measured ADF service guarantees. A nightly extraction alone may not satisfy a 15-minute RPO if source changes cannot be recovered; retained CDC or other durable history may help.

## 32. Production story 6 — Runtime host or region is unavailable

First determine the failure scope.

- Single SHIR host failed: check another healthy node and recover interrupted work.
- Shared corporate network failed: coordinate network recovery; adding nodes alone may not help.
- Larger regional outage: invoke the tested DR runbook and verify service-specific recovery capabilities.

```mermaid
flowchart TD
 A["Outage detected"] --> B{"Scope of outage"}
 B -- One host --> C["Use healthy runtime node if available"]
 B -- Region or shared dependency --> D["Activate approved recovery plan"]
 C --> E["Recover checkpoint and unpublished batch"]
 D --> E
 E --> F["Validate data and prevent duplicate writers"]
 F --> G["Resume service and measure RPO/RTO"]
```

Keep factory artifacts in Git. Provision and test recovery networking, identities, SHIR infrastructure, storage and checkpoint protection. Prevent two regions from processing the same logical batch concurrently. Test failover and failback before a real incident.

ADF service-managed recovery does not automatically recover your source database, sink data, SHIR hosts or every dependency. Review actual regional support and recovery responsibilities.

# Interview preparation

## 33. Six production stories

| Story | Evidence to investigate | Fix to explain |
|---|---|---|
| Copy slow: 90 instead of 20 minutes | SQL query 75 minutes, low SHIR CPU | Source query/blocking first |
| Partial Copy failure | Partial files, old checkpoint | Scoped cleanup or isolated attempt, safe replay |
| QA works, PROD access denied | Actual identity, role, DNS, endpoint | Correct verified environment mismatch |
| Green pipeline but report late | Freshness and end-to-end SLA | Business monitoring, escalation |
| Deployment breaks PROD | Release artifact, overrides, triggers | Correct or rollback configuration; recover data separately |
| SHIR host or region fails | Runtime health and dependency scope | HA or DR runbook, protected progress |

Use these as hypothetical design answers. For behavioral questions, substitute genuine experiences and measured results.

## 34. Questions and model answers

<details>
<summary>1. Copy is slow. What do you check first?</summary>

I inspect activity errors and execution metrics, compare with a similar successful run, and isolate the source, IR, network or sink bottleneck before changing capacity.

</details>

<details>
<summary>2. What is the difference between DIU and parallel copies?</summary>

DIUs represent supported Azure IR copy resources. Parallel copies control concurrent transfer work. SHIR capacity depends on its host and nodes, not Azure IR DIUs.

</details>

<details>
<summary>3. What is the difference between pipeline concurrency and ForEach batchCount?</summary>

Pipeline concurrency limits simultaneous runs of a pipeline. batchCount limits concurrent loop iterations when ForEach is not sequential. Copy parallelism is another independent control.

</details>

<details>
<summary>4. Why can a failed activity result in a successful pipeline?</summary>

Depending on dependency topology, a successful error-handling path can cause overall success. I explicitly propagate terminal failures and test the dependency design.

</details>

<details>
<summary>5. How do you secure ADF connections?</summary>

Use supported managed identities, least-privilege data access, Key Vault for required secrets and approved network paths. Do not store credentials in Git or logs.

</details>

<details>
<summary>6. Why does QA work but PROD fail?</summary>

The code may be the same but identities, permissions, endpoints, IR, network and deployment overrides differ. Compare actual environment configuration and error evidence.

</details>

<details>
<summary>7. How do you deploy ADF to PROD?</summary>

Develop in Git, review and merge, validate/export an ARM artifact, deploy to QA with overrides, test, approve and promote the same artifact to PROD. Manage triggers and verify the release.

</details>

<details>
<summary>8. Does rollback undo data changes?</summary>

No. Configuration rollback restores definitions; data recovery requires a separate safe replay, reconciliation or approved restoration plan.

</details>

<details>
<summary>9. What is the difference between RPO and RTO?</summary>

RPO measures acceptable data loss in time. RTO measures the target time to restore service.

</details>

<details>
<summary>10. How do you monitor a production pipeline?</summary>

Use ADF Monitor and configured Azure Monitor diagnostics, track failure, duration, throughput, runtime health and business freshness, correlate batch/run IDs, and define alerts, ownership and recovery.

</details>

## 35. Practice in order

1. Open the output of the earlier successful HTTP-to-ADLS Copy and explain each metric.
2. Introduce an invalid source file in a permitted synthetic lab and inspect the error.
3. Draw success and failure dependency paths. Verify failure propagation if the sandbox permits.
4. Design a safe recovery decision for partial output.
5. Draw DEV, QA and PROD with separate identities and endpoints.
6. Explain runtime parameters versus deployment parameters.
7. Write a paper DR plan with RPO, RTO, checkpoint protection and single-writer recovery.

Some security, diagnostic, Data Flow, Git and deployment exercises require permissions or services not available in the Pluralsight sandbox. Do not bypass sandbox or office security restrictions. The new examples are design exercises until executed and verified.

## Revision card

| Term | Remember |
|---|---|
| Bottleneck | Slowest limiting component |
| DIU | Azure IR copy resources |
| parallelCopies | Concurrent copy work |
| batchCount | Concurrent ForEach items |
| Concurrency | Simultaneous pipeline runs |
| Retry | Another attempt |
| Idempotency | Safe replay |
| Managed identity | Azure-managed identity |
| RBAC | Role-based permissions |
| ACL | File/directory permissions where applicable |
| Key Vault | Secure secret storage |
| Private endpoint | Private service access |
| Log Analytics | Query configured logs |
| CI/CD | Validate, package and promote |
| ARM artifact | Deployable resource definitions |
| HA | Reduce component-failure interruption |
| DR | Restore after larger outage |
| RPO | Acceptable data loss in time |
| RTO | Target restoration time |

## References and next modules

- [Microsoft: Copy performance](https://learn.microsoft.com/en-us/azure/data-factory/copy-activity-performance)
- [Microsoft: Copy troubleshooting](https://learn.microsoft.com/en-us/azure/data-factory/copy-activity-performance-troubleshooting)
- [Microsoft: CI/CD](https://learn.microsoft.com/en-us/azure/data-factory/continuous-integration-deployment)
- [Microsoft: Monitor Data Factory](https://learn.microsoft.com/en-us/azure/data-factory/monitor-data-factory)
- [Microsoft: Disaster recovery](https://learn.microsoft.com/en-us/azure/data-factory/pipelines-disaster-recovery)
- [Module 05: Hands-on projects](05-adf-hands-on-projects.md)
- [Module 09: Production troubleshooting](09-adf-production-troubleshooting.md)
- [Module 10: Enterprise CI/CD](10-adf-cicd-enterprise-deployment.md)

This module expands all eleven original topics. The simplified language is inspired by ASD-STE100, not formally compliant with the aerospace standard. Configuration examples require connector-specific verification and live testing before production use.
