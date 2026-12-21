# Day 6 — Concept 1: Azure Data Factory Architecture & Core Components

**Track:** Senior Azure Data Engineer (C2C) · **Format:** ASD-STE100 · **Assessment:** 9/10 (PASS)

## Learning objectives
- Explain ADF's role as a managed data integration and orchestration service.
- Distinguish pipelines, activities, linked services, datasets, Integration Runtimes, and triggers.
- Choose the right Integration Runtime for a private on-premises source.
- Troubleshoot connectivity systematically.

## 1. Architecture at a glance

```mermaid
flowchart TD
    T[Schedule Trigger] --> P[ADF Pipeline]
    P --> C[Copy Activity]
    C --> S[Source Dataset: dbo.Transactions]
    C --> D[Sink Dataset: raw/transactions]
    S --> L1[Linked Service: SQLPROD01 / BankingDB]
    D --> L2[Linked Service: ADLS Gen2]
    L1 --> IR[Self-hosted Integration Runtime]
    IR --> SQL[(Private SQL Server)]
    C --> N[Databricks Notebook Activity]
    N --> DB[Databricks Compute]
    DB --> LAKE[(ADLS Silver)]
```

**Core idea:** ADF orchestrates data movement and processing. Data is stored in sources and sinks (for example, SQL Server and ADLS). Databricks notebooks execute on Databricks compute, not inside ADF.

## 2. Components — infographic-style reference

| Component | What it answers | Example |
|---|---|---|
| **Pipeline** | What workflow runs? | `PL_Daily_Transactions` |
| **Activity** | What individual operation runs? | Copy Data, Lookup, ForEach, Databricks Notebook |
| **Linked service** | How do we connect? | `LS_OnPrem_SQLServer` pointing to SQLPROD01/BankingDB |
| **Dataset** | Which data or location? | `dbo.Transactions`, `raw/transactions/*.parquet` |
| **Integration Runtime (IR)** | What infrastructure handles connectivity/execution? | `SHIR_PROD` |
| **Trigger** | When or why does the pipeline start? | Daily at 1:00 a.m. |

### Linked service versus dataset

```text
Linked service = CONNECTION             Dataset = DATA REFERENCE
┌─────────────────────────────┐         ┌─────────────────────────────┐
│ Server: SQLPROD01           │  ───▶   │ Schema: dbo                 │
│ Database: BankingDB         │         │ Table: Transactions         │
│ Auth / connection settings  │         └─────────────────────────────┘
└─────────────────────────────┘
```

A linked service commonly identifies the server and database, while the dataset identifies the table. The exact split varies with the connector.

## 3. Integration Runtime types

| Type | Typical use | Important nuance |
|---|---|---|
| **Azure IR** | Cloud data movement and activity dispatch | Microsoft-managed infrastructure; networking requirements still matter. |
| **Self-hosted IR (SHIR)** | On-premises or private network resources | Runs on a machine you manage with access to the source. |
| **Azure-SSIS IR** | Run existing SSIS packages | Designed for SSIS lift-and-shift scenarios. |

### Private SQL Server example

```text
ADF (Azure control plane)
         │ orchestrates
         ▼
Self-hosted IR (corporate network)
         │ network access
         ▼
SQLPROD01 / BankingDB
         │ copied to
         ▼
ADLS Gen2 / raw
```

**Interview trap:** ADF itself does not move into the corporate network. The SHIR provides connectivity and data-movement execution from infrastructure that can access the private source.

## 4. Pipeline design: activities and reuse

A typical pipeline:

```text
[Copy SQL → ADLS] → [Run Databricks notebook] → [Validate output]
```

For 100 similar tables, avoid duplicating 100 nearly identical pipelines when a metadata-driven pattern is appropriate:

```text
[Lookup table configuration] → [ForEach table] → [Parameterized Copy]
```

**Trade-off:** Separate pipelines can still make sense for independent business workflows, ownership, schedules, or SLAs. Reusability does not require one giant pipeline.

## 5. Production incident: Copy Activity cannot connect to SQL Server

**Scenario:** `PL_Daily_Transactions` fails at `Copy_SQL_To_ADLS`; error indicates it cannot connect to `SQLPROD01`.

### Troubleshooting flow

```mermaid
flowchart TD
    A[Copy Activity failed] --> B{SHIR online and healthy?}
    B -- No --> C[Check host, IR service, outbound Azure connectivity]
    B -- Yes --> D{SQL reachable from SHIR host?}
    D -- No --> E[Check DNS, route, firewall, SQL port]
    D -- Yes --> F{Linked service test succeeds?}
    F -- No --> G[Verify server/database, selected IR, auth]
    F -- Yes --> H[Inspect permissions, query, DB health, timeout]
```

**Step 1 — IR health:** In ADF Studio, navigate to **Manage → Integration Runtimes**, select the self-hosted IR, and check whether it is online. If offline, inspect the host machine, service, and outbound network access.

**Step 2 — Network:** From the SHIR host, check SQL Server reachability:

```powershell
Test-NetConnection SQLPROD01 -Port 1433
```

1433 is a common SQL Server default; use the actual configured port if different. Investigate DNS, routing, firewall, and SQL Server availability.

**Step 3 — Linked service:** Verify server, database, authentication, and especially that the linked service selects the intended SHIR. Run **Test connection** and read the detailed error.

**Step 4 — Permissions:** Verify the SQL login or Windows identity has database access and appropriate read permissions. **ADF managed identity is not automatically the login identity for an on-prem SQL Server.**

**Step 5 — Source health:** Check SQL service/database availability, connection limits, blocking, query timeouts, and resource pressure. A successful connection test does **not** guarantee the Copy query succeeds.

### Senior-level interview response

> First I check whether the Self-hosted Integration Runtime is online. Then I test DNS, network route, firewall, and SQL Server port connectivity from the IR host. Next I verify the linked service's selected IR and authentication. If the connection works, I check database permissions, source query, timeouts, and SQL Server health. I use the actual Copy Activity error to isolate the root cause before changing settings.

## 6. Execution sequence — animation storyboard

1. **Trigger fires** at 1 a.m.
2. **Pipeline starts** and evaluates activity dependencies.
3. **Copy Activity resolves** its source and sink datasets and linked services.
4. **Integration Runtime transfers data** from private SQL Server to ADLS.
5. **Databricks activity invokes** notebook execution on Databricks compute.
6. **Pipeline records outcomes**; configured success/failure dependencies control subsequent actions.

## 7. Common interview traps

- **Does ADF store business data?** No; source and sink services store it.
- **Is a linked service the same as a dataset?** No; connection versus data reference.
- **Does SHIR mean all of ADF runs on-prem?** No; ADF remains Azure-managed.
- **Does Databricks run inside ADF?** No; ADF invokes Databricks compute.
- **Does every activity need a dataset?** No; many control-flow activities do not.

## 8. Quiz and evaluated answers

**A. Classify SQLPROD01, BankingDB, dbo, Transactions.**
- Linked service: `SQLPROD01`, `BankingDB`.
- Dataset: `dbo`, `Transactions`.
- **Score: 10/10.**

**B. SQL Server only accessible from corporate network; which IR?**
- **Self-hosted IR**, deployed where the source is reachable.
- **Score: 10/10.**

**C. Copy → Databricks → Validate: one or three pipelines?**
- **One pipeline with multiple dependent activities** is a sensible design for this single workflow. Parameterize and use metadata-driven patterns to avoid unnecessary duplication.
- **Score: 10/10.**

**D. Copy cannot connect to on-prem SQL; what to check?**
- User identified firewall/source, linked-service test, and access/identity.
- Add **SHIR online status and network connectivity from the SHIR host** as first-class checks.
- **Score: 7/10.**

**Overall Concept 1: 9/10 — PASS.**

## 9. One-minute revision card

```text
PIPELINE  = workflow
ACTIVITY  = operation
LINKED SERVICE = connection
DATASET   = data location/structure
IR        = connectivity/execution infrastructure
TRIGGER   = pipeline start mechanism

On-prem SQL → ADLS? Check SHIR.
Connection failure? IR → network → linked service → auth → DB/query.
100 similar tables? Lookup + ForEach + parameterized Copy.
```

**Next:** Day 6, Concept 2 — Copy Activity & Data Movement Architecture.

## Additional foundations
A pipeline definition is reusable; a pipeline run is one execution with its own run ID. Activity runs have their own status and output. Use Monitor to inspect them. A trigger run is separate from a pipeline run. Azure IR with managed virtual network can reach supported private endpoints; private access does not always require SHIR.

Next module: [Data movement](02-adf-data-movement.md).

## 10. Choose the execution service
| Requirement | Recommended starting point |
|---|---|
| Copy files or SQL rows | Copy Activity |
| Visual joins, filters and derived columns | Mapping Data Flow |
| Custom PySpark and Delta Lake logic | Databricks Notebook Activity |
| Execute database-side logic | Script or Stored Procedure Activity |
ADF is the coordinator. Mapping Data Flow uses managed Spark compute; it is different from Copy Activity.
### Control plane versus data plane
The control plane schedules work and records status. The data plane reads and writes business data. ADF can be available while a private source or IR is unavailable.
### Choose the IR
```mermaid
flowchart TD
 A[Workload] --> B{Existing SSIS package?}
 B -- Yes --> C[Azure SSIS IR]
 B -- No --> D{Private source?}
 D -- No --> E[Azure IR]
 D -- Yes --> F{Supported managed private endpoint?}
 F -- Yes --> G[Azure IR with managed VNet]
 F -- No --> H[SHIR in reachable network]
```
SHIR uses a Windows host. For higher availability deploy multiple nodes of the same logical IR. A single node is a single point of failure. Select the region with source/sink geography, compliance and network latency in mind.
### Authoring versus deployment
Author creates definitions; Manage configures connections and IR; Monitor inspects execution. Validation checks definition problems, not full data correctness. Debug tests an unpublished pipeline; Publish updates live definitions. Publishing is not the same as running.
Source: https://learn.microsoft.com/en-us/azure/data-factory/concepts-integration-runtime
