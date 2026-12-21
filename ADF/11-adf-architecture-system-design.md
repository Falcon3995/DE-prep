# 11 — ADF architecture and system design: 10 senior interview scenarios

**ASD-STE100-inspired | Beginner-to-advanced reasoning**

For each design, ask about data volume, frequency, SLA, source capacity, latency, keys, deletes, security, failure/replay and cost. State assumptions clearly. Draw data path separately from control path. Define when a batch is committed. These are sample interview solutions, not the only valid designs.

## 1. Ingest 500 SQL tables
**Requirements:** 500 tables, mixed full and incremental loads; six-hour window; protect OLTP.

**Task:** Draw the architecture, explain data and control flow, identify bottlenecks and recovery boundaries.

<details><summary>Model architecture and trade-offs</summary>

**Design:** Metadata Lookup → bounded ForEach → parameterized child Copy → ADLS manifest → processing job. Separate per-table checkpoints and config.

**Decisions:** Group by source and SLA. Limit total concurrent reads; validate table identifiers. Small dimensions can full load; large facts use CDC or reliable watermark.

**Validation:** One table fails: retry only its batch; preserve successful tables. Test missing config, duplicate run and source throttling.

</details>

## 2. Process 5 TB daily
**Requirements:** Five decimal TB in a four-hour window; no source overload.

**Task:** Draw the architecture, explain data and control flow, identify bottlenecks and recovery boundaries.

<details><summary>Model architecture and trade-offs</summary>

**Design:** Partitioned supported extraction → parallel Copy → balanced Parquet landing → Databricks jobs → Delta.

**Decisions:** Minimum average transfer rate is about 347 MB/s before overhead; allocate headroom for startup, processing and validation. Benchmark representative partitions; tune bottleneck, not DIUs blindly.

**Validation:** Measure bytes/sec, skew, source CPU, small files, end-to-end deadline; test a peak-volume day.

</details>

## 3. Banking transaction ingestion
**Requirements:** Daily updates, deletes and reconciliation; auditable history.

**Task:** Draw the architecture, explain data and control flow, identify bottlenecks and recovery boundaries.

<details><summary>Model architecture and trade-offs</summary>

**Design:** SQL CDC or reliable change sequence → immutable landing → Bronze → ordered Silver MERGE → Gold → audit.

**Decisions:** Retain operation/sequence, handle delete tombstones and equal timestamps. Use stable batch claim and separate checkpoint semantics.

**Validation:** Simulate duplicate events, late updates, delete and post-commit checkpoint failure. Compare keys and sums, not counts alone.

</details>

## 4. REST API ingestion
**Requirements:** Paginated API with 429 responses and rotating credentials.

**Task:** Draw the architecture, explain data and control flow, identify bottlenecks and recovery boundaries.

<details><summary>Model architecture and trade-offs</summary>

**Design:** ADF REST Copy for supported pagination → landing files → validation → checkpoint; external code for unsupported API behavior.

**Decisions:** Respect rate limit, Retry-After and token refresh; bound page count and detect repeated tokens. Store secrets securely; choose replayable window.

**Validation:** Inject throttling and repeated token. Reconcile unique IDs, page count and final status.

</details>

## 5. On-premises migration
**Requirements:** Private SQL Server and no public exposure; high availability.

**Task:** Draw the architecture, explain data and control flow, identify bottlenecks and recovery boundaries.

<details><summary>Model architecture and trade-offs</summary>

**Design:** SHIR nodes inside approved network → ADLS via approved route → Databricks Delta.

**Decisions:** Validate DNS, ports and authentication from each node; multiple SHIR nodes for HA; schedule initial full load then consistent incremental catch-up.

**Validation:** Fail one node, test throughput and reconcile initial snapshot plus changes.

</details>

## 6. Near-real-time file ingestion
**Requirements:** Files arrive throughout day; target five-minute freshness, duplicate events possible.

**Task:** Draw the architecture, explain data and control flow, identify bottlenecks and recovery boundaries.

<details><summary>Model architecture and trade-offs</summary>

**Design:** Storage event or periodic orchestration → immutable files → Auto Loader with durable checkpoint → Delta.

**Decisions:** Do not create cluster per file; choose continuously running stream or bounded AvailableNow batches based on SLA. Use event IDs/manifests, checkpoint isolation and business-key dedup.

**Validation:** Test duplicate events, late files, restart and backlog. Measure actual arrival-to-commit latency.

</details>

## 7. Multi-source lakehouse
**Requirements:** SQL, REST and files; unified reporting and different arrival schedules.

**Task:** Draw the architecture, explain data and control flow, identify bottlenecks and recovery boundaries.

<details><summary>Model architecture and trade-offs</summary>

**Design:** ADF source-specific child pipelines → standardized landing → Databricks Bronze/Silver → Gold business model.

**Decisions:** Keep source contracts and lineage; validate schema and keys; coordinate dimension/fact readiness; use UC and separate identities.

**Validation:** Delay one source and test dependent publication. Reconcile totals by source and business date.

</details>

## 8. Historical backfill
**Requirements:** Reprocess 18 months while live daily ingestion continues.

**Task:** Draw the architecture, explain data and control flow, identify bottlenecks and recovery boundaries.

<details><summary>Model architecture and trade-offs</summary>

**Design:** Backfill pipeline with explicit date windows → isolated attempt paths → controlled partition/merge publication.

**Decisions:** Separate historical and live checkpoints. Mutable source may not reconstruct history; use retained snapshots or immutable landing. Limit capacity and overlapping writers.

**Validation:** Run representative historical partition, replay twice, verify current checkpoint unchanged and no lost updates.

</details>

## 9. Disaster recovery
**Requirements:** Regional disruption; business RPO 24h and RTO 4h.

**Task:** Draw the architecture, explain data and control flow, identify bottlenecks and recovery boundaries.

<details><summary>Model architecture and trade-offs</summary>

**Design:** Versioned ADF and Databricks artifacts + protected storage/checkpoints + recovery network and identities + tested failover runbook.

**Decisions:** RPO measures tolerable data loss; RTO measures recovery time. Multiple SHIR nodes address host HA, not regional disaster. Prevent split-brain writes.

**Validation:** Restore a test environment; reconcile last committed batch; measure actual recovery against objectives.

</details>

## 10. Secure enterprise platform
**Requirements:** Sensitive financial data, private access, DEV/QA/PROD isolation.

**Task:** Draw the architecture, explain data and control flow, identify bottlenecks and recovery boundaries.

<details><summary>Model architecture and trade-offs</summary>

**Design:** Approved ADF IR paths → encrypted storage → Databricks Unity Catalog → governed consumers; separate environment identities.

**Decisions:** Least privilege, managed identity where supported, Key Vault, data-plane RBAC/ACL, UC grants, private endpoints, audit and masking. Deployment identity differs from runtime identity.

**Validation:** Test denied access, secret rotation, endpoint failure and audit trail; use synthetic QA data.

</details>

## Reference architecture diagrams

```mermaid
flowchart LR
 T[Trigger] --> L[Metadata Lookup] --> F[Bounded ForEach] --> P[Child pipeline]
 P --> C[Copy] --> M[Validate manifest] --> J[Databricks job] --> V[Quality checks] --> A[Audit and checkpoint]
```

```mermaid
flowchart TD
 S[Private SQL] --> I[SHIR nodes] --> R[ADLS landing]
 R --> B[Bronze Delta] --> SI[Silver Delta] --> G[Gold]
 U[Unity Catalog] -. governs .-> B
 U -. governs .-> SI
```

```mermaid
flowchart LR
 F[Immutable new files] --> A[Auto Loader] --> D[Delta]
 A <--> C[Durable checkpoint]
```

```mermaid
flowchart TD
 A[Batch claim] --> B[Extract and validate]
 B --> C[Publish idempotently]
 C --> D[Commit checkpoint]
 B -. failure .-> E[Reconcile and retry]
 C -. failure .-> E
 E --> A
```

## Interview scoring /10
Requirements and assumptions 2; correct architecture 2; incremental correctness and recovery 2; security and performance trade-offs 2; validation and deployment 2. Explain the design aloud in 5–8 minutes. Do not promise exact throughput or exactly-once delivery without evidence.

References: https://learn.microsoft.com/en-us/azure/data-factory/introduction ; https://learn.microsoft.com/en-us/azure/data-factory/copy-activity-performance ; https://learn.microsoft.com/en-us/azure/data-factory/pipelines-disaster-recovery ; https://learn.microsoft.com/en-us/azure/databricks/ingestion/cloud-object-storage/auto-loader/
