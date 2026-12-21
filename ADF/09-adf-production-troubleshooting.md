# 09 — ADF production troubleshooting: 25 realistic incidents

**Senior Azure Data Engineer | Simplified technical English**

All symptoms are synthetic examples, not copied vendor error messages. Start in Monitor, select pipeline run and failed activity, inspect error category and output. Check the last successful baseline. Identify whether the fault is in source, IR, network, sink, orchestration or downstream compute. Change one thing at a time. Never rerun destructive or append workloads before checking side effects.

```mermaid
flowchart TD
 A[Incident] --> B[Inspect run and error]
 B --> C{Data already written?}
 C -- Yes --> D[Reconcile and plan safe replay]
 C -- No --> E[Find failing layer]
 D --> E
 E --> F[Fix root cause]
 F --> G[Test correctness and SLA]
```

## 1. SHIR offline
**Evidence:** IR unavailable; all on-prem copies fail; host service stopped.

**Question:** What is the likely cause? What would you check and change first?

<details><summary>Diagnosis and recovery</summary>

**Investigate:** Check node health and Windows service, outbound Azure access and logs.

**Correction:** Restore service; add redundant nodes and alert on offline status.

**Verify:** Test connection and small copy.

</details>

## 2. Intermittent SQL connectivity
**Evidence:** Timeouts from one IR node; other node healthy.

**Question:** What is the likely cause? What would you check and change first?

<details><summary>Diagnosis and recovery</summary>

**Investigate:** Compare DNS, routes, SQL port and firewall from each node.

**Correction:** Repair node-specific connectivity; isolate unhealthy node.

**Verify:** Repeat copies through both healthy nodes.

</details>

## 3. Expired credential
**Evidence:** Authentication failed; password rotation yesterday.

**Question:** What is the likely cause? What would you check and change first?

<details><summary>Diagnosis and recovery</summary>

**Investigate:** Check selected linked service, Key Vault secret version and identity.

**Correction:** Rotate approved credential or migrate to supported managed identity.

**Verify:** Test connection and actual query.

</details>

## 4. ADLS access denied
**Evidence:** 403; ADF author can edit pipeline but cannot write.

**Question:** What is the likely cause? What would you check and change first?

<details><summary>Diagnosis and recovery</summary>

**Investigate:** Check execution identity, data role, ACL and firewall.

**Correction:** Grant minimal write access to target path; correct endpoint.

**Verify:** Write and read test file.

</details>

## 5. Private endpoint pending
**Evidence:** Public access disabled; managed private endpoint pending.

**Question:** What is the likely cause? What would you check and change first?

<details><summary>Diagnosis and recovery</summary>

**Investigate:** Inspect endpoint approval, IR selection and DNS.

**Correction:** Approve via resource owner; use intended managed VNet IR.

**Verify:** Test private connection.

</details>

## 6. Slow source query
**Evidence:** 90 min copy; SQL query 75 min; low IR CPU.

**Question:** What is the likely cause? What would you check and change first?

<details><summary>Diagnosis and recovery</summary>

**Investigate:** Inspect SQL plan, blocking, statistics and source load.

**Correction:** Tune predicate/index with DBA; cap concurrency.

**Verify:** Compare query and copy duration.

</details>

## 7. SHIR capacity exhausted
**Evidence:** Queue increases; host CPU 95%.

**Question:** What is the likely cause? What would you check and change first?

<details><summary>Diagnosis and recovery</summary>

**Investigate:** Check concurrent jobs, CPU, memory and throughput.

**Correction:** Reduce concurrency or scale nodes after measurement.

**Verify:** Queue time and SLA improve.

</details>

## 8. Sink throttling
**Evidence:** Storage 429/503; source healthy.

**Question:** What is the likely cause? What would you check and change first?

<details><summary>Diagnosis and recovery</summary>

**Investigate:** Check storage metrics and write concurrency.

**Correction:** Reduce parallelism, use bounded backoff, review storage limits.

**Verify:** Measure successful throughput.

</details>

## 9. Small file explosion
**Evidence:** 100,000 tiny files; Spark startup/read slow.

**Question:** What is the likely cause? What would you check and change first?

<details><summary>Diagnosis and recovery</summary>

**Investigate:** Inspect file count, size distribution and task overhead.

**Correction:** Batch compatible writes or compact downstream Delta.

**Verify:** Compare file count and query time.

</details>

## 10. Partial copy
**Evidence:** 6M of 10M copied; append destination.

**Question:** What is the likely cause? What would you check and change first?

<details><summary>Diagnosis and recovery</summary>

**Investigate:** Inspect partial files and commit state.

**Correction:** Use isolated attempt path and validated manifest; replay safely.

**Verify:** Exactly 10M expected records, no duplicate effects.

</details>

## 11. Early watermark advance
**Evidence:** Failed batch; checkpoint already at upper bound.

**Question:** What is the likely cause? What would you check and change first?

<details><summary>Diagnosis and recovery</summary>

**Investigate:** Compare audit and source bounds; identify missed interval.

**Correction:** Recover prior verified bound; replay missed changes; update only after durable commit.

**Verify:** Reconcile affected keys.

</details>

## 12. Checkpoint write fails
**Evidence:** Target committed; control update timeout.

**Question:** What is the likely cause? What would you check and change first?

<details><summary>Diagnosis and recovery</summary>

**Investigate:** Check target history and batch audit; avoid blind retry.

**Correction:** Replay idempotently or reconcile committed batch then advance.

**Verify:** No changed totals on rerun.

</details>

## 13. Late source commit
**Evidence:** Timestamp older than checkpoint arrives after extract.

**Question:** What is the likely cause? What would you check and change first?

<details><summary>Diagnosis and recovery</summary>

**Investigate:** Inspect source transaction timing and isolation.

**Correction:** Use reliable change sequence or overlap/dedup.

**Verify:** Test late commit injection.

</details>

## 14. CDC retention expired
**Evidence:** Checkpoint older than available change history.

**Question:** What is the likely cause? What would you check and change first?

<details><summary>Diagnosis and recovery</summary>

**Investigate:** Check retained LSN/version range.

**Correction:** Stop normal feed, establish consistent baseline and new checkpoint.

**Verify:** Compare source and target snapshot.

</details>

## 15. Missing file
**Evidence:** Get Metadata reports absent path.

**Question:** What is the likely cause? What would you check and change first?

<details><summary>Diagnosis and recovery</summary>

**Investigate:** Check producer readiness, date and timezone, folder binding.

**Correction:** Wait with bounded SLA or fail; do not treat absence as zero rows automatically.

**Verify:** Correct file processed once.

</details>

## 16. Duplicate event
**Evidence:** Two trigger runs for same blob.

**Question:** What is the likely cause? What would you check and change first?

<details><summary>Diagnosis and recovery</summary>

**Investigate:** Compare event/path/version and batch IDs.

**Correction:** Durable claim and idempotent writes.

**Verify:** Replay event with no duplicate effect.

</details>

## 17. REST throttling
**Evidence:** HTTP 429 after concurrent calls.

**Question:** What is the likely cause? What would you check and change first?

<details><summary>Diagnosis and recovery</summary>

**Investigate:** Check rate limit and Retry-After.

**Correction:** Limit concurrency; retry with bounded backoff and jitter where supported.

**Verify:** All pages retrieved without excessive calls.

</details>

## 18. REST pagination loop
**Evidence:** Same next token repeatedly returned.

**Question:** What is the likely cause? What would you check and change first?

<details><summary>Diagnosis and recovery</summary>

**Investigate:** Inspect redacted page metadata and termination rules.

**Correction:** Detect repeated token; set page/time bounds; fail clearly.

**Verify:** Expected unique IDs and page count.

</details>

## 19. Lookup overflow
**Evidence:** Configuration exceeds 5,000 rows or 4 MB.

**Question:** What is the likely cause? What would you check and change first?

<details><summary>Diagnosis and recovery</summary>

**Investigate:** Check returned size/count and filter.

**Correction:** Page configuration or partition work into groups.

**Verify:** Reconcile all intended configuration keys.

</details>

## 20. Parallel variable race
**Evidence:** Wrong target path in parallel ForEach.

**Question:** What is the likely cause? What would you check and change first?

<details><summary>Diagnosis and recovery</summary>

**Investigate:** Inspect shared Set Variable usage.

**Correction:** Pass item values directly or isolate child pipeline parameters.

**Verify:** Parallel runs produce correct distinct paths.

</details>

## 21. Schema drift
**Evidence:** New column or incompatible type breaks curated load.

**Question:** What is the likely cause? What would you check and change first?

<details><summary>Diagnosis and recovery</summary>

**Investigate:** Compare source schema and contract.

**Correction:** Preserve raw; approve compatible evolution; quarantine incompatible rows.

**Verify:** Test old and new schema and counts.

</details>

## 22. Notebook auth failure
**Evidence:** Copy successful; Databricks cannot read volume.

**Question:** What is the likely cause? What would you check and change first?

<details><summary>Diagnosis and recovery</summary>

**Investigate:** Check job run identity, UC grants, storage credential and network.

**Correction:** Grant least privilege to correct identity; fix access path.

**Verify:** Notebook reads validated landing.

</details>

## 23. Notebook timeout
**Evidence:** ADF timed out; Databricks run still active.

**Question:** What is the likely cause? What would you check and change first?

<details><summary>Diagnosis and recovery</summary>

**Investigate:** Check job run ID/state before resubmission.

**Correction:** Cancel or reconcile previous run; coordinate retries.

**Verify:** One logical batch committed.

</details>

## 24. Delta MERGE ambiguity
**Evidence:** Multiple source rows match one key.

**Question:** What is the likely cause? What would you check and change first?

<details><summary>Diagnosis and recovery</summary>

**Investigate:** Inspect duplicates and source sequence.

**Correction:** Deduplicate deterministically; preserve delete ordering.

**Verify:** Unique current key and correct latest value.

</details>

## 25. SLA breach / false success
**Evidence:** Failure handler succeeded; business output absent.

**Question:** What is the likely cause? What would you check and change first?

<details><summary>Diagnosis and recovery</summary>

**Investigate:** Inspect dependency graph, audit and freshness.

**Correction:** Propagate failure with Fail activity; alert on freshness and deadline, not only run status.

**Verify:** Inject failure; verify terminal status and alert.

</details>

## Incident response checklist
Record batch ID, pipeline run ID, activity run ID, affected data range, previous checkpoint, current sink state, source/sink counts, owner and recovery decision. Preserve logs and avoid secrets. Validate data before restarting downstream consumers. Write a prevention action and owner.

References: [Copy troubleshooting](https://learn.microsoft.com/en-us/azure/data-factory/copy-activity-performance-troubleshooting), [SHIR troubleshooting](https://learn.microsoft.com/en-us/azure/data-factory/self-hosted-integration-runtime-troubleshoot-guide), [Monitoring](https://learn.microsoft.com/en-us/azure/data-factory/monitor-data-factory).
