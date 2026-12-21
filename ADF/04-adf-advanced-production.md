# 04 — Advanced production engineering
## 1. Troubleshoot with evidence
```mermaid
flowchart TD
 A[Slow or failed pipeline] --> B[Inspect activity error and metrics]
 B --> C{Bottleneck}
 C --> D[Source: query plan, locks, CPU]
 C --> E[IR: queue, CPU, memory, connectivity]
 C --> F[Network: latency, bandwidth]
 C --> G[Sink: throttling, write capacity]
```
Example: copy takes 90 min; SQL query takes 75 min, SHIR CPU 20%. Investigate SQL plan and blocking before adding IR resources. For SHIR connectivity check host service, DNS, route, firewall, port, credentials and query permissions. Scale SHIR up or add nodes when measured capacity requires it. Azure IR DIUs and parallel copy are different controls. Benchmark one change at a time.
## 2. Reliability
Set appropriate activity timeout and bounded retry policy for transient failures. Do not retry invalid credentials indefinitely. Failure path logs error and alerts; use Fail activity where necessary to preserve failed pipeline status. A handled failure can otherwise produce a successful pipeline status depending on dependency topology. Rerun from failed activity only when dependencies and side effects are safe. Reconcile source and sink counts, keys and quality rules.
## 3. Security
Managed identity avoids stored credentials where supported. Grant minimum required data-plane permissions, such as Storage Blob Data Contributor for writes, and appropriate ADLS ACLs where applicable. Key Vault stores secrets; grant the factory identity secret access. Private endpoints and managed virtual network provide supported private connectivity. SHIR requires network access from its host. Do not expose credentials in logs or Git. Use secure input/output settings where appropriate.
## 4. Monitoring
ADF Monitor shows pipeline, activity and trigger runs. Configure diagnostic settings to Log Analytics for longer retention and cross-run queries. Alert on failures, SLA breaches and IR health. Track throughput, duration, row counts and freshness. Correlate using pipeline run ID and batch ID.
## 5. Git and CI/CD: DEV to QA to PROD
```mermaid
flowchart LR
 A[Feature branch] --> B[Pull request]
 B --> C[DEV collaboration branch]
 C --> D[Validate and export ARM artifact]
 D --> E[QA deploy and test]
 E --> F[Approval]
 F --> G[PROD deploy and smoke test]
```
Use Git integration in DEV. QA and PROD normally receive deployment artifacts, not manual edits. ADF publish can generate ARM templates in adf_publish; automated validation/export using Microsoft ADF utilities is another option. Build once and promote the same artifact. Parameterize environment endpoints, Key Vault names and IR references. Provision identities, permissions and networking separately. Stop affected triggers before deployment when required; restore intended trigger state after validation. Use deployment scripts to handle removed resources deliberately. Keep prior artifact for rollback; rolling back definitions does not undo data writes.
Databricks notebooks/jobs have a separate deployment lifecycle; coordinate versions and deploy compatible dependencies before ADF invokes them.
## 6. Cost and design
Costs depend on orchestration runs, data movement, IR type and other services. Avoid unnecessary activity loops, full loads and idle SSIS compute. Use separate pipelines for different ownership or SLAs; use reusable child pipelines for common work.
## Interview scenarios
1. QA works but PROD fails: compare identity, endpoint, IR, networking and deployment parameters.
2. Retry duplicates data: implement deterministic staging and merge.
3. Slow source: optimize query and source capacity before raising parallelism.
4. Trigger fires during deployment: control trigger lifecycle and verify state.
## Official references
- https://learn.microsoft.com/en-us/azure/data-factory/copy-activity-performance
- https://learn.microsoft.com/en-us/azure/data-factory/continuous-integration-deployment
- https://learn.microsoft.com/en-us/azure/data-factory/monitor-data-factory
[Next: labs](05-adf-hands-on-projects.md)

## 7. Capacity and performance: deeper checks
Pipeline concurrency limits simultaneous runs of a pipeline. ForEach batchCount limits concurrent iterations. Copy parallelCopies limits parallel copy work where supported. These are distinct. Example: 5 runs * 10 concurrent items can issue roughly 50 copies before other limits; cap total source pressure. Check queue time before increasing compute. For Data Flow inspect cluster startup, transformation stage time, skew, shuffle and sink write time. Tune partitioning only when measured imbalance justifies it. Avoid unnecessary debug cluster uptime.
## 8. Authentication and network layers
System-assigned identity belongs to one factory; user-assigned identity is a separate reusable Azure resource. Service principal uses application credentials or federation where supported. RBAC for authoring a factory does not automatically grant data-plane access. A private endpoint for ADF access is different from a managed private endpoint used by managed VNet IR to reach a data store. Verify endpoint approval, DNS, identity, connector support and firewall. Store environment-specific secrets in Key Vault, not pipeline JSON.
## 9. Operational monitoring example
In Log Analytics, with resource-specific ADF pipeline logs enabled, an illustrative query:
```kusto
ADFPipelineRun
| where TimeGenerated > ago(24h)
| where Status == "Failed"
| project TimeGenerated, PipelineName, RunId, Status
| order by TimeGenerated desc
```
Check actual workspace schema before use. Azure Monitor alerts can invoke action groups. A failure notification is not recovery: assign ownership, runbook and escalation. Track SLA (deadline), freshness, error rate and cost per batch.
## 10. Deployment checklist
Validate factory definitions in CI; package ARM templates; deploy with environment parameter overrides and a least-privilege deployment identity. Maintain matching IR names/types/subtypes across environments as required by ADF. Use pre/post deployment scripts to manage changed triggers and deleted definitions. Test linked services, run synthetic smoke copy, compare expected counts, then enable intended triggers. Version the Databricks code separately. Never copy production credentials or customer data into QA. Use infrastructure as code for surrounding resources. Rollback restores configuration, not business data; use separate recovery plan.
## 11. High availability and disaster recovery
HA keeps service available during component failure; DR restores service after a larger outage. RPO is acceptable data loss measured in time; RTO is acceptable recovery time. Multiple SHIR nodes reduce host failure risk. Keep factory artifacts in Git, provision recovery network and identities, protect checkpoints and storage, test failover and prevent both regions from writing the same batch. ADF service-managed recovery does not recover your SHIR hosts or source/sink data for you.
Sources: https://learn.microsoft.com/en-us/azure/data-factory/pipelines-disaster-recovery
https://learn.microsoft.com/en-us/azure/data-factory/continuous-integration-deployment
https://learn.microsoft.com/en-us/azure/data-factory/copy-activity-performance-troubleshooting
