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
