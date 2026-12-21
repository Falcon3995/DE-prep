# 10 — ADF CI/CD and enterprise deployment
**Beginner → senior | ASD-STE100-inspired technical English**

Goal: understand how a real team moves a pipeline from DEV to QA to PROD without manually rebuilding it. Examples use Azure DevOps, ARM templates and Microsoft ADF utilities. They are instructional templates, not an executed deployment.

## 1. What changes between environments?
A pipeline definition contains activities and dependencies. A deployment installs definitions into another factory. A run executes those definitions. These are separate events.

| Item | DEV | QA | PROD |
|---|---|---|---|
| Factory | adf-fin-dev | adf-fin-qa | adf-fin-prod |
| Storage | finance-dev | finance-qa | finance-prod |
| Database | Synthetic DEV | Test QA | Production |
| Key Vault | kv-fin-dev | kv-fin-qa | kv-fin-prod |
| Identity | DEV only | QA only | PROD only |
| Trigger | Manual/debug | Controlled test | Approved schedule |

Keep the logic identical. Change environment configuration and authorized access. Do not copy customer data or production secrets into DEV.

```mermaid
flowchart LR
 A[Feature branch] --> B[Pull request]
 B --> C[Main collaboration branch]
 C --> D[Validate and export ARM]
 D --> E[Immutable build artifact]
 E --> F[QA deploy]
 F --> G[Integration tests]
 G --> H[Production approval]
 H --> I[PROD deploy]
 I --> J[Smoke test and enable triggers]
```

## 2. Git workflow
1. Connect only the DEV factory to the Git repository for authoring.
2. Create a feature branch from the collaboration branch.
3. Edit a pipeline, datasets or linked services.
4. Debug with synthetic data. Validate definitions.
5. Raise a pull request. Review dependencies, identity, secrets, source load, failure paths and tests.
6. Merge after review. CI builds the deployment artifact.
7. Deploy artifact to QA, run tests, approve and promote the identical artifact to PROD.

Publish from ADF Studio updates the live factory and can generate ARM templates in a publish branch such as adf_publish. An alternative is automated validation/export with Microsoft ADF utilities; this avoids manual publishing as a required build step. Do not confuse the collaboration branch with the generated publish branch. Do not hand-edit generated ARM artifacts as your primary source.

## 3. Repository layout
```text
repo/
  adf/
    pipeline/
    dataset/
    linkedService/
    integrationRuntime/
    trigger/
    dataflow/
    arm-template-parameters-definition.json
  build/
    package.json
    package-lock.json
  deploy/
    qa.parameters.json
    prod.parameters.json
    PrePostDeploymentScript.Ver2.ps1
  tests/
    qa-smoke-checklist.md
  azure-pipelines.yml
```
ADF Git folder structure depends on configured root. Obtain Microsoft's pre/post deployment script from its official sample repository, review and pin a version. Check generated ARM parameter names before writing environment overrides.

## 4. Build artifact
ARM = Azure Resource Manager. The template describes resources to deploy. Parameters customize the same template for each environment. ADF utilities validate factory JSON and generate ARM templates.

Example build/package.json (install a reviewed compatible version of the dependency and commit the resulting lockfile):
```json
{
  "name": "adf-build",
  "private": true,
  "scripts": {
    "build": "node node_modules/@microsoft/azure-data-factory-utilities/lib/index"
  },
  "dependencies": {
    "@microsoft/azure-data-factory-utilities": "*"
  }
}
```
The wildcard is a teaching placeholder, not a production versioning policy. Replace with a tested exact version and run npm install once to create package-lock.json. CI uses npm ci. Use a Node version compatible with the chosen utility release.

Example parameter file:
```json
{
  "$schema": "https://schema.management.azure.com/schemas/2019-04-01/deploymentParameters.json#",
  "contentVersion": "1.0.0.0",
  "parameters": {
    "factoryName": {"value": "adf-fin-qa"}
  }
}
```
Add environment-specific linked-service parameters using the exact keys generated in ARMTemplateParametersForFactory.json. Prefer Key Vault references instead of secret values. Custom parameter definitions control which properties are parameterized. Do not assume every property is automatically exposed. Keep consistent IR names, types and subtypes across factories where required.

## 5. Azure DevOps implementation example
Prerequisites: Azure Resource Manager service connections sc-adf-qa and sc-adf-prod using approved workload identity federation, target resource groups, factory resources, storage/SQL permissions, reviewed pre/post script and environment approval checks. The deployment identity must have necessary management permissions, but the runtime identities need separate data access.

The sample validates and exports source, publishes the artifact, deploys QA, then promotes it through a protected PROD environment. Production triggers remain stopped until smoke tests and an operator-approved restoration step. Review actual script parameters and trigger policy in your organization.

```yaml
trigger:
  branches:
    include:
      - main

pool:
  vmImage: ubuntu-latest

variables:
  devFactoryId: /subscriptions/DEV-SUB/resourceGroups/rg-dev/providers/Microsoft.DataFactory/factories/adf-fin-dev

stages:
- stage: Build
  jobs:
  - job: ValidateExport
    steps:
    - task: NodeTool@0
      inputs:
        versionSpec: '20.x'
    - script: npm ci
      workingDirectory: build
      displayName: Install locked build dependencies
    - script: npm run build validate "$(Build.SourcesDirectory)/adf" "$(devFactoryId)"
      workingDirectory: build
      displayName: Validate ADF
    - script: npm run build export "$(Build.SourcesDirectory)/adf" "$(devFactoryId)" ArmTemplate
      workingDirectory: build
      displayName: Export ARM
    - bash: |
        set -euo pipefail
        mkdir -p "$(Build.ArtifactStagingDirectory)/adf"
        cp -R build/ArmTemplate/. "$(Build.ArtifactStagingDirectory)/adf/"
        cp -R deploy "$(Build.ArtifactStagingDirectory)/adf/"
      displayName: Package templates and deployment config
    - publish: $(Build.ArtifactStagingDirectory)/adf
      artifact: adf

- stage: QA
  dependsOn: Build
  jobs:
  - deployment: DeployQA
    environment: adf-qa
    strategy:
      runOnce:
        deploy:
          steps:
          - download: current
            artifact: adf
          - task: AzurePowerShell@5
            inputs:
              azureSubscription: sc-adf-qa
              ScriptType: FilePath
              ScriptPath: $(Pipeline.Workspace)/adf/deploy/PrePostDeploymentScript.Ver2.ps1
              ScriptArguments: >
                -armTemplate "$(Pipeline.Workspace)/adf/ARMTemplateForFactory.json"
                -ResourceGroupName rg-qa -DataFactoryName adf-fin-qa
                -predeployment $true -deleteDeployment $false
              azurePowerShellVersion: LatestVersion
              pwsh: true
          - task: AzureCLI@2
            inputs:
              azureSubscription: sc-adf-qa
              scriptType: bash
              scriptLocation: inlineScript
              inlineScript: |
                set -euo pipefail
                az deployment group create --resource-group rg-qa \
                  --template-file "$(Pipeline.Workspace)/adf/ARMTemplateForFactory.json" \
                  --parameters @"$(Pipeline.Workspace)/adf/deploy/qa.parameters.json"
- stage: QAGate
  dependsOn: QA
  jobs:
  - job: VerifyQA
    pool: server
    steps:
    - task: ManualValidation@0
      inputs:
        instructions: 'Run QA smoke and failure/replay tests. Review counts, audit and configuration. Restore QA trigger state using approved runbook.'
        onTimeout: reject

- stage: PROD
  dependsOn: QAGate
  jobs:
  - deployment: DeployProd
    environment: adf-prod
    strategy:
      runOnce:
        deploy:
          steps:
          - download: current
            artifact: adf
          - task: AzurePowerShell@5
            inputs:
              azureSubscription: sc-adf-prod
              ScriptType: FilePath
              ScriptPath: $(Pipeline.Workspace)/adf/deploy/PrePostDeploymentScript.Ver2.ps1
              ScriptArguments: >
                -armTemplate "$(Pipeline.Workspace)/adf/ARMTemplateForFactory.json"
                -ResourceGroupName rg-prod -DataFactoryName adf-fin-prod
                -predeployment $true -deleteDeployment $false
              azurePowerShellVersion: LatestVersion
              pwsh: true
          - task: AzureCLI@2
            inputs:
              azureSubscription: sc-adf-prod
              scriptType: bash
              scriptLocation: inlineScript
              inlineScript: |
                set -euo pipefail
                az deployment group create --resource-group rg-prod \
                  --template-file "$(Pipeline.Workspace)/adf/ARMTemplateForFactory.json" \
                  --parameters @"$(Pipeline.Workspace)/adf/deploy/prod.parameters.json"
- stage: ProdVerification
  dependsOn: PROD
  jobs:
  - job: VerifyProd
    pool: server
    steps:
    - task: ManualValidation@0
      inputs:
        instructions: 'Run approved PROD smoke test, reconcile outputs, perform reviewed post-deployment cleanup and restore only intended triggers. Reject if verification fails.'
        onTimeout: reject
```

This example deliberately uses manual verification gates; it is not an unattended production pipeline. Configure approvals/checks on Azure DevOps environments outside YAML. Set agentless job timeouts and validation task timeouts according to policy. Supply actual IDs, names, Node version, parameter files and reviewed scripts. For large factories with linked ARM templates, use the documented linked-template deployment approach rather than this single-template example.

## 6. Trigger lifecycle and removed resources
Before deployment, check running batches, pause affected triggers with the supported pre-deployment script, and allow or reconcile active runs. Stopping a trigger does not necessarily cancel an existing run. Incremental ARM deployments do not automatically remove every deleted pipeline or trigger. Review the post-deployment script's cleanup behavior before allowing deletions. After successful tests, run the approved post-deployment script or explicit trigger restoration procedure. Restore only intended active triggers and check next scheduled window. Do not enable everything blindly.

```mermaid
flowchart TD
 A[Record active trigger state] --> B[Pause affected triggers]
 B --> C[Check active runs]
 C --> D[Deploy]
 D --> E{Smoke test passed?}
 E -- Yes --> F[Approved cleanup and restore intended triggers]
 E -- No --> G[Keep affected triggers paused and recover]
```

## 7. Coordinate ADF and Databricks
ADF deployment creates orchestration definitions; it does not deploy notebook code or Lakeflow Jobs automatically. Use versioned Databricks Declarative Automation Bundles or other approved deployment tooling. Deploy compatible job/code and libraries first, capture target workspace and job IDs, then deploy the ADF definitions that call them. Use per-environment configuration, job run-as permissions and Unity Catalog grants. Test parameter and output contracts. Avoid changing a notebook output format while old ADF pipelines still expect the previous format.

## 8. Test matrix
| Test | Expected result |
|---|---|
| Linked service and IR connectivity | Correct environment and authorized identity |
| Synthetic copy | Exact expected records and file path |
| Notebook parameters | Correct batch ID, path and date |
| Missing input | Expected failure and alert |
| Retry after partial write | No duplicate business effects |
| Checkpoint | Advances only at chosen durable boundary |
| Trigger | Correct enabled state, timezone and next window |
| Security | No DEV credentials or production secrets in artifacts |

In QA, automate tests where possible. A CLI command can submit a pipeline run using az datafactory pipeline create-run; capture the returned run ID, poll its status with az datafactory pipeline-run show, enforce a timeout and compare independent data validation results. CLI extension/version and exact parameters must be checked in your build environment. A successful submission is not a successful pipeline.

## 9. Rollback and recovery
Keep last known-good artifact and compatible Databricks code. If deployment fails, stop affected triggers, inspect ARM errors and compare target configuration. Redeploy known-good versions if appropriate. Reconcile active jobs and checkpoint state. A code rollback does not undo data writes. Use an approved data repair/replay plan for incorrect data. Document incident, owner and validation before reopening schedules.

## 10. Interview questions
- What is the difference between Git merge, ADF publish and deployment?
- Why should QA and PROD use the same artifact?
- How do you avoid hard-coded DEV paths and passwords?
- Why do IR names and network settings matter?
- What happens to existing pipeline runs when a trigger stops?
- How do you remove resources deleted from Git?
- Why does successful ARM deployment not prove data correctness?
- How do you coordinate notebook code and ADF pipeline releases?
- How do you recover if deployment succeeds but data is wrong?

## Official references
- https://learn.microsoft.com/en-us/azure/data-factory/continuous-integration-deployment
- https://learn.microsoft.com/en-us/azure/data-factory/continuous-integration-delivery-improvements
- https://learn.microsoft.com/en-us/azure/data-factory/continuous-integration-delivery-sample-script
- https://learn.microsoft.com/en-us/azure/data-factory/continuous-integration-delivery-resource-manager-custom-parameters
- https://learn.microsoft.com/en-us/azure/databricks/dev-tools/bundles/

No live Azure deployment was performed. Test the example against your actual tool versions, generated artifact structure, permissions and script version before use.
