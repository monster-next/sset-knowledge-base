# Billing Export & Infra Deep-Dive (ppc lambdas, costfile export, devops-sftp, CI/CD)

> Verified against code in the local checkouts (no doc treated as source of truth). Line numbers are approximate (±5) where marked `~`.
> Repos: `ppc-billing-event-to-s3-lambda`, `ppc-billable-event-to-ecomm-lambda`, `ppc-campaign-event-to-s3-lambda`, `adtech-costfile-export`, `devops-sftp`, `cicd-global-*`, `cicd-demo-*`.

## 1. System map

```mermaid
flowchart LR
  PW[PlutusWorkerService .NET] -->|writes| DDB[(DynamoDB monster-jobads-ENV-billableclicks\nnow-core acct)]
  DDB -- stream INSERT/MODIFY --> L1[ppc-billing-event-to-s3-lambda]
  DDB -- stream --> L2[ppc-billable-event-to-ecomm-lambda]
  DDB -- GSI providerid-actiontimeutcepoch-index\nvia STS AssumeRole --> CF[adtech-costfile-export\nEKS pod, node-cron]
  L1 --> S3a[(S3 mwwnextdata*-adtech-hadoop-export\nbillable-events/)]
  L1 --> S3b[(S3 mcb-hadoopemr\nseed_data/events/billable)]
  L2 -- STS AssumeRole plutus-billable-clicks-export-kinesis-cross-account-access-role --> K[(Kinesis mwwnextdata*-adtech-billable-click-event-stream)]
  K --> EC[ecomm-billable-events-connector -> Zuora]
  SNS1[SNS pay-for-performance-campaign-event]:::sns --> L3
  SNS2[SNS plutus-campaign-event-updates]:::sns --> L3
  SNS3[SNS pay-for-performance-provider-event]:::sns --> L3
  L3[ppc-campaign-event-to-s3-lambda] --> S3a2[(hadoop-export campaigns/ provider-events/)]
  L3 --> S3b2[(mcb-hadoopemr events/campaign, provider)]
  CF --> S3c[(S3 mwwnextdata*-costfile-export)]
  S3c -. "S3Sync (Jenkins s3SyncAcrossAccountsPipeline, manual params) - NOT wired to costfile in code" .-> X[Vendor delivery - unresolved]
  SFTP[devops-sftp Transfer Family + MS AD] -. no link found .- S3c
  classDef sns fill:#fde;
```

## 2. AWS accounts / names / regions (inferred from IaC)

Region `us-east-1` everywhere.

| Env | next-data acct (S3, Kinesis, costfile IRSA) | now-core acct (DynamoDB, ppc stream lambdas) | DDB table | Hadoop bucket | Kinesis stream |
|---|---|---|---|---|---|
| dev | 836432705255 | 673973395263 | `monster-jobads-AwsDevUs-billableclicks` | `mwwnextdatadev-adtech-hadoop-export` | `mwwnextdatadev-adtech-billable-click-event-stream` |
| preprod/qa | 815993824818 | 559204679761 | `monster-jobads-AwsQaUs-billableclicks` | `mwwnextdatapreprod-adtech-hadoop-export` | `...preprod-...` |
| prod | 594059389080 | 757054399519 | `monster-jobads-ProdCloud-billableclicks` | `mwwnextdataprod-adtech-hadoop-export` | `...prod-...` |

Other: ECR baselayer acct `307943323221`; shared-services acct `146146934712` (devops-sftp). Spinnaker accounts: `ams-mww-next-data-{dev,preprod,prod}-us`, `aws-mww-now-core-{dev,qa,prod}-us`, `ams-mww-next-app-{dev,preprod,prod}-us` (EKS), `ams-app-shared-services-us-east-1`. Shared third bucket `mcb-hadoopemr` (Hadoop/EMR landing, env suffix in prefix).

## 3. ppc-billing-event-to-s3-lambda (Node 20 / TS, now-core)

Files: `src/handler.ts` (record filter :58, mapper :86-125), `src/s3Helper.ts` (:22-78, failure throw :75-77), `iac/{dev,qa,prod}-now-core/main.tf`.

- **Trigger**: DDB stream ESM on billableclicks: batch 10, window 0, parallelization 2, start LATEST, max retry 100, max record age 604800 s, bisect false, on-failure → `<app>-dlq` (SQS, KMS `alias/ppc/<app>-sqs`). Async config: max age 100 s, 2 retries → `<app>-fail-dlq`. Memory 320, timeout 30. **No SNS consumed.**
- **Filter**: INSERT/MODIFY with NewImage only (REMOVE skipped).
- **Mapping** (unmarshalled lowercase DDB attr → camelCase `BillableEventType`):

| Output | DDB source | Default if absent |
|---|---|---|
| action, actionDate, campaignId, cpc, eventId, ipAddress, isBillable, jobNextId, originalCpc, postingId, providerCode, userAgent | same-name lowercase | `""` / `-1` per type |
| impressionGroupId | `impgrpid` | `""` |
| actionDateTime | `new Date(actiontimeutcepoch*1000).toISOString()` | – |
| actionCost, arbitrageDiscount, billableRejectionReason, contractId, exchangeRate, overage, providerId | same-name | `-1` |

- **Output**: NDJSON (`application/x-ndjson`), one file per invocation (key uses `awsRequestId`). Dual write:
  1. `mwwnextdata{env}-adtech-hadoop-export` / `billable-events/YYYY/MM/DD/HH/<reqId>.json`
  2. `mcb-hadoopemr` / `data/seed_data/events/billable/billable_{dev|preprod|prod}/year=/month=/day=/hour=/<reqId>.json`
  Date parts use local time (Lambda = UTC). Either put failing → throws → whole batch retried (same keys → idempotent overwrite).
- **Env vars**: NODE_ENV, REGION, RELEASE, DOMAIN, BILLABLE_EVENT_BUCKET_{ARN,NAME}, NEW_BILLABLE_EVENT_BUCKET_{ARN,NAME}, NEW_BILLABLE_EVENT_FOLDER_PATH.
- **IAM**: DDB stream read; S3 Get/List/Put on both buckets; `sts:AssumeRole` on `arn:aws:iam::<next-data>:role/adtech-hadoop-export-s3-cross-account-access-role`.
- **Errors**: per-record parse error → record dropped (null), no DLQ.

## 4. ppc-billable-event-to-ecomm-lambda (Node 22 / TS, now-core)

Files: `src/handler.ts` (:31, :80-102, :120-178, :183-210), `src/publisher.ts` (:6-84).

- Trigger as above but batching window 10 s, timeout 40; DLQs without KMS.
- **Filters**: INSERT/MODIFY; `isbillable==1`; required fields (eventid, accountid, tenantid, campaignnextid, jobtype, jobnextid, actiontimeutcepoch, cpc, exchangerate, isbillable, jobtitle, providernextcode, + creatorid) merged from OldImage if missing in NewImage, else skipped; publish only when `source==="jpw.next"` (`jobtype.toLowerCase()==="jpw"`), otherwise mapped but **not sent**.
- **Kinesis message**:

| Field | Value |
|---|---|
| eventType | `{enumClass: io.monster.adtech.campaignutilization.model.AdtechEventType, value: "CLICK"}` |
| id / accountId / tenantId | eventid / accountid / tenantid |
| campaignId / jobId / userId | campaignnextid / jobnextid / creatorid |
| source | `jpw.next` or `now` |
| eventDateTime, createdOn | epoch → ISO |
| clickCount / rateType | 1 / "3" |
| price / exchangeRate | cpc / exchangerate |
| residualPriceNatural | 0 |
| isSponsored, isBillable | true when isbillable==1 |
| dollarRevenue | cpc × exchangerate (Decimal.js) |
| revenue | cpc × exchangerate × 1,000,000 |
| jobTitle / providerCode | jobtitle / providernextcode |

- **Publisher**: STS AssumeRole `ASSUMED_ROLE_ARN` (session `kinesisSession`) → `PutRecord` to `KINESIS_TARGET_ARN`, PartitionKey = eventId; on `ExpiredTokenException` re-assume and retry once. Role: `plutus-billable-clicks-export-kinesis-cross-account-access-role` (next-data acct).
- **Errors**: send failure throws → batch retried by stream (≤100) → earlier records re-sent (duplicates downstream; no idempotency key besides eventId partition).

## 5. ppc-campaign-event-to-s3-lambda (nodejs18.x in IaC, next-data accts)

Files: `src/handler.ts` (routing :52-83, swallow :38-41, p4p mapper :89-130, daily-budget mapper :136-186), `src/s3Helper.ts` (:17-86), `iac/{dev,preprod,prod}-ams/main.tf` (SNS subs ~245-291).

| SNS topic (`mwwnextdata{env}-…`) | Env var | Message → S3 folder |
|---|---|---|
| `pay-for-performance-campaign-event` | `SNS_TOPIC_ARN` | `CampaignEventSNSMessage` → mapper → `campaigns/` (fallback branch) |
| `plutus-campaign-event-updates` | `PLUTUS_CAMPAIGN_EVENT_SNS_ARN` | `DailyBudgetReachedSNSMessage` → mapper → `campaigns/` |
| `pay-for-performance-provider-event` | `PROVIDER_EVENT_SNS_ARN` | `ProviderEventMessage` passthrough (`?? null`) → `provider-events/` |

- p4p mapping: tenantId hard-coded `monster.com`, createdBy `System`, country `US`, currency `USD`, accountId `""`, status from `CampaignStatus[campaignStatusId]` (1 ACTIVE…5 PAUSED), pricing `{CPC, payPerClickAmount}`, dailyAverage/preloadFactor −1, billing/goal/cap `{}`, timestamps epoch-ms → ISO.
- Daily-budget mapping: tenantId/accountId from message, status = `campaignStatusId.toString()`, dailyAverage = `currentDailyCap`, cap `{capType:'REVENUE', capValues DAILY/LIFETIME}`, pricing from cpc.
- S3 keys: `campaigns/YYYY/MM/DD/HH/ce-<campaignId>-<createdEpochMs>.json`, `provider-events/.../pe-<code>-<createdDate>.json`; mirror in `mcb-hadoopemr` `data/seed_data/events/{campaign|provider}/{campaign|provider}_{dev|preprod|prod}/year=/month=/day=/hour=/…`.
- Resources: KMS `alias/ppc-sqs-user/encryption-key`, SQS `<app>-dlq`/`<app>-fail-dlq`, `ams_permission_boundary_policy_arn`; memory 512 prod / 320 else, timeout 30, LOG_LEVEL info prod / debug dev. Prod-only email SNS subscription to a named individual on the plutus topic.

## 6. adtech-costfile-export (Node 22 container, EKS)

Entry `src/run-all.js` spawns `src/index.js` (export) + `src/daily-spend.js`. **Not Lambda/EventBridge**: in-process `node-cron` (`schedule.cronExpression`, UTC; `0,30 * * * *` in all envs).

```mermaid
sequenceDiagram
  participant Cron as node-cron (UTC)
  participant Ex as index.js
  participant STS
  participant DDB as DDB GSI (now-core)
  participant Jobs as jobs-job-api
  participant S3 as S3 costfile-export
  Cron->>Ex: tick 0/30
  Ex->>Ex: sleep settleBufferSeconds (180, per provider 180-435)
  Ex->>STS: AssumeRole adtech-costfile-export-dynamodb-read-role
  loop providers due this window
    Ex->>DDB: Query providerid-actiontimeutcepoch-index, BETWEEN s AND e, filter isbillable
    opt custom fields
      Ex->>Jobs: GET /jobs/{jobnextid} -> apply.applyUrl (5s timeout, conc 8)
    end
    Ex->>S3: PutObject dated file (+ most-recent copy)
  end
```

- **Windows** (UTC, previous complete period): hourly (minute==0), half-hourly (0/30, +1799), daily (00:00), monthly (day 1 00:00), custom `--start-epoch/--end-epoch`. CLI: `--provider-id --format csv|xlsx --skip-s3 --once --health --config`.
- **Query** (`queryBillableClicks`, `index.js` ~428): `KeyCondition providerid=:p AND actiontimeutcepoch BETWEEN :s AND :e`, `FilterExpression isbillable = true OR isbillable = 1`, paginated; no retry/backoff.
- **Provider catalogue** = JSON `config/export.{dev,preprod,prod}.config.json` (no DynamoDB catalogue table; `providerCode` absent → falls back to providerId). Prod 114 entries (3 hourly, 15 half-hourly, 95 daily, 1 monthly `monthly-recon`; provider **54132 duplicated**); preprod 117; dev 1 (providerId 0).
- **Default columns** (`index.js` ~19-33; CSV via csv-writer, XLSX sheet `costfile`): `postingid, cpc, impgrpid, campaignid, action, actiontimeutcepoch, refcode, ipaddress, providerid, DateTime (yyyy/MM/dd HH:mm:ss UTC), affiliate (affiliateid), providercode, UserAgent`.
- **Custom columns** (15 half-hourly + monthly): `ip, user_agent, job_reference(refcode), price(cpc), timestamp(raw epoch), url(job_apply_url from Jobs API; "" on failure), click_id(impgrpid|actiontimeutcepoch|providercode), click_type(action)`; `overrideAction: 2` forces action=2.
- **S3 keys**: `<bucket>/[prefix/]<providerCode||providerId>/YYYY/MM/DD/HH/<filePrefix>_<providerId>_<startUTC>_<endUTC>.<ext>`; most-recent `<provider>/most-recent/<filePrefix>_<providerId>.<ext>[.gz]` (not for monthly). `compression:"yes"` gzips only the most-recent copy. Empty windows write nothing. Buckets `mwwnextdata{dev|preprod|prod}-costfile-export` (versioned, AES256, 30 d→Glacier, expire 365 d, `force_destroy=true`).
- **Daily spend** (`daily-spend.js`, prod only): per provider sum `cpc` from 12:00 UTC reset to last completed hour; cron `0 * * * *`; CSV `providerid,spend` → `daily-spend/summary/YYYY/MM/DD/HH/daily-spend_<s>_<e>.csv` + `daily-spend/summary/most-recent/daily-spend.csv`. Raw cpc sum (no exchangerate).
- **Validation**: none beyond config parsing; `healthCheckOnStartup` (STS identity, DescribeTable, HeadBucket). No tests.
- **Auth**: IRSA role `adtech-costfile-export-iam-role` (next-data acct) → `sts:AssumeRole` to now-core role (trust = IRSA role; only `dynamodb:Query/DescribeTable` on table + `/index/*`). Code also supports static env keys / SSM params.
- **Helm** (`cicd-global-helm-charts/charts/adtech/adtech-costfile-export`): native chart (deployment + serviceaccount, probes disabled, istio sidecar egress `adtech/*`); `envs/{dev,preprod,prod}-ams.yaml` set IRSA role ARN, `EXPORT_CONFIG_PATH`, resources (prod 500m/1Gi req, 2/2Gi lim; dev/preprod 250m/512Mi, 1/1Gi). `Chart.yaml` description says "Hourly" – actual cadence is 30 min.
- **Pipeline**: Jenkins `dockerPipeline` (node 22; skips tests, sonar, detect-secrets, checkov; branches master|dev|preprod|PR) → Spinnaker kubernetes pipelines (next-app, Slack `adtech-deployment-status`) + `iac` pipelines (next-data S3/IRSA; now-core read role).

## 7. S3Sync / SFTP hop — findings

- Only implementation: `cicd-global-jenkins-library/vars/s3SyncAcrossAccountsPipeline.groovy` (:36 pipeline id, :66-67): Jenkins job on k8s agent; `withAWS(role:'copyS3Bucket', roleAccount: params.Destination_Account, duration:900, roleSessionName:'s3-copy-session') { aws s3 sync s3://$Source_Bucket s3://$Destination_Bucket }`. Params are job-level; no schedule or costfile default in code. Registered in `buildPodTemplate.groovy` (:158, :214, :262).
- `cicd-global-jenkins-config/jobs/us_ams/adtech.yaml` only creates a "Production Services" view/regex for `adtech-*`; **no job instantiating s3Sync for costfile found**. No "S3Sync-Lambda" or "provider-catalogue" DDB table exists in any repo read.
- `devops-sftp` has **no** reference to costfile/lambda. Vendor delivery leg is therefore unresolved in code (may be manual, in another account/repo, or external).

## 8. devops-sftp (Terraform, prod only)

- Account `146146934712` (app-shared-services), role `app-shared-services-us-terraform-role`; S3 bucket in `594059389080` via role `mww-next-data-prod-us-terraform-role` (provider alias `s3_account`); secrets via alias `secrets`.
- Resources (`iac/main.tf`): MS AD `sftp.service` (Standard; password from Secrets Manager `sftp/directory-service/password` key `DIRECTORY_SERVICE_PASSWORD`, :65-81); `aws_transfer_server` (SFTP, domain S3, VPC endpoint with 2 public subnets + 2 EIPs, identity AWS_DIRECTORY_SERVICE, policy `TransferSecurityPolicy-2025-03`, `set_stat_option ENABLE_NO_OP`, structured logs :139-170); CloudWatch log group `/aws/transfer/devops-sftp` (90 d); bucket `s3-devops-sftp-prod` (versioned, KMS, noncurrent 30 d expiry; bucket policy trusts whole `146146934712:root`, :225-258); 5 managed prefix lists × 45 entries → SG rules port 22 (sg-0afa6b345a0899a7c + 4 new SGs); POC role/access + per-user roles/`aws_transfer_access` (AD group SID → logical home `ftp/<user>`): `mwwzuoraint`, `mwwcrestint`, `mwwzuorappcusg`, `mwwzuoranetsuite`.
- Allowed CIDRs ~200 (Zuora, Oracle OCI, Adobe, Coupa, Mastercard, etc.) in `terraform.tfvars`. Backend `s3 {}` partial, provider `~>5.70`. Spinnaker iac pipeline: master + `DEVOPS-3418`, account `ams-app-shared-services-us-east-1`, dryRun true. Jenkins `terraformPipeline` (checkov/lint on, detect-secrets skipped). Spinnakerfile domain `devops`.
- Gaps: README cites `tf-init.sh` and `scripts/add-sg-rules.sh` (comment in tfvars) — not in repo listing; README says S3 "versioning" only (actually KMS, lifecycle, policy); tfvars hardcodes SIDs, EIP/SG/subnet IDs, and a branch `DEVOPS-3418` in master pipeline; bucket KMS uses default key (`sse_algorithm=aws:kms` without key) so cross-account principals need the default aws/s3 key → cross-account KMS limitation.

## 9. Terraform conventions & Jenkins → Spinnaker → deploy path

```mermaid
flowchart LR
  GH[GitHub push/PR] --> J[Jenkins Jenkinsfile @Library cicd-global-library]
  J -->|lambdaPipeline| Z[zip -> JFrog Artifactory]
  J -->|dockerPipeline| I[image -> JFrog/ECR]
  J -->|terraformPipeline| TF[lint/checkov]
  J -->|publishSns build payload| SP[Spinnaker via Spinnakerfile domain + spinnaker/spinnaker.yaml]
  SP -->|type iac, dryRun:true, includeAccounts| T[Terraform plan/apply in iac/ENV-ACCT]
  SP -->|type kubernetes| H[Helm chart from cicd-global-helm-charts envs/ENV-ams.yaml -> EKS]
```

- Layout `iac/<env>-<now-core|ams>/main.tf`; `terraform { backend "s3" {} }` (config injected by pipeline); provider assumes `var.terraform_role_arn`; locals `owner=gaia@monster.com`, `dtap` prd/dta, `domain`, `app_name`, `prefix` (`mwwnow{env}-` / `mwwnextdata{env}-`).
- Modules: `github.com/monster-next/cicd-terraform-modules.git//modules/{artifactory,lambda,kms,sqs,iam-role}` pinned `?ref=v2.1.0` (artifactory) / `v3.0.0`. Lambda artifact pulled from Artifactory (`TF_VAR_artifact_repository/_path/_lambda_release`; `terraform.envVars GITHUB_BRANCH`).
- `lambdaPipeline` defaults (`vars/lambdaPipeline.groovy` :18-48): bundleDir `build`, iac_directory `iac`, pipelineType `iac`, skipDetectSecrets true, sonar skipped, xray skipped, publish SNS on, JFrog push on. Spinnaker `dryRun: true` means plan/approval before apply.
- Credentials: Jenkins `withCredentials` (GitHub app `github-app-secondary`, `common/msteams-webhooks`), Vault via `withVault`/`setBuildDefaults` (JFROG_PASSWORD from `kv/artifactory`, namespace `MNEXT/...`); runtime secrets via IRSA (costfile) / Secrets Manager (devops-sftp). `.npmrc` as Docker build secret.
- Demo repos: `cicd-demo-dotnet-app` (`dockerPipeline` dotnet 8, Spinnakerfile domain `cicd`), `cicd-demo-nuget` (`artifactPipeline`, dotnet 8) — only reference templates, not in billing runtime.

## 10. Monitoring / alarms / logs / secrets

- **No CloudWatch alarms, DLQ-depth alarms or SNS alerting** defined in any ppc/costfile IaC. Log groups: Lambda module default `/aws/lambda/<name>`; costfile pod stdout + optional S3 logs `logs/export-<status>-*.txt`; Transfer `/aws/transfer/devops-sftp`. Slack: `adtech-build-status`, `adtech-deployment-status`.
- Costfile failures only `console.error("Scheduled export failed")`.
- Secrets: no secrets committed apart from config IDs; AD group SIDs, account IDs, SG/EIP IDs and a person's email are hardcoded.

## 11. Bugs / gaps (file:line)

| # | Location | Issue |
|---|---|---|
| 1 | costfile `src/index.js` ~1005 (`runExportOnce`) | most-recent upload uses `config.s3.bucket`, ignores `provider.s3.bucket/prefix` overrides |
| 2 | `index.js` run loop (~865-1005) | no per-provider try/catch: one failure (query/Jobs API/S3) aborts remaining providers |
| 3 | `index.js` compression | gzip applied only to most-recent copy; dated file stays plain |
| 4 | `index.js` ~800-870 vs `daily-spend.js` ~200-235 | dead `runDailySpendExport` + divergent `getDailySpendRange` (end at hour start vs +3599) |
| 5 | `config/export.prod.config.json` | provider 54132 listed twice (daily and monthly/half-hourly) |
| 6 | `Dockerfile` vs `Jenkinsfile` | base `cicd-baselayer-node20` but buildVersion 22 / README Node 22 |
| 7 | costfile query | no retry/backoff; aws-sdk v2 (EOL); spend ignores exchangerate |
| 8 | billing-lambda IaC `main.tf` ~160-208 | grants `sts:AssumeRole` on hadoop-export role but code (`s3Helper.ts`) never assumes it |
| 9 | billing/ecomm handlers | per-record parse errors swallowed → silent drop, no DLQ |
| 10 | `s3Helper.ts` defaults | missing env var defaults to DEV buckets (prod could write to dev) |
| 11 | `ppc-billable-event-to-ecomm` `publisher.ts:10` | `KinesisPublisher()` pseudo-constructor; static assumed creds; full payload logged; retries duplicate sends |
| 12 | `ppc-campaign` `handler.ts:38-41` | per-record errors swallowed; S3 failures never retried; DLQs effectively unused; `compaignId` typo in result |
| 13 | campaign IaC | `nodejs18.x` (EOL) while README says 20+; over-broad sns permissions; prod email sub to an individual |
| 14 | campaign `__mocks__/dailyBudgetReachedEvent.json` | eventType `DailyBudgetReached`, campaignStatusId 11 not in enums; daily-budget campaignId is UUID vs numeric |
| 15 | campaign key `pe-<code>-<createdDate>` | ISO string with colons in S3 key |
| 16 | billing `package.json` bundle | zips to stale `iac/dev/lambda.zip` |
| 17 | helm `Chart.yaml` | description "Hourly" though 30-min cadence; probes disabled |
| 18 | devops-sftp bucket policy | trusts entire acct root; KMS default key |
| 19 | iac providers | costfile `iac/*-ams` provider unpinned |

## 12. candidate-search verdict

**Out of the click-billing flow.** Only hits are Ecomm *candidate-search* usage models (`EcommBillableUsageProducer*Response.cs`, `EcommSubscription`, `appsettings.shared.json`) — billing of search usage via the Ecomm usage producer, a separate product; no reference to billableclicks, costfile, hadoop, or the ppc lambdas.

## 13. Docs vs code discrepancies

| Doc claim | Code reality |
|---|---|
| `adtech-costfile-export/README`: layout `<providerCode>`, example `cost-file-export/adeccoftpin/...`; EventBridge/cron claims | In-process node-cron on EKS; no providerCode in configs → numeric providerId prefix; bucket `mwwnextdata*-costfile-export` |
| README: `compression` produces compressed exports | Only `most-recent` copy gzipped |
| README mentions env keys/SSM credentials | Runtime is IRSA; static/SSM only fallback |
| `sset-to-billing-verified-flow.md` :30,:78 diagram `adtech-costfile-export → SFTP`, "S3Sync lambda (cost file to SFTP)" | No S3Sync Lambda anywhere; S3Sync = Jenkins job (`s3SyncAcrossAccountsPipeline`), none configured for costfile; SFTP repo unrelated. `external-dependencies.md` :241-257 correctly refutes the Lambda/catalogue-table chain |
| `external-dependencies.md` :83 costfile prefixes `logs, daily-spend, monthly-recon` | Correct for prod; but daily-spend prod-only and dev/preprod have no daily spend |
| `external-dependencies.md` / README of ppc-billing: Hadoop/Solr ranking | Output goes to `mcb-hadoopemr` Hive-partitioned path too; legacy bucket retained |
| `repository-inventory.md`: ppc-campaign "relationship unknown" | Consumes 3 SNS topics (plutus daily-budget, p4p campaign, provider); not DDB-stream |
| `repository-inventory.md`: costfile "scheduled export from DynamoDB" | Correct; also hourly/daily/monthly + daily-spend; reads via GSI through cross-account role |
| `architecture-overview.md`: "Plutus → DDB → ppc-billable-event-to-ecomm → Kinesis → connector → Zuora" implies all billable clicks | Only `jpw.next` source, `isbillable==1`, reach Kinesis; others dropped |
| `architecture-overview.md` stream trigger for `ppc-billing-event-to-s3` not stated; docs say "Plutus billable events for Hadoop" | All INSERT/MODIFY (including non-billable) are exported |
| `jobads-dotnet-services-architecture.md` :5 "no coupling with SSET" | Contradicted by `architecture-overview.md`/billing flow: kosmos-raptor → SNS/SQS → PlutusWorker (doc-internal inconsistency; code coupling is through the SNS/SQS contract, not shared code) |
| `repository-inventory.md` local paths `C:\Users\shivam.tandon1\...` | Stale for this machine (`...\jinendra.jain\Desktop\monster-next`) |
| `devops-sftp/README`: structure lists `iac/tf-init.sh`; "Terraform creates AD, server, bucket, versioning" | Also creates logging, prefix lists/SGs, per-user IAM/access, KMS, lifecycle, bucket policy; `tf-init.sh` absent; README account/bucket details omit cross-account S3 |
| `dedup-and-idempotency-patterns.md` | Not contradicted for the lambdas, but add: billing S3 writes idempotent by `awsRequestId` key (not event id); ecomm Kinesis duplicates on retry; campaign S3 keys idempotent per message |
| `sset-event-types.md`, `sset-partner-webhook-design.md` | Not directly about billing export; no contradictions found in the scope of these repos |
| costfile `Chart.yaml` "Hourly" | Half-hourly + daily + monthly |

## 14. Open questions

1. Who actually pushes costfile S3 data to vendors (manual S3Sync jobs per provider, vendor pull, or another account)?
2. Is the `adtech-hadoop-export-s3-cross-account-access-role` needed (bucket policy vs role)?
3. Owner of the dev/preprod/prod `mcb-hadoopemr` bucket and its account.
