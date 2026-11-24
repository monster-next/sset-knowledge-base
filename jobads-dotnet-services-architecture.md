# JobAds .NET Services — Architecture & Operations Memory

> Scope: `C:\Users\shivam.tandon1\source\monster\perforce\.NET\Monster\Apps\JobAds\Services\*`
> 13 legacy .NET Framework 4.6/4.8 codebases owned by this team. Read this file before any code review, incident, design discussion, or architecture question about JobAds campaign/click/billing systems.
> Unrelated to the SSET pipeline (`sset-architecture.md`, Java/monster-next repos) — no code-level coupling found between the two subsystems; they are separate stacks (legacy .NET IIS/Windows-Service vs. modern Java/Lambda).

## 1. Business Summary (what this suite does and why)

This is the **core monetization/ad-delivery backend for Monster's Job Ads business**: it manages advertiser **campaigns and contracts**, enforces **budgets/daily spend caps**, records and **validates clicks for billing**, calculates **provider/vendor performance**, and **distributes job postings to external ad-tech vendors** (Recruitics, Joveo, ClickCast, Amazon, Hireclix, Logicmelon, UnCommon, CapitalMarket, WrightMedia).

In plain terms: **when an employer buys a job ad campaign, this suite decides which jobs get posted where, how much gets spent, when to pause a campaign because it hit its budget/cap, which clicks count as billable, and how much each provider/vendor gets paid or reports on.**

Primary business stakeholders: Ad Operations, Finance/Billing, Employer-facing Campaign teams, and external ad-distribution partners. A production incident here can directly cause **overspend (financial loss), underspend (missed revenue), incorrect billing to advertisers, or broken job distribution to partner sites**.

## 2. High-Level Mind Map

```
                      ┌─────────────────────────┐
                      │   CampaignService (API)  │  Campaign CRUD, status, targeting,
                      │  (owns campaign lifecycle)│  daily-cap pause/resume, contract link
                      └───────────┬───────────────┘
                                  │ HTTP (AdTechCampaignManagerApiService harness)
                                  ▼
                      ┌─────────────────────────┐
                      │ External AdTech Campaign │  (3rd-party campaign manager API)
                      │ Manager API               │
                      └─────────────────────────┘

  CLICK / SPEND PIPELINE                         CONTRACT & BUDGET
  ┌───────────────┐     ┌──────────────────┐      ┌───────────────────────────┐
  │ WhistlePig     │     │ PlutusService /  │      │ ContractManagementApi     │
  │ Service        │────▶│ PlutusWorker     │◀────▶│ Service (v1 lib + v2 lib) │
  │ (impression/   │ SQS │ Service          │ MySQL│ contracts, monthly        │
  │  click ingress,│     │ (click→billing   │ cap  │ budgets, network credit,  │
  │  "LoadGen")    │     │  validation,     │ data │ provider arbitrage        │
  └───────────────┘     │  caps, pricing)  │      └───────────────────────────┘
                         └────────┬─────────┘
                                  │ writes billable clicks / perf
                                  ▼
                     ┌──────────────────────────┐        ┌────────────────────┐
                     │ Elasticsearch/OpenSearch  │◀──────▶│ PlutoApiService     │
                     │ "Pluto" index (perf store)│        │ (read/report API)   │
                     └──────────────────────────┘        └────────────────────┘
                                  ▲
                                  │ click validation / reporting
                     ┌──────────────────────────┐
                     │ HermesApiService          │  Reporting API: provider
                     │ (Akka.NET actor reports)  │  performance, billable clicks,
                     └──────────────────────────┘  CSV report gen → S3 → SNS

  BATCH / SCHEDULED JOBS (Quartz.NET, Windows Services)
  ┌─────────────────┐  ┌───────────────────┐  ┌─────────────────────────┐
  │ ClickExportService│ │ DailyCapManagement│ │ WorkflowService          │
  │ hourly/30-min CSV │ │ Service (library — │ │ AWS SWF-based vendor     │
  │ click export jobs │ │ no live consumer   │ │ distribution workers     │
  │ + replay job       │ │ found — likely     │ │ (9 vendor processors)    │
  └─────────────────┘  │ legacy/orphaned)   │ └─────────────────────────┘
                        └───────────────────┘
```

## 3. Per-Service Reference Table

| Service | Type | Purpose | Tech | Key Integrations |
|---|---|---|---|---|
| **CampaignService** | ASP.NET Web API (IIS) | Campaign CRUD, status/lifecycle, targeting, daily-cap pause/resume, contract link, replay | .NET Fx 4.8, Dapper/MySQL, AWS SQS | MySQL (campaign/contract/perf/cap), SQS (replay, DataLake notify), AdTechCampaignManagerApiService harness |
| **AdTechCampaignManagerApiService** | Shared HTTP client (not a deployable API) | `Harness` class wrapping calls to an external AdTech Campaign Manager's `/v1/campaigns/{id}/status` endpoint | HttpClient wrapper | External AdTech vendor API |
| **HermesApiService** | ASP.NET Web API | Click validation, provider performance, async CSV report generation | .NET Fx, Akka.NET actor (`ReportsActor`), DynamoDB, MySQL, S3, SNS | DynamoDB (billable clicks), MySQL, Pluto/OpenSearch, S3 report upload, SNS `PpcReportTopicArn` |
| **PlutoApiService** | ASP.NET Web API | Read/reporting API over performance data (campaign/provider/job/contract/Snitch/limits/archive), v3 variants | .NET Fx, Elasticsearch/OpenSearch client, Dapper/MySQL, Memcached | OpenSearch "Pluto" index (primary store), MySQL, raw ES query endpoint (powerful — review access) |
| **PlutusService** | Windows Service + Quartz (every 1 min) | Core click→billing pipeline: consumes Spark-finish/replay SQS, validates billability (budget/cap/geo/event/click limits), persists latest click epoch | .NET Fx 4.8, Quartz 2.2.1, MySQL, OpenSearch, Memcached, SQS/SNS | MySQL `MyDB`, Elasticsearch, SQS (Spark-finish, replay, replay-complete), S3 logs |
| **PlutusWorkerService** | Windows Service (async loop, NOT true Quartz job) | Same domain as PlutusService (click/billing) but implemented as continuous async SQS poll handling PPC/DCP/duration/JPW pricing types | .NET Fx 4.8, DynamoDB, OpenSearch, MySQL | SQS, DynamoDB (billable clicks + process tracking), CampaignService proxy, ContractManagementService harness, PlutoApiService harness — **overlaps with PlutusService; verify queue separation to avoid duplicate processing** |
| **WhistlePigService** | Windows Service + Quartz | "LoadGenerationJob" — impression/click load/data ingress | .NET Fx 4.6.1, Quartz 2.2.1, SQS `ImpressionsIngress`, S3 `jobads-impression` | S3, SQS — **two conflicting schedule files present (1 hr vs 30 min); confirm which is active in prod** |
| **WorkflowService** | Windows Service (AWS SWF-based, no Quartz) | Runs SWF decision/activity workers distributing job postings to 9 external vendors (ClickCast, Recruitics, Joveo, UnCommon, Amazon, Hireclix, Logicmelon, CapitalMarket, WrightMedia) | .NET Fx, AWS SWF domain `monster-jobads`, S3 | AWS SWF task lists per vendor, S3 |
| **ContractManagementApiService** | ASP.NET Web API | Front end for contracts, monthly budgets, provider arbitrage discounts | .NET Fx 4.8, Dapper/MySQL, references **v2 library only** | MySQL, Elasticsearch/Pluto (via v2), Memcached |
| **ContractManagementService** (v1) | Class library | Legacy contract/network-credit CRUD, available-budget calc | Dapper/MySQL | Standalone — **not referenced by the API project**; may still serve other unknown consumers |
| **ContractManagementService.v2** | Class library | Expanded contract + monthly-budget + facades + validators; actively used by the API | Dapper/MySQL, OpenSearch (Pluto facade) | MySQL, OpenSearch |
| **DailyCapManagementService** | Class library | Daily cap lookup/spend by campaign or provider ID | Dapper/MySQL `RRepDbJobs` | **No consumer found anywhere in this folder** — likely legacy/orphaned; Plutus/PlutusWorker implement their own separate cap logic instead |
| **ClickExportService** | Windows Service + Quartz | Hourly intraday click CSV export to S3 (`clickcast`); 30-min replay job for failed exports; a scheduled `DataLakeNotificationJob` referenced but its code wasn't found in this tree | .NET Fx 4.8, Quartz 2.2.1, MySQL, S3, SQS `ClickExportReplayClickcast` | MySQL, S3, SQS |

## 4. Core End-to-End Flow (click → billing → reporting)

1. **WhistlePig/ingress** and ad-serving produce impressions/clicks → published to SQS ("Spark-finish" notifications).
2. **PlutusService** (and/or **PlutusWorkerService** — overlapping implementations) consumes these, validates against **budget/daily-cap/geo/event limits** (cap data from MySQL, campaign data via CampaignService), and writes **billable click** records (DynamoDB in the Worker path, MySQL cap/epoch tables in the Service path).
3. **CampaignService** reacts to cap-hit events by pausing/resuming campaigns (`activateProviderDailyCapsHit` endpoint) and talks to the external AdTech vendor via **AdTechCampaignManagerApiService** harness.
4. Performance/billing data lands in **OpenSearch ("Pluto" index)** and is served read-only via **PlutoApiService**.
5. **HermesApiService** validates clicks, computes provider performance, and generates on-demand CSV reports (via an Akka actor) uploaded to S3 and announced over SNS.
6. **ContractManagementApiService (+v2 lib)** tracks contract budgets/network credits/arbitrage discounts that gate how much spend is allowed per provider/contract.
7. **ClickExportService** independently exports intraday click data to S3 on a schedule (hourly + 30-min replay) for downstream/warehouse consumption.
8. **WorkflowService** runs in parallel, using AWS SWF to distribute job postings to 9 external vendor partners — distribution is decoupled from the click/billing pipeline above.

## 5. Shared Infrastructure Patterns

- **Deployment:** Nearly every service deploys via its own `-Cf` CloudFormation template to **classic EC2 Auto Scaling Group + Classic ELB** (not ECS/Fargate, not RDS — data stores are external MySQL/OpenSearch/DynamoDB reached by connection string/endpoint config). CloudWatch alarms + scaling policies are standard per service.
- **Config pattern:** `Web.config`/`app.config` + per-environment transform files (`.Dev.config`, `.QA.config`, `.Production.config`) — environment-specific values (bucket names, region, env name) are swapped; **production transforms strip AWS credentials that are present in base/dev configs** (see Risks).
- **Data stores in use across the suite:** MySQL (primary OLTP — campaigns, contracts, caps, credits), DynamoDB (billable clicks, process tracking), Elasticsearch/OpenSearch "Pluto" index (performance/reporting), Memcached (local caching), S3 (logs, CSV exports, reports), SQS/SNS (click/replay pipelines, report notifications), AWS SWF (vendor distribution workflows).
- **No shared DI container / no microservice service-mesh** — controllers typically `new` up repositories/services directly; cross-service calls are hand-rolled `HttpClient` "harness" wrapper classes (e.g., `AdTechCampaignManagerServiceHarness`), not a generated client or service registry.

## 6. Known Risks / Tech Debt (flag in reviews)

1. **Plaintext AWS credential-shaped values checked into base `Web.config`/`App.config`** across most services (CampaignService, HermesApiService, PlutoApiService, PlutusService, WhistlePigService, WorkflowService, ContractManagementApiService, ClickExportService). Production transforms remove them but they exist in source control — rotate and purge from history if not already done.
2. **PlutusService vs PlutusWorkerService overlap**: both appear to process the same Spark-finish/replay SQS messages and pricing logic with separate implementations. Confirm which is authoritative in production, and that queue names don't collide (risk of duplicate/competing processing).
3. **DailyCapManagementService looks orphaned** — no reference found anywhere in the Services folder; Plutus/PlutusWorker reimplement cap logic separately. Verify before assuming it's dead code (could be referenced outside this folder).
4. **ContractManagementService v1 vs v2**: API only wires to v2; v1 remains in the tree with its own tests and no known caller inside this folder — confirm whether anything external still depends on it before considering removal.
5. **Wildcard/permissive CORS** on HermesApiService and PlutoApiService.
6. **PlutoApiService exposes a raw Elasticsearch query endpoint** (`perf/rawquery`, v3 equivalent) — potential injection/abuse surface, should be access-controlled.
7. **CloudFormation templates for several services (CampaignService, WorkflowService) allow public RDP (3389) ingress from `0.0.0.0/0`** — security hardening candidate.
8. **WhistlePigService has two schedule files with conflicting cadences** (1 hour vs 30 minutes) — confirm which `scheduleFileName` is actually active in each environment.
9. **WorkflowService retry backoff bug**: `100 * (2 ^ consecutiveErrors)` — confirmed as bitwise XOR, not exponentiation, in source; retry delay math is likely wrong.
10. **ClickExportService's `DataLakeNotificationJob`** is referenced in the Quartz schedule but its implementation wasn't located in this tree — verify it isn't a broken/missing scheduled job in production.
11. Legacy V1 XML/API routes remain live alongside V2 in CampaignService and ContractManagementApiService — dual-maintenance burden and potential behavior drift between versions.

## 7. Quick Answers to Common Questions

**Q: What happens when a campaign hits its daily budget cap?**
A: Cap/spend validation happens in PlutusService/PlutusWorkerService against MySQL cap data; when exceeded, CampaignService's pause flow is triggered and the external AdTech vendor is notified via the AdTechCampaignManagerApiService harness to change campaign status.

**Q: Where do click billing numbers ultimately get reported from?**
A: Validated billable clicks are stored in DynamoDB/MySQL and indexed into the OpenSearch "Pluto" index; PlutoApiService serves read/reporting queries, and HermesApiService generates on-demand CSV performance reports pushed to S3/SNS.

**Q: How do job postings actually reach external job boards/vendors?**
A: Via WorkflowService, which runs AWS SWF-based decision/activity workers per vendor (9 vendors supported) — this is a separate pipeline from the click/billing flow.

**Q: If we need to change contract/budget logic, which project do we touch?**
A: ContractManagementService.v2 (the actively-referenced library) plus ContractManagementApiService's `v2` controllers. v1 library is legacy and not wired to the current API.

**Q: Is there a single source of truth for "performance data"?**
A: Effectively yes — the OpenSearch "Pluto" index, written by Plutus/PlutusWorker and read by PlutoApiService, HermesApiService, and ContractManagementService.v2's Pluto facades.

**Q: Does this suite talk to the SSET/Java tracking pipeline (monster-next repos)?**
A: No code-level integration was found. They are separate stacks addressing different concerns (job-ad billing/distribution here vs. site event tracking there).

## 8. Where to Look for Specifics

- Campaign lifecycle/API routes → `CampaignService\Controllers\V2\CampaignController.cs`
- Click billing/validation core logic → `PlutusService\Monster.JobAds.Plutus\PlutusJob.cs`, `PlutusWorkerService\Monster.JobAds.PlutusWorker\PlutusJob.cs`
- Performance read API → `PlutoApiService\Controllers\CampaignPerformanceController.cs`
- Reporting/Akka actor → `HermesApiService\Actors\ReportsActor.cs`
- Vendor distribution workers → `WorkflowService\Components\WorkflowProcessing\WorkflowProcessor.cs` + vendor subclasses
- Contract/budget business logic (current) → `ContractManagementService.v2\Service\*`, `Facades\*`, `Validator\*`
- Scheduled job definitions → each service's `QuartzSchedule.xml`
- AWS deployment topology → each service's `*-Cf\*.template`
