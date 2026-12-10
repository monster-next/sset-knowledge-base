# Perforce .NET JobAds services around the billing engine – deep dive

Root: `C:\Users\jinendra.jain\Desktop\perforce-code-2\.NET\Monster\Apps\JobAds` (abbrev. `JA\`). Read-only, verified in code. PlutusWorkerService internals intentionally excluded. Hermes = this Perforce copy (active).
Owner tag in all CF templates inspected: `falcon@monster.com` (TagOwnerEmail default). Lambdas are .NET 8 or Node 20, packaged via `JA\AWS\Lambda\<Name>\cloudformation.template` + `*.cfproj`; services are .NET Framework 4.x Web API on IIS/EC2 behind classic ELB (`JA\AWS\...-Cf\*.template` / `Services\<Svc>-Cf`).

> Note: "owners" come from CF tag defaults only (a team mailbox); no per-service human owner is encoded in code.

## 1. Relevance to SSET → Kosmos → Plutus → billing

| Component | Relevance | Why |
|---|---|---|
| PlutoApiService V3 + `perf/*` | **Core (read side of billing)** | Reads Plutus OpenSearch indices (V3 = new "pluto-worker" domain written by PlutusWorker); gives spend/clicks/snitch used for budget, caps, billing validation |
| ContractManagementService(.v2) + ApiService | **Core** | Contracts, monthly budgets, provider cap config, network credits, rollover; `AvailableBudget` called from PlutoApi |
| CampaignService | **Core** | Campaign/daily-cap state in MySQL `dbjobs`; snitch-driven cap realisation; replays jobs into Borg (job-ad serving) |
| ApplyDailyCaps, MonthlyBudgetRollover lambdas | Core (schedulers) | Trigger pacing/daily-cap + monthly rollover |
| PlutusLimitFileSizeGen, PlutusReplayMonitor, PlutusReplayCompleteNotifier | **Core ops for Plutus ES** | Size-limit file for Plutus + archive of replayed day |
| PPCCostFileValidator | Billing validation | Compares Pluto billable clicks vs DynamoDB `billableclicks` |
| HermesApiService | Billing validation/reporting | Click comparison per vendor vs Pluto; not in the write path |
| ClickExportService + Components\ClickExport | Billing-adjacent | Vendor PPC reports, data-lake exports of billable clicks and PFP entity events from DynamoDB |
| DailyCapManagementService | Library only | Read-replica cap/spend queries; used by `Components\DataIngress` |
| PPCExchangeRateRetriever | Billing-adjacent | Loads FX rates into `dbjobs.CurrencyExchangeRates` |
| TesseractJobReplayRecovery, CampaignSyncCpcCleanup, AvengersJobCampaignMaintenance, AvengersJobCampaignEmptyFeedBased | Campaign hygiene; **not** in billing path | Call CampaignService maintenance endpoints (CPC sync/replay recovery/status) |
| ClickcastFileWatcher, PartnerTrackingApi, LeadGenWebAdminCloudApi | **Unrelated** | Clickcast file trigger, partner tracking, apply templates |
| `InternalTools\PlutoLogArchiver`, `PlutoTheSheep` | Not examined in depth (tools) | |

Caveat: no code in these services references SSET directly (not grepped exhaustively for "SSET"); the link is via Kosmos/Plutus data (ES index docs + MySQL campaign/contract state).

## 2. Overall architecture

```mermaid
flowchart LR
  subgraph Producers
    PW[PlutusWorkerService<br/>(other agent)] -->|writes docs| OSN[(OpenSearch pluto-worker v1<br/>alias es-pluto-index-read)]
    LEG[Legacy Plutus] --> OSL[(OpenSearch pluto-v5 legacy)]
  end
  OSN --> PAPI[PlutoApiService]
  OSL --> PAPI
  PAPI -->|/perf, snitch| CAMP[CampaignService]
  PAPI -->|/perf| CMV2[ContractManagementService.v2]
  PAPI -->|/perf| HER[HermesApiService]
  PAPI -->|/perf/provider/day| PPCV[[PPCCostFileValidator λ]]
  CMS[ContractManagementApiService] -->|AvailableBudget| PAPI
  CMS --> DBJ[(MySQL dbjobs)]
  CAMP --> DBJ
  CAMP -->|CAMPAIGN_REPLAY cmd| BORG[Borg/BGW JobAdWS]
  CAMP -->|events| DLQ[(SQS DataLake notif)]
  DLQ --> CE[ClickExportService]
  CE --> DDB[(DynamoDB billableclicks)]
  PPCV --> DDB
  subgraph Schedulers
    L1[ApplyDailyCaps] --> CAMP
    L2[MonthlyBudgetRollover] --> CMS
    L3[CampaignMaintenance / EmptyFeed / CpcCleanup / TesseractReplayRecovery] --> CAMP
    L4[PlutusLimitFileSizeGen] --> PAPI
    L5[PlutusReplayCompleteNotifier] --> Q[(SQS plutus-replaycomplete)]
    Q --> L6[PlutusReplayMonitor] -->|POST pluto/archive/day| PAPI
  end
  PAPI -->|S3 limits, archive| S3[(S3 monster-jobads)]
```

## 3. PlutoApiService (`JA\Services\PlutoApiService`)

**Purpose**: read/aggregate API over Plutus OpenSearch indices (spend, clicks, snitch), plus size-limit generation, ES day archive, provider available budget.
**Hosting**: IIS/EC2 ASG + classic ELB; CF `PlutoApiService-Cf\Monster.JobAds.Services.PlutoApiService.template`; heartbeat `api/heartbeat`; resolved by name `ELB-PlutoAPI` (Resource Locator) or ELB name containing `PlutoApi` (limit lambda).

### Endpoints (V1 root; V3 = identical set under `v3/`)
| Route | Purpose |
|---|---|
| `perf/campaign|job|provider|contract/...` (+date range, bycpc, byday, v2, POST multi-provider) | spend/click aggregates |
| `perf/provider/{code}/{day}` | used by PPCCostFileValidator (`billableclicks`) |
| `perf/snitch/{from}/{to}` | per-day/campaign/provider snitch reasons |
| `perf/rawquery` | raw ES query |
| `duration/perf/...`, `jpw/perf/...` | alternate indices (`es-duration-index-read`, `es-jpw-index-read`) |
| `limits/stored/{day}`, `limits/flushed/{day}` | compute (and persist to S3) Plutus doc-count limits |
| `pluto/archive/{day}` POST | archive a day's docs to S3 |
| `cache` DELETE | clear ElastiCache |
| `provider/{code}/AvailableBudget` | calls ContractManagementService `GetAvailableBudgetForProviderByProviderCode`, returns `RemainingBudget` |

V1 → `isNewPlutus=false` → legacy domain (`OsPlutoIndexUrl`); V3 → `isNewPlutus=true` → `EsPlutoWorkerIndexUrl` (pluto-worker). ElastiCache: `plutusservicecache` / `plutusworkercache`, TTL 12h. Auth: SigV4 via OpenSearch.Client; Polly retry (`EsMaxRetryAttempt`=3); scroll 30s.

### Data stores
- OpenSearch aliases `es-pluto-index-read` (template `AWS\ElasticSearch\PlutoIndex\pluto-index-template.json`, pattern `*pluto-index*`, type `pluto`).

| Field | Type |
|---|---|
| postingid, providercode | not_analyzed string |
| campaignid, contractid | long |
| day | date yyyy-MM-dd |
| cpc, spend, overage | float |
| billableclicks, nonbillableclicks | int |
| modifieddate | date MM/dd/yyyy hh:mm:ss a |
| snitch (nested) | snitchreasons[], snitchepoch, snitchrecordedtime |

  (`nonbillablespend` is aggregated by queries but absent from template/C# class.)
- S3 `monster-jobads/ESQueries/PlutoAPI/*.json` (~55 query templates, local `AWS\S3\ESQueries\PlutoAPI`), placeholders `{size} {providerCode} {fromDate} {toDate} $day$`; limits and archives under `monster-jobads/es-pluto/...`.

### Logic
- **Budget/perf**: filter providercode+day range; sum(spend), billable/nonbillable clicks, overage, nonbillablespend.
- **Snitch** (`SnitchRepository`): per-day query, fixed size 10000, nested day→campaign→provider→snitch aggs. `SnitchPerformance.MapAggregationBucketToModel` takes only first day/provider bucket → multi-provider campaigns truncated; possible null deref when buckets empty.
- **Limits** (`PlutusLimitRepository`): 7 aggregations (providers, contracts/provider, campaigns/provider, postings/provider, cpc/provider, postings/campaign, cpc/campaign); if today's count > stored limit, boosts (+100% <1000, +10% <100k, else +1%), saves to S3.
- **Archive** (`ArchiveRepository`): pages docs (max 10000; `PlutoLogsPerFileCount`=500) to `es-pluto/archive/yyyy=/mm=/dd=`; optional `EnableEsDataComparison`.

### Callers
CampaignService (`PlutoApiHarness`, snitches), CommandCenter, ContractManagementService.v2 `MonthlyBudgetPerformanceProvider`, HermesApiService `ProviderRepository`, lambdas (PlutusLimitFileSizeGen, PlutusReplayMonitor, PPCCostFileValidator).
Note: `PlutoApiHarness` does not use `/v3` paths (uses legacy + `duration/perf` for `isMnext`) – so harness consumers see the legacy index unless V3 is called directly.

### Config / risks
- Web.config keys: EnvType, ReadIndex, ElasticSearchUrl, Os*/Es* URLs, cache cluster ids; transforms Dev/QA/Production.
- **Hard-coded AWS access key/secret in Web.config (also CampaignService)** – security risk (not reproduced).
- Snitch truncation, fixed size 10000, ES `nonbillablespend` mapping gap, V1/V3 duplication, V1 vs V3 index divergence.

## 4. CampaignService (`JA\Services\CampaignService`)

**Purpose**: CRUD + state of campaigns, daily caps, contracts-campaign links, targeting; schedules maintenance jobs; triggers job replay to Borg.
**Stack**: Web API, Dapper → MySQL `dbjobs` (`DbTypes.DbJobs`, TLS); CF `CampaignService-Cf`; resolved as `ELB-JobAdsCpg`.

### Endpoints
| Area | Routes |
|---|---|
| V1 | `api/campaign/...` legacy; `api/campaigns/{providerId}/activateProviderDailyCaps` |
| V2 CRUD | `api/v2/...` campaigns, campaignByList, CampaignWithPerformance, campaignperformance, DailyCapsInformation, targeting criteria, `campaigns/{id}/campaignstatus` PUT, `campaigns/dailycap` PUT, `campaigns/{providerId}/dailycap`, `UpdateForContractRealized` POST, statusduration |
| V2 scheduling (lambda targets) | `campaign/scheduling/maintenance`, `campaign/scheduling/syncCampaignsCpcs`, `campaign/scheduling/campaignsEmptyFeedBased`, `campaigns/scheduling/applyDailyCaps/{asOfDate}`, `campaigns/scheduling` POST |
| Replay | `provider/replayJob/{code}`, `provider/replayPendingQueueProvider`, `provider/pendingReplayQueue`, `sqs/sendToPendingQueue`, `sqs/getPendingQueue` |

### Data
Stored procs: `p_Campaigns_ins_v3/upd_v3/sel_*`, `p_Campaigns_upd_CampaignStatusID|BudgetRealizedDate_v2|BudgetRealizedMode|JobClickLimit`, `p_CampaignContract_*`, `p_ActiveCampaignContracts_sel_All`, `p_DailyCaps_*`, `p_FutureDailyCaps_*`, `p_DailyCapsLog_Percentage_sel_by_CampaignID`, `p_DailyCapsPerformance_sel_By_CampaignId`, `p_JobCampaigns_*`, `p_CampaignStaticJobs_*`, `p_CampaignTargetingCriteria_*`, `p_CampaignJobExclusions_*`, `p_CampaignsHistory_*`, `p_Campaigns_sel_Paused*` (DailyCaps/MonthlyBudgetCaps/ProviderDailyCaps), `p_Campaigns_sel_ActiveOfExpiredContracts`, `p_FeedCampaigns_sel_ActiveEmpty`, `p_Providers_*`. SQS `monster-jobads-{env}-jobadscpg-Pending-Replay`; data-lake notification SQS.

### Billing-relevant logic (`Components\Repositories\CampaignRepository*.cs`)
- `SetCampaignDataForCapsRealized`: fetches today's snitches from PlutoApi; if campaign snitch `TotalCampaignDailyCapsMet`>0 and spend ≥ `CurrentDailyCap` → campaign cap realised; provider `TotalProviderDailyCapsMet` and spend ≥ provider cap → provider cap realised; `TotalMonthlyBudgetCapReached` and budget type Capped and spend ≥ cap → provider cap realised. (Snitch is the trigger; spend double-checked.)
- `RunDailyCapsJob(asOfDay)`: first `PacingMaintanenceJob`, then moves `FutureDailyCaps` for the date into `DailyCaps` (+ data-lake event for provider caps) and clones scheduled caps for next week.
- `PacingMaintanenceJob`: for providers with `MonthlyBudgetManaged` and `ProviderCapLimitType==Pacing`, rate = (Amount + Rollover − ActualSpend) / pacingDaysRemaining (rounded 4dp; 0 remaining → disabled value) → written as provider daily cap. Uses ContractManagementApi harness (chunked, retried).
- CPC mismatch sync: compares Kosmos (Corvids) CPCs vs DB vs Borg and triggers replay.
- Replay (`ReplayService`, replayers Light/Full/Job/NotifyConsumer): POST `JobAdsReplayCommand` (`CAMPAIGN_REPLAY`) to JobAdWS `/api/commands/`; duplicates deleted & retried (3x).
- Plutus cache invalidation via `PlutusCache.Current`.

### Risks
Hard-coded AWS keys in Web.config; jobs run synchronously in request (lambda timeout 120s vs harness 15 min); exceptions in `RunDailyCapsJob` are swallowed/logged (lambda sees 200); depends on Pluto snitch parsing truncation.

## 5. ContractManagementService (v1), v2, and ContractManagementApiService

- `Services\ContractManagementService` (v1): DAL `ContractManagementRepository`, `NetworkCreditRepository`; models Contract, ContractsQueue, CampaignOverspent, NetworkCredit.
- `Services\ContractManagementService.v2`: `MonthlyBudgetService`, `ContractManagementService`, `NetworkCreditService`; DAL `PlutoRepository`/`CachedPlutoRepository` (PlutoApi harness), `ContractRepository`, `MonthlyBudgetRepository`; facades `MonthlyBudgetPerformanceProvider` (PlutoApi `GetProviderPerfWithinDateRange`) and `MonthlyBudgetContractDataProvider`; models ProviderMonthlyBudget, Rollover, Snitch, Pluto, ProviderPaymentAffidavit.
- `Services\ContractManagementApiService`: the hosted Web API (ELB `ELB-ContractManagementAPI`, CF `ContractManagementApiService-Cf`, cache `AWS\elasticache\ContractManagementCache`).

| Controller | Routes |
|---|---|
| `api/contracts` | `{id}`, `{id}/performance/{from}/{to}`, CRUD, `providers/{id}` (+count, unexpired, `{day}`, `budget/{day}`), `providers/{code}/budget/{day}`, `providers/budget/{day}`, `providers/spendingqueue/{day}`, `providers/{id}/modifiedFrom/{date}`, `{id}/setrealizedate`, `clearCache` |
| `api/monthlybudgets` | by provider/date range, `perf/...`, `generate/{code}`, `performance/{code}`, `providers/{id}/inflate`, `providers/{code}/pacing`, **`rollover/{fromDate}`** (rollover job), `providers/{id}/rolloverFrom/{date}` |
| `api/providers` | list/get/by code/history, arbitrage discounts, cache |
| `api/v2/providers/{id}/monthlybudgets` (+`/settings`) | v2 monthly budgets |
| `api/heartbeat` | |

**Data (stored procs, dbjobs)**: `p_Contracts_*` (ins/upd/del/search/sel_by_ContractID|Provider|ProviderIDs|ProviderCodes/upd_BudgetRealizedDate), `p_ContractsHistory_sel_ContractChanged`, `p_CampaignContracts_sel_by_ProviderCodes_Date`, `p_Campaigns_sel_overspent_by_provider(s)`, `p_ContractBudgetRealizedLog_sel_Contracts_BudgetSpent`, `p_MonthlyBudget_ins_upd|del|sel_by_ProviderCodes`, `p_MonthlyBudgetHistory_sel_RolloverAmount_by_BudgetDate`, `p_ProviderMonthlyBudget_ins_upd|sel`, `p_networkcredits_sel_by_contract`, `p_Providers_sel_All_by_ProviderCode`.
**Billing tie**: contract budget = what Plutus spend is checked against (`budget/{day}`, `AvailableBudget`); monthly budget amount + rollover − Pluto actual spend feeds pacing (CampaignService) and cap snitches. Trigger: AvengersJobApplyMonthlyBudgetRollover λ → `ExecuteMonthlyBudgetRolloverJob`.
**Callers**: CampaignService (`ContractManagementApiServiceHarness`), PlutoApiService, lambdas (PPCCostFileValidator `/api/providers`), CommandCenter.
**Risks**: caches (`clearCache`); v1/v2 overlap; spend sourced from Pluto (inherits Pluto index issues).

## 6. DailyCapManagementService (`JA\Services\DailyCapManagementService`)
Library only (no host). `DailyCapService` → `DailyCapRepository` using read replica (`DbTypes.RRepDbJobs`, timeout 1800s): procs `p_DailyCaps_sel_by_ReferenceIds` (criteria `campaignid`/`providerid`, start interval) and `p_DailyCapsLog_spend_by_ReferenceIds`. Consumed by `Components\DataIngress` (csproj reference). Not in the Plutus billing path; note cap *application* lives in CampaignService.

## 7. ClickExportService (`JA\Services\ClickExportService`, `JA\Components\ClickExport`)
Windows service + Quartz (`QuartzSchedule.xml`); CF `ClickExportService-Cf\cloudformation.template`; configs `app.{Dev,QA,Production}.config`.
| Job | Schedule |
|---|---|
| `ClickcastReportReplayJob` | every 30 min |
| `ClickcastReportJob` | hourly |
| `DataLakeNotificationJob` | every minute |
Components: vendor report/reconciliation/replay jobs (Amazon, Clickcast, Hireclix, Joveo, Recruitics, UnCommon, CapitalMarket, LogicMelon, WrightMedia – only the Clickcast ones are scheduled in this XML); `DataLake\ExportBillableEventsJob` (reads DynamoDB `billableclicks` by action date via `BillableClicksStreamingStoreClient`), `ExportPFPEntityEventsJob` + processors (Campaign, Contract, DailyCap, MonthlyBudget, MonthlyCap, Provider) consuming the data-lake notification SQS produced by CampaignService/ContractManagement. Downstream: data lake/analytics and vendor reports. Billing tie: billable-click export (not Plutus ES). Risk: other vendor jobs not scheduled here (verify elsewhere).

## 8. HermesApiService (`JA\Services\HermesApiService`)
**Purpose**: click validation & vendor reporting – compares ADA (click event ES via `reporting/jobperf/esquery?...`) and Pluto aggregates per provider/vendor.
| Route | Purpose |
|---|---|
| `validateclicks/{providerCode}/{from}/{to}` | click count comparison (max 30 days, to < today; `isMnext`) |
| `perf/provider/{vendor}/allclicks|noneligible|affiliates|clicksandapplies/...` | per-vendor event pulls |
| `api/reports/{epochStart}/{epochEnd}`, `{from}/{to}`, `inprocess` | async report generation (`ReportsActor`, `CreateReportCommand`, `ReportStatus`) |
| `api/heartbeat` | |
Stores: `AdaStore` (HTTP to ADA ES), `MySqlStore` (procs `p_JobsInCampaignVersions_sel_by_ProviderID[_CampaignID]`, `p_JobAds_sel_by_ProviderID_JobAdRefCode`, dbjobs), `PlutoStore` (PlutoApi). Config: `ReadIndex=es-pluto-index-read`, `ElasticSearchUrl`, `GFServicesDomainName`, `PpcReportTopicArn` (SNS). Read-only/reconciliation; not in write path. Risk: Web.config contains hard-coded env hosts/keys (dev); CORS `*`.

## 9. Lambdas

| Lambda | Runtime / handler | Trigger | Does | Calls / stores |
|---|---|---|---|---|
| **ApplyDailyCaps** | dotnet8 `ApplyDailyCaps::ApplyDailyCaps.Function::Run` | cron `5 0 * * *` (daily 00:05 UTC) | parses event time → `GET CampaignService /api/v2/campaigns/scheduling/applyDailyCaps/{yyyy-MM-dd}` | → pacing + future daily caps |
| **AvengersJobApplyMonthlyBudgetRollover** | dotnet8 `...Function::Run` | cron `0 3 1 * *` (1st, 03:00) | `ContractManagementServiceHarness.ExecuteMonthlyBudgetRolloverJob(UtcNow)` | → `api/monthlybudgets/rollover/{date}` |
| **AvengersJobCampaignMaintenance** | dotnet8 | cron `35 0 * * *` | `GET /api/v2/campaign/scheduling/maintenance` (result status ignored) | CampaignService |
| **AvengersJobCampaignEmptyFeedBased** | dotnet8 | cron `0 4 * * *` | `GET .../campaignsEmptyFeedBased` | CampaignService |
| **CampaignSyncCpcCleanup** | dotnet8 `...RunCampaignSyncCpcCleanup::CleanupAllCampaignsJobsCpcs` | cron every 30 min | `GET .../campaign/scheduling/syncCampaignsCpcs` | CampaignService → Kosmos/Borg CPC compare+replay |
| **TesseractJobReplayRecovery** | dotnet8 `JobReplayRecoveryFunction::RunReplayRecovery` | cron every 15 min | `GET /api/v2/provider/replayPendingQueueProvider` (15 min HTTP timeout) | drains Pending-Replay SQS |
| **PlutusLimitFileSizeGen** | dotnet8 `PlutusLambdaSizeLimit::GeneratePlutusSizeLimitsAsync` | cron `1/15 * * * *` | finds ELB containing "PlutoApi" via `DescribeLoadBalancers`, `GET http://<dns>/limits/flushed/{today UTC}` | Plutus size-limit S3 file |
| **PlutusReplayCompleteNotifier** | nodejs20 `index.handler` | cron `20 2,4 * * *` | sends `{ReplayedDay=yesterday, ScheduledToRunTs=now, RetryCount=3}` to SQS `monster-jobads-{EnvName}-plutus-replaycomplete` | SQS |
| **PlutusReplayMonitor** (`avengers-sqs-plutusReplayMonitor`) | dotnet8 `Function::Run` | cron `1/15 * * * *` | `PlutoLogArchiveEngine`: reads that SQS; for due messages `POST ELB-PlutoAPI /pluto/archive/{day}`; on failure resubmits (+20 min, RetryCount-1); aborts and fails after retries exhausted | Pluto archive to S3 |
| **PPCCostFileValidator** | nodejs20, 900s/512MB | cron `0/15 3-4 * * *` | per contracted provider (from `ELB-ContractManagementAPI /api/providers`) compares PlutoApi `perf/provider/{code}/{yesterday}` `billableclicks` vs DynamoDB `monster-jobads-{env}-billableclicks` (GSI `providerid-actiontimeutcepoch-index`); logs mismatch > `DeltaThreshold`; checkpoints in S3 `ppc_costfile_plutoapi_comparison/year=/month=/day=`; `MaxProviderPerRun`=100; `OverrideCurrentDate` env | S3, DynamoDB |
| **PPCExchangeRateRetriever** | nodejs20 | cron `0 3-4 2 * *` (2nd of month) | retrieves FX rates, calls `dbjobs.p_CurrencyExchangeRates_ins` (dup entries ignored) | MySQL (string-built SQL – injection-style risk but source is rate feed) |
| ClickcastFileWatcher / PartnerTrackingApi / LeadGenWebAdminCloudApi | node/dotnet | file/5-min/API | unrelated to billing | – |

Common: .NET lambdas use `Monster.JobAds.NetCore.Harnesses` (`CampaignServiceHarness`, `ContractManagementServiceHarness`) + Resource Locator (`GFServicesDomainName`); packaging `JA\AWS\Lambda\<Name>\cloudformation.template` (+ `LambdaS3Key`, EventBridge rule + permission); source `JA\Lambdas\<Name>`; shared models `Lambdas\Common`.

## 10. Daily timeline (UTC)
```mermaid
gantt
 dateFormat HH:mm
 axisFormat %H:%M
 section Daily
 ApplyDailyCaps :00:05, 5m
 CampaignMaintenance :00:35, 5m
 PlutusReplayCompleteNotifier :02:20, 5m
 MonthlyRollover (1st) :03:00, 5m
 PPCCostFileValidator (every 15m 03-04) :03:00, 60m
 EmptyFeedBased :04:00, 5m
 section Every 15/30 min
 PlutusLimitFileSizeGen/ReplayMonitor/Tesseract :00:00, 15m
```

## 11. Key risks / findings
1. Hard-coded AWS credentials in `Web.config` of PlutoApiService and CampaignService (do not reuse; rotate).
2. Snitch parsing only first day/provider bucket; fixed `size=10000`; possible null deref.
3. `nonbillablespend` queried but not in index template/model.
4. `PlutoApiHarness` bypasses `/v3` → consumers read legacy index unless changed; V1/V3 duplicated controllers.
5. Lambda success semantics: `ApplyDailyCaps` job swallows exceptions inside service; `CampaignMaintenance` ignores HTTP status; lambda timeouts 120s vs long jobs.
6. PlutusLimitFileSizeGen locates Pluto by `SingleOrDefault` over all ELB names containing "PlutoApi" (throws if >1).
7. PlutusReplayMonitor deletes SQS messages before archive retry; reliability depends on resubmit.
8. PPCCostFileValidator only logs mismatches (no alert), reconciles clicks count not spend.
9. Scope limitation: SSET references and Kosmos → Plutus write path not examined here; Hermes/ClickExport vendor jobs only partially traced.
