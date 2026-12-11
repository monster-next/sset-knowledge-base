# PlutusWorkerService – Billing Engine Deep Dive

Source root (read-only, verified in code): `perforce-code-2\.NET\Monster\Apps\JobAds\Services\PlutusWorkerService` (abbrev. `PWS\`). Project `Monster.JobAds.PlutusWorker` = `PW\`. Line numbers are approximate (`~`) where noted. Items not read are marked **NOT VERIFIED**.

## 1. Architecture & startup

- .NET Framework 4.8 **Windows Service** (`Monster.JobAds.Services.PlutusService`, deployed to `c:\Apps\Monster.JobAds.Services.PlutusWorkerService\`, WINDOWS_2019, private subnet; `.aws\aws.xml`). Logs: `c:\logs\PlutusWorkerService\app.log` / `error.log` (S3FileLogger).
- `PW\Program.cs:11-34`: console mode if `UserInteractive`, else `ServiceBase.Run`.
- `PW\PlutusWorkerService.cs:27-35`: `OnStart` → `PlutusAwsUtils.WaitForMetadata` (1 min sleep, 2 min max) → `Task.Run(new PlutusJob().ExecuteJob(token))`.
- **No DI container.** Wiring is by singletons (`.Current`/`.Instance`) and `new` in constructors (e.g. `PPCJobContextService.cs:57-72`).
- Legacy/unused: `Service1.cs`, `QuartzSchedule.xml` (cron each minute), `<quartz>` config, Quartz base class commented out (`PlutusJob.cs:16`).
- **Secret in source:** App.config (~l.48-49) has hardcoded AWS access/secret key (value intentionally NOT reproduced here). Dev/Production transforms strip them. Other keys: Environment=Dev, AWSRegion=us-east-1, ReleaseName=Cloud.2024.07.
- Packaging (`PlutusWorkerService-Cf\cloudformation.template`): ASG (rolling update batch 2, min in service 0) + LaunchTemplate + SG + IAM role (`s3:*` on `monster-jobads*`, read on `monster-avengers*` and `monster.blacklisted.ips.jobadds-*`, `es:*`, plus SQS/SNS/Dynamo perms – only partly inspected). **Target-tracking scaling on `AWS/SQS ApproximateNumberOfMessagesVisible` of queue `mwwnowcore{lower(EnvType)}-plutus-spark-frame-finish`** (l.534-560). No DynamoDB table/TTL definitions found in the template (grep for TableName/TimeToLive: none) → tables are created elsewhere (**NOT VERIFIED where**).

```mermaid
flowchart TD
  SVC[Windows Service OnStart] --> PJ[PlutusJob.ExecuteJob loop]
  PJ -->|ReceiveSingleMessage| SQS[(SQS plutus-spark-frame-finish)]
  PJ -->|claim| DDB[(DynamoDB process-tracker)]
  PJ --> PS[PlutusService.RunAsync]
  PS -->|JOB_DCPC| DCP[DCPJobProcessor]
  PS -->|PayPerClick| PPC[PPCJobProcessor]
  PS -->|Duration| DUR[DurationJobProcessor]
  PS -->|JPW| JPW[JPWJobProcessor]
  PPC & DCP & DUR & JPW --> CS[ClickService -> BidOptRawEfbEventsProvider -> ADA API]
  PPC & DCP & DUR & JPW --> CTX[Context services: ContractMgmt, MySQL, Corvids, Pluto ES/OS]
  PPC & DCP & DUR & JPW --> VAL[Validators]
  PPC & DCP & DUR & JPW --> PLOG[PlutoLogService -> OpenSearch pluto/jpw/duration indexes]
  PPC & DCP & DUR & JPW --> BCS[BillableClickService -> DynamoDB billableclicks]
  PPC --> CSP[CampaignServiceProxy HTTP] & SNS[(SNS DailyBudgetReached)]
```

## 2. Active vs dead code

- Compiled `ConfigurationRepository` = **`PW.Repositories\ConfigurationRepository.cs`** (ns `...PlutusWorker.Repositories`). `PW\Repository\ConfigurationRepository.cs` (ns `...Repository`) is **not compiled** (explicit `<Compile Include>` in csproj).
- Not compiled in PlutusWorker csproj (dead): `PlutusService.cs`, `.Loaders.cs`, `.Processors.cs`, `.Processors.Async.cs` (**legacy sync engine**), `Services\PlutusSQSService.cs`, `IpAddressService`, `ClickValidationFactory`, `ValidationServiceOverSeasIPs`, duplicated `Models\*`, `Enums\*`, `Exceptions\*`, several `Repository\*` interfaces/MySql repos, and in Repositories `PlutoRepositoryCached.cs` stub + `OpenSearch\PlutoJsonNetSerializer.cs`.
- Live Pluto cached repos are in `PW\Repository\`: `PlutoRepositoryCached`, `PlutoRepositoryDCPCached`, `PlutoRepositoryDurationCached`, `PlutoRepositoryJPWCached`, `BlackListedIPAddressRepository` (S3).
- Only `PlutusService.Async.cs` is the live service. `Utils\PlutusDynamoDbService` (providerid/actiondate, GSI `providerid-actiondate-index`) is an unused legacy tracker.
- `ContextServiceTests` (20) and `PlutusServiceTests` (14) likely test legacy/dead code (**NOT VERIFIED**).

## 3. Configuration (live copy `PW.Repositories\ConfigurationRepository.cs`)

Read through `AppConfigHelper.TryGetAppConfig(key)` with in-code default; `int.Parse/bool.Parse` throw on bad values.

**Booleans**

| Key | Default | Effect |
|---|---|---|
| PlutusReplayEnabled | true | read only by the unreferenced replay path |
| ContractBudgetValidationEnabled | false | loads contracts; also gates snitch realization of contracts |
| ProviderDailyCapValidationEnabled | false | loads provider daily caps |
| CampaignDailyCapValidationEnabled | false | loads campaign daily caps |
| ProviderMonthlyBudgeValidationEnabled | false | loads monthly caps |
| ProviderBillableCountriesValidationEnabled | false | |
| IsProviderCountryNullEqualToUS | true | null provider/origin country ⇒ US only billable |
| RealizationEnabled | false | gates `RealizeAsync` (ContractMgmt + CampaignService) |
| DedupProcess | false | read, **unused** |
| DedupClickApplyStartEnabled | false | ApplyStart-over-Click dedup |
| SendDailyBudgetReachedEventForPPCCampaigns / ...NextCampaigns | false / false | SNS gate |
| VerboseElasticsearchSave | false | DisableDirectStreaming |
| ImprClicksProviderLogs, ImpressionApplyStartEnabled | false | |
| ignore_overseas_clicks | false | legacy |
| StoreBillableClicksEnabled | false | gates DynamoDB billable-click storage |
| IsBillableClickAsync | true | |
| BillableClicksReplayEnabled | false | |
| MarkBlackListedIpClickNonBillable | false | **blacklist IPs only loaded if true** |
| BlackListIPCachingEnabled | false | |
| BlackListIPExpandCidrIPsEnabled | true | CIDR expand vs contains |
| BlackListIPLogingEnabled | false | |
| EnableRetryOnceForEmptyContractSpend | true | |
| EnableFlushAsPostProcess | true | |
| EnableExponentialBackoffRetry | true | Polly on ES |
| ForceGCAfterPlutusServiceRun | true | |
| IsLoadContractsAsync | false | |
| ImmediatelyDeleteNonPPCMessages | false | |

**Integers**: DedupTimeoutSecs 5; MaxProviderThreads 5; EsQueryResultSize 1000000; VisibilityTimeout 1800 (not used by extender); MaxReceiveTotalMessages 1000; MessageWaitTimeSeconds 5 (both overridden to 1/0 in PlutusJob); WebRequestTimeout 300000; WebRequestReadWriteTimeout 360000; MaxSendRequestRetries 3; SendRequestDelaySeconds 1; EsPlutoMigrationSaveSize 5000; EsPlutoBulkSaveSize 2000; BillableClicksProcessIntervalMinutes 30; BillableClicksProcessBeforeLastSuccessMinutes 60; BillableClicksMaxProviderThreads 5; AllowedBillableClicksProcessingMinutes 30; BillableClicksRepositoryParallelWriteRequests 4; BillableClicksRosettaRequestIntervalInHour 6; ProviderPerformanceRequestIntervalInMinute 30; BlackListIPCacheDurationMinutes 5; ContractManagementApiRetryDelayMiliseconds 500; ContractManagementApiChunkDelayMiliseconds 300; FlushBaseDelayMiliseconds 1000; ESMaxRetryAttempt 10; ExtraCacheMinutesPastMidnight 60; IPLocationEsQueryResultSize 20000; IPLocationDataIntervalMinutes 15; ProviderProcessTrackingMaxMinutes 10; ScrollSearchContextAliveSeconds 240; ScrollMaxRetry 3.

**Strings / names**

| Key | Default |
|---|---|
| AWSRegion | us-east-1 |
| EsPlutoIndexUrl / OsPlutoIndexUrl | es-pluto-index / os-pluto-index |
| EsPlutoReadIndex / JPWReadIndex / DurationReadIndex | es-pluto-index-read / es-jpw-index-read / es-duration-index-read |
| EsPlutoWriteIndexMask (+JPW/Duration) | es-pluto-index-{timestamp} / es-jpw-index-{timestamp} / es-duration-index-{timestamp}; `{timestamp}`=`MMyyyy` |
| EsPlutoType / EsPlutoIndexPipeline | pluto / es-pluto-index-pipeline |
| AdTechCampaignManagerDomain | "" |
| CampaignServicePath / CampaignUpdateEndPoint | api/v2/campaign/ / UpdateForContractRealized |
| BlackListBotIPfilesList | BlacklistedIpsEx.txt\|BlacklistedIps.txt |
| PlutusEndpointSqsName | `mwwnowcore{envType.ToLower()}-plutus-spark-frame-finish` |
| PlutusEndpointReplaySqsName | `mwwnowcore{envName}-plutus-spark-day-finish` |
| PlutusEndpointReplayCompleteSqsName | `monster-jobads-{envName}-plutus-replaycomplete` |
| PlutusBillableClicksDynamoDbTableName | `monster-jobads-{envName}-billableclicks` |
| ProcessTrackDynamoDbTableName | `monster-jobads-{envName}-plutusworker-process-tracker` |

Keys read elsewhere: `AdaDataChunkIncrementMinutes` (30, `AdaClicksProvider.cs:18,45-61`), `PlutusCampaignSNSTopicARN` (`PlutusCampaignSNSService.cs:20,30`), `AffiliateCpcOverrides` (`AffiliateCpcProvider.cs:8`; `affiliateId,FLAT|PCT,value;...` – FLAT replaces CPC, PCT multiplies; bad value ⇒ ArgumentException), `PlutusWorkerElastiCacheClusterName` (default cluster `plutusservicecache`), `Plutus_Caching_Accumulation_Period_Mins` (180) (`PlutusCacheSvc.cs`).

**Key operational trap:** validators are always registered but the flags only gate *data loading* (see §9). Production must turn on Contract/ProviderDailyCap/CampaignDailyCap/MonthlyBudge flags; `MarkBlackListedIpClickNonBillable` must be true for blacklist to do anything.

## 4. PlutusJob loop & SQS format

`PW\PlutusJob.cs`

```mermaid
sequenceDiagram
  participant Loop as ExecuteJob (96-118)
  participant SQS
  participant TR as TrackingRepository(DynamoDB)
  participant PS as PlutusService
  Loop->>SQS: ReceiveSingleMessage (WaitTimeSeconds=0, no delay)
  Loop->>TR: IsProviderAvailableToProcess(provider, day)
  alt not available
    Loop-->>SQS: nothing (reappears after visibility timeout)
  else claimed
    Loop->>PS: RunAsync(interval)   (parallel: visibility extender)
    PS-->>Loop: ok
    Loop->>TR: delete tracker row
    Loop->>SQS: delete message
  end
  Note over Loop: exception => logged only, message NOT deleted => infinite redelivery (no DLQ logic in code)
```

- **Message format** (`Utils\PlutusSQSService.cs`): SNS-wrapped; `JObject.Parse(body)["Message"]` inner JSON: `j_nxtpvc` (NextProviderCode), `day` (`yyyy-MM-dd`, `ParseExact`), `j_jpt` (JobAdPricingType name, `Enum.TryParse` ignore-case; invalid ⇒ Unknown=0), `j_costtype` (CostType). No handling for malformed body (NRE) or null provider.
- Interval (`PlutusJob.cs:120-173`): start = day; end = `UtcNow` if today else start+1d−1ms; StartInclusive=true, EndInclusive=false.
- MaxReceive/Wait config reads commented out → fixed at 1/0 (`:28-40`).
- `RunLongRunningPlutusLogic` (`:175-195`) loops days but passes same interval ⇒ runs once.
- `ExtendMessageVisibilityTimeoutAsync` (`:197-228`): `_visibilityTimeoutSeconds ?? 30 - 10` precedence bug; waits the *full* timeout before extending; uses queue attribute (default 30), not config 1800.
- Ctor swallows exceptions (log only); null tracking repo ⇒ InvalidOperationException. Loop: `OperationCanceledException` breaks; others logged and continue.
- Unknown pricing type ⇒ warning, return, **message still deleted** (silent drop).

## 5. Process tracking (DynamoDB)

`PW.Repositories\TrackingRepository.cs`; table `monster-jobads-{envName}-plutusworker-process-tracker`; hash `providernextcode`, range `actiondate` (string yyyy-MM-dd), attr `createddatetime` (`DateTime.UtcNow.ToString()`, culture-specific). No TTL attribute in code.

```mermaid
stateDiagram-v2
  [*] --> NoRow
  NoRow --> Claimed: unconditional SaveAsync (non-atomic) -> true
  Claimed --> Busy: row age < 10 min -> false
  Claimed --> Expired: age >= ProviderProcessTrackingMaxMinutes(10) or unparsable
  Expired --> NoRow: row deleted, returns FALSE (next poll re-claims)
  Claimed --> NoRow: job end (deleted, even on failure)
```

Semantics: advisory lease, **no conditional write** (two workers can both claim), **no renewal** (jobs >10 min can be duplicated), row removed in `finally`, so a failed job is immediately re-claimable.

## 6. Service flow

`PW\Services\PlutusService.Async.cs:57-100`: `GetJobProcessor`: CostType `JOB_DCPC` (case-insens.) ⇒ DCP (wins over pricing type); Duration ⇒ Duration; PayPerClick ⇒ PPC; JPW ⇒ JPW; else null. Then `_plutusCache.Enable()` → (replay ⇒ clear+disable cache) → `processor.Process(interval)` → `Enable()` → `GC.Collect` if configured.

**Replay: the SQS trigger is unreferenced, but the replay logic is live code.** `PlutusJob` builds the interval with an object initializer, so `PlutusClickInterval.Replay` (get-only, set only by a constructor `PlutusJob` does not use) and `BillableClickReplay` (settable, never assigned) are both false in the current flow. `PlutusSQSService.TryGetReplayTime` (the only reader of `BillableClicksReplayEnabled`) and the replay SQS names have no callers. The replay branches in `PlutusService`, `BaseJobProcessor`, `PPCJobProcessor` and `BillableClickService` (`Replay = interval.Replay || interval.BillableClickReplay`) are compiled and reachable if either flag is ever set, so they are not removable dead code. `ShouldSkipReplay` is never effective today. Note that stored non-billable/billable flips in `BillableClickService` happen on every run, not only on replay (see the flow below).

### Common per-processor skeleton (DCP/Duration/JPW; PPC adds steps)
1. `eventContextService.LoadContext` → `ClickService.FetchClicksByIntervalAsync`.
2. `TotalClicks == 0` ⇒ warn+return (log says "moving last click" but nothing moves).
3. Context `LoadContext`; blacklist `LoadContext` (no-op unless `MarkBlackListedIpClickNonBillable`).
4. `ProcessProviderClicksAsync(NextProviderCode, IntervalEndDate.Date)` – plain sequential `foreach` (ParallelOptions unused).
5. `HandlePostProcessFlushAsync` (drain FlushList → Pluto bulk).
6. `BillableClickService.ProcessProviderBillableClicksAsync`.

### BaseJobProcessor (`PW\Processors\BaseJobProcessor.cs`)
`ExecuteClickBillableValidation`: validators run in `Parallel.ForEach`; ContractId ⇒ last writer wins; SnitchReason ⇒ add + `SetOverage` (max wins); UnAccountable ⇒ `SetClickType(UnAccountable)`; `!Billable` ⇒ NonBillable + reason; exceptions aggregated into `AggregateException` after loop. Multiple reasons ⇒ priority (§8). If none match ⇒ `default` (0, undefined). `PlutusClickType`: UnAccountable=0, `Billabe`=1 (typo), NonBillable=2. Flush: `EnableFlushAsPostProcess` ⇒ enqueue in `FlushList`; PPC and JPW **hide** base members with private copies (smell).

### PPC (`PPCJobProcessor.cs` ~85-135, ~140-260)
Steps: fetch → contexts → `ProcessProviderClicksAsync` → post flush → `lastClick=MaxClickTimeUtc` → `GetProviderAsync` (if day < today UTC call `ContractManagement.GetProviderAsync(providerId, day)`) → billable-click storage → update MySQL latest-click epoch (try/catch log only).

Per click:
1. `!provider.BidOptimized` ⇒ `CPC = OriginalCPC`.
2. `CPC = affiliate override` (FLAT/PCT).
3. Currency ≠ USD ⇒ `GetCampaignExchangeRateInfoFromUSD` (SingleOrDefault by CampaignID, From="USD"); found ⇒ `CPC = round(CPC*rate,4)`, ExchangeRate=rate; **missing ⇒ error log + `continue` (click silently dropped: not stored, not counted)**.
4. `ApplyCPCArbitrageDiscount` (only if click has ArbitrageSource and provider `ProviderArbitrageDiscountEnabled`; per-source discount in (0,100] from `_providerArbitrageDiscounts`, else provider-level discount (0<d≤100, type Feed); `CPC*(1-d/100)`; sets ArbitrageType/Discount).
5. `ProviderBillableEventValidationService.BillableCheck`; if billable and provider event ≠ CPC: if `CPAS>0` then `CPASEnabledCPC=CPC; CPC=CPAS`, re-apply discount; else warn.
6. `ExecuteClickBillableValidation(click, validators, campaignFeedBased)`.
7. Billable but event check failed ⇒ NonBillable reason 11, `CPASEnabledCPC=CPC`.
8. Set IsBillable, ContractId, Overage, BillableRejectionReasonId, CurrencyCode on source click; `plutoService.AggregateClick`; collect snitches.
After loop: `HandleCaching`, `HandleFlushingAsync`, `HandleSnitchRealizationAsync`. All clicks (billable + non-billable) returned for DynamoDB diff.

### DCP (`DCPJobProcessor.cs`)
Validators: GeoLocation + BlackListIp **only** (cap validators commented out, `DCPValidationProvider.cs:34-37`). Missing `GetNextCampaign(CampaignNextId)` ⇒ warn + `continue` (click dropped). Sets currency/account/provider/exchange/tenant from campaign. `TriggerActionsBasedOnSnitchReason` commented out (`:162`): **no SNS, no campaign actions**. No MySQL epoch update, no ContractMgmt.

### Duration (`DurationJobProcessor.cs`)
Validators: NextCampaignDailyCap, NextCampaignLifetimeCap, BlackListIp. Missing campaign ⇒ skip. Snitch actions (`:156-211`): per campaign, `CampaignBudgetRealized` ⇒ `AdTechCampaignManager.CompleteAsFulfilled(campaignId, tenantId, accountId)` via blocking `Task.Run(...).GetAwaiter().GetResult()` and skip rest; else each `CampaignDailyCapReached` snitch ⇒ `DailyBudgetReached` SNS (gated by `SendDailyBudgetReachedEventForNextCampaigns`), once per click ⇒ duplicates.

### JPW (`JPWJobProcessor.cs`)
Validators: BlackListIp, JPWJobGeoLocation, NextCampaignDailyCap, NextCampaignLifetimeCap. Null source click ⇒ skip. **Missing/empty campaign ⇒ still aggregated and stored** (inconsistent with DCP/Duration, `:141-181`). Has `HandleCaching` (`:295-309`, cache until `UtcNow.Date+1d−10min`) and same snitch actions as Duration.

## 7. Click fetch: ClickService & BidOptRawEfbEventsProvider

- `ClickService.FetchClicksByIntervalAsync`: `BID_OPTIMIZED_ENABLED_DATE = UtcNow.Date − 4 months` (older start ⇒ ArgumentException; from>to ⇒ throws). Cost-type filter: `JOB_DCPC` ⇒ only DCPC clicks; else clicks with empty costType or ≠ JOB_DCPC. Combine into `_clicksByProvider` (lower-case keys), track `TotalClicks`, `MaxClickTimeUtc`. `DedupClickApplyStart` (ApplyStart beats Click for same `(ImpressionGroup, PostingId, epoch)`) only if flag on and provider key already present (practically never with single provider). `DedupProcess` unused; cache helpers dead.
- **ADA call** (`AdaApiHarness.cs:137`): `GET /perf/ppc/bidopt/efbevents/{nextProviderCode}/{fromEpoch}/{toEpoch}` (epoch seconds, documented *inclusive both ends*); `ThrowOnError=true`.
- **Chunking** (`BidOptRawEfbEventsProvider.cs ~113-160`): step `AdaDataChunkIncrementMinutes` (30). Per chunk cache key `BidOptRawEfbEventsProvider_Start_{s}_End_{e}_ProviderCode_{code}`; cached if count>0, TTL until `chunkStart.Date + 1d + 1h`, only when `IsClickCacheAllowed(start)` (= cache Enabled and start older than 120 min, `PlutusCacheSvc.cs`). `fromOption/toOption` computed but ignored ⇒ boundary events possibly fetched twice (dedup removes only if within 5s and same key; **unverified overlap**).
- **Dedup** (`GetParsedAdaClicksAsync ~38-85`): group by `(PostingId, ImpressionGroup, ClickType)`, keep first, drop later events within ±`DedupTimeoutSecs` (5s). Runs unconditionally.
- **Converter** (`BidAdaRawEfbEventToRaptorConverter`) skips event on: empty `j_nxtpvc`; empty `refcode` unless JPW or JOB_DCPC; empty `j_postingid`; `campaign_id<=0` and empty `campaign_next_id`; `utc_timestamp_epoch<=0`; undefined action. Warn only: empty useragent/ip/impression_group_id/`s_cc`/`a_affiliate_id`/`j_cntry` (warn path logs the wrong list). IPv4 port stripped; `cpc` float→decimal.
- **RaptorClick fields**: CampaignId, CampaignNextId, JobType, costType, AccountId, ProviderId, TenantId, PostingId, ImpressionGroup, IpAddressGroup, OriginalCPC, Overage, ExchangeRate, CurrencyCode, ContractId, BillableRejectionReasonId, IsBillable, JobTitle, JobCountryCode, ProviderCode, ProviderNextCode, ClickType (AdaEventType), CountryCode, AffiliateId, CPC, ClickTimeUtc, ClickTimeUtcEpoch, RefCode, UserAgent, EventDate, ArbitrageType/Source/Discount, EventID, JobNextID, CPASEnabledCPC. `CompareTo` NRE risk on null CampaignNextId; comparer returns 1 on equal to keep duplicates.
- **Latest click epoch (MySQL, `DbJobs`)** `MySqlPlutusLatestClickEpochRepository.cs`: procs `p_plutusworkerlatestclickepoch_sel_latest(parProviderCode, parPlutusServiceEpochTypeID)` (:76), `_upd` (:121), `_ins(..., out parPlutusLatestClickEpochID)` (:152). Types: 1=LatestProcessedClickEpochTime, 2=LatestProcessedBillableClickEpochTime. No row ⇒ local `DateTime.Today` ms. The "insert vs update" compare uses that same sentinel ⇒ effectively insert-if-absent. **It does not bound the click fetch** (full day re-fetched); informational except for billable-click start (`max(dayStart, latest−60min)`).

## 8. Validators (all in `PW\Services\Validators\`)

Interface `IClickValidationService.BillableCheck(RaptorClick, bool isFeedBasedProvider=false)` ⇒ `ValidationResult{Billable, NonBillableReason, SnitchReason, ContractId, overage}`.

**NonBillableReason codes** (`Models\NonBillableReason.cs`): 1 BlackListedIp · 2 CampaignBudgetReached · 3 CampaignDailyCapReached · 4 ContractRealized · 5 CampaignJobClickLimitReached · 6 MonthlyBudgetCapReached · 7 ProviderDailyCapReached · 8 OverSeasIP · 9 CampaignExpired · 10 CountryNotMatch · 11 ProviderBillableEventNotMatch · 12 CountryNullOrEmpty · 13 CampaignNotExists · 14 JobCountryAndClickCountryNotMatch.

**Priority when several fail** (`DetermineNonBillableReason`): BlackListedIp > CampaignExpired > CampaignNotExists > OverSeasIP > ProviderBillableEventNotMatch > CountryNullOrEmpty > CountryNotMatch > JobCountryAndClickCountryNotMatch > ContractRealized > MonthlyBudgetCapReached > ProviderDailyCapReached > CampaignBudgetReached > CampaignDailyCapReached > CampaignJobClickLimitReached.

**SnitchReason**: 1 CampaignBudgetRealized, 2 CampaignJobLimitReached, 3 ContractRealized, 4 ContractRollover, 5 CampaignDailyCapReached, 6 ProviderDailyCapReached, 7 MonthlyBudgetCapReached, 8 DrainedProvider. SnitchInfo: SnitchReason, ClickEpoch, PostingId, CampaignId, JobNextId, ContractId, CampaignNextId, CPC.

| Validator (file:lines) | Exact rule | Result |
|---|---|---|
| ProviderBillableCountries (:23-53) | empty click country ⇒ **12**. Billable if: all-null, provider billable-country list (trim/upper) contains click country, origin country matches, or (`IsProviderCountryNullEqualToUS` ∧ provider list null ∧ origin null ∧ click=="US"). Else **10** | |
| CampaignBudget (:25-70) | campaign null ⇒ **13**; `ExpiredOn < ClickTime` ⇒ **9**; feed-based or Budget null ⇒ billable; `Budget < initialSpend` ⇒ **2**; `spend=initial+live`; `Budget<=spend` ⇒ **2**; `Budget<=spend+CPC` ⇒ billable + snitch CampaignBudgetRealized, overage=spend+CPC−Budget | |
| JobClickLimit (:17-52) | feed ⇒ billable; campaign null ⇒ 13; limit null ⇒ billable; `old`=ES clicks, `new`=live, total=old+new; `Limit<old` ⇒ **5**; `Limit==total+1` ⇒ billable + snitch CampaignJobLimitReached; `Limit>total+1` ⇒ billable; else **5** | |
| ContractBudget (:21-116) | `providerBudget=vault.AvailableBudget`; 0 ⇒ **4** + snitch DrainedProvider; no contracts for campaign ⇒ **4** + snitch ContractRealized; head of queue: RemainingBudget 0 ⇒ dequeue/recurse; `remaining=initialRemaining−liveSpend−CPC`>0 ⇒ billable w/ ContractId; else overage=spend+CPC−initialRemaining, `Rollover()`, billable + snitch ContractRollover (more contracts) or ContractRealized (last) | |
| CampaignDailyCap (:18-38) | cap (MySQL) null ⇒ billable; `cap<=spend` ⇒ **3**; `cap<=spend+CPC` ⇒ billable + snitch CampaignDailyCapReached. (log says "Provider Daily Cap" – copy-paste) | |
| MonthlyBudget (`MontlyBudgetValidationService.cs:22-64`) | no cap for click's month ⇒ billable; Type Goal ⇒ billable; `available=Amount+Rollover`; `spent=live+ES month (spend−overage)`; `available<=spent` ⇒ **6**; `available<=spent+CPC` ⇒ billable + snitch MonthlyBudgetCapReached w/ overage | |
| ProviderDailyCap (:20-40) | registered only if cap exists at load; `round(cap,4)<=round(spend,4)` ⇒ **7**; `<= spend+CPC` ⇒ billable + snitch ProviderDailyCapReached | |
| BlackListIp (:26-46) | click `IpAddressGroup` in blacklist ⇒ **1** (no-op unless `MarkBlackListedIpClickNonBillable`) | |
| ProviderBillableEvent (:19-32) | provider event CPC ⇒ billable; else click `ClickType` name == provider event (ci) else **11**. Called separately by PPC, not in list | |
| JPWJobGeoLocation (:18-38) | feed ⇒ billable; null/empty job or click country ⇒ **14**; equal (lower) ⇒ billable else **14** | |
| NextCampaignDailyCap (:20-42) | cap "DAILY" from Corvids `Cap.CapValues` null ⇒ billable; `cap<=dailySpend` ⇒ **3**; `cap<=spend+CPC` ⇒ billable + snitch CampaignDailyCapReached | |
| NextCampaignLifetimeCap (:20-43) | cap "LIFETIME"; `spend=ES prior + live`; `cap<=spend` ⇒ **2**; `cap<=spend+CPC` ⇒ billable + snitch CampaignBudgetRealized | |
| OverSeasIPs | dead (uncompiled) | |

Per-job validator lists: **PPC** (`PPCValidationProvider.cs:39-51`) ProviderBillableCountries, CampaignBudget, JobClickLimit, ContractBudget, CampaignDailyCap, MonthlyBudget, BlackListIp, (+ProviderDailyCap if cap). **DCP** GeoLocation, BlackListIp. **Duration** NextDailyCap, NextLifetimeCap, BlackListIp. **JPW** BlackListIp, GeoLocation, NextDailyCap, NextLifetimeCap.

Live spend comes from the in-memory `PlutoLogService._logs` aggregated click-by-click in the sequential loop – this is what makes caps race-free. `GetNextCampaignSpend` throws `NotImplementedException` on base PPC `PlutoLogService` (:209-211); DCP/Duration/JPW log services implement it (**NOT read in detail**).

## 9. Budget, caps, realization, SNS

**Context loading (PPC, `PPCJobContextService.cs:86-128`)**, in parallel: provider (`ContractManagement.GetProviderByCodeAsync`, arbitrage discounts), campaign performance (ES scroll, as-of start−1s date, batches of 700), provider monthly performance (0 if 1st of month else `GetDateRangeSpendByProviderAsync(firstOfMonth, asOf)`; monthly spent = Spend−Overage), campaign info (`p_Campaigns_sel_by_CampaignIDs`), exchange rates (`p_CampaignExchangeRates_sel_by_CampaignIDs`). Flag-gated: contracts, provider daily caps (`p_DailyCaps_sel_By_ProviderCodes`), campaign daily caps (`p_DailyCaps_sel_by_ReferenceIds`), monthly caps (`GetProviderMonthlyBudgetCapsForDateRangeAsync`).

**Flags gate loading, not registration** (`PPCValidationProvider:39-45`): flag off ⇒ `_providerDailyCaps/_campaignDailyCaps` null ⇒ NRE (`:~205-218`); `ContractBudgetValidationEnabled=false` ⇒ empty vault ⇒ budget 0 ⇒ **every click NonBillable ContractRealized + DrainedProvider snitch**.

**Contracts** (`LoadContractsAsync`): `GetBillingContractQueuesAsync(providerCodes, date, usingCache=!Replay)` in chunks of 25 with 300 ms delay; `UpsertInVault`. Retry once (flag, non-replay) if no realization entities or available budget 0: wait 500 ms, call without cache, cache result in memcached key `ContractSpends_ProviderCode_{code}_on_{yyyy-MM-dd_HH-mm-ss}` until midnight UTC+60 min (`retriedAffidavit` not null-checked). Vault (`ProviderContractVault`): dynamic queue + per-campaign assigned queues; `_availableBudget = dynamic + sum(assigned)`.

**CacheProviderBudget** (PPC/JPW): memcached keys `{providerCode}` and `{providerCode}-todaybudget`, TTL 15 min; only if day==today UTC and now<23:50 UTC (JPW until midnight−10 min). `budgetRemaining = start − round(spend,2)`; today's budget = min(daily cap, monthly, contract remainders), Goal monthly ignored; zero ⇒ −0.001 sentinel.

**Realization** (`RealizeAsync`, only if `RealizationEnabled`): if contract validation enabled, dedupe ContractRealized per contract and call `ContractManagement.RealizeAsync(contractId, ticks)` (`PUT /api/contracts/{id}/setrealizedate?asOfDateTicks=`); then `CampaignServiceProxy.UpdateCampaingsNJobsAsync(snitches, provider)`: skip if all ContractRollover; POST `{CampaignServicePath}{CampaignUpdateEndPoint}` with `ProviderRealizedInfo`: ContractRealized ⇒ RealizedContracts; else DrainedProvider; CampaignBudgetRealized ⇒ RealizedCampaigns; no ProviderDailyCapReached ⇒ CampaignDailyCapReached ⇒ paused campaigns, else ContractDailyCapHit; MonthlyBudgetCapReached ⇒ ProviderMonthlyBudgetCapHit; CampaignJobLimitReached ⇒ JobsWithClickLimitHit. Retries `MaxSendRequestRetries`(3) × `SendRequestDelaySeconds`; only 504/HttpRequestException/TaskCanceled retried; static `HttpClient`, timeout 300s.

**SNS DailyBudgetReached**: `PlutusCampaignSNSService`; topic ARN from `PlutusCampaignSNSTopicARN`; message attributes `eventType=DailyBudgetReached`, `jobType` ∈ {duration, payperclick, jpw}; camelCase JSON (`PlutusCampaignSNSEvent`): CampaignId, ProviderCode, TenantId, AccountId, CampaignName, Budget, CPC, StartDate/EndDate (epoch ms), Modified/CreatedDate (now), CampaignStatusId, CurrentDailyCap, CurrentLifetimeCap, ModifiedBy, EligibleForFreeJobs, Currency, JobId. PPC fills several fields with literal `"MISSING_MAPPING"` (`PPCJobSNSService.cs:20-37`). Send failures swallowed (returns false). Triggered per `CampaignDailyCapReached` snitch (i.e. per click) unless a CampaignBudgetRealized snitch exists for the campaign; gated by `SendDailyBudgetReachedEventFor{PPC,Next}Campaigns` (default false). DCP never sends.

## 10. Pluto logs (aggregates) & OpenSearch

`PlutoLog` model (`Models\PlutoLog.cs`): ProviderCode (lower), ContractId, CampaignId, CPC, orig_cpc, cpas_enabled_cpc, Day, DayHour (Day+23h default), eventType, billableclicks, nonbillableclicks, overage, PostingId, JobNextId, spend, cpas_enabled_spend, snitch, ModifiedDate. **Doc `_id` Key** = `{Day:Mdyyyy}-{hour}-{ContractId}-{CampaignId}-{PostingId}-{round(CPC,9)}-{eventType}` (JPW/DCP/Duration variants differ; **NOT verified**).

`FlushAsync(providerCode, day)` (`PlutoLogService`): fetch existing doc ids for provider/day (`GetPlutoIdsByDayAsync` raw ≤10000, else scroll), drop ids being re-saved, `BulkSaveAsync` (throws on failure), `DeleteAsync(remaining)` via delete-by-query `SelectPlutoByIds.json`, reset `_logs` ⇒ replace-by-day.

`PlutoRepository` (Repositories): write index = mask with `{timestamp}`=`MMyyyy`, ingest pipeline `EsPlutoIndexPipeline`, bulk chunks `BulkSaveSize`, new descriptor + 500 ms sleep after MAX_DOCUMENTS_PER_DESCRIPTOR; Polly exponential `2^n` s, `ESMaxRetryAttempt`=10 (so up to ~34 min of waits), separate policies for query, scroll, bulk. **Bulk "invalid" responses only logged; return flag isValid but caller path throws only if false** (item-level partial failures may be missed). Scroll retries `RetryScrollAsync` (`ScrollMaxRetry`, 500ms·n). Queries are JSON templates fetched from S3 `monster-jobads/ESQueries/Pluto/`: `CampaignsJobPerformance.json`, `CampaignsJobPerformanceByScroll.json`, `DateRangeSpendByProviders.json`, `DocumentIdsByDayScroll.json`, `ProviderDocumentsPerDayCount.json`, `SelectPlutoByIds.json`, `SelectPlutoByProviderCodeDateRange.json` (string `$placeholder$` replacement ⇒ injection-style fragility). Client: single-node `SingleNodeConnectionPool` to `OsPlutoIndexUrl`; AWS SigV4 line commented out.

Cached repos (`PlutoRepositoryCached`): performance caching only when `IsPerformanceCacheAllowed(day)` (day < today UTC and now > day end + 180 min). Keys `CampaignId_{id}_asof_{yyyy-MM-dd}`, `ProviderCode_{c}_from_{d}_to_{d}`; TTL until next midnight. Cache = ElastiCache memcached (`plutusservicecache`).

## 11. BillableClick storage (DynamoDB)

Table `monster-jobads-{envName}-billableclicks`. Primary key: hash `id`, range `actiontimeutcepoch` (N). GSI `providernextcode-actiontimeutcepoch-index` used for reads. Other GSIs: not seen in code. TTL attribute `timetolive` (epoch seconds = action date + 2 years); TTL enablement **NOT VERIFIED** (not in CF).

| Attribute | Field | Notes |
|---|---|---|
| id | Id | `{PostingId}\|{ImpressionGroup}\|{(int)ClickType}` |
| action | Action | AdaEventType |
| actiontimeutcepoch | ActionTimeUtcEpoch | range key |
| affiliateid, countrycode, campaignid, campaignnextid, providernextcode, accountid, tenantid, jobtitle, jobcountrycode, jobtype | | |
| cpc | Cpc | `CPASEnabledCPC>0 ? CPASEnabledCPC : CPC` |
| actioncost | ActionCost | = CPC (post-discount/CPAS) |
| exchangerate, impgrpid, ipaddress, isbillable, postingid, providercode, providerid, refcode, useragent, originalcpc, overage, contractid | | providerid = interval.ProviderId or click.ProviderId (DCP/Dur/JPW use click's) |
| billablerejectionreason | BillableRejectionReasonId (int?) | NonBillableReason |
| arbitragetype/source/discount | | |
| actiondate | ActionDate | yyyy-MM-dd |
| eventid, jobnextid, currencycode, timetolive | | |

Equality/hash = `Id + ActionTimeUtcEpoch` only.

**Flow** (`BillableClickService.Async.cs:16-160`): enabled only if `StoreBillableClicksEnabled` (and span > 30 min unless replay). Start epoch = `max(IntervalStart, LatestProcessedClick−60min)`; clicks filtered `>= start`; query stored via GSI between start/end; DCPC ⇒ stored filtered to non-empty CampaignNextId, PPC ⇒ `CampaignId != -1`. `new = clicks.Except(stored)`; `remove = stored.Except(clicks)`; nb→b / b→nb = new clicks whose Id is in stored non-billable / billable set and flipped. If any of new/nb→b/b→nb non-empty ⇒ `BatchWriteBillableClicksAsync` then `BatchDeleteBillableClicksAsync(remove)`. **Removals alone are never applied.** Writes: `ToDocument`, BatchWriteItem 25/req, `BillableClicksRepositoryParallelWriteRequests`=4 parallel, unprocessed items re-sent immediately (no backoff), duplicate-key error ⇒ dedupe + retry once, errors aggregated. Re-tag: sequential `UpdateItem SET isbillable` (+ set/REMOVE `billablerejectionreason`). Epoch type 2 (billable) updated afterwards. `hasError` never set true.

## 12. External dependencies

| Dependency | Use | Ref |
|---|---|---|
| ADA API | `GET /perf/ppc/bidopt/efbevents/{code}/{from}/{to}` | AdaApiHarness.cs:137 |
| ContractManagement | `POST /api/contracts/providers/spendingqueue/{day}?omitCache=`, `PUT /api/contracts/{id}/setrealizedate`, provider by code/id, monthly budget caps, arbitrage discounts | ContractManagementServiceHarness.cs:432,485 |
| CampaignService | `POST api/v2/campaign/UpdateForContractRealized` | CampaignServiceProxy.cs |
| Corvids | `POST /campaignnext/esquery/execute` (size 20!) NextCampaign by ids; `campaignnext/{id}` | CorvidsApiHarness.cs:663 |
| AdTechCampaignManager | `CompleteAsFulfilled` | DurationJobProcessor |
| Pluto OpenSearch | pluto/jpw/duration monthly indexes, read aliases | §10 |
| MySQL `DbJobs` | procs listed in §7/§9 (campaign repo timeout hardcoded 1800 s) | |
| S3 | `monster-jobads/ESQueries/Pluto/*`; blacklist bucket `monster.blacklisted.ips.jobadds-{dev|prodcloud|qa}` files `BlacklistedIpsEx.txt|BlacklistedIps.txt` | BlackListedIpContextService.cs:24-31 |
| SQS | `mwwnowcore{type}-plutus-spark-frame-finish` (live); replay queues (dead) | |
| SNS | `PlutusCampaignSNSTopicARN` | |
| DynamoDB | billableclicks, process-tracker | |
| Memcached | click chunks, perf, budgets, blacklist (5 min) | |
| Exchange rates | MySQL `p_CampaignExchangeRates_sel_by_CampaignIDs` (USD→currency per campaign) | |

Blacklist: `BlackListedIPAddressService` expands CIDRs via `IPNetwork2.ListIPAddress` (memory heavy; regex has unescaped `.`) vs `...CidrNoExpand` (set + `Contains`, `IPAddress.Parse` throws on malformed IP). In PPC it is loaded twice (context service and processor).

## 13. Error handling & retries (summary)

| Area | Behaviour |
|---|---|
| Job failure | log, no delete ⇒ SQS redelivery forever; tracker row deleted so immediate re-claim |
| ES | Polly 2^n s ×10 (query/scroll/bulk); flag `EnableExponentialBackoffRetry` |
| ContractMgmt | one no-cache retry w/ 500 ms; 300 ms chunk delay |
| CampaignService | 3 tries, only 504/network |
| DynamoDB batch | no backoff on unprocessed items |
| SNS | swallow |
| MySQL epoch update | try/catch log |
| Validators | exceptions aggregated, thrown after loop |

## 14. Bugs & smells (file:line)

1. Hardcoded AWS keys – App.config ~48-49.
2. Busy-poll without delay – `PlutusJob.cs:96-118` (WaitTimeSeconds=0).
3. Visibility extender precedence bug and waits full timeout – `PlutusJob.cs:~210`.
4. Non-atomic claim, no lease renewal, tracker deleted on failure – `TrackingRepository.cs`.
5. Unknown pricing type deletes message silently – `PlutusService.Async.cs:57-100`.
6. Replay is not triggered today (nothing sets `Replay` or `BillableClickReplay`; `TryGetReplayTime` has no callers), but the replay branches, including those in `BillableClickService`, remain live code and could change stored billable status if a trigger is reintroduced.
7. Dead duplicate/legacy code (sync PlutusService, Repository\ copy of config etc.).
8. `PlutusClickType.Billabe` typo.
9. PPC drops clicks lacking exchange rate – `PPCJobProcessor ~:200`; DCP/Duration drop clicks lacking campaign; JPW keeps them.
10. PPC `NonBillableReasonCounterProcess` lacks reason 14.
11. Duplicate FlushList in PPC/JPW hiding base.
12. `DateTime.Today` local-time epoch logic – MySQL epoch repo, `BillableClickService.Async.cs:~36`, PPC.
13. `NotImplementedException`: sync epoch updates, `PlutoLogService.GetNextCampaignSpend:209-211`.
14. `DedupProcess` config unused; ADA inclusivity options ignored.
15. SNS per snitch/click ⇒ duplicates; PPC SNS `"MISSING_MAPPING"` placeholders.
16. Validators always registered; flags default false ⇒ NRE/all non-billable; blacklist no-op by default.
17. DCP lacks cap validators; snitch actions commented out (`DCPJobProcessor.cs:162`).
18. `UpdateCampaignStatus` sync-over-async – DurationJobProcessor/JPW.
19. DynamoDB unprocessed loop without backoff; sequential `UpdateItem`; removals-only never applied; sync path fire-and-forget `Task.Run`.
20. Parallel validators: last-writer-wins ContractId, max overage.
21. Arbitrage `existingDiscounts = providerDiscounts` no-op in `LoadProviderAsync`.
22. `retriedAffidavit.FirstOrDefault()` unchecked.
23. Mismatched log text ("Provider Daily Cap" in campaign validator); log in batch-write dup handler says "BatchDelete".
24. `CampaignServiceProxy` sync method `RunSynchronously()` on async; non-504 HTTP errors only logged.
25. `PlutusJob.RunLongRunningPlutusLogic` day loop runs once; `ParseExact` crash on bad day.
26. `CampaignBudget` sets NonBillableReason on billable results (harmless).
27. `GetCampaignsByIdsAsync` Corvids query `size=20` – campaigns beyond 20 per call truncated unless callers chunk (**NOT verified caller chunking**).
28. S3 JSON query templates with string replace; ES bulk item failures only logged.
29. Culture-dependent `createddatetime` string in tracker.
30. Static `BillableClickService.IsCurrentlyProcessing` never set/not thread-safe.

## 15. Tests (`Monster.JobAds.PlutusWorker.Tests`, ~test counts)

Validators: BlackListIp 2, CampaignBudget 8, CampaignDailyCap 7, ContractBudget 5, JobClickLimit 7, Montly 7, NextDailyCap 7, NextLifetimeCap 7, ProviderBillableCountries 7, ProviderBillableEvent 4, ProviderDailyCap 4, OverSeasIPs 4 (dead). Others: BidAdaRawEfbEventToRaptorConverter 2, BidOptRawEfbEventsProvider 2, CampaignInfo 5, PlutusClick 8, RaptorClickCollection 7, PlutusOpenSearchClientFactory 4, DailyCapRepository 1, MySqlCampaignRepository 4, PlutoJPWRepository 18, PlutoRepository 18, AffiliateCpcProvider 7, ContextService 20 (likely legacy), DurationJobProcess 1, PlutusService 14 (likely legacy), BillableClicksRepository 2, PlutusJob 2.

**Gaps**: no tests for PPC/DCP/JPW processors, BaseJobProcessor priority logic, PPCJobContextService, BillableClickService diffing, CampaignServiceProxy, TrackingRepository, SNS services, blacklist services, ClickService dedup/cost-type filter, PlutoLogService flush, DCP/Duration repositories.

## 16. Not verified

DCP/Duration/JPW log services & their keys; Pluto DCP/Duration/JPW repositories; CF IAM details beyond S3/ES; DynamoDB table/TTL provisioning; Kosmos harness retry/auth internals; `PlutoApiHarness` (separate service, not used by worker as far as read); `Logger`/Caching projects beyond `PlutusCacheSvc`; line numbers marked `~`.
