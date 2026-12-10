# Kosmos Deep-Dive — Hydration → Corvids → Raptor → ADA → Plutus

Method: read-only; every statement below was verified in source under `C:\Users\jinendra.jain\Desktop\monster-next\<repo>`. No existing doc was treated as truth. Paths are relative to each repo. Line numbers are as of the working copy read.

## 0. Verdict on the three "already known" claims

| Claim | Verdict | Evidence |
|---|---|---|
| Raptor BidOptimizer sets `eligibleforbilling` | **VERIFIED** | `BidOptimizer.java` ~599-722 (APPLY_START / CLICK rules, §5.6). Second writer: corvids-api `JobCampaignServiceImpl.updateCampaignByNxtId` (~l.334) sets `eligibleforbilling` on the **job** doc (0, or 1 if nxtstatus ACTIVE) — unrelated field on a different index |
| Raptor is a continuous self-resubmitting Spark job notifying SNS | **VERIFIED** | `DailyAggregation.runDailyAggreations()` l.160-300, `publishToSNS()`/`invokeSubmitEmrStepLambda()` l.1417-1565 → SNS → `EMRStepSubmitHandler` → `addJobFlowSteps` (§6, §8) |
| ADA serves `/perf/ppc/bidopt/efbevents` to .NET Plutus | **PARTLY VERIFIED** | Endpoints exist (`PerformanceInsightsController.java` l.137-166), query `eligibleforbilling=1` on the BIDOPT cluster. The *consumer* (.NET Plutus) is not in these repos — only inferred from SNS/payload naming (`j_nxtpvc`, `j_costtype`) and the scheduler README |

## 1. End-to-end picture

```mermaid
flowchart LR
  subgraph Ingest
    RAW[(Kinesis raw-user-events)] --> HYD[kosmos-message-hydration]
    HYD --> HK[(Kinesis hydrated-user-events)]
    CE[(Kinesis corvids-events)] --> CJC[kosmos-corvids-jobs-consumer]
  end
  CJC -->|upsert job doc| ESJ[(ES corvids51: hydration-index / campaigns-index)]
  CJC -->|active jobs| S3J[(S3 corvids/jobs/*)]
  CAPI[kosmos-corvids-api] <-->|read/reindex| ESJ
  HYD -->|SigV4 lookups| ESJ
  HK --> FH[Firehose/S3 year=/month=/day=/hour=] 
  FH --> RAP[kosmos-raptor Spark on EMR]
  RAP -->|bulk index| ESR[(ES raptor / bidopt cluster)]
  RAP -->|SNS plutussns, plutusclustersns| SNSP((SNS))
  RAP -->|SNS task topic / lambda invoke| EMRL[emr-step-submit-lambda]
  EMRL -->|AddJobFlowSteps| RAP
  SNSP -->|day-finish SQS| SCH[kosmos-raptor-scheduler]
  SCH -->|GET /ada/perf/ppc/bidopt/perf/providers/day| ADA[kosmos-ada-api]
  ADA --> ESR
  SCH -->|SNS frame-finish| PL[.NET Plutus]
  PL -->|GET efbevents| ADA
```

(The Firehose/S3 hop between hydrated stream and Raptor's S3 logs is not in these repos; Raptor only reads `s3logsfolder` — inferred.)

## 2. Environment matrix

| Item | dev | qa | prod |
|---|---|---|---|
| AWS account (scheduler TF) | 673973395263 | 559204679761 | 757054399519 |
| Raw stream | mwwnowcoredev-raw-user-events | mwwnowcoreqa-raw-user-events | mwwnowemrprod-raw-user-events |
| Hydrated stream | mwwnowcoredev-hydrated-user-events | mwwnowcoreqa-hydrated-user-events | mwwnowemrprod-hydrated-user-events |
| Corvids events stream | mwwnowcoredev-corvids-events | mwwnowcoreqa-corvids-events | mwwnowemrprod-corvids-events |
| Job index | awsdevus-es-hydration-index | awsqaus-es-hydration-index | awsprodus-es-hydration-index |
| NOW campaign idx | awsdevus-es-campaigns-index | awsqaus-… | awsprodus-… |
| NEXT campaign idx | awsdevus-es-adtech-campaigns-index | awsqaus-… | awsprodus-… |
| ES corvids51 domain | search-awsdevus-es-corvids51-7fr2klxzhu44… | search-awsqaus-es-corvids51-m4w6dwq75z… | search-awsprodus-es-corvids51-s4v6flylu6… |
| S3 bucket | monster-avengers | monster-avengers-qa | monster-avengers-prod |
| ADA Raptor ES | search-awsdevus-es-raptor51-crqsm4pf… | search-awsqaus-es-raptor-pwzafxs2… | search-awsprodus-es-raptor-emelxwtb7… |
| ADA BIDOPT ES | search-awsdevus-es-bidopt-4vsdql4w… | search-awsqaus-es-bidopt-2yrsiq77… | search-awsprodus-es-bidopt-qtahtcb7… |
| Scheduler SQS in | mwwnowcoredev-plutus-spark-day-finish | mwwnowcoreqa-… | mwwnowcoreprod-… |
| Scheduler SNS out | mwwnowcoredev-plutus-spark-frame-finish | …qa-… | …prod-… |
| Scheduler DLQ | …day-finish-dlq | same pattern | same pattern |
| Scheduler ADA_URL | ada.awsdevus.mwwaws.com/ | internal-watchmen-elasticl-v5v6pooyy75y-…elb | internal-watchmen-elasticl-6b12kr2mhq31-…elb |
| EMR-submit lambda name | kosmos-raptor-stepsubmit-handler (SNS `okeanos-tasks`, acct 673973395263) | kosmos-raptor-tasksubmit-handler (SNS `awsqaus-kosmos-raptor-tasks`, 559204679761) | kosmos-raptor-tasksubmit-handler (SNS `awsprodus-kosmos-raptor-tasks`, **165537280984**) |

Notes: the prod raptor ES URL is **hard-coded** in `RaptorConstants`/`AvengerConstants` (`search-awsprodus-es-raptor-kumvf7sf2im7g5pqfwejkk6qlu…`) — differs from ADA's prod raptor domain (`…emelxwtb7crh…`), see bug B-R9. Prod EMR lambda TF is in `iac/prod-now-emr` (different account than the other prod lambdas). ES types: `job` (job idx), `campaign` (NOW campaign), `doc` (adtech campaign). History read index `es-hydration-index-read`.

## 3. kosmos-message-hydration

Spring Boot 3.3.5 / Java 21. Stream consumer `SubscriberName=MessageHydration`, checkpoint 1000 ms, started in `UserTrackingHydrationService.@PostConstruct`.

```mermaid
flowchart TD
  K[Raw Kinesis record] --> L[UserTrackingDataListener.onMessage]
  L -->|missing u_eventid| U[assign UUID]
  U --> D{action == 1?}
  D -->|yes| I[ImpressionServiceImpl.handleImpressionsGroup]
  D -->|no| R[RawEventServiceImpl.handleRawEvent]
  I --> SPLIT[split j_j into per-job entries]
  SPLIT --> LK[ES lookup: _mget / terms nxtid / OR refcode+provider]
  R --> LK2{version}
  LK2 -->|1.21.2 NEXT + j_jobid| N[GET _search?q=nxtid:id size=1]
  LK2 -->|1.21.1 NOW + j_postingid| O[GET index/job/postingid _source_include]
  N --> C[campaign enrichment: adtech idx ids + CampaignType.keyword in CPC caps]
  LK --> C
  O --> H
  C --> H[HydrationUtils: set hydrated fields + hyd_st]
  H --> OUT[(Kinesis hydrated stream, random UUID partition key)]
```

* Dispatch pool: core 5 / max 20 / queue 10000, rejected-handler **blocks** (back-pressure). ActionType: 0 none, 1 impression, 2 click, 3 applystart, 4 pageview, 5 applycomplete.
* Lookups use SigV4 over **plain http**. Job-id+provider fallback query: `refcode:X AND provider.code:Y`.
* Campaign overrides (NEXT): `c_st` ACTIVE 11 / INACTIVE 12 / CANCELLED 13 / PENDING 14 / other 12; `c_name`←Name, `cpc`←DefaultCpc, `c_budget`←TotalBudget, `c_dc`←DailyBudget; `j_costtype=NEXT_JOB_DCPC`.
* Impression group `j_j` = `refcode_placement_position_postingid_providercode[_st:searchTech]` per entry → `j_nxtid`(NEXT)/`j_jobid`, `j_placementid`, `j_p`, `j_postingid`, `j_pvc`, `s_t`.

### Hydrated fields (event field ← job-doc source)

| Group | Fields |
|---|---|
| IDs | `j_postingid`, `j_jobid`←refcode, `j_nxtid`←nxtid (else "-1"), `j_jawsid`←id, `j_refcode`, `j_creatorId`←jobCreatorId |
| SOC | `mesco_id`, `j_soc3id`, `j_soc3title` ← `mescos[0]` |
| Company/provider | `j_coc`, `j_con`, `j_pid`, `j_pvc`, `j_nxtpvc`, `j_pvsrc`, `j_pvn`, `j_pvp` |
| Campaign | `campaign_id`, `campaign_next_id`, `cpc`, `c_budget`, `c_dmb`, `c_dc`, `c_isdce`, `c_st`, `c_name` |
| Job | `job_title`, `j_pstcd`, `j_jpt`←jobadpricingtypeid, `j_cid`, `j_lid`, `j_activedt`, `j_status`←action, `j_cty`, `j_st`, `j_cntry` |
| Geo/cost | `j_lat`,`j_long`←geo; `j_reccpc`; `j_costtype` |
| Arbitrage | `arb_source`←utm_source |

Defaults: numeric -1, text "". `hyd_st`: 0 HYDRATED, 1 JOB_NOT_FOUND, 2 RESPONSE_NOT_OK, 3 HYDRATION_ERROR, 4 INVALID_EVENT. Events are **always forwarded**, even on failure statuses.

### Failure handling / gaps
| # | Issue | Location |
|---|---|---|
| H1 | Exceptions swallowed — no retry, no DLQ | `UserTrackingDataListener.java:76` |
| H2 | Event dropped (log only) when handling fails | `RawEventServiceImpl.java:88`, `ImpressionServiceImpl.java:108` |
| H3 | DailyBudget set only inside TotalBudget branch | `HydrationUtils.java:462-469` |
| H4 | Possible NPE on `impression.get(JOB_NEXT_ID)` | `ImpressionServiceImpl.java` ~62 |
| H5 | Duplicate job ids in an impression group overwrite each other | ImpressionServiceImpl |
| H6 | ES calls over plain http | HydrationUtils/ES helper |
| H7 | NEXT path can leave `hyd_st=0` with a hit lacking `_source` | HydrationUtils |

Tests (10): listener, Impression/RawEvent service, HydrationUtils, HydrationStatus, config.

## 4. kosmos-corvids-jobs-consumer

* `SubscriberName=CorvidsJobsConsumer`; handles only `SourcingType.JOB_PAYLOAD`. Pool 64 core (256 prod), queue 5000, CallerRuns; `JobService.handleData` double-submits to same pool.
* `JobPayloadHandler`: empty nxtid → skipped silently. **NOW job** (`postingid != nxtid`): `NOWJobService` GETs `${job.ad.ws.url}/<postingId>` (XML) and upserts minimal `{nxtid, postingid}` on action=I. **NEXT job**: get-then-upsert by nxtid; active → S3 `corvids/jobs/active/<postingid>`, others → `inactive-in-index`. Errors → `addFailedJob`.
* `NOWJobService`: SOC3 from S3 `mysql-data/mescomappings.tsv`; recommended CPC from `mysql-data/reccpc-mapping.csv`; campaign history via `CampaignService.hasCampaignChanged` (compares id/cpc/budget/dailymaxbudget/dailycap/status); ES write = painless upsert preserving existing nxtid; 404/410 → delete doc.
* S3 prefixes under `corvids/jobs`: `active`, `failed-next`, `failed`, `invalid`, `inactive`, `inactive-in-index`. `FailedJobHandler` cron `0 */5 * * * ?` republishes `failed-next` to the corvids-events stream. `s3.job.handle.inactive=false`.
* ES mapping: **no mapping JSON in any repo** — implicit via Jest `ContentIndexer`. Known doc fields (from usage/templates): `nxtid`, `postingid`, `refcode`, `provider.code`, `jobadpricingtypeid`, `action`, `mescos[]`, `geo`, `jobCreatorId`, `campaign{id,cpc,budget,nxtid,nxtstatus,campaignchanges[]}`, `activedate`, `modifieddate`, `eligibleforbilling`.

Gaps: InterruptedException not recorded as failed job; trace-context suffix appended to payload ⇒ stored failed job can be invalid JSON; `KinesisListenerTestController POST /kinesis/testMessage` exposed in prod; possible NPE `job.getMescos()` / `hasCampaignChanged`; `Soc3Service` swallows load errors. Tests: 26 files (handler, services, config, listener).

## 5. kosmos-corvids-api

`context-path=/corvidsapi`, port 8080 (qa/prod overlays 9090); springdoc; only `health` actuator. **No Spring Security** — only `@CrossOrigin`. ES SigV4 on (`aws.es.signESRequest=true`). Templates in S3 `corvidsapi/es-queries` and `corvidsapi/dsl-queries`; local copies in `src/main/resources/es-queries` (job-count-*, job-search-*, qry-count-jobs-in-campaign, qry-daysincampaign-for-a-job, qry-jobcount-by-provider-by-japt [agg: `action.keyword=I`, terms `provider.code.keyword` size 50000, terms `jobadpricingtypeid` size 4], qry-jobdetails-by-provider-and-activedateframe, qry-jobs-in-campaign; campaign templates = nested query on `campaign.campaignchanges` + `campaign.id`).

### Endpoints (`AbstractJobController`, mounted at `/job` → job index, and `/jobhistory` → `es-hydration-index-read`)
| Verb | Path |
|---|---|
| GET | `/count`, `/count/pvcjpt`, `/count/in/campaign/{cid}`, `/count/pvid/{id}`, `/count/pvc/{code}`, `/count/pvc/japt/{code}/{japt}`, `/count/city/{c}`, `/count/state/{s}`, `/count/state/city/{s}/{c}`, `/count/country/{c}`, `/count/geo/{geo}`, `/count/japt/{id}`, `/count/query/{query}` |
| GET | `/daysincampaign/{campaignid}/{postingid}` (used by Raptor perfrpt), `/in/campaign/{cid}[/fields/{f}]`, `/{docid}[/{fields}]`, `/{providercode}/{startdate}/{enddate}` |
| GET | `/search/query/{q}` (+ `/fields/{f}`, `/size/{n}`, `/fields/{f}/size/{n}`), `/report/esdsl`, `/report/esquery` |
| POST | `/search/query`, `/esdsl/execute`, `/esquery/execute` |
| PUT | `/{docid}/campaign/cpc`, `/{docid}/campaign`, `/campaign/jobs`, `/campaign/{nxtId}` |
| DELETE | `/{docid}/campaign`, `/campaign/jobs` |

Others: `/campaign/{id}`; `/campaignnext/{id}`, `/campaignnext/doc/{docid}`, POST `/campaignnext/search/query|esquery/execute|esdsl/execute`; GET `/flush/{service}/queryfile`; GET `/` (AppInfo); GET `/property/{propid}`; POST `/rosetta/esdsl/query|esdsl/execute|esquery/execute`. `JobHistoryServiceImpl` update methods are no-ops (return `updated:0`).

Write paths (`JobCampaignServiceImpl`): get-then-**full `_source` reindex** through Jest (not atomic; races with the consumer's script upserts); reflection grabs the private `jestClient`; `modifieddate` format `MM/dd/yyyy hh:mm:ss a`; `updateCampaignByNxtId` (l.280-361) searches `campaign.nxtid` size 10000 then bulk-indexes and sets `eligibleforbilling` (0, or 1 if `nxtstatus==ACTIVE`).

Gaps: unauthenticated PUT/DELETE; query injection via `{query:.+}`; no optimistic concurrency; `updateCampaignCpc` swallows exceptions and returns "false"; 10000 cap w/o pagination. Tests: 20 (controllers, services).

## 6. kosmos-raptor

Scala-free Java Spark app (framework 2.0.9). Entry `DailyAggregation.main/run`; config source `-propfiles3loc` (required) = properties file in S3; `application.properties` is empty. EMR step config JSON at `-s3configloc` (§6.8).

### 6.1 Control loop
```mermaid
flowchart TD
  S[start step] --> C[cleanupExceptionLogFromPreviousRun]
  C --> J[AggregationJobInitializer: list S3 hour prefixes, read hydrated logs, tbl_avlogs]
  J --> A{data available?}
  A -->|yes| AGG[run aggtypes: bidopt/perfrpt/pageposperf/aicc/botclick/elk/custom]
  A -->|no| RS
  AGG -->|exception| EX[saveExceptionMessageToS3Log if logcontaggexcp]
  AGG --> RS{previous run had exception?}
  EX --> STOP[no resubmit - loop halts]
  RS -->|no| RC{emrstepdetail.resubmit and not pending-queued}
  RC -->|yes| SNS[publishToSNS EMRJobStepConfig to snstopicarn]
  RC -->|yes| LAM[invokeSubmitEmrStepLambda]
  SNS --> EMRL[lambda -> new step]
  LAM --> EMRL
  EMRL --> S
```
`aggtype` (`;` list, lowercase): `custom` (if present others skipped), `aicc`, `perfrpt`, `pageposperf`, `botclick`, `elk`, `bidopt`. Resubmit gating `checkIfJobPendingAndQueued` (l.1429-1469): skip when current step running, newest step pending, exactly 1 running and >1 pending. `notifyemrstepsubmitsns` default **true**, `invokestepsubmitlambda` default false.

### 6.2 Input — S3 log layout
`s3a://<bucket>/<folderkey>/year=Y/month=M/day=D/hour=H/*` (no zero padding; `Utilities.generateAdLogHourlyBuckets` l.458-560). Selection precedence: custom range `runfrom/runto` (single calendar month, `everyndays`) → `hours` (`all` or `;` list) → `lastnhours` (today only!) → `hour` → whole day/month. Format: JSON with explicit schema (default) or Parquet (`parquetformat`). Unions with `unionByName`, cached, registered as `tbl_avlogs`. Run date: `runasof` else UTC now; index suffix `MMYYYY` from run date.

Hydrated log schema (Utilities l.701+; all strings unless noted): logfilename, is_logged_in, action, action trigger type, j_p, search page no, keyword, where, j_activedt, city, state, country, j_status, j_lid, job_title, jaws id, j_jobid, j_postingid, pid, j_pvc, pvn, pvsrc, pvp, j_jpt, j_placementid, j_coc, j_con, utc_timestamp, **cpc decimal(10,4)**, campaign id/name/status/daily cap/daily max budget/budget, affiliate id, hyd_st, impression group id, user agent, referrer, published domain, refcode, **j_reccpc decimal(10,4)**, **soc3 id long**, soc3 title, postal code, mesco id, unique user id, device fingerprint, client geo city/state/connection/continent/country/dma/ip-routing/linespeed/zip/lat/long/identifier, ip_address, arb_source, u_eventid, j_nxtid, j_creatorId (legacy name coalesced by `ensureCreatorIdColumn`), campaign_next_id, j_costtype, j_nxtpvc.

### 6.3 ELKLog / EventData
`ELKLog`: action, eventtime, jobid, postingid, jp, placementid, affiliateid, uuid, j_j, ts, statuscode, impcount — parsed from ALB/ELK lines by regex `(?<time>.+Z)\s.*GET\s/cloudapi/(?<action>click|ig)/pixel\.gif\?(?<params>.*?)\sHTTP.*?"\s(?<status>\d+)`; `ParseELKLogs` filters `elkaction`=impression|click; output CSV to S3.

`EventData` (bidopt doc, `NON_NULL`): logfilename, eventdate, utc_timestamp(+_epoch), a_affiliate_id, impression_group_id, ip_address, j_pvc, j_nxtpvc, j_postingid, j_nxtid, s_cc, j_con, job_title, j_cntry, j_jpt, j_pg, j_p, maxrank, campaign_id, campaign_next_id, c_st, j_reccpc, **orig_cpc** (original), selcpc, maxcpc, impressionscore, action, actiontype, ctr, impressioncount, clickcount, applystartcount, applycount, relevancescore, weightedscore, qualityscore, adrank, **cpc (=PYP, billed value)**, bidoptmodel, insertedtimeutcepoch, modifieddateepoch, modifieddate, refcode, j_creatorId, useragent, eventid, arbitrage, **eligibleforbilling** (default 0), j_costtype.
Enums: EventType IMPRESSION 1/CLICK 2/APPLY_START 3/APPLY_COMPLETE 5; EventActionType MANUAL 0/AUTO 1; EventBillingType ELIGIBLE 1/INELIGIBLE 0; JobAdPricingType DURATION 1/PPC 2/AGGREGATED 3/JPW 4; CampaignStatus UNKNOWN -1, ACTIVE 1, PENDING 2, INACTIVE 3, COMPLETED 4, PAUSED 5, ACTIVE_ADTECH 11, INACTIVE_ADTECH 12, CANCELLED_ADTECH 13, PENDING_ADTECH 14.

### 6.4 Aggregation types / ES output
Index name = `aggindex` + alias suffix [+ `-MMYYYY` when `indexsuffixmmyyyy`]; ES type = shown. ADA reads aliases `es-raptor-index-read-<suffix>`.

| aggtype | SQL (`raptor-queries/agg-sql`) | ES type | Doc key | Notes |
|---|---|---|---|---|
| perfrpt | perfrpt.sql (jobperf.sql legacy) | `jobperf_day` (suffix `jobperf`; `parquet-jobperf` for Parquet) | impgrp_ip_actiontimeepoch_postingid_jpt_pvc_campaignid_cstatus_cpc_action_actiontype_hydstatus_eventdate | clicks 2/applystart 3/apply 5; geo enrich from MySQL; spend=cpc×clicks; counts capped at 1; `actionstatus=1` |
| pageposperf | pageposperf.sql | `pageposperf_day` | postingid_jobstatus_jpt_pvc_campaignid_cpc_action_hydst_hour_eventdate | `j_jpt=2`, avg page/position |
| aicc | aicc.sql | `aicc_day` | affiliate_placement_jpt_action_hydst_hour_date | hourly imp/click/apply |
| botclick | botclick.sql | `botevents_day` | impgrp_ip_epoch_posting_jpt_pvc_campaign_cpc_action_cstatus_eventdate | action 2 or 5 |
| bidopt | bidoptimizer.sql | from `indexname`/`indextypename` props (ADA reads alias `es-raptor-index-read-bidoptimizer`, type `optbid_day`) | §6.6 | eligibility/PYP |
| (CTR feed) | impclicks-by-pvc-con-rank.sql | CTR index (`bidoptctrindexname`) | — | imp/click/apply per eventdate,pvc,con,rank |
| elk | ELKLogsAnalyzer | — | — | CSV to S3 |
| custom | any SQL | optional `indexname`… or CSV (`opsqls3loc`) | `indexdockeycols` | |

perfrpt extras: MySQL `dbglobal.locations` ⨝ lookupcountries/cities/states (conn string from S3 `sqlconnfile`, `server;uid;pwd`, port 3306); `days_in_campaign` via corvids-api `/job/daysincampaign/{cid}/{postingid}` for jpt=2; `insertedtimeutcepoch`, `modifieddate`; optional new-doc upload to `<s3newdocsloc>/year=Y/month=M/day=D/<uuid>.log` in buckets of 5000; optional refresh/flush; optional ADA click-count sanity check (`doadastatuscheck`) — **calls `/perf/ppc/allcampaigns/<date>` which does not exist in ADA** (B-R6).

### 6.5 Indexing modes
| Mode | Behaviour |
|---|---|
| `alwaysreindex=true` | bulk-index every doc (overwrite) |
| default | `getMultiDocuments(keys,[insertedtimeutcepoch])`; **missing** doc ⇒ new, indexed only if `indexonlynewdocs` (insertedtimeutcepoch = run broadcast epoch); **existing** doc ⇒ reindexed (keeping inserted epoch) only if `indexupdateexistingdocs` |
| batching | `bulkindexbatchsize` default 1000 (10 for pageposperf/aicc/botclick); optional retries `indexwithretries`/`maxindexretry`(5); failures into `FailedIndexItem` accumulator; optional driver `reindexfaileddocs` |

⚠ `bidopt` with both `indexonlynewdocs=false` and `alwaysreindex=false` indexes nothing.

### 6.6 BidOptimizer (BidOptimizer.java; driver `runBidOptimizer` DailyAggregation l.400-718)
Prereqs: `indexname`, `indextypename`, `bidoptctrindexname`, `bidoptctrindextypename` (else throw); S3 `bidoptimizer.sql` (`sqls3loc`) and `qry-impclickctr.json` (`esquerys3loc`).

```mermaid
flowchart TD
  L[tbl_avlogs] --> SQL[bidoptimizer.sql: only impression groups containing a click, jpt IN 1-4]
  SQL --> SC[selcpc = reccpc for jpt 1/3/4 else cpc; maxjp,maxcpc per group;<br/>impressionscore=selcpc/maxcpc; relevance; weighted=0.7*rel+0.3*imp; adrank=weighted*selcpc]
  SC --> P[repartition by impression_group_id, sort group,action,adrank]
  P --> M{bidoptmodel}
  M -->|1| M1[PYP = next.adrank / evt.weightedscore]
  M -->|2| M2[ctr from pvc_con_rank hist; quality=weighted*ctr; adrank=selcpc*quality; PYP = next.adrank / evt.qualityscore]
  M1 --> CAP[cap PYP at orig CPC; default CPC; floor if bidoptfloorpypon: PYP >= pct*cpc]
  M2 --> CAP
  CAP --> NI[click/apply events copy PYP from matching impression key group+posting+campaign]
  NI --> EL[eligibility]
  EL --> IDX[index per §6.5, key getKey]
  IDX --> N[notify]
```
* SQL scores: `relevancescore = maxjp>0 ? ((log((maxjp-j_p+1)/maxjp)+1*100) − j_p/maxjp) : 100` (precedence quirk `+1*100`, B-R10). `adrank = selcpc>-1 ? weighted*selcpc : 0`.
* Partitioning: `coalesce(1)` if `coalescedpartition`, else `repartition(min(count default 10, numPartitions), impression_group_id)`.
* PYP computed only for PPC(2)/AGGREGATED(3). Floor: `bidoptfloorpyppercent` default 75 (0-100).
* Historical CTR: key `pvc_con_rank`; S3 cache `raptor/historical-ctr/pvcconrank-ctr.json` (bucket `s3opbucket`, TTL `bidoptcachedurationforctrdata` default 5400 s; `bidopts3histctrloc`). If missing/empty → compute via `qry-impclickctr.json` on CTR index (filters `providercode.keyword`,`companyname.keyword`,`rank`; agg clicks/impressions, 0 if impressions=0) for each distinct (j_pvc,j_con,j_p); missing keys fetched on the fly and written back. Model 2 sets `j_costtype` (-1 if null) only here.
* **Eligibility (`eligibleforbilling`)**: APPLY_START ⇒ PYP=CPC; first apply-start per key ELIGIBLE; for DURATION/JPW/PPC also needs campaign status ACTIVE(1) or ACTIVE_ADTECH(11); other jpts always eligible. CLICK ⇒ ELIGIBLE only if MANUAL (actiontype 0) **and** no apply-start for same key (same campaign-active rule). Auto clicks, clicks with applies, impressions, apply-completes ⇒ 0.
* Doc key `getKey`: `utc_ts_epoch_impgrp_ip_nxtpvc_postingid_jpt_pg_p_campaignId_action_actiontype_eventdate` (campaignId = `campaign_id` for PPC/AGGREGATED else `campaign_next_id`).
* Hard failure: processed events ≠ partition events ⇒ RuntimeException ⇒ exception marker in S3 ⇒ **loop stops**.

### 6.7 Notifications (Plutus) and delay logic
| Source | Behaviour |
|---|---|
| perfrpt | state in S3: `s3plutusnotificationloc` (last-notified ms), `s3plutusnotificationmsgloc` (last msg), `s3plutusdelaynotificationloc` (delay ms), `s3perfrptlaststarttimeloc` (last job start). With `updatenotificationwatermarks`: save start; delay defaults to `delaysnsnotification`; if `(thisStart−lastStart)+indexingTime > delay` ⇒ delay=that; if ≥ `delaynotificationdamping`(2)×default ⇒ reset to default. Notify if `alwaysnotifyplutus`, or never notified, or `now−lastNotified > delay` (and with `notifyplutusonlyfornewdocs` require new docs) |
| bidopt | notify if `alwaysnotifyplutus` or (new docs and `notifyplutusonlyfornewdocs`); **no delay/watermarks** |
| message | to `plutussns`: `"<UTC now> Raptor Aggregation Done for yyyy-m-d"` (non-zero-padded date) |
| cluster msg (bidopt) | per new `j_nxtpvc` → `plutusclustersns`: `PlutusClusterMsg(nxtpvc,jpt,yyyy-mm-dd,costtype)` built via `concatMessageFields` `pvc&&jpt&&costtype` |

### 6.8 EMR step / resubmission
`EMRJobStepConfig` JSON (S3 `s3configloc`): `clusterid, classname, stepname, deploymode, jarloc, jarargs, resubmit, snstopicarn, s3configloc`. `SparkStepSubmitter` invokes the lambda by name (us-east-1) with the JSON as escaped string; swallows exceptions. `pingrestendpoint` hits corvidsapi/adaapi/plutusapi ELBs after the run. Exception handling: `saveExceptionMessageToS3Log` (`logcontaggexcp`, loc `s3contaggexcplogloc`); next start clears it if `cleanerrorlogonstartup`; `previousRunHadException()` blocks resubmission.

### 6.9 Option inventory (`RaptorConstants`/`CmdLineOptionConfiguration`)
logprob, checkpending, plutussns, plutusclustersns, runlocal, esquerys3loc, sqls3loc, sqls3file, s3configloc, s3logsfolder, s3opbucket, esurl, aggindex, runasof/runfrom/runto, year/month/day/hour/hours, everyndays, lastnhours, env, aggtype, hydratedlogs, parquetformat, sssp, sdmrs, indexsuffixmmyyyy, logcontaggexcp, s3contaggexcplogloc, cleanerrorlogonstartup, custom (indexname, indexaliassuffix, indextypename, indexdockeycols, writetoindex, writetos3), emrstepsubmitlambda, invokestepsubmitlambda, notifyemrstepsubmitsns, pingrestendpoint, corvidsapi.elb, adaapi.elb, plutusapi.elb, delaysnsnotification, coalescedpartition(+count), s3plutus* locs, s3perfrptlaststarttimeloc, alwaysnotifyplutus, notifyplutusonlyfornewdocs, updatenotificationwatermarks, delaynotificationdamping, refreshindex, flushindex, flushindexwaitifongoing, bulkindexbatchsize, indexonlynewdocs, indexupdateexistingdocs, alwaysreindex, indexwithretries, maxindexretry, doadastatuscheck, reindexfaileddocs, s3newdocsloc, s3newdocsbucketsize, bidoptmodel, bidoptctrindexname/typename, bidoptfloorpyppercent/on, bidopts3histctrloc, bidoptcachedurationforctrdata, sqlconnfile. **Per-env values for these live in S3 property files, not in the repo** (not verifiable here).

### 6.10 Raptor bugs / gaps
| # | Issue | Location |
|---|---|---|
| B-R1 | Failed-item branch for update-existing uses `new_datatoindexmap.get(item.id)` instead of the existing map ⇒ failed content null | `BidOptimizer.java` ~395-415; `PerfReportPartitioner.java` ~497-503, ~585 |
| B-R2 | `SparkStepSubmitter.submitStep` swallows exceptions — silent loop death | `SparkStepSubmitter` |
| B-R3 | Any bidopt count mismatch halts the loop with no alert except S3 marker | BidOptimizer |
| B-R4 | `PerfReportPartitioner` only prints exceptions (no accumulation) | PerfReportPartitioner |
| B-R5 | O(n) location lookup per row over broadcast list | `PerfReportPartitioner` ~321 |
| B-R6 | `doadastatuscheck` calls `/perf/ppc/allcampaigns/<date>`; endpoint absent in ADA | `DailyAggregation.java:1584` (ADA grep: no match) |
| B-R7 | MySQL credentials in S3 plain `server;uid;pwd` string | `sqlconnfile` |
| B-R8 | `lastnhours` only looks at today's partition (hours across midnight lost) | `Utilities.generateAdLogLastNHourlyBucketsFromNow` l.532-554 |
| B-R9 | Prod ES endpoint hard-coded; differs from ADA's prod raptor domain | `RaptorConstants`/`AvengerConstants` |
| B-R10 | SQL precedence `+1*100` in relevance score | `bidoptimizer.sql` |
| B-R11 | `addDelay` unused; every `evtdata` logged at info | DailyAggregation/BidOptimizer |
| B-R12 | `customDateRangeIsValid` requires same month; `hour=` listing for whole day per prefix = S3 list per call | `AggregationJobInitializer` ~330 |

Tests (4 + 2 JSON): `BidOptimizerTest`, `DatasetPartitionProcessorTest`, `EventDataTest`, `PlutusClusterMsgTest`; resources `EventsData.json`, `SingleImprEventsData.json`. No driver/resubmit/notification tests.

## 7. kosmos-raptor-scheduler (Spring Cloud Function Lambda, java17, 512 MB, 600 s, SnapStart)

```mermaid
sequenceDiagram
  participant R as Raptor
  participant Q as SQS day-finish (via SNS)
  participant S as Scheduler Lambda
  participant A as ADA
  participant T as SNS frame-finish
  R->>Q: "<ts> Raptor Aggregation Done for 2024-5-9"
  Q->>S: batch_size=1
  S->>S: regex \b\d{4}-\d{1,2}-\d{1,2}\b
  S->>A: GET http://ADA_URL/ada/perf/ppc/bidopt/perf/providers/{yyyy-MM-dd} per day
  A-->>S: [{key:{nxtpvc,j_costtype,jpt},doc_count}]
  S->>T: per provider {"j_nxtpvc","j_jpt","day","j_costtype"}
```
Logic (`SQSMessageConsumerService.consumeSQSMessages`): `today`=UTC midnight; `minDate=today−3d`. If message date == today ⇒ from=today,to=today+1 (replay current day). Else from=max(date, minDate), to=today (exclusive). For each day in [from,to) call ADA, tag `day`, aggregate; publish **one SNS message per provider-day** (not "earliest date" as README states).
Config: `ADA_URL` env, protocol http port 80 (port unused), HTTP/2 client, timeout 10 s; SNS us-east-1; `TARGET_ARN` env. Errors: 404→ResourceNotFound, non-200/204→FailedRequest, parse→InvalidResponse, IO→InternalServer. SQS source mapping with DLQ `…-dlq`; IAM: SNS publish, KMS alias `alias/kosmos/kosmos-iac-new`, `sqs:*` on queue+DLQ; VPC subnets per env (listed in `iac/*-now-core/main.tf`).

Gaps: **`list` is overwritten per message** (`list = retrieveRecordsDateRange(...)`, not `addAll`) — with batch_size=1 harmless, any batch>1 loses earlier messages (`SQSMessageConsumerService` consume loop); `retrieveRecordsDateRange` warning logs `from` after it was incremented; no auth on ADA (internal ELB http); a failed day throws and the whole message retries to DLQ; README says message topic names are dev-only and describes aggregation that is not implemented; qa/prod tf identical to dev except values. Tests: 7 files (client, config, service, exceptions).

## 8. kosmos-emr-step-submit-lambda (java17, 512 MB, 60 s)

* `EMRStepSubmitHandler` (`RequestHandler<SNSEvent,Object>`): reads **only `getRecords().get(0)`** SNS message → `SparkStepManager.submitStep()`. `EMRStepSubmitHttpHandler` (`RequestHandler<String,Object>`) takes the JSON string directly (the one Raptor's `SparkStepSubmitter` invokes by name).
* `SparkStepManager`: parses JSON `clusterid, classname, stepname, deploymode, jarloc, jarargs, s3configloc`; requires clusterid, classname, jarloc, deploymode non-empty (else logs "Some srguments appears to be invalid" and **does nothing**); deploymode other than client/cluster → `client`; stepname default `Step - <uuid>`. `jarargs` is a CSV `k=v,k2=v2` map (always adds `-s3configloc`). Step = `script-runner /usr/bin/spark-submit --deploy-mode <m> --class <cls> <jar> <k> <v>…`, `ActionOnFailure=CONTINUE`, `AddJobFlowSteps`, sleeps 10 s, then `DescribeStep` and logs state.
* TF per env: dev `kosmos-raptor-stepsubmit-handler`, SNS `okeanos-tasks`; qa/prod `kosmos-raptor-tasksubmit-handler`, SNS `awsqaus|awsprodus-kosmos-raptor-tasks`; prod in account 165537280984 (`prod-now-emr`); `aws_sns_topic_subscription topic_lambda` protocol lambda; IAM: EMR AddJobFlowSteps, S3, SNS.
* Gaps: no dedupe/idempotency — duplicated SNS+lambda invocation (both default paths in Raptor are enabled together when `invokestepsubmitlambda=true`) would queue two steps; ignores additional SNS records; JSON parse failure just prints stack trace and returns success; `jarargs` values containing `=` or `,` are truncated/dropped (`split("=")` length==2 only); `ActionOnFailure=CONTINUE`; no `ConfigPropertyReader` usage elsewhere; no tests in repo.

## 9. kosmos-ada-api

Spring Boot 3.3.4, framework 2.0.9, `server.servlet.context-path=/ada`. **No authentication/authorization** anywhere (no Security dependency, no filters); client IP only logged. Throttling flags (`spring.mvc.throttling.*`) are properties only. OTel traces to SignalFx (tokens in prod/qa properties files — secret in repo, B-A4). Query templates fetched from S3 (`<bucket>/ada/es-queries`, `ada/dsl-queries`; local profile `environment=appSettings` loads classpath) and cached **forever** in a static `THashMap` (`QueryBasedService.fetchedQueries`, not thread-safe); `/flush/{service}/queryfile?fileName=` evicts. App properties file re-read from S3 `configurations/app/ada_application.properties` every 5 min (`s3.app.prop.checker.cron.expression`). Daily-agg limit files `ada/query-limits/limits-yyyymmdd.txt` produced by a cron (`ada.daily.agg.limits.detection.cron.expression` 1 min dev/qa, 2 min prod) to size agg terms (`$cpclimit$`, `$providerlimit$`…).

ES targets: **Raptor cluster** `aws.es.endpoint.raptor` for aliases `es-raptor-index-read-{jobperf,aicc,pageposperf,botevents}` (types `jobperf_day`, `aicc_day`, `pageposperf_day`, `botevents_day`); **BIDOPT cluster** `aws.es.endpoint.bidopt` for `es-raptor-index-read-bidoptimizer` / `optbid_day`. Legacy `avlogs/jobs`, `realizedcampaigns/campaignrealized`.

### Endpoints
| Controller / path | Params | Target (index, template) | Likely consumer |
|---|---|---|---|
| **PerformanceInsights `/perf`** | | | |
| GET `/ppc/bidopt/efbevents/{from}/{to}` | epoch; max 30 min (`validateDateInterval`) | BIDOPT; Rosetta `qry-efb-events-for-plutus.sql` (`j_jpt=2, eligibleforbilling=1`, range on `utc_timestamp_epoch`, size 10000, fields j_pvc,campaign_id,orig_cpc,cpc,j_postingid,a_affiliate_id,utc_timestamp_epoch,action,impression_group_id,ip_address,eventdate,refcode,useragent,s_cc,eventid,arbitrage,j_nxtid) | .NET Plutus |
| GET `/ppc/bidopt/efbevents/{nextprovidercode}/{from}/{to}` | max 60 min | `qry-efb-next-provider-events-for-plutus.sql` (no jpt filter; `j_nxtpvc.keyword`; fields add campaign_next_id, job_title, j_cntry, j_jpt, j_costtype, j_creatorId) | Plutus (NEXT) |
| GET `/ppc/bidopt/rawdoc/{providercode}/{from}/{to}` | max 60 min | `qry-efb-provider-events-for-plutus.sql` (`j_pvc.keyword`, jpt=2) | Plutus |
| GET `/ppc/bidopt/perf/providers/{day}` | yyyy-MM-dd | native `qry-bidopt-perf-for-a-given-day-by-nextprovider.json` (`eventdate`, `eligibleforbilling=1`, non-empty `j_nxtpvc`; composite agg `groupByProviderJpt` on nxtpvc/jpt/j_costtype/j_creatorId) → returns buckets | **raptor-scheduler** |
| GET `/ppc/bidopt/pccjtsdetail[/v1]/{op1}/{from}/{op2}/{to}` | op1/op2, action/actiontype/eligibleforbilling filters, optional group-by (country/ip/impression) | BIDOPT; `qry-bidopt-pccjts-performance-*.sql` with `$jpt$=2` | reports |
| **ProviderInsights `/provider`** | | | |
| GET `/ppc/perf` | | `qry-all-providers-performance.json` | |
| GET `/ppc/perf/clickexport[/v1]/{providercode}/{op1}/{from}/{op2}/{to}` | | `qry-provider-performance-for-clickexport*.json` (`ClickExportServiceImpl`) | click export |
| **AffiliateInsights `/affiliate`** | | | |
| GET `/perf/{from}/{to}`, `/perf/{ondate}` | dates | `qry-all-affiliates-performance-by-day.json` | |
| **BotClick `/bot`** | | | |
| GET `/clicks/{op1}/{start}/{op2}/{end}[/fields/{csv}]` | | `qry-botclick.sql` (botevents) | |
| **Reporting `/reporting`** | | | |
| GET `/bidopt/esquery`, `/bidopt`, `/bidopt/csv` | stored query file params | BIDOPT cluster, native / Rosetta | |
| GET `/jobperf`, `/jobperf/query/execute`, `/jobperf/esquery`, `/jobperf/csv` | | jobperf alias | |
| GET `/aicc`, `/aicc/csv` | | aicc alias | |
| GET `/{index}/{type}/esquery/execute`, `/{index}/{type}/execute`, `/csv/{index}/{type}/execute` | arbitrary index/type | | |
| GET `/translate/sql` | S3 DSL file | returns translated ES | |
| POST `/flash/submit/request` | custom report SQL | submits to Raptor cluster via SNS msg file `raptor.flash.s3configloc` / requests `raptor.flash.request.s3loc` (`monster-avengers[-qa|-prod]/flash/…`) | ops |
| GET `/download?filePath=` | S3 path | **arbitrary S3 read** (B-A1) | |
| GET `/trending/soc3`, `/trending/searchquery`, `/trending/event` | | `TrendingEventDetector` | |
| **GeoInsights `/geoinsights`** | | | |
| GET `/latlongfrommonstergeo`, `/boundingbox`, `/geomidpoint`, `/haversinedistance`, `/latlongofplace`; POST `/latlongofplaces`; GET `/esquery`, `/dslquery` | | pure math / jobperf | |
| **Rosetta `/rosetta`** (experimental) | | | |
| POST `/v1/esdsl/query`, `/v1/esdsl/execute[/{index}/{type}]`, `/v1/esdsl/execute/domain/{d}/index/{i}/type/{t}`, `/v1/esquery/execute[/index/{i}/type/{t}]`, `/v1/query/execute` | raw DSL/ES body | any domain/index | |
| **UserActivity `/user`** | | | |
| GET `/activities/jobperf`, `/generatehash` | | jobperf by hashed user | |
| **Utility** | | | |
| GET `/flush/{service}/queryfile?fileName=`, GET `/` (AppInfo), GET `/property/{propid}` | | | ops |

Date guards: `DateValidatorServiceImpl` (30/60-min windows for efb endpoints). `GlobalExceptionHandler` maps to `ExceptionJSON`.

### ADA gaps
| # | Issue | Location |
|---|---|---|
| B-A1 | Unauthenticated `/reporting/download?filePath=` reads arbitrary S3 path; `/property/{id}` exposes properties; `/rosetta/*` & `/reporting/{index}/{type}/…` run arbitrary ES queries | `ReportingInsightsController.java:374`, `RosettaController.java:43-208` |
| B-A2 | `efbevents` size capped at 10000, no pagination/scroll → silent truncation of billable events in a window | `qry-efb-*.sql` |
| B-A3 | Template filename typo `...json.json` | `es-queries/qry-bidopt-efb-events-for-a-provider-for-a-given-epochrange.json.json` |
| B-A4 | SignalFx tokens committed in `application-qa/prod.properties` | `src/main/resources` |
| B-A5 | `fetchedQueries` static non-synchronized `THashMap`; infinite cache until manual flush | `QueryBasedService.java` |
| B-A6 | `/ppc/bidopt/perf/providers` NPE if `aggregations`/`groupByProviderJpt` missing; composite agg only reads first page (no `after_key`) | `BidOptServiceImpl.getProviderPerformanceForDay` |
| B-A7 | `System.out.println` of params in prod path | `BidOptServiceImpl.getProviderEligibleForBillingEvents` |
| B-A8 | `/perf/ppc/allcampaigns/{date}` called by Raptor does not exist | see B-R6 |

Tests (65): controllers, services (BidOpt, Bot, ClickExport, Geo, JPC, ProviderCampaign, Reporting, Rosetta, TrendingEventDetector), pojos, config.

## 10. Cross-repo bug / risk summary (priority)
1. **No retry/DLQ on hydration drop paths** (H1/H2) → silent revenue-event loss before Raptor.
2. **Raptor loop is fragile**: exception marker or silent submit failure halts forever (B-R2/B-R3); no alerting seen in code.
3. **Eligibility divergence**: corvids-api `eligibleforbilling` (job doc) vs Raptor `eligibleforbilling` (event doc) share a name but different semantics.
4. **efbevents truncation** at 10000 (B-A2) — billing correctness risk.
5. **Duplicate step submission** risk (SNS + lambda both enabled).
6. **Security**: unauthenticated writes (corvids-api), arbitrary query/S3 read (ADA), secrets in repo/S3.
7. Scheduler batch>1 overwrite bug; README/doc drift.

## 11. Not verified / out of scope
* Per-env Raptor properties and EMR step JSON (in S3, not in repos); firehose/S3 writer of hydrated logs; .NET Plutus consumer code; hydration IaC/spinnaker and ES index mappings (no mapping files); `HistoricalCtrDataCollector`, `AICC/BotClick/PagePosition` partitioners were summarized from the driver/SQL rather than line-by-line; `Utilities` MySQL path.
