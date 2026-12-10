# SSET → Kosmos → Plutus → Billing: Code-Verified Flow

Built from the code, not from Confluence. Each hop lists the evidence. Items marked **NOT IN REPOS** could not be verified.
Paths are relative to `monster-next` unless prefixed `P4:` (`perforce-code-2\.NET\Monster\Apps\JobAds`).

## 1. Verified flow

```mermaid
flowchart TD
  A[jobs-sse-tracking POST /v1/record] -->|Kinesis ...-jobs-sset-events| E[jobs-sset-enrichment KCL]
  A2[jobs-cset-tracking-apply-complete] -->|same Kinesis stream| E
  E -->|PutEvents bus ...-jobs-sset-events| EB{EventBridge}
  EB --> K[jobs-sset-target-kosmos-lambda]
  EB --> D[jobs-sset-target-datalake-lambda -> SNS -> GCP]
  K -->|cross-account Kinesis raw-user-events| H[kosmos-message-hydration]
  H -->|Kinesis hydrated-user-events| FH[(Firehose -> S3 logs: NOT IN REPOS)]
  FH --> R[kosmos-raptor Spark on EMR - self-resubmitting loop]
  R -->|index| ES[(Raptor ES: BIDOPT + JOBPERF)]
  R -->|SNS 'Raptor Aggregation Done for date'| Q1[SQS plutus-spark-day-finish]
  Q1 --> S[kosmos-raptor-scheduler]
  S -->|GET ada/perf/ppc/bidopt/perf/providers/date| ADA[kosmos-ada-api]
  ADA --> ES
  S -->|SNS per provider| Q2[SQS plutus-spark-frame-finish]
  Q2 --> P[P4: PlutusWorkerService]
  P -->|GET /perf/ppc/bidopt/efbevents/nextProvider/from/to| ADA
  P --> DDB[(DynamoDB billableclicks)]
  DDB -->|stream| L1[ppc-billing-event-to-s3-lambda]
  DDB -->|stream| L2[ppc-billable-event-to-ecomm-lambda]
  P -->|SNS campaign events| L3[ppc-campaign-event-to-s3-lambda]
  DDB --> CF[adtech-costfile-export] --> SFTP
```

## 2. Corrections to the earlier summary

1. **Plutus does not read raw "clicks".** It reads *Eligible-For-Billing (EFB) events* from ADA.
   - Endpoint: `GET /perf/ppc/bidopt/efbevents/{nextProviderCode}/{fromEpoch}/{toEpoch}`.
   - Evidence: `P4: Components\Kosmos\Harnesses\AdaApiHarness.cs`, `PlutusWorker\DataProviders\BidOptRawEfbEventsProvider.cs:173`.
   - ADA runs the query `qry-efb-next-provider-events-for-plutus.sql`. Its filter is `eligibleforbilling=1, j_nxtpvc=<code>, time window`.
   - Max window: 30 min (all providers) or 60 min (per provider).
   - Plutus also calls ADA `PostRosettaExecuteQueryOnIndex` for the IP-address (bot/blacklist) lookup in `IpAddressRepository`.
2. **Billing eligibility is decided in Raptor, not Plutus.** `kosmos-raptor ... spark\BidOptimizer.java` (about lines 640-700) sets `eligibleforbilling`:
   - Every `apply_start` (action 3) is ELIGIBLE, once per `impressionGroup+posting+campaign`. For DURATION, JPW and PPC pricing it needs an ACTIVE campaign.
   - A manual click (action 2) is ELIGIBLE only if there is no apply_start for the same key, with the same campaign-active condition.
   - An auto click is never eligible.
   - `apply_complete` (action 5) is never billed.
   - Plutus validators (caps, budgets, IP and so on) then run on top of this set.
3. **Raptor is not a once-a-day job.** It is a continuous, self-resubmitting aggregation.
   - After each run, `DailyAggregation` publishes to the raptor-tasks SNS topic, and `kosmos-emr-step-submit-lambda` submits the next EMR step. It does not resubmit if the previous run had an exception.
   - The Plutus SNS "Aggregation Done for <date>" fires only when notification rules allow. The rules are `alwaysnotifyplutus`, `notifyplutusonlyfornewdocs` and an S3-stored last-notification/delay time.
   - So Plutus is triggered several times a day, per date.
   - Raptor reads from S3 `s3logsbucket/prefix*`. It writes at least the BIDOPT, JOBPERF and bot-click indices.
4. **Queue naming and roles** (a legacy replay path exists but is not used):
   - `mwwnowcore{env}-plutus-spark-day-finish`: consumed by `kosmos-raptor-scheduler` (Lambda).
   - `mwwnowcore{env}-plutus-spark-frame-finish`: consumed by PlutusWorker (`PlutusJob` → `GetPlutusSparkQueueMessageAsync`).
   - The .NET `PlutusSQSService.TryGetReplayTime`, `RequestReplay` and `CheckSparkProcessFinished` have **no callers**. This is dead legacy code that also reads day-finish. If it is ever re-enabled it will compete with the scheduler.
5. **Message key is `nextProviderCode`** (NOW/"Next" provider code, from hydrated `nxtid`/provider fields), not a generic provider code.
6. **Plutus has MySQL dependencies** I had not listed. These are `p_plutusworkerlatestclickepoch_sel_latest` (latest processed click epoch per provider), MySqlCampaignRepository and MysqlDailyCapRepository. Alongside these it uses DynamoDB (process-track, billableclicks), Pluto OpenSearch and the ADA API.
7. **Kosmos action ids** (`jobs-sset-target-kosmos-lambda\src\consts.ts`):
   - `job_impr`=1, `job_view`=2 (this is the Kosmos "click"), `apply_start`=3, `apply_complete`=5.
   - actionType `auto`=1.
   - Hydration adds job, provider and campaign data. It overrides CPC with the campaign `DefaultCpc`, and sets costType `NEXT_JOB_DCPC` for some campaigns.
8. **Billable-click table name.**
   - The `.Repositories\ConfigurationRepository` default is `monster-jobads-{env}-billableclicks`. This matches the ppc lambdas' IaC (`monster-jobads-ProdCloud-billableclicks`).
   - A second `PlutusWorker\Repository\ConfigurationRepository` copy defaults to `...-plutusworker-billableclicks`. This is **two divergent config copies**, and the real value comes from app config.
9. **ppc-billable-event-to-ecomm-lambda** sends only when `isBillable && source==="jpw.next"` (`handler.ts:31`). `source` is `jpw.next` when `jobtype==jpw`, else `now`. Streams INSERT and MODIFY only.
10. **ppc-billing-event-to-s3-lambda** writes INSERT/MODIFY images to two S3 layouts: the legacy `year/month/day/hour/` path, and a new `year=/month=/day=/hour=` Hive-style path.
11. **ppc-campaign-event-to-s3-lambda** is triggered by SNS (Plutus, campaign and provider topics). It is not triggered by the DynamoDB stream.

## 3. Confirmed unchanged
- Ingress and apply-complete both write to Kinesis `{prefix}{env}-jobs-sset-events`. Enrichment (KCL) reads it and publishes to an EventBridge **bus** with the same name.
- The Kosmos lambda writes to `{kosmosCorePrefix}-raw-user-events` (cross-account). Hydration reads it and writes `...-hydrated-user-events`.
- `kosmos-corvids-jobs-consumer` indexes jobs from `...-corvids-events` into the Corvids ES that hydration reads.

## 4. Still NOT verifiable from the repos
- Firehose from `hydrated-user-events` to S3 `monster-avengers/logs`. No IaC in the repos.
- EMR cluster and Spark step bootstrap, and the Raptor SNS to SQS subscription wiring (the Plutus SNS topic to `day-finish`).
- Which SNS topic or subscriptions deliver `frame-finish`. The scheduler publishes to it, but the subscription IaC is not present.
- The S3Sync lambda (cost file to SFTP), the Ecomm-billable-event-connector, the GCP publisher and Zaura Billing.
- Which of the two `ConfigurationRepository` copies is wired in the shipped Plutus service (needs a runtime or app-config check).
- ADA behaviour for providers returned by `perf/ppc/bidopt/perf/providers/{date}`, beyond reading the query templates.

## 5. Risks and gaps
- Billing correctness depends on the `eligibleforbilling` flag set in Spark. Campaign status is read from the *hydrated event* (`c_st`) and is not re-evaluated later.
- A 30 to 60 minute ADA window plus "continuous" Raptor means a late Raptor index write can be missed. Plutus relies on its latest-click-epoch (MySQL) and on replay to catch up.
- The dead replay code and duplicate config classes in Plutus are a maintenance risk.
