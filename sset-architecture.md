# SSET (Server-Side Event Tracking) Architecture Reference

> Purpose: fast-context doc for code review, business Q&A, and architecture questions on the SSET pipeline. Covers business rationale, repo roles, data flow, key files, and contracts. Source of truth design doc: Confluence "Server Side Tracking - Solution Conceptual Design" (WAR space, page 5357633572).

## Business Summary (what this system is and why it exists)
**What it is**: the backend pipeline that captures every user interaction on job search/apply pages (impressions, clicks, views, applies) and routes each event to the internal systems that need it (ad bidding/ranking, analytics/data lake), reliably and in near real time.

**Why it exists / business problem solved**:
- Replaces older, duplicated client-side tracking calls with **one standardized ingestion endpoint** — client teams send one simplified event; server-side "enrichment" adds/derives whatever each downstream consumer needs. This reduces client payload size/complexity and engineering effort when onboarding a new consumer.
- Guarantees events aren't lost even if a downstream consumer is slow/down (data buffered in Kinesis/S3, replayable).
- Supports **event replay** — if a downstream system (e.g. Kosmos bidding) has a bug or outage, historical events can be re-sent without asking users to regenerate traffic.
- Captures **bot traffic separately** so bot activity doesn't pollute bidding/analytics numbers but is still available for fraud/bot analysis.

**Who/what depends on this data (consumers)**:
- **Kosmos** (`kosmos-message-hydration` -> `kosmos-raptor`): powers ad bidding/ranking decisions (CTR = click-through-rate modeling, bid optimization) **and** feeds client billing: `kosmos-raptor` -> SNS -> SQS -> `PlutusWorkerService` (.NET) -> DynamoDB -> billing Lambdas -> **Zaura Billing** — i.e., this pipeline is a direct input to both revenue-impacting ad/job-ranking decisions AND client billing accuracy (confirmed cross-stack link, see Pipeline section below).
- **Data Lake** (via `jobs-sset-target-datalake-lambda` -> SNS): feeds company-wide analytics/BI/reporting (e.g. Looker dashboards referenced in design doc).
- Future consumers can be added by registering a new EventBridge rule/target without changing the ingestion API — **low marginal cost to onboard a new business consumer**.

**Scale (as sized in design doc, revisit periodically — figures are point-in-time)**:
- ~150 req/sec average, ~250 req/sec peak estimated load (impressions, job views/clicks, apply starts/completes).
- ~440 GB/month of event data at the time of sizing.
- Full-day replay for all consumers takes ~6 hours (Kinesis shard throughput constraint) — relevant when estimating recovery time after an incident.

**Business risk / tradeoffs to know**:
- **Event ordering is not guaranteed.** If a business question depends on "what happened first," this pipeline alone can't answer it reliably — downstream consumers must handle sequencing themselves.
- Routing of which consumers receive which events is controlled by a header-based flag (`x-sset-state`) rather than a managed UI/config — enabling/disabling a consumer for an event currently requires a code-level or client-header change, not a business-user-facing toggle.
- `kosmos-raptor` (bidding/CTR analytics) runs as **offline batch (EMR/Spark)**, not real-time — so bidding model inputs lag behind live traffic; this affects how fast business can react to traffic pattern shifts.

## Pipeline (one line)
```
Client
  -> jobs-sse-tracking        [Kinesis PUT: raw stream]
  -> jobs-sset-enrichment     [consumes raw Kinesis -> enriches -> EventBridge PutEvents w/ resource tags]
       -> EventBridge rule "kosmos"    -> jobs-sset-target-kosmos-lambda    -> Kinesis (mwwnow-row-user-events)
            -> kosmos-message-hydration (KCL consumer, enrich from ES, persist)
                 -> Amazon Firehose -> Amazon S3 (monster-avengers/logs)                    [log/archival branch]
                 -> kosmos-raptor (offline Spark/EMR batch analytics: CTR, bid optimization, log parsing)
                      -> SNS "mwwnowcoredev-plutus-spark-frame-finish"
                           -> SQS "mwwnowcoredev-plutus-spark-frame-finish"
                                -> PlutusWorkerService (.NET, JobAds stack)   [CONFIRMED cross-stack link - see below]
                                     -> DynamoDB (monster-jobads-awsdevus-billableclicks)
                                          -> ppc-billable-event-to-ecomm-lambda -> Kinesis (AdTech-billable-click-event-stream)
                                               -> Ecomm-billable-event-connector -> Zaura Billing
       -> EventBridge rule "datalake"  -> jobs-sset-target-datalake-lambda  -> SNS topic -> Data Lake
```
No ordering guarantee anywhere in the chain (explicit design tradeoff). Consumers must be idempotent / order-tolerant.

### CONFIRMED: SSET -> .NET JobAds cross-stack link (billing)
Earlier revisions of this doc stated there was **no confirmed code-level link** between the SSET (Java/Node/Spark) stack and the .NET JobAds stack. This has since been **confirmed via the team's own ground-truth architecture diagram**: `kosmos-raptor` publishes to an SNS topic (`mwwnowcoredev-plutus-spark-frame-finish`) which feeds an SQS queue of the same name, which is consumed by **`PlutusWorkerService`** (.NET, see `jobads-dotnet-services-architecture.md`). PlutusWorkerService writes billable-click records to DynamoDB (`monster-jobads-awsdevus-billableclicks`), which then flows through `ppc-billable-event-to-ecomm-lambda` -> Kinesis (`AdTech-billable-click-event-stream`) -> `Ecomm-billable-event-connector` -> **Zaura Billing** (3rd-party billing vendor).
This means **`kosmos-raptor`'s output is a direct, revenue-critical input to the billing pipeline**, not just an ad-bidding/CTR analytics sink — an outage or data-quality bug in `kosmos-raptor` can impact client billing accuracy, not only ad ranking.
Also note: the "Raptor" grouping in the ground-truth diagram bundles `kosmos-message-hydration`, Firehose, S3 log archival, `kosmos-raptor`, the SNS topic, and the SQS queue into one logical subsystem referred to as **"Raptor."**

## Repos

| Repo | Stack | Role | Trigger | Output |
|---|---|---|---|---|
| `jobs-sse-tracking` | Java/Spring | Stage1 ingress API | `POST /jobs-sse-tracking/v1/record` | Kinesis PutRecord (raw stream) |
| `jobs-sset-enrichment` | Java/Spring | Stage1->2 bridge, enrichment, routing | Kinesis consumer (KinesisWorker) | EventBridge PutEvents w/ resource tags |
| `jobs-sset-target-kosmos-lambda` | Node/TS Lambda | EventBridge target for Kosmos-tagged events | EventBridge rule `kosmos-enabled` | Kinesis PutRecord (Kosmos stream) |
| `jobs-sset-target-datalake-lambda` | Node/TS Lambda | EventBridge target for Datalake-tagged events | EventBridge rule `datalake-enabled` (default-on) | SNS Publish |
| `kosmos-message-hydration` | Java/Spring + KCL | Stage2 enrichment+persistence for Kosmos | Kinesis (Kosmos stream) consumer | Elasticsearch lookups, persisted/hydrated events |
| `kosmos-raptor` | Java/Spark (EMR) | Offline batch analytics, not real-time | Scheduled EMR/Spark jobs | CTR aggregates, bid optimization, ELK log parsing |

### Supporting and adjacent repositories

The core runtime path above is surrounded by deployment, data-lake, billing,
and validation repositories. See `repository-inventory.md` for the complete
map. Important additions are:

- `gloo-api-jobs-sse-tracking-v1` — deployment wrapper for the SSET API.
- `jobs-sse-enrichment` — separate repository with the same stated enrichment
  purpose as `jobs-sset-enrichment`; production ownership/lineage is not yet
  confirmed.
- `ds-sset_datalake-ams-dev-emr` — SSET data-lake/EMR infrastructure.
- `kosmos-raptor-scheduler` — Raptor completion to ADA/provider/Plutus message
  bridge.
- `ecomm-billable-events-connector` and `ecomm-billable-usage-consumer` —
  downstream Ecomm billing bridge and usage processing.
- `adtech-event-augmentation` — adjacent Adtech event augmentation path.
- `adtech-event-processing` — GAIA integration/API automation, not confirmed
  as a production event processor.

## Key files (jump-to for review)
- `jobs-sse-tracking/.../controller/JobsSseTrackingController.java` — entry endpoint, payload validation, known event types list, bot marking.
- `jobs-sse-tracking/.../service/KinesisPublisherService.java` — raw stream PutRecord logic, retry/error handling.
- `jobs-sset-enrichment/.../controller/EnrichmentController.java` — `/jobs-sset-enrichment/test` manual test endpoint only (not prod traffic path).
- `jobs-sset-enrichment/.../service/pubsub/eventbridge/EventBridgePublisher.java` — **routing logic**: reads `x-sset-state` header (format `kosmos-enabled_adtech-disabled`), builds EventBridge `resources` tags used by rules; bot events routed only to bot resource tag; datalake always enabled by default.
- `jobs-sset-enrichment/.../service/pubsub/kinesis/KinesisWorker.java` + `SsetMessageProcessor.java` — raw stream consumption.
- `jobs-sset-target-kosmos-lambda/src/index.ts` — handler; maps SSET detail -> Kosmos event via `eventMapper.ts`, sends via `publisher.ts` (`KinesisPublisher`, handles STS AssumeRole + retry on transient/expired-token errors, max 3 attempts).
- `jobs-sset-target-datalake-lambda/src/publisher.ts` — `transformToDatalakeEvent()` (field mapping/normalization incl. snake_case/camelCase aliasing), `encodeB3Headers()` (trace propagation), SNS publish with message attributes (`entityType`, `tenantId`, `eventType`, `b3`, etc.).
- `kosmos-message-hydration/.../stream/UserTrackingDataListener.java` — KCL `onMessage`; routes `impression` vs other actions to `ImpressionServiceImpl` / `RawEventServiceImpl`; periodic stats logging every 10s.
- `kosmos-raptor/.../spark/*` — `BidOptimizer`, `DailyAggregation`, `HistoricalCtrDataCollector`, `ELKLogsAnalyzer` — batch jobs, not part of real-time path.

## Contracts to know before changing code
1. **`x-sset-state` header**: string-encoded enable/disable map (`consumer-enabled` / `consumer-disabled`, joined by `_`). Parsed in `EventBridgePublisher.collectResourceTags()`. Any new consumer must follow this naming convention or routing breaks silently.
2. **Known event types** are a hardcoded allowlist in `JobsSseTrackingController` (`apply_start`, `apply_complete`, `job_view`, `job_impr`, `job_card_impr`, `job_click`, `test_event`). New event types require updating this list or requests are rejected (400).
3. **EventBridge `detail` payload** is the shared schema between enrichment service and both target lambdas — consumed as `ReceivedEventBridgeSsetEvent`/`EventBridgeMessage`. Changing enrichment output shape breaks both lambdas.
4. **B3 trace headers** (`x-b3-traceid`, `-spanid`, `-sampled`, `-parentspanid`) are propagated manually as a `~~`-delimited string through metadata — not automatic tracing; see `encodeB3Headers`/`extractHeaders` in datalake lambda.
5. **Bot traffic**: tagged upstream (`BotMarkingService` in `jobs-sse-tracking`), and in enrichment routing bot events bypass normal consumer tags and go only to the bot resource tag.

## Known tradeoffs / risks (from design doc + code)
- No cross-stage event ordering guarantee; consumers (esp. `kosmos-message-hydration`) must tolerate out-of-order/duplicate events.
- AWS credential/retry logic (STS AssumeRole, transient-error retry) is duplicated independently in each Node Lambda — no shared lib.
- `kosmos-raptor` is batch/EMR, decoupled from real-time flow — any "live" dashboard depending on its output has inherent lag.
- Routing control (`x-sset-state`) is a loosely-typed header string, not a versioned schema — fragile contract between client/caller and enrichment service.

## Quick answers to common business questions
- **"Why did event X not reach consumer Y?"** -> Check `x-sset-state` header value sent by client for that event, and whether an EventBridge rule exists for that tag. Check bot-marking (bots bypass normal routing).
- **"Can we replay lost/missing data?"** -> Yes, via EventBridge Archive/Replay (see design doc "Replay" section) or per-target S3 persistence. Full-day/all-consumer replay ~6 hrs due to Kinesis shard limits; replaying a single consumer is faster.
- **"What happens if a downstream consumer (e.g. Kosmos) is down?"** -> Events persist in Kinesis/EventBridge/S3 upstream; no data loss, but that consumer falls behind until it recovers or events are replayed.
- **"How do we add a new tracking destination/partner?"** -> Add an EventBridge rule + a new target Lambda (pattern: copy `jobs-sset-target-datalake-lambda` or `-kosmos-lambda`); no change needed to the client-facing ingestion API or `jobs-sse-tracking`.
- **"Does this affect ad bidding / revenue?"** -> Yes — `kosmos-raptor` consumes this data for CTR/bid optimization. It runs as a scheduled batch job, so bidding inputs are not instantaneous.
- **"Does this affect client billing?"** -> Yes — `kosmos-raptor` also publishes to SNS/SQS consumed by `PlutusWorkerService` (.NET), which writes billable-click records to DynamoDB feeding the Zaura billing pipeline. A bug or delay in `kosmos-raptor` can directly affect billing accuracy/timeliness, not just ad ranking.
- **"Is bot traffic counted in our metrics?"** -> Bots are tagged and tracked separately (not silently dropped), routed to a distinct resource tag so they can be excluded from business metrics but still analyzed.
- **"What's the cost driver of this pipeline?"** -> Message volume x size (S3 PUT/storage, Kinesis shard-hours, Lambda invocations). See design doc "Costs" section for the original sizing model; re-estimate if traffic materially changed since.

## When reviewing a PR in one of these repos, check
- Does it touch the EventBridge `detail` shape? -> verify both target lambdas (`jobs-sset-target-kosmos-lambda`, `jobs-sset-target-datalake-lambda`) still parse it.
- Does it add an event type or consumer? -> update allowlist in `jobs-sse-tracking` controller AND `x-sset-state` tag convention AND corresponding EventBridge rule.
- Does it change Kinesis stream names/ARNs or EventBridge bus/rule names? -> check `AwsConfig`/env vars in each repo, and IaC (`iac/` dirs) + Spinnaker/Jenkins pipeline files.
- Does it change retry/credential logic in a Lambda? -> check if the same pattern should be mirrored in the sibling target lambda for consistency.
