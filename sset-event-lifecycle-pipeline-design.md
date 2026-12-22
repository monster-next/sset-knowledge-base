# SSET Event Lifecycle Pipeline - Solution Design (v4)

Status: draft for review. Author: solution-architecture session. Scope: design only; no component repo is changed by this document.

Tags: **[KB]** verified in knowledge base, **[CODE]** verified in code, **[USER]** stated by the user, **[CALC]** my arithmetic, **[ASSUME]** assumption to validate.

---

## Architecture summary

**What we are building:** a parallel, real-time pipeline that keeps **one row per SSET event**, created at SSE-Tracking entry and updated by every component (ingest, enrichment, Raptor, Plutus) with a status and a reason code, and that **streams every change** to the teams that need it. **Sources are tap-first [USER]:** the existing Kinesis `jobs-sset-events`, the `job-sset-event` bus (new rule), the hydrated stream and the `billableclicks` DynamoDB stream supply "reached" and Plutus decisions with no code change; a flagged async component emit is added only where the reason exists nowhere downstream (SSE-Tracking rejects, enrichment validation, hydration silent drops, Raptor), see 4.1. The existing processing path is not changed. **MVP:** taps plus those four emits into one stream and one writer; some loss in the emit path is accepted for the MVP and closed later (section 12a).

```mermaid
flowchart LR
  SRC["Sources: taps on existing feeds (Kinesis, bus rule,<br>hydrated stream, billableclicks stream)<br>+ flagged emits: SSE-Tracking rejects, enrichment validation,<br>hydration drops, Raptor reason"] --> BUS[lifecycle-events<br>Kinesis]
  BUS --> W[Lifecycle writer] --> ROW[("event_lifecycle<br>DynamoDB, 1 row/event<br>WRITE SIDE")]
  ROW -- "daily archive job<br>(copy, verify, then TTL delete)" --> ARC[("S3 cold tier<br>Parquet")]
  ROW --> CS[DynamoDB change stream] --> PIPE["Subscription layer<br>EventBridge Pipes (terminal-state filter, no custom code)"]
  PIPE --> STR["Existing job-sset-event bus<br>source=sset.lifecycle, rule per team<br>(one final artifact per event)"] --> T["Pixel tracking,<br>Pricing engine, other teams<br>(Lambda or other target per rule)"]
  STR --> IDX[Indexer] --> VIEW[("Read view<br>OpenSearch")] --> API[Query API] --> Q[Team lookups and filters]
```

| Layer | Component | Role |
|---|---|---|
| Sources (tap-first, see 4.1) | Taps on Kinesis `jobs-sset-events`, a new rule on the bus, the hydrated stream and the `billableclicks` stream; flagged async emits only in SSE-Tracking, enrichment, hydration and Raptor | Never block or fail the component; flagged, bounded buffer. Taps need no code change |
| Write side | `lifecycle-events` -> lifecycle writer -> DynamoDB `event_lifecycle` | Single writer, version-conditional `UpdateItem`; the source of truth for current state |
| Real-time push (final artifact per event) | DynamoDB change stream -> EventBridge Pipes (terminal-state filter) -> existing `job-sset-event` bus (`source=sset.lifecycle`, `detail-type=LifecycleFinal`) -> one rule per team (Lambda or other target); see 4.3 | Teams get their own rule and target (same pattern as the datalake/kosmos lambdas); no custom publisher code; versioned message contract |
| Pull | Indexer -> read view (OpenSearch; ClickHouse is an alternative) -> Query API | Live lookups/filters without touching the row table; PII masked per consumer |
| Archive (cold tier) | Daily job copies rows older than N days to S3 (Parquet), verifies, then they leave DynamoDB by TTL; see 4.3 | Audit, replay, future `billableclicks` replacement. Not a consumer interface. No separate Firehose pipeline in the MVP |

**Key decisions:** DynamoDB holds the row (keyed, fast, per-attribute updates); no team reads it directly; consumers get their own rule on the `job-sset-event` bus (via Pipes) or use the read view; the read view and the daily-archived S3 cold tier are copies. **No message loss:** at-least-once at every hop, idempotent writes, DLQs with redrive on every consumer, and daily reconciliation plus stuck-row alerts (section 10a). **Open:** the read-view technology (section 4.2a), pending the consumers' query needs. **Scale:** ~2M events/day today, ~20M/day target; about $2.2k/month for the core plus roughly $0.7-1.7k for the read view **[CALC]**, see 3.3b.

---

## 1. Problem and goals

SSET has one persistent store, DynamoDB `billableclicks`, and it holds only the events Plutus processes **[KB]**. Nobody can answer "what happened to event X?" Other teams (pixel tracking, event analytics, pricing engine) need event data in real time. BI's pipeline is reporting-only, so it cannot provide real time **[USER]**.

**Core idea [USER]:** a new data store with **one row per event**, created when the event enters SSE-Tracking and **updated by every component** that decides something about it (accepted/rejected, duplicate, enrichment outcome, Raptor eligible or not, Plutus billable or not, each with a reason). The store **emits changes in real time** to consumers.

### Goals
- G1. One row per event holding the current state and the outcome/reason of every stage.
- G2. Real-time emit of row changes to pixel tracking, pricing engine and analytics.
- G3. Reasons for every non-billable / dropped / duplicate decision, from SSE-Tracking, enrichment, Raptor and Plutus.
- G4. Zero impact on the existing hot path: no added latency, no new failure coupling.
- G5. Billing-grade correctness (idempotent, order-independent, replayable, auditable) so it can replace `billableclicks` as the event/history store later.
- G6. Sized for ~20M events/day within a year, with headroom.

### Non-goals
- The UI/search experience (an existing ES, owned by us, already serves it) **[USER]**.
- BI/Snowflake reporting and the existing datalake/GCP path (unchanged) **[USER]**.
- Changing billing decisions. This pipeline records decisions; it does not make them.
- Replacing Plutus's transactional billing writes (a later phase, section 11).

---

## 2. Current state (verified) and gaps

### 2.1 Pipeline **[KB][CODE]**
`jobs-sse-tracking` (POST `/v1/record`) -> Kinesis `{prefix}{env}-jobs-sset-events` (apply-complete service also writes `offsite_apply_complete`) -> `jobs-sset-enrichment` (KCL) -> EventBridge -> `target-kosmos-lambda` and `target-datalake-lambda`. Kosmos branch -> hydration -> S3 -> Raptor (Spark/EMR) -> SNS/SQS -> PlutusWorkerService -> DynamoDB `billableclicks` -> ppc lambdas / costfile export. Datalake branch -> SNS -> GCP -> datalake -> BI (moving BigQuery -> Snowflake) **[USER]**.

### 2.2 Enrichment filters events, so EventBridge alone is not a complete tap **[CODE]**
| Behaviour | Where | Effect |
|---|---|---|
| Allowlist `job_impr, job_view, job_click, apply_start, apply_complete, offsite_apply_complete`; others skipped | `SsetMessageProcessorImpl.onMessage` | `job_card_impr`, `test_event` never reach EventBridge |
| Any validation failure drops the whole batch | `EventBridgePublisher.publish` | Parent + generated children dropped silently |
| Bots get only the `probable-bot` tag | `collectResourceTags` | Datalake/BI never saw bots |
| `autoGenerate` creates new events with new random `eventId` | `AutogenerationService` | Children exist only after enrichment |
| `eventId` generated per POST | ingestion | Client retries get different IDs |

### 2.3 Raptor and Plutus decisions
- Raptor `BidOptimizer.java` (~650-720) **[CODE]**: `eligibleforbilling` defaults to 0; set to 1 only for the first `APPLY_START` per key (`impressiongroupId+postingId+campaignId`) on an active campaign, or a manual click with no apply in the key. **No reason code is recorded; the reason is implicit.**
- Plutus validators (budget, daily cap, IP/bot, exchange rate...) write `isbillable`/`billablerejectionreason` to `billableclicks`; replays can flip them **[KB][USER]**. Verified in the code (`monster-now` checkout, `PlutusWorkerService`) **[CODE]**: `NonBillableReason` has 11 values (see 6.4); the reason is stored as an integer in `billablerejectionreason`; every evaluated click, billable or not, is written to `billableclicks`.

### 2.4 Gaps
No store has all events; no per-event journey; Raptor has no reason; no ordering guarantee anywhere **[KB]**; ingestion rejections, bots and enrichment drops leave no trace.

---

## 3. Requirements, sizing and cost

### 3.1 Functional
FR1 one row per event, created at ingestion. FR2 each stage updates only its own columns with status + reason. FR3 children linked to parent. FR4 real-time feed of the final artifact per event (terminal state only, after Plutus or a drop/stall) for consumers. FR5 S3 cold-tier archive of aged rows for audit/replay/corrections. FR6 late and out-of-order updates are safe. FR7 key lookups by `event_id`, `trace_id`, `apply_click_id`, and provider+time.

### 3.2 Sizing **[USER][CALC]**
| Item | Value |
|---|---|
| Max/day, last 90 days (datalake) | ~2M **[USER]** |
| Target within 1 year | ~20M/day (10x) **[USER]** |
| Ceiling for design | 40M/day |
| Rate today / target / 3x peak / ceiling | ~23/s, ~230/s, ~700/s, ~1.4k/s |
| Event size | 3 KB planning, ~1.5 KB measured |
| Raw volume at target | ~60 GB/day |
| Row writes | ~3 per event (ingest+enrich coalesced, raptor, plutus) = ~60M/day at target |
| Prod `jobs-sset-events` | 2 shards at ~4% utilisation **[USER]** |
| Bots | **Not in the 2M/day [USER].** Planning assumption **[USER]**: bots are 10% of the existing load in normal operation, and during an attack they can rise to 50% on some days. The lifecycle row is written for bots too (INGEST `BOT`, plus an ENRICH `BOT_ONLY` route; about 2 writes versus 3 for a normal row). |

Bot scenarios (the 50% attack case is read as bots reaching 50% of the normal 2M/day volume on the worst day; the bot share is not measured yet):

| Scenario | Normal events/day | Bot events/day | Total rows/day | Row writes/day | Core cost (rough) |
|---|---|---|---|---|---|
| Today, normal (10% bots) | 2M | 0.2M | 2.2M | 6.4M | ~$0.5k |
| Today, attack day (50% bots) | 2M | 1M | 3M | 8M | one day only, no extra cost |
| 10x, normal (10% bots) | 20M | 2M | 22M | 64M | ~$2.3k |
| 10x, attack day (50% bots) | 20M | 10M | 30M | 80M | ~$2.5k if sustained for a month; a few days cost very little |

- **Sizing rule:** design and autoscale for the attack day, not the average: 30M rows and 80M writes a day at 10x is about 350 rows/s average and about 1k/s at 3x peak. This is well inside the 40M/day ceiling.
- Bots hit the stream and writer, not Raptor or Plutus, so they add few writes and almost no downstream load.
- Bot rows can use a shorter hot retention than normal events if cost matters; that is not decided.
- Confirm the 10% by measuring `probable-bot` records in Kinesis `IncomingRecords` before the MVP.
At this scale DynamoDB, Kinesis and Lambda are comfortably in range; no exotic engine is needed.

### 3.3 Monthly cost at target **[CALC][ASSUME]**
Headline at ~20M events/day with 15 days hot: core pipeline ~$2.2k/month, plus ~$0.7-1.7k for the read side (total ~$2.9-3.9k). Today (~2M/day): ~$0.5k core. The per-component breakdown is in 3.3b and the effect of retention and growth is in 3.3a. Most of the cost is fixed per event volume; DynamoDB writes dominate, and provisioned capacity with autoscaling is cheaper than on-demand at steady load.

### 3.3a Cost by hot-retention window and 10x growth **[CALC][ASSUME]**
Hot retention N is how long a row stays in DynamoDB before the daily archive job moves it to S3 (row TTL = N + 1 days). The 3 and 7 day columns are what-if comparisons only; the current decision keeps N at 15 or more **[USER]**. Today is ~2M events/day; 10x growth by next year gives ~20M events/day (the design target).

**Assumptions:** row ~2 KB including per-stage columns (so hot size = events/day x (N+1) x 2 KB); DynamoDB storage $0.25/GB-month, PITR $0.20/GB-month, GSI storage ~40% of base; writes ~60M/day at 20M events/day on provisioned capacity (~$1.0k) with GSI writes ~$0.15k; S3 Parquet ~0.7 KB/event at $0.023/GB-month (cold tier grows by ~$10/month for every month kept at 20M/day, ~$115/month after 12 months, and is the same for every N). Only DynamoDB storage, PITR and GSI storage change with N; everything else is fixed for a given volume.

**Hot-table cost that depends on N (monthly)**

| Hot retention N | Rows held at 20M/day | Hot size at 20M/day | Storage + PITR + GSI at 20M/day | Same at 2M/day (today) |
|---|---|---|---|---|
| 3 days (TTL 4 d) | 80M | ~160 GB | ~$90 | ~$9 |
| 7 days (TTL 8 d) | 160M | ~320 GB | ~$175 | ~$18 |
| 15 days (TTL 16 d) | 320M | ~640 GB | ~$350 | ~$35 |
| 30 days (TTL 31 d) | 620M | ~1.24 TB | ~$680 | ~$68 |

**Total monthly cost, core pipeline (no read side)**

| Hot retention N | Today, 2M/day | Next year, 20M/day (10x) |
|---|---|---|
| 3 days | ~$0.5k | ~$1.9k |
| 7 days | ~$0.5k | ~$2.0k |
| 15 days | ~$0.5k | ~$2.2k |
| 30 days | ~$0.6k | ~$2.5k |

Fixed part at 20M/day (~$1.85k): DynamoDB writes and GSI writes ~$1.15k, Kinesis, change stream and Pipes ~$0.1k, writer ~$0.15k, other Lambdas ~$0.1k, archive job and S3 ~$0.1k, observability, KMS and DLQs ~$0.25k. Today's fixed part is ~$0.45k, not a tenth of this, because some items have a minimum cost (streams, alarms, KMS).

**Read side (OpenSearch, indexer, Query API), added on top and scaling with N at 20M/day:** 3 days ~$0.3-0.6k, 7 days ~$0.4-0.9k, 15 days ~$0.7-1.7k, 30 days ~$1.2-2.8k **[ASSUME]**.

**What this shows:** retention is a weak cost lever (15 to 3 days saves only ~$0.26k/month, about 12%) because DynamoDB writes dominate and do not depend on N; going to 30 days adds ~$0.33k core. Volume growth is the strong lever. At 10x the core cost rises about 4-5x, not 10x, because of the fixed floor. Confirm figures with the AWS calculator.

### 3.3b Overall cost of the architecture (all components) **[CALC][ASSUME]**
Hot retention 15 days, us-east-1 list prices, same assumptions as 3.3a. "Today" is ~2M events/day; "next year" is ~20M/day (10x).
 |
| # | Component | Today (2M/day) | Next year (20M/day) |
|---|---|---|---|
| 1 | Component emits (Lambda/in-service code, async buffer) | ~$0.02k | ~$0.1k |
| 2 | Kinesis `lifecycle-events` | ~$0.03k | ~$0.1k |
| 3 | Lifecycle writer (Lambda or ECS KCL) | ~$0.05k | ~$0.15k |
| 4 | DynamoDB `event_lifecycle` writes and GSI writes | ~$0.15k | ~$1.15k |
| 5 | DynamoDB storage, PITR, GSI storage (15 days hot) | ~$0.04k | ~$0.35k |
| 6 | DynamoDB change stream, EventBridge Pipes, rules on `job-sset-event` | ~$0.02k | ~$0.1k |
| 7 | Daily archive job and S3 cold tier (Parquet) | ~$0.02k | ~$0.1k (grows ~$10 per month kept) |
| 8 | Observability, KMS, DLQs, CloudTrail | ~$0.15k | ~$0.25k |
| | **Core pipeline subtotal** | **~$0.5k** | **~$2.2k** |
| 9 | Read side: indexer Lambda | ~$0.02k | ~$0.1k |
| 10 | Read side: OpenSearch read view | ~$0.2-0.3k | ~$0.5-1.3k |
| 11 | Read side: Query API (API Gateway + service) | ~$0.02k | ~$0.1-0.3k |
| | **Read side subtotal (added later)** | **~$0.25-0.35k** | **~$0.7-1.7k** |
| | **Total, core + read side** | **~$0.75-0.85k** | **~$2.9-3.9k** |

Not included: engineering effort to build and run it, Snowflake/BI reporting, Athena (deferred), data transfer between accounts, and any change to the existing pipeline's cost. Without the read side the cost is the core subtotal only. Confirm with the AWS calculator.

### 3.4 Assumptions **[ASSUME]**
A1 the 2M/day excludes bots [USER]; bots are assumed at 10% of the load normally and up to 50% during an attack [USER] (see 3.2); children and rejected POSTs are added on top. A2 hot row TTL = archive age N + 1 day, where N defaults to 15 days, is configurable and cannot be set below 15 **[USER]**; cold tier kept 13 months. A3 freshness target < 1 min for row updates, < 5 min for downstream consumers. A4 AWS only. A5 Plutus persists every evaluated click **[CODE]**. A6 Raptor output keeps `event_id`. A7 small, flagged, additive changes are acceptable in SSE-Tracking, enrichment, hydration and Raptor (Plutus needs none, it is tapped) **[USER]**.

---

## 4. Options considered

### 4.1 How decisions reach the pipeline
**Decision [USER]: reuse the existing pipeline wherever it can supply the data (tap, no code change); add a component emit only where the reason exists nowhere downstream.** A tap shows that an event arrived and its progress; only the component knows *why* it dropped or marked an event non-billable. The BI path itself (datalake lambda -> SNS -> GCP -> BI) is reporting-only, excludes bots and carries no reasons or billing decisions, so it is not a source; its upstream feeds are. Tap-sourced rows set `derived=true` where a reason is inferred.

| Checkpoint | Source | Code change? |
|---|---|---|
| Ingest accepted | Second consumer on Kinesis `jobs-sset-events` (2 shards, ~4% used) | No |
| Ingest rejected (400) or failed put | Emit only (today logs only; 202 returned even if the put fails) | Yes, tracking |
| Enrichment routed (incl. bots, which carry the `probable-bot` tag) | New lifecycle rule on the existing bus -> Lambda -> `lifecycle-events` | No |
| Enrichment skipped (type not allowed) | Derived: on Kinesis but not on the bus (`TYPE_NOT_ALLOWED`, `derived=true`) | No |
| Enrichment validation failure | Emit only | Yes, enrichment |
| Hydrated | Consume `hydrated-user-events` (cross-account) | No |
| Hydration silent drops (H2, H4-H7) | Emit only | Yes, hydration (catch blocks only) |
| Raptor eligible/ineligible and reason | Emit only (no reason in any output; "absent downstream" is not billing-grade) | Yes, Raptor |
| Plutus billable/non-billable, reason, flips, deletes | DynamoDB stream on `billableclicks` (old+new image, `EventID`, `billablerejectionreason`) | No |

Result: five of nine checkpoints need no code change; hooks remain for SSE-Tracking rejects, enrichment validation, hydration silent drops and Raptor. **Risks:** (1) `billableclicks` stream already feeds `ppc-billing-event-to-s3-lambda` and `ppc-billable-event-to-ecomm-lambda`; a third reader can throttle them (about 2 per shard), so check headroom or use Kinesis-for-DynamoDB; (2) a new bus rule must not disturb existing rules (4.3 risks); (3) the Raptor ES doc id is not `event_id`, so no tap exists there.

**4.1a Existing BI/data feeds and what each can serve [KB: external-dependencies.md]**

| Existing feed | Carries | Use for lifecycle | Why not for the rest |
|---|---|---|---|
| `jobs-sset-target-datalake-lambda` -> SNS `...sset-message-datalake` -> GCP/BI | Enriched events that passed enrichment, no filter, DLQ; bots excluded (resource tag only) | Cross-check/reconciliation only (BI counts vs rows); not a source: it is a one-way publish to GCP, with no AWS-side consumer to hook without adding a subscriber to the topic | No rejects, skips, validation failures, Raptor or Plutus decisions, no reasons |
| `ppc-billing-event-to-s3-lambda` / `ppc-billable-event-to-ecomm-lambda` (both on the `billableclicks` stream; ecomm output is Kinesis `...adtech-billable-click-event-stream` in account 594059389080) | Plutus billable/non-billable rows with reason int, `EventID` | Plutus decisions: reuse the same stream (4.1); the ecomm Kinesis output is a possible alternative tap if stream readers are exhausted | Only events Plutus processed; nothing about earlier drops |
| `ppc-campaign-event-to-s3-lambda` | Campaign events (budget, provider) from SNS | Optional context for budget/cap reasons | Not per event |
| Kosmos hydrated stream/Firehose to S3 | Hydrated events | HYDRATED checkpoint | Silent drops invisible |

Conclusion: BI feeds serve only "reached" and Plutus checkpoints; every drop or reason before Plutus (rejects, validation, silent drops, Raptor) is absent from them by construction, so those four keep a flagged emit. Open, unverified (go-live checks, owner Platform): headroom of the `billableclicks` stream readers and the bus rule patterns in `jobs-sset-infrastructure` (not accessible here).

### 4.2 Store for the per-event row
DynamoDB wins on keyed access, per-attribute version-conditional `UpdateItem`, a built-in change stream, team familiarity and a natural path to replace `billableclicks`. OpenSearch/ES, ClickHouse/Druid/Pinot and Keyspaces were rejected as the primary row store (poor per-row updates or weaker tooling); Iceberg/Parquet on S3 is history only, used for the cold tier.

**Decision:** DynamoDB for the row; S3 Parquet for the cold-tier archive (daily job).

### 4.2a Serving options for other teams reading the data (**decision pending**)
DynamoDB is the write-side row store and change-stream source. It is a poor store for many teams to query directly (only key/GSI reads, shared capacity so one scan can throttle the writer, coarse access control for PII, schema coupling). Most teams will not consume an S3 dump **[USER]**, so the real-time stream and a queryable read view are **core**, and S3 is archive only. The subscription layer (4.3) is common to every option; the options below decide the read view. Costs are rough monthly adds at ~20M events/day **[CALC][ASSUME]**.

| Option | Shape | Pros | Cons | Extra cost |
|---|---|---|---|---|
| **A. Row + change stream + S3 archive (current recommendation)** | Consumers push-subscribe to the change stream; analytics/audit read the S3 archive on demand (Athena is deferred, not in the MVP; Snowflake over Iceberg is an option); keyed lookups via a thin API | Cheapest; no new engine; no consumer load on the row table; PII isolated | No flexible live queries on the current row; analytics freshness minutes | baseline (~$2.2k core, 3.3b) |
| **B. A + OpenSearch** fed from the change stream | Search/filter on the live row (by provider, reason, state, time) | Ad-hoc filters and text search; familiar to the team (existing ES) | Another cluster to run; second copy of data (eventual consistency); PII in the index | ~+$0.6-1.5k |
| **C. A + ClickHouse (or Druid/Pinot)** fed from the change stream | Real-time aggregations and dashboards over all events | Fast group-by/time-series; good for analytics and pricing windows | New engine and skills; row updates need a merge/versioned model; set aside earlier | ~+$0.8-2k (self-run or managed) |
| **D. Query API service in front of the row** | One internal API for keyed lookups with per-consumer auth, quotas and PII masking | Protects the table; central audit; hides schema | Still key/GSI reads only; service to build and run; usually combined with A, B or C | ~+$0.1-0.3k |

Notes: B and C are additive and can be added later from the same change stream, so choosing A now does not close them off. D is recommended alongside any option. Decide after the consumers' query patterns are known (open questions 3, 4, 12).

### 4.3 Daily archive job and subscription layer **[USER]**
**Archive.** A scheduled job (daily) moves rows older than N days to the S3 cold tier (Parquet) instead of a separate Firehose archive pipeline.
- **N** defaults to 15 days, is configurable, and cannot be set below 15. Row TTL = N + 1 days.
- The job finds aged rows through a GSI on (event date, shard) or a DynamoDB incremental export (no table scans), writes Parquet with deterministic S3 keys (re-runs are idempotent), verifies row counts, and only then lets TTL delete the rows (deletion by TTL is free and does not load the writer).
- N must exceed the period in which a row can still change. A correction after archive is written as an amendment record in S3, not a row rewrite.
- Hot table size: about 600 GB at 20M events/day with N = 15 (about $150/month storage) **[CALC]**; about 60 GB at today's ~2M/day.
- **Trade-off:** the cold tier holds each event's final aged state, not every intermediate update. The 7-day `lifecycle-events` retention is the replay window for recent history.

**Subscription layer.** The DynamoDB change stream feeds EventBridge Pipes (filter + input transformer, no custom code), which forwards each terminal-state message to the existing `job-sset-event` bus **[USER]**, with `source=sset.lifecycle` and `detail-type=LifecycleFinal` so lifecycle messages are distinguishable from billing events. Each team creates its own rule on that bus (content filter on source/status/stage) with its own target, typically a Lambda directly, the same pattern as `jobs-sset-target-datalake-lambda`; a team that needs buffering can use an SQS queue as its rule target. Each rule target has a retry policy and a DLQ. No second bus is created. **Risks and go-live checks:** (1) the existing kosmos/datalake/billing rules must not be catch-alls; their patterns were not verified in this design (`jobs-sset-infrastructure` was not reviewed) and must be checked before go-live; (2) the bus is shared, so rule quota (default 300) and `PutEvents` throttling are shared with billing routing; (3) blast radius: a faulty lifecycle rule or a message flood could affect billing routing, so new rules go through the infrastructure change process and volume is alarmed. This replaces the publisher Lambda, the `lifecycle-stream`, and the earlier SNS/SQS fan-out.
- **Terminal-only feed [USER]:** consumers need the final artifact per event, not every update. The Pipes filter passes only change records where the row reached a terminal state: Plutus set `final_billable`, a stage marked the event dropped/non-billable (e.g. Raptor `eligibleforbilling=false`), or the stuck-row sweep (5.6) stamped "stalled at stage X" after its timeout. Message = final status, `final_reason_code`, per-stage summary, `event_id`, `trace_id`, `version`. This is about 1 message per event instead of 5-7, so bus volume and cost drop accordingly. A later Plutus correction (replay flipping billable) is published again as a new final version with `is_correction=true`; consumers dedupe on `event_id` + `version`. In-flight state is still available through the read view and Query API (pull); only the push feed is terminal-only.
- **Pipes vs the bus:** Pipes is the no-code connector (it reads the change stream, filters, and reshapes); DynamoDB Streams cannot trigger EventBridge rules directly, so Pipes is the bridge, and the bus does the per-team routing.
- **Athena/Glue deferred [USER]:** not needed for the MVP. The S3 cold tier is Parquet and can be queried later by adding a Glue table definition and Athena, or by Snowflake.
- Consumers must not read the raw change stream: it exposes the DynamoDB attribute format and PII, and DynamoDB Streams supports at most about 2 concurrent readers.
- Pipes has a DLQ; each team queue has its own DLQ. DynamoDB Streams retains 24 h, so alarm on pipe age.

### 4.4 Writer runtime
Lambda on Kinesis (simple, scales at 230-1.4k/s) vs ECS KCL. Start with Lambda with partition key `event_id`; move to KCL only if batching/cost demands it. Flink is not justified at this volume.

---

## 5. Recommended architecture

![Extended architecture](sset-event-lifecycle-architecture-v7.png)

Source: `sset-event-lifecycle-extended-architecture.drawio` (AWS icons). Grey = existing, unchanged; blue dashed = new flows. Taps (no code change) feed `lifecycle-events` from Kinesis `jobs-sset-events`, a new rule on the bus, the hydrated stream and the `billableclicks` stream; flagged emits cover only SSE-Tracking rejects, enrichment validation, hydration silent drops and Raptor (see 4.1 and 5.5).

### 5.1 Principles
1. Components never write the store in their own path. Where an existing feed already shows the decision (Kinesis, bus, hydrated stream, `billableclicks` stream) we tap it; otherwise the component emits asynchronously (event_id, stage, status, reason_code, event_ts); a failed emit never fails the component (G4).
2. Single writer: the lifecycle writer is the only process that updates `event_lifecycle`.
3. Each stage owns its columns; updates are conditional on a version, so order does not matter.
4. Every decision is applied to the row; aged rows are archived to S3 daily, and `lifecycle-events` (7-day retention) is the replay window.
5. Consumers get their own rule on the `job-sset-event` bus (push, 4.3) or use the read view / Query API (pull); never the row table or the existing pipeline.
6. S3 is an archive for audit and replay, not a consumer interface.

### 5.2 Lifecycle flow
```mermaid
flowchart LR
  A[POST /v1/record] -->|accepted| B[INGEST: row created]
  A -->|rejected / bot| X1[INGEST: REJECTED or BOT + reason]
  B --> C{Enrichment}
  C -->|type not allowed / invalid| X2[ENRICH: SKIPPED or INVALID + reason]
  C -->|routed| D[ENRICH: ROUTED, children get own rows]
  D --> E{Raptor}
  E -->|ineligible| X3[RAPTOR: INELIGIBLE + reason]
  E -->|eligible| F{Plutus validators}
  F -->|fails| X4[PLUTUS: NON_BILLABLE + reason]
  F -->|passes| G[PLUTUS: BILLABLE]
  G -. replay/flip .-> X4
```
Each box is an `UpdateItem` on the same row; the summary columns (`current_stage`, `current_state`, `final_billable`, `final_reason_code`) are recomputed by the writer.

### 5.3 End-to-end write path
```mermaid
flowchart LR
  subgraph Existing
    T[jobs-sse-tracking] --> K[Kinesis jobs-sset-events] --> EN[jobs-sset-enrichment] --> EB[EventBridge]
    EB --> KO[kosmos branch] --> S3L[S3 logs] --> RA[Raptor] --> PL[Plutus] --> BC[(billableclicks)]
  end
  K -. tap: ingest accepted .-> LE
  T -. emit: rejects / failed puts .-> LE
  EB -. tap: new rule, routed + bots .-> LE
  EN -. emit: validation failures .-> LE
  KO -. tap: hydrated stream; emit: silent drops .-> LE
  RA -. emit: eligible / ineligible + reason .-> LE
  BC -. tap: DynamoDB stream, no Plutus change .-> LE
  LE[Kinesis lifecycle-events key=event_id] --> W[Lifecycle writer]
  W -->|UpdateItem| ROW[(DynamoDB event_lifecycle)]
  ROW -- daily archive job --> HIST[(S3 cold tier)]
  ROW --> CS[DynamoDB change stream] --> PUB["EventBridge Pipes (final-state filter)"] --> STR["existing job-sset-event bus (source=sset.lifecycle): rule per team, final artifact per event"]
  STR --> PIX[Pixel tracking] & PRICE[Pricing engine] & OTH[Other teams]
  STR --> IDX[Indexer] --> VIEW[(Read view OpenSearch)] --> API[Query API]
```

### 5.4 Components that write or update data
| # | Component | Type | Writes/updates | Hot-path impact |
|---|---|---|---|---|
| 1 | SSE-Tracking: tap Kinesis for INGESTED; emit only for rejects/failed puts | Tap (no code) + additive async emit | INGESTED (creates the row), REJECTED, BOT, invalid POSTs | Flagged, fire-and-forget |
| 2 | Enrichment: tap via new rule on the existing bus; emit only for validation failures | Tap + additive async emit | ROUTED / SKIPPED (derived) / INVALID / BOT_ONLY, child rows | Flagged, fire-and-forget |
| 3 | Hydration decision emit (`kosmos-message-hydration`) | Additive async emit | HYDRATED / HYDRATE_FAILED / FILTERED + reason | Flagged, fire-and-forget |
| 4 | Raptor decision emit | Additive emit from the Spark job | ELIGIBLE / INELIGIBLE with the reason (new, flagged) | Flagged; bounded, batched emit |
| 5 | Plutus decision tap | DynamoDB stream on `billableclicks` -> small Lambda -> `lifecycle-events` (no Plutus code change) | BILLABLE / NON_BILLABLE + `NonBillableReason`, flips, deletes | None on Plutus; stream headroom check |
| 6 | `lifecycle-events` | Kinesis, key `event_id` | Single bus of decision records | New stream |
| 7 | Lifecycle writer | Lambda or ECS KCL | Only writer of `event_lifecycle` | New |
| 8 | `event_lifecycle` | DynamoDB (with TTL) | Row per event | New |
| 9 | Daily archive job | Scheduled job (EventBridge Scheduler + Lambda) | Copies rows older than N days (default 15, configurable) to S3 Parquet, verifies counts, then TTL removes them | New |
| 10 | Row change stream | DynamoDB Streams (or KDS for DynamoDB) | Real-time emit | New |
| 11 | Subscription layer | EventBridge Pipes (filter + input transformer, no code) | Turns terminal-state row changes into one versioned final message on the `job-sset-event` bus | New |
| 12 | Lifecycle rules | Rules on the existing `job-sset-event` bus (`source=sset.lifecycle`), one per team (retry policy, DLQ per target; optional SQS target) | Each team's rule triggers its Lambda directly; push to pixel tracking, pricing engine, other teams | New rules only |
| 13 | Read-view indexer + read view + Query API | Lambda, OpenSearch (or ClickHouse), API Gateway | Pull access: lookups and filters, auth and PII masking | New (technology pending, 4.2a) |

### 5.5 Hydration and Raptor emits
**Hydration (`kosmos-message-hydration`)** reads `raw-user-events` and writes `hydrated-user-events`. After each record it emits HYDRATED, HYDRATE_FAILED or FILTERED with a reason code, batched through the same bounded, flagged async buffer. It runs in the Kosmos account, so it needs cross-account `PutRecords` permission on `lifecycle-events`. Whether it filters or drops events: verified in code, see the hydration bullet below (it forwards every handled event with a status, but exceptions in the listener and async handlers drop events silently).

**Raptor (Spark on EMR)** emits where `BidOptimizer` sets `eligibleforbilling`. Each executor batches decisions per partition and sends them with `PutRecords` to `lifecycle-events`; it does not read S3 as a trigger. Today `BidOptimizer` records no reason code, so a small change adds one (without it we only get eligible/ineligible). Spark retries and speculative tasks can resend a decision; each emit carries `run_id` and a deterministic `version`, so the writer's conditional update ignores duplicates. A failed emit never fails the Spark job; it increments the dropped-emit counter. Raptor also needs cross-account write access.

**Where to hook:**
- **Raptor:** hook the existing ES bulk-index path (BIDOPT/JOBPERF). The indexed record already holds the final `eligibleforbilling`, so emit from the same batch after a successful index, and add the reason code to the record. Confirm `event_id` is retained in the ES documents before the MVP.
- **Hydration (verified in code):** every handled event is forwarded with a `HydrationStatus` through one method, `AbstractHydrationService.checkPutDefaultAndSend`, so that is the single hook point. Events lost silently (listener and async exceptions, impression key collisions) need an emit at each catch block (table below). `event_id` is `UNIQUE_EVENT_ID`; hydration generates a random UUID if missing, so confirm enrichment always sets it.

**Hydration hook points (in-service, to be implemented by the hydration team, flagged):**
| # | Location | Emit |
|---|---|---|
| H1 | `UserTrackingDataListener.onMessage`, start (after raw read) | `RECEIVED` counter; if `event_id` is absent, emit with the generated id and flag `event_id_missing` |
| H2 | `UserTrackingDataListener.onMessage` catch | `HYDRATE_FAILED`, reason `LISTENER_EXCEPTION` + exception class (event_id from the raw JSON if parseable, else partition key and counter only) |
| H3 | `checkPutDefaultAndSend`, after `monsterKinesisProducer.send` | `HYDRATED` or the `HydrationStatus` reason (JOB_NOT_FOUND, RESPONSE_NOT_OK, HYDRATION_ERROR, INVALID_EVENT); emit only after send succeeds |
| H4 | `hydrateRawEventAsync` catch | `HYDRATE_FAILED`, reason `ASYNC_CALL_EXCEPTION` |
| H5 | `handleImpressionGroupAsync` catch | `HYDRATE_FAILED` for every impression in the group |
| H6 | Impression grouping, on map key collision | `HYDRATE_FAILED`/`SUPERSEDED` for the overwritten impression |
| H7 | Producer send failure | `HYDRATE_FAILED`, reason `PRODUCER_ERROR` (check `MonsterKinesisProducer` behaviour first) |

Every path through the service then ends in exactly one emit, so a missing row at the hydration stage means the emit itself was lost and shows up in the received vs emitted counters.

**Prerequisite (unverified):** `event_id` must survive through enrichment, hydration and Raptor so their emits hit the same row.

### 5.6 Checkpoint map and drop detection (verified in code)

Principle: one row per event, updated at the key decision points. A drop reason is nice to have, but not required for the MVP. What is required is that the row shows the **last stage reached**, so an event that did not go ahead can be found. Gaps are plugged after the MVP.

**Checkpoints (code read, except Plutus):**

| # | Checkpoint | How an event can stop here (verified) | Reason known today? | Emit hook |
|---|---|---|---|---|
| 1 | SSE-Tracking ingest | Bad payload, bad `eventTime`, empty payload or unknown type returns 400; these have no `eventId`. Kinesis `putRecord` is async, with no retry, and the controller returns **202 even if the put fails**, so the event is lost after a 202. | 400s: yes. Failed put: only logged. | Emit `INGESTED` with the `eventId` after the put future succeeds; emit `INGEST_PUT_FAILED` in the failure handler. Optional `REJECTED` with a generated id for 400s. |
| 2 | Enrichment | Event type not in the allowlist (`job_impr`, `job_view`, `job_click`, `apply_start`, `apply_complete`, `offsite_apply_complete`) is logged and skipped, so `job_card_impr` and `test_event` end here. A JSON parse error fails the future. One invalid event in a publish list marks the whole list unpublishable (`failedEntryCount` = all). Bot traffic is routed only to the bot resource tag. Kinesis records are not checkpointed per record, so a replay can re-process events (duplicates). | Allowlist skip: yes. Validation: error text in the response. | Emit `ENRICHED` per event and `ENRICH_SKIPPED_TYPE` / `ENRICH_REJECTED` with the validation message. Check `failedEntryCount` and per-entry `errorCode` on the `PutEvents` response to emit `ROUTE_FAILED`. |
| 3 | EventBridge rules | Which types reach the Kosmos target depends on the rule in `jobs-sset-infrastructure`, which is not accessible from here. | Unverified | Not hookable; covered by the stuck-row view. |
| 4 | Kosmos target lambda | No mapper for types other than `job_impr`, `job_view`, `apply_start`, `apply_complete`; retries are 2 with no DLQ. | Yes for mapper errors | `ROUTED_TO_KOSMOS`, `KOSMOS_MAP_FAILED`. |
| 5 | Datalake target lambda | No filter; failures go to the DLQ. | Yes | `ROUTED_TO_DATALAKE`, `DATALAKE_PUBLISH_FAILED`. |
| 6 | Hydration | See 5.5 (H1-H7). | Yes for `HydrationStatus`; no for swallowed exceptions | Hooks H1-H7. |
| 7 | Raptor | `BidOptimizer` skips null rows. `eligibleforbilling` stays 0 unless the rules in 5.5 mark it eligible; **no reason code is recorded** (auto-click, click with an apply start, a second apply start for the same key, or an inactive campaign all look the same). Index failures go to the `failedIndexItems` accumulator. `u_eventid` missing becomes `"-1"`. | No | Emit after the successful bulk index with `eligibleforbilling` and a derived reason (see below); emit `RAPTOR_INDEX_FAILED` for failed items. |
| 8 | Plutus | **Verified in code.** Every Raptor click that reaches Plutus is validated and stored in `billableclicks` (billable and non-billable) by `BillableClickService.StoreClicks`. Clicks missing from a later run are deleted (`BatchDeleteBillableClicks`), and billable/non-billable flips are updates. The row id is `PostingId` + `ImpressionGroup` + click type, and `EventID` is stored. | Yes (`NonBillableReason` enum, stored as an int) | Hook in the processors (`PPCJobProcessor`, `NextDCPCJobProcessor`, `JPWJobProcessor`, `DurationJobProcessor`, `DCPJobProcessor`, `PlutusService.Processors`) where `BillableRejectionReasonId` is set, and in `StoreClicks` for flips and deletes. |

**New findings:**
- A 202 from tracking does not prove the event reached Kinesis.
- The Raptor ES document id is a key built from the impression group, posting id and campaign (`getKey`), **not** the `event_id`. The `event_id` is only a field (`eventid`). Several events can share one document key, so the emit must carry `eventid` from the document, and the first-apply-start rule means only one event of a group is eligible. Rows for the others get `RAPTOR_NOT_ELIGIBLE` and are final.
- Raptor reason derivation (no change to its logic): for an event with `eligibleforbilling = 0`, the emit can set the reason from the same fields the rules read: `AUTO_CLICK_OR_CLICK_WITH_APPLY` (click action), `DUPLICATE_APPLY_START` (key already used), `CAMPAIGN_INACTIVE` (`c_st` not active), `IMPRESSION_NOT_BILLABLE` (impression or view actions). Treat these as best effort for the MVP.
- Enrichment can emit more than one event per input (autogeneration). The extra events carry their own `eventId`, and each needs its own row.

**Event type to terminal stage (expected path):**

| Event type | Expected last stage | Notes |
|---|---|---|
| `job_impr`, `job_view` | Raptor (indexed), then Plutus only if eligible | Kosmos mapper exists. |
| `apply_start` | Plutus decision | Eligible once per key on an active campaign. |
| `apply_complete` | Plutus decision | Kosmos mapper exists. |
| `job_click`, `offsite_apply_complete` | `KOSMOS_MAP_FAILED` (stops after enrichment, datalake only) | Treated as an expected end, not a stuck event. |
| `job_card_impr`, `test_event` | `ENRICH_SKIPPED_TYPE` | Accepted at ingest, skipped in enrichment. |

**How to see that an event did not go ahead (no reason needed):**
1. Every row carries `current_stage` and `last_stage_ts` (the writer time of the latest update, not used for ordering).
2. A config table lists, per event type, the expected next stage and an SLA, e.g. after `ROUTED_TO_KOSMOS` the row must reach `HYDRATED` within N minutes, and Raptor runs on a schedule so its SLA is larger.
3. A "stuck" view returns rows where `current_stage` is not terminal and `now - last_stage_ts > SLA(current_stage, event_type)`, grouped by stage and type. The stage tells where the event stopped; the reason is filled in if a hook emitted it, otherwise it is `UNKNOWN_STUCK`.
4. Per-component counters (received, emitted, dropped-emit) are compared with the number of rows per stage per hour to catch emit loss.
5. After the MVP, each frequent `UNKNOWN_STUCK` bucket is investigated and a hook or reason code is added for it.

Not verified: Plutus internals, the EventBridge rule filter, and the failure behaviour of the shared Kinesis producer used by hydration.

---

## 6. Data model

### 6.1 `event_lifecycle` (DynamoDB, one row per event)
- PK `event_id`. GSIs: `trace_id`; `apply_click_id`; `(provider_id, event_date)`.
- Event attributes (set at INGEST): `trace_id`, `parent_event_id`, `apply_click_id`, `event_type`, `event_class` (paid/free click/apply, impression, view, other), `event_ts`, `event_date`, `provider_id`, `job_id`, `campaign_id`, `channel`, `traffic_type`, `schema_ver`; restricted: `visitor_uid`, `visit_uid`, `ip`, `user_agent`, `fingerprint_id`; `raw_s3_ref`.
- Per stage (`ingest`, `enrich`, `raptor`, `plutus`): `status`, `reason_code`, `reason_detail`, `event_ts` (when the component decided; used for ordering and the version check), `processed_ts` (when the writer applied it; used for latency, stuck-row detection and audit, never for ordering), `version`, `run_id`.
- Summary: `current_stage`, `current_state`, `final_billable` (BILLABLE / NON_BILLABLE / PENDING / NOT_APPLICABLE), `final_reason_code`, `last_updated_ts`.
- TTL on the hot row = N + 1 days (N defaults to 15, configurable, minimum 15); the daily archive job copies each row to S3 before it expires, and S3 is the long-term record.

### 6.2 `sset_event_archive` (S3 Parquet cold tier, written by the daily archive job; corrections as amendment records)
Final aged state of each row (per-stage columns as in 6.1), plus amendment records with `record_id` (hash of `event_id, stage, run_id, decision_version`), `event_id`, `event_date` (original event date), `stage`, `status`, `reason_code`, `reason_detail` (keeps `raw_reason`), `source_system`, `run_id`, `decision_version`, `decision_ts`, `ingest_ts`, `derived`. Partition `event_date`, `bucket(32, event_id)`; scheduled compaction.

### 6.3 Stage / status vocabulary (aligned with `sset-observability-tracing-plan.md` 3.3)
| Stage | Status |
|---|---|
| `INGEST` | `ACCEPTED`, `REJECTED`, `BOT`, `DUPLICATE_SUSPECT` |
| `ENRICH` | `ROUTED`, `SKIPPED`, `INVALID`, `BOT_ONLY`, `CHILD_GENERATED` |
| `RAPTOR` | `ELIGIBLE`, `INELIGIBLE` |
| `PLUTUS` | `BILLABLE`, `NON_BILLABLE`, `ERROR`, `REPROCESSED` |

### 6.4 Reason codes (`SYSTEM.CODE`; Raptor from `BidOptimizer` **[CODE]**, Plutus from the `NonBillableReason` enum **[CODE]**)
- `INGEST.INVALID_PAYLOAD`, `INGEST.BOT`, `INGEST.DUPLICATE_SUSPECT`
- `ENRICH.TYPE_NOT_ALLOWED`, `ENRICH.VALIDATION_FAILED`, `ENRICH.BOT_ROUTED_ONLY`
- `RAPTOR.NOT_BILLABLE_EVENT_TYPE`, `RAPTOR.AUTO_CLICK`, `RAPTOR.CLICK_SUPERSEDED_BY_APPLY`, `RAPTOR.DUPLICATE_APPLY_START`, `RAPTOR.CAMPAIGN_NOT_ACTIVE`
- Plutus, one code per enum value (int in brackets): `PLUTUS.BLACKLISTED_IP` [1], `PLUTUS.CAMPAIGN_BUDGET_REACHED` [2], `PLUTUS.CAMPAIGN_DAILY_CAP_REACHED` [3], `PLUTUS.CONTRACT_REALIZED` [4], `PLUTUS.CAMPAIGN_JOB_CLICK_LIMIT_REACHED` [5], `PLUTUS.MONTHLY_BUDGET_CAP_REACHED` [6], `PLUTUS.PROVIDER_DAILY_CAP_REACHED` [7], `PLUTUS.OVERSEAS_IP` [8], `PLUTUS.CAMPAIGN_EXPIRED` [9], `PLUTUS.COUNTRY_NOT_MATCH` [10], `PLUTUS.PROVIDER_BILLABLE_EVENT_NOT_MATCH` [11]. Future enum values map to `PLUTUS.OTHER:<int>`.

The raw upstream value is always kept in `reason_detail.raw_reason`; one mapping table owns normalisation so a new upstream reason never breaks ingestion.

### 6.5 Low-level design: `event_lifecycle` columns **[PROPOSAL]**
One item per `event_id`. Each stage owns a disjoint set of columns (prefix `ing_`, `enr_`, `hyd_`, `rap_`, `plu_`), so components never overwrite each other. Types: S string, N number, M map, BOOL.

| Column | Type | Written by | Notes |
|---|---|---|---|
| `event_id` (PK) | S | any (first writer creates the row) | Created at ingestion. |
| `trace_id`, `parent_event_id`, `apply_click_id` | S | ING (any stage may backfill if absent) | GSI keys: `trace_id`, `apply_click_id`. |
| `event_type`, `event_class`, `channel`, `traffic_type`, `schema_ver` | S | ING | Backfilled by ENR if missing. |
| `event_ts` | S (ISO-8601 UTC) | ING | Event time at ingestion. |
| `event_date` | S (`YYYY-MM-DD`) | ING | GSI sort key. |
| `provider_id`, `job_id`, `campaign_id` | S | ING/ENR | GSI `(provider_id, event_date)`. |
| `visitor_uid`, `visit_uid`, `ip`, `user_agent`, `fingerprint_id` | S | ING | Restricted (section 9); open question on `visitor_uid`/`visit_uid`. |
| `raw_s3_ref` | S | ING | Pointer to the raw payload; the payload is not stored in the row. |
| `<p>_status` | S | stage owner | Values from 6.3. `<p>` = `ing`, `enr`, `hyd`, `rap`, `plu`. |
| `<p>_reason_code` | S | stage owner | Values from 6.4. |
| `<p>_reason_detail` | M | stage owner | Includes `raw_reason`, small and bounded. |
| `<p>_decision_ts` | S | stage owner | When the component decided. Drives ordering. |
| `<p>_processed_ts` | S | writer | When the writer applied it. Latency and stuck-row detection only. |
| `<p>_version` | N | stage owner | Monotonic per event and stage; the conditional-write key. |
| `<p>_run_id` | S | RAP/PLU | Batch or window id; also tie-breaker. |
| `current_stage`, `current_state` | S | writer | Recomputed from the stage columns. |
| `final_billable` | S | writer | `BILLABLE`/`NON_BILLABLE`/`PENDING`/`NOT_APPLICABLE`; Plutus over Raptor over ingest/enrich. |
| `final_reason_code` | S | writer | Reason from the deciding stage. |
| `is_final`, `final_version` | BOOL, N | writer | `is_final` true on a terminal state; `final_version` increments on every correction. Pipes filters on this. |
| `last_updated_ts` | S | writer | |
| `ttl` | N (epoch s) | writer, set once | Event time + N + 1 days. |

Item size is about 2 KB, so well under the 400 KB limit. No attribute holds a list that grows.

### 6.6 Lifecycle message sent to the stream (`lifecycle-events` Kinesis)
One JSON envelope for all components. Partition key = `event_id`. Max about 1 KB.

```json
{
  "schema_ver": "1",
  "msg_id": "uuid-or-hash(event_id,stage,decision_version)",
  "event_id": "e-123",
  "trace_id": "t-456",
  "stage": "RAPTOR",
  "status": "INELIGIBLE",
  "reason_code": "RAPTOR.AUTO_CLICK",
  "reason_detail": { "raw_reason": "auto_click", "rule": "BidOptimizer" },
  "decision_version": 3,
  "decision_ts": "2026-12-16T10:15:00Z",
  "source_system": "raptor",
  "run_id": "raptor-2026-12-16T10",
  "is_correction": false,
  "attrs": { "event_type": "job_click", "event_date": "2026-12-16", "provider_id": "p1", "job_id": "j1", "campaign_id": "c1", "apply_click_id": "a1" }
}
```
- Required on every message: `schema_ver`, `msg_id`, `event_id`, `stage`, `status`, `decision_version`, `decision_ts`, `source_system`.
- `attrs` is optional. Only ING sends the full set; later stages send what they have, and the writer fills a column only if it is empty.
- `decision_version`: components that have no counter use `decision_ts` in epoch ms. Plutus replay or correction uses a higher value and `is_correction=true`.
- Unknown `reason_code` is accepted and stored as is; a bad message goes to the DLQ and never blocks the shard.

### 6.7 How each component updates the row
All components only emit the envelope (async, bounded buffer, flagged, never blocks the hot path). The single writer does the update.

| Component | Emits at | `stage` / example statuses | Row columns touched |
|---|---|---|---|
| jobs-sse-tracking | After accepting or rejecting a request | `INGEST`: `ACCEPTED`, `REJECTED`, `BOT` | `ing_*` plus all event attributes (creates the row) |
| jobs-sset-enrichment | After the publish decision per event | `ENRICH`: `ROUTED`, `SKIPPED`, `INVALID` | `enr_*` |
| kosmos-message-hydration | H1-H7 hook points (5.5) | `HYDRATE`: `HYDRATED`, `DROPPED`, `FAILED` | `hyd_*` |
| Raptor | After the ES bulk index in the same batch | `RAPTOR`: `ELIGIBLE`, `INELIGIBLE` plus reason | `rap_*` |
| Plutus | After writing `billableclicks` | `PLUTUS`: `BILLABLE`, `NON_BILLABLE`, `ERROR`, `REPROCESSED` plus reason | `plu_*`, `final_*`, `is_final` |

Writer logic (one `UpdateItem` per message):
```
UpdateItem  Key: {event_id}
SET   rap_status=:s, rap_reason_code=:r, rap_reason_detail=:d, rap_decision_ts=:ts,
      rap_version=:v, rap_run_id=:run, rap_processed_ts=:now,
      current_stage=:cs, final_billable=:fb, final_reason_code=:fr,
      is_final=:isf, last_updated_ts=:now,
      attr_x = if_not_exists(attr_x, :x), ttl = if_not_exists(ttl, :ttl)
Condition: attribute_not_exists(rap_version) OR rap_version < :v
```
- Condition failed means a duplicate or older message: ignore, no error.
- Row missing means the update creates it (upsert), so arrival order across stages does not matter.
- The `final_*` and `is_final` values are computed from the stage columns using the precedence rule in section 7 (`ReturnValues=ALL_NEW` then a second conditional update, or a single update when the stage owns the final decision, as Plutus does).
- Writer failures retry and then go to the DLQ (10a). Duplicates are safe by design.
- The DynamoDB stream emits only on a change to `is_final` or `final_version`; Pipes filters on `is_final=true` and publishes the final artifact (see 4.3).

### 6.8 The two billing decision points: Raptor and Plutus
The billable or non-billable decision is made in exactly two places. The row records each one separately, so the reason is never lost and a later correction does not erase the earlier decision.

| | Raptor (first gate) | Plutus (final gate) |
|---|---|---|
| Decides | `eligibleforbilling` (ELIGIBLE / INELIGIBLE) | `isbillable` (BILLABLE / NON_BILLABLE) |
| Reasons | Event type, auto click, click superseded by apply, duplicate apply start, campaign not active (`RAPTOR.*`) | Budget, daily cap, IP/bot, exchange rate, others (`PLUTUS.*`) |
| Columns | `rap_status`, `rap_reason_code`, `rap_decision_ts`, `rap_version` | `plu_status`, `plu_reason_code`, `plu_decision_ts`, `plu_version` |
| Seen by Plutus | Only ELIGIBLE events reach Plutus | Every event Plutus evaluates |
| Today's gap | No reason code stored | Only events it processed are in `billableclicks`; replays can flip the result |

Resulting `final_billable`:
- Raptor INELIGIBLE gives `NON_BILLABLE` with the Raptor reason, and no Plutus columns will appear.
- Raptor ELIGIBLE gives `PENDING` until Plutus decides, then Plutus wins (`BILLABLE` or `NON_BILLABLE` with its reason).
- A Plutus replay that flips the result is a new `plu_version` with `is_correction=true`; the earlier decision stays in the S3 amendment records.
- A stuck row (Raptor ELIGIBLE but no Plutus decision after the expected time) is flagged by the stuck-row check in 5.6.

Open points to confirm with component owners: the `decision_version` source for Raptor and Plutus, whether `event_id` is kept in Raptor's ES documents and Plutus's validator inputs, and the exact Plutus validator reason list.

---

## 7. Correctness
- **Idempotency**: `event_id` is the row key; each stage update carries `(decision_version, decision_ts)` and applies only if newer (`ConditionExpression`). History is de-duplicated by `record_id`.
- **Ordering**: none guaranteed anywhere **[KB]**. Stages write disjoint columns, so arrival order does not matter; summary columns are recomputed from the stage columns. All stages go to one stream keyed by `event_id`, so updates for one event are processed in order by a single shard owner; any message can create the row (upsert) if it arrives first.
- **Concurrency**: the condition is `attribute_not_exists(<stage>_version) OR <stage>_version < :v`, so duplicates and late older messages are dropped as no-ops. Final billing state follows a fixed precedence (Plutus over Raptor over ingest/enrich); a same-version conflict from one stage is broken by the later `run_id`. Hot-key contention is not expected (about 3 writes per event, spread over time).
- **Late data**: Raptor is hours late and Plutus days late; updates still land on the original row. A row is only archived after N days (minimum 15); a later correction becomes an amendment record in the S3 archive.
- **Corrections/replay**: a Plutus flip is a new decision with a higher version applied to the row. Recent history can be replayed from `lifecycle-events` (7 days); older rows are read from the archive. Intermediate updates are not kept long term.
- **Duplicates**: client retries get different `event_id`s **[KB]**. Business de-dup stays in Raptor; the pipeline only flags `DUPLICATE_SUSPECT` using an agreed `dedup_key`.
- **Reconciliation (daily)**: ingress count vs Kinesis `IncomingRecords` vs row `INGEST` count; EventBridge-seen vs row ENRICH; row PLUTUS vs `billableclicks`.

---

## 8. Consumer access
Rule: other teams get **no direct read access** to `event_lifecycle`; they use the paths below. The serving layer for flexible queries is open (section 4.2a, options A-D).

| Consumer | Mechanism | Freshness |
|---|---|---|
| Pixel tracking | Own rule on the `job-sset-event` bus (final artifact per event) filtering on status, target a Lambda directly; replay from the cold tier | seconds |
| Pricing engine | Own rule on the `job-sset-event` bus (final artifact per event); windowing/aggregation done in its own consumer (a shared aggregator can be added if several teams need it) | seconds-1 min |
| Event analytics | Lifecycle rule on the `job-sset-event` bus (final artifact), or the S3 archive read on demand (Athena deferred); Snowflake can read the archive in place if BI wants it | < 5 min |
| Support / audit | Key lookup by `event_id`/`trace_id`/`apply_click_id`; archive (Athena deferred) | ms / minutes |
| Optional later | OpenSearch/ES or ClickHouse fed from the change stream for ad-hoc search/analytics | as needed |

---

## 9. Security and PII
KMS on every stream/table/bucket, least-privilege IAM per component, cross-account roles for any outside consumers, CloudTrail. Restricted attributes (`visitor_uid`, `visit_uid`, `ip`, `user_agent`, `fingerprint_id`) are stored separately or encrypted with a distinct key; consumers receive hashed ids by default; Lake Formation column permissions on the archive. No payload logging (`sset-log-fix-plan.md`). Open: `visitor_uid`/`visit_uid` source (separate ticket), retention basis for IP/fingerprint, bot PII.

## 10. Reliability, DR, backfill, observability
- Component emits are async and flagged, to a separate stream with its own IAM and consumers; if the pipeline is down, SSET is unaffected.
- Source retention raised to 7 days on `lifecycle-events`; DLQ (SQS/S3) on every Lambda; writer retries are safe (idempotent).
- DynamoDB PITR; optional global table or S3 cross-region replication for DR; aged rows recoverable from the S3 archive, recent ones by replaying `lifecycle-events` (7 days).
- Backfill from Kinesis retention, S3 logs, EventBridge Archive and `billableclicks` using idempotent versions.
- Metrics: iterator age, writer errors, conditional-check failures, DLQ depth, per-stage coverage by age, reconciliation deltas, change-stream lag, throttles. Ids joined with logs per `sset-logging-standard-and-trace-contract.md` **[KB]**.

## 10a. No-message-loss design (at-least-once end to end)
Known issue in the current pipeline: failures can silently drop events (for example, one validation failure drops a whole enrichment batch **[CODE]**). The new pipeline must not repeat that. Principle: **at-least-once delivery at every hop, idempotent writes, nothing is dropped without a durable record, and a daily reconciliation proves it.**

| Hop | Failure | Protection |
|---|---|---|
| Source emit (every component; MVP accepts some loss) | Emit fails or service restarts | Component emits are fire-and-forget by design, so they can lose records (accepted for the MVP, closed in phase 2); mitigate with a bounded buffer, retry, a "dropped emit" counter, and reconciliation against ingress counts. |
| Emit flush to `lifecycle-events` | Throttling, network error | Bounded retry with backoff, then drop and count; phase 2 adds a durable local buffer or outbox |
| Lifecycle writer (KCL, Lambda) | Crash, poison record, downstream error | Checkpoint only after the record is written to `lifecycle-events`; bisect-on-error and a limited retry count; a record that still fails goes to an **SQS/S3 DLQ with the full payload**, never skipped; DLQ-depth alarm (page on > 0 for 15 min) |
| `lifecycle-events` (Kinesis) | Consumer falls behind | 7-day retention; iterator-age alarm; autoscale shards/workers |
| Lifecycle writer | DynamoDB throttle, conditional-check or code error | Retries are safe (idempotent version-conditional `UpdateItem`); conditional-check failure means a newer decision already applied (not an error); throttles retried with backoff; persistent failures to the DLQ; `ReportBatchItemFailures` so one bad record never blocks or drops the batch |
| `event_lifecycle` | Accidental delete/corruption | PITR, plus the S3 archive from which the row is rebuilt |
| Subscription layer (Pipes) / lifecycle topic | Pipe failure | Pipes reads the change stream with checkpoints and retries; DLQ on the pipe; each rule target has a retry policy and its own DLQ; DynamoDB Streams retains 24 h, so alarm on pipe age |
| Consumer teams | A consumer is down or slow | Own cursor per consumer (EFO) or own rule target with a DLQ, so one consumer cannot lose another's messages; replay from stream retention or the archive |
| Read view | Indexer failure, cluster loss | Idempotent upsert by `event_id` + version; DLQ; fully rebuildable from the row/archive |
| Daily archive job | Job fails or runs late | Row TTL is N + 1 days, so a failed run has a one-day buffer; alarm when the oldest un-archived row passes N; verify counts before TTL; re-runs are idempotent (same S3 keys) |

**Cross-cutting rules**
1. Checkpoint or acknowledge only after the downstream write succeeds.
2. No catch-and-continue. An error either retries or lands in a DLQ with the original payload and error context.
3. DLQs are alarmed and have a documented **redrive runbook**; redrive is safe because every write is idempotent.
4. Never drop a whole batch for one bad record (avoids the enrichment whole-batch behaviour).
5. Poison records are stored and visible, not lost; the row gets a `PIPELINE_ERROR` marker for the stage when a decision could not be applied.
6. **Reconciliation (daily and near-real-time for counts):** ingress count vs Kinesis `IncomingRecords` vs rows with `INGEST`; EventBridge-seen vs `ENRICH`; Raptor output vs `RAPTOR`; `billableclicks` vs `PLUTUS`. Rows stuck in a non-final state past a stage-specific age (for example no `RAPTOR` after N hours) raise an alert, which catches silently lost downstream decisions.
7. Backfill/replay from Kinesis retention, S3 logs, EventBridge Archive and the S3 archive repairs any gap found by reconciliation.

---

## 11. Path to replacing `billableclicks`
The row plus the cold-tier archive become the system of record for event state, audit and "reads by (provider, time)". They do not by themselves replace Plutus's transactional read-modify-write on `billableclicks` or the streams that feed ppc lambdas/costfile **[KB]**. Plan: phases 1-3 leave `billableclicks` untouched; phase 4 proves parity; phase 5 moves Plutus's billing-state writes and the ppc/costfile consumers to this store behind a repository interface; phase 6 retires the old table. Decide early whether Plutus's write path is in scope.

## 12. Phased roadmap
| Phase | Scope | Exit criteria |
|---|---|---|
| 0 Discovery (1 wk) | Validate A1-A7; 1-day `IncomingRecords`/`IncomingBytes`; read Plutus `NonBillableReason`; confirm Raptor keeps `event_id`; paid/free rule | Sized plan agreed |
| 1 MVP: row + emits | `lifecycle-events`, writer, `event_lifecycle`, shared emit contract, decision emits from SSE-Tracking, enrichment, Raptor and Plutus (flagged), alarms | "Why non-billable?" answerable per event end to end; loss in the emit path measured, not yet closed (12a) |
| 2 Harden and complete | Counter-based reconciliation, durable emit buffer, daily archive job, DLQs and redrive | Row count reconciles to ingress; measured loss within the agreed target |
| 3 Real-time consumers | Row change stream, EventBridge Pipes + `job-sset-event` bus rules, read view + Query API | Consumers onboarded; freshness SLA met; load test at 3x peak |
| 4 Hardening | Reconciliation vs `billableclicks`, DR, cost tuning | Parity for an agreed period |
| 5-6 Replacement | Section 11 | Readers migrated; table retired |

## 12a. MVP scope
- **In:** one stream (`lifecycle-events`, key `event_id`), one writer, the `event_lifecycle` row with per-stage status, reason and timestamps, taps on existing feeds (4.1: Kinesis, bus rule, hydrated stream, `billableclicks` stream) and a flagged emit only in SSE-Tracking, enrichment, hydration and Raptor. Start with the highest-value reasons (rejected, bot, skipped, ineligible, non-billable).
- **Accepted for the MVP:** some messages can be lost in the emit path (fire-and-forget buffers, restarts), so a row can be missing or stuck at an earlier stage. This is measured with a dropped-emit counter and not yet closed.
- **Deferred:** counter-based reconciliation, the daily archive job and S3 cold tier, the Pipes subscription layer and lifecycle rules on the `job-sset-event` bus, the read view and Query API, and the loss-closing work in section 10a (durable local buffer or outbox, reconciliation-driven backfill).
- **Why this is safe to start small:** the row and the message contract are stable, so later phases add sources and consumers without reworking them.

## 13. Risks
| Risk | Mitigation |
|---|---|
| Lost messages from failures/poison records | Section 10a: at-least-once, DLQs with payload, redrive runbook, reconciliation, stuck-row alerts |
| Growth beyond 10x or burstier than 3x | Provisioned autoscaling DynamoDB, more shards; same design scales ~100x |
| Raptor has no reason; Plutus enum unseen | `derived=true`, raw reason pass-through, flagged additive field |
| SSE-Tracking emit adds risk to ingestion | Async, bounded buffer, drop on overflow, feature flag, load test |
| Hot-row cost grows with writes | Coalesce ingest+enrich, TTL, provisioned capacity |
| DynamoDB not suited to ad-hoc search | Out of scope; optional OpenSearch from change stream |
| Plutus evaluates but does not persist some events | Verify A5; flagged async emit |
| Duplicates not detectable by `event_id` | Agree a `dedup_key`; flag only |
| PII exposure | Separate keys, hashing, column-level control, audit |

## 14. Open questions
Re-verified against the current design (bots excluded from the 2M/day, Raptor and Plutus as the two billing decision points). Blocking = must be answered before the MVP.

**Answered or decided (listed as rows 17-19 and below):** volume is ~2M/day without bots and 10x within a year [USER]; bots are 10% normally and up to 50% in an attack [USER]; archive age N default 15, minimum 15 [USER]; retention of the hot row = N + 1 days; consumers get the final artifact only; the existing `job-sset-event` bus is used.

| # | Question | Why it matters | Owner | Blocking | Status |
|---|---|---|---|---|---|
| 1 | Measure the real bot share (`probable-bot` records) and child events / rejected POSTs; confirm the 10x target | Confirms the 10% / 50% assumption and the sizing in 3.2 | SSET | MVP | Partly: 10% / 50% bots assumed [USER], not measured |
| 2 | Plutus: does it persist every evaluated event, and what is the exact `NonBillableReason` list? | Verified in the `monster-now` code **[CODE]**: yes, every evaluated click (billable and non-billable) is stored in `billableclicks`, with `EventID` and an integer `billablerejectionreason`; the enum has 11 values (6.4). Follow-ups for the Plutus team: a click missing from a later run is deleted, and a Plutus decision has no version or run id, so `decision_version` must come from the emit (question 4) | Plutus team | No | **Answered from code** (follow-ups in 4) |
| 3 | Raptor: can it add a reason (`ineligible_reason`) and keep `event_id` in its output and ES documents? | Raptor is the first billing gate and has no reason code today; without `event_id` the row cannot be updated | Raptor team | Yes | Open |
| 4 | `decision_version` source for Raptor and Plutus (run counter, timestamp, replay number) | The conditional write and correction ordering depend on it (6.6) | Raptor, Plutus | Yes | Open |
| 5 | Expected delay from Raptor ELIGIBLE to a Plutus decision, and the stuck-row threshold | Sets the `PENDING` alarm in 5.6 | Plutus, SRE | Before go-live | Open |
| 6 | Authoritative paid vs free rule (`event_class`): which component decides, from what data | Pricing and pixel tracking depend on it | Product, Pricing | Yes for those consumers | Open |
| 7 | May SSE-Tracking, enrichment, hydration and Raptor add an async emit behind a flag (only where no tap gives the reason, 4.1)? Does the `billableclicks` stream have headroom for a third reader, and do existing bus rules exclude bots and lifecycle messages? | Taps cover the rest; these gaps need emits (4.1) | Platform | Yes | Open |
| 8 | Bot policy: full row per bot, or a counter only; shorter retention for bot rows | Cost during an attack (3.2) | SSET | No | Open |
| 9 | Pricing engine: windows, dimensions, pull vs push, latency | Sets the consumer interface (8) | Pricing | No | Open |
| 10 | Pixel tracking: partners, delivery semantics, replay needs | Sets the subscription and replay design (4.3, 8) | Pixel team | No | Open |
| 11 | `dedup_key` definition for client-retry duplicates | Needed for `DUPLICATE_SUSPECT` | SSET, Raptor | No | Open |
| 12 | `visitor_uid` / `visit_uid` source and deletion obligations (separate ticket); retention basis for IP / fingerprint | PII and consumer needs (9) | Privacy, SSET | Before go-live | Open |
| 13 | Cold-tier retention (13 months proposed) | S3 cost and compliance | Finance, Legal | No | Open |
| 14 | Current `billableclicks` monthly cost | Baseline for the replacement case (11) | Platform | No | Open |
| 15 | Which consumers need flexible live queries on the current row (decides serving option A, B, C or D in 4.2a) | Read-side cost of ~$0.7-1.7k/month | Consumers | Before read side | Open |
| 16 | Existing rules on `job-sset-event`: any catch-all? Shared quota headroom? | Go-live check for the shared bus (4.3) | Infra | Before go-live | Open |
| 17 | Volume: ~2M/day without bots, 10x within a year | Sizing (3.2) | User | Done | **Answered** [USER] |
| 18 | Archive age N: default 15, configurable, minimum 15 | Hot retention (4.3) | User | Done | **Answered** [USER] |
| 19 | Feed type: final artifact per event only; existing job-sset-event bus | Subscription design (4.3) | User | Done | **Answered** [USER] |

## 15. Verified vs assumed
- **Verified in code**: enrichment allowlist, whole-batch drop, bot-tag-only routing, new UUIDs for children, per-POST `eventId`; Raptor eligibility rules and absence of a reason field.
- **Verified in KB**: topology, Plutus/Dynamo/ppc consumers, no-ordering tradeoff, trace contract (epic PLAT-128391).
- **Stated by user**: ~2M events/day max in 90 days, 10x target, 3 KB event size, one row per event updated by every component, UI out of scope, BI is reporting-only, datalake/GCP path unchanged, AWS only, additive changes acceptable.
- **Measured**: prod `jobs-sset-events` is 2 shards at ~4% utilisation.
- **Assumptions**: A1-A7, all cost figures; validate in phase 0.
