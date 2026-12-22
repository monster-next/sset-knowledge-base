# SSET Event Lifecycle Pipeline: Technical Implementation Document

Status: DRAFT for review. Companion to `sset-event-lifecycle-pipeline-design.md` (the "design"); section numbers below refer to it. Nothing here is built, committed to a component repo, or deployed.

Labels: **[KB]** from the knowledge base, **[CODE]** verified in code, **[USER]** stated by the user, **[PROPOSAL]** new in this design, **[UNVERIFIED]** must be checked before or during build.

---

## 1. Scope

**Build:** a parallel pipeline that keeps one DynamoDB row per SSET event (`event_lifecycle`) with a status and reason code per stage, and pushes one final artifact per event to consumer teams (pixel tracking, pricing engine, analytics) through the existing `job-sset-event` bus.

**Approach (design 4.1) [USER]:** tap existing feeds first; add a flagged async emit only where the reason exists nowhere downstream.

**Out of scope:** changing any billing decision, replacing `billableclicks` (phases 5-6 of the design), Athena/Glue, Snowflake reporting.

**Non-negotiables:** no added latency or failure coupling on the existing hot path (G4); at-least-once end to end with idempotent writes; every new component behind a feature flag or deployable on its own.

## 2. Work packages at a glance

| WP | Package | Repo / owner | Code change in an existing service? |
|---|---|---|---|
| WP1 | Shared contract: envelope schema, reason-code map, emit client library | new `jobs-sset-lifecycle-contract` | No |
| WP2 | Infra: `lifecycle-events` Kinesis, DLQs, `event_lifecycle` table, KMS, IAM | new `jobs-sset-lifecycle-infrastructure` (Terraform) | No |
| WP3 | Lifecycle writer | new `jobs-sset-lifecycle-writer` | No |
| WP4 | Tap: ingest accepted (Kinesis `jobs-sset-events`) | new `jobs-sset-lifecycle-taps` | No |
| WP5 | Tap: enrichment routed/bots (bus rule) | `jobs-sset-lifecycle-taps` + rule in infra | No (new rule on the shared bus) |
| WP6 | Tap: hydrated (`hydrated-user-events`) | `jobs-sset-lifecycle-taps` | No |
| WP7 | Tap: Plutus decisions (`billableclicks` DynamoDB stream) | `jobs-sset-lifecycle-taps` | No |
| WP8 | Emit: SSE-Tracking rejects and failed puts | `jobs-sse-tracking` | Yes, small, flagged |
| WP9 | Emit: enrichment validation failures | `jobs-sset-enrichment` | Yes, small, flagged |
| WP10 | Emit: hydration silent drops (H2, H4-H7) | `kosmos-message-hydration` | Yes, small, flagged |
| WP11 | Emit: Raptor eligible/ineligible + reason | `kosmos-raptor` | Yes, small, flagged |
| WP12 | Subscription layer: DynamoDB stream, EventBridge Pipes, per-team rules | infra repo | No |
| WP13 | Archive job (daily, S3 Parquet) and reconciliation/stuck-row sweep | `jobs-sset-lifecycle-writer` | No |
| WP14 | Read view + Query API (technology pending, design 4.2a) | later | No |

Only WP8-WP11 touch existing services. Repo names for new repos are **[PROPOSAL]**; follow the team's naming and the shared `cicd-terraform-modules` pattern used by the other SSET repos **[KB]**.

## 2a. Breakdown by service (where changes are needed)

### A. Existing services that need a code change (all additive, flagged, default off)

| Service | Change | Files / hook (verify in repo) | Config / infra | Tests | Effort |
|---|---|---|---|---|---|
| `jobs-sse-tracking` (WP8) | Add emit client; emit `INGEST/REJECTED` on each 400 path and `INGEST_PUT_FAILED` in the async Kinesis put failure handler; generate an `event_id` for rejects that have none | `POST /v1/record` controller validation branches; Kinesis producer callback | Flag `lifecycle.emit.enabled`; IAM `kinesis:PutRecords` on `lifecycle-events` | Flag off = identical responses; emitter throwing/blocking does not change 202/400; latency benchmark | ~1 wk |
| `jobs-sset-enrichment` (WP9) | Emit `ENRICH/INVALID` per event on validation failure and `ENRICH/ROUTE_FAILED` from the `PutEvents` response (`failedEntryCount`, entry `errorCode`) | Validation step and EventBridge publisher | Flag; IAM as above | One invalid event must still fail the list exactly as today; per-event emits are produced | ~1 wk |
| `kosmos-message-hydration` (WP10) | Emit `HYDRATE/FAILED` at the swallowed-exception points H2, H4-H7 (listener exception, async call exception, superseded, producer error) | `AbstractHydrationService.checkPutDefaultAndSend` and the catch blocks listed in design 5.5 | Flag; cross-account role/permission to `lifecycle-events` | Swallow behaviour unchanged; emit on each hook | ~1 wk |
| `kosmos-raptor` (WP11) | Emit `RAPTOR/ELIGIBLE` or `INELIGIBLE` with a derived reason after the eligibility decision; make sure `eventid` is carried in output; per-partition batched `PutRecords` | `BidOptimizer.java` and the indexing step | Flag; EMR role permission to `lifecycle-events` | Job output identical flag on/off; emit failure never fails the job; speculative retries are deduped by the writer | ~1-1.5 wk |

### B. Existing services / config with NO code change

| Service | What happens | Action |
|---|---|---|
| Plutus (`PlutusWorkerService`) | Decisions are read from the `billableclicks` DynamoDB stream by tap WP7 | None in code. Platform checks the stream has headroom for a third reader |
| `jobs-sset-infrastructure` (shared bus, rules) | New rule(s) for the enrichment tap and the per-team `LifecycleFinal` rules | Terraform change only; review existing rule patterns first |
| Kinesis `jobs-sset-events` | A second Lambda consumer (WP4) | New event-source mapping, no change to the stream or the KCL consumer |
| Kosmos `hydrated-user-events` | Tap WP6 | Cross-account read permission only |
| Datalake/BI feed, `ppc-*` lambdas, ADA, Kosmos target lambda | Unchanged | Monitor `IteratorAge` of the `ppc-*` lambdas after WP7 |

### C. New services / repos

| New component | Contents | Depends on |
|---|---|---|
| `jobs-sset-lifecycle-contract` (WP1) | JSON Schema for the envelope, reason-code map, Java and TypeScript emit clients | nothing |
| `jobs-sset-lifecycle-infrastructure` (WP2, WP12) | Terraform: `lifecycle-events` Kinesis, DLQs, `event_lifecycle` table + GSIs + TTL + stream, KMS, IAM, EventBridge Pipe and per-team rules, alarms | contract |
| `jobs-sset-lifecycle-writer` (WP3, WP13) | Writer Lambda, archive job, reconciliation, stuck-row sweep | infra |
| `jobs-sset-lifecycle-taps` (WP4-WP7) | Four tap Lambdas (ingest, bus, hydrated, `billableclicks` stream) | contract, infra |
| Read view / Query API (WP14) | Deferred until consumer query needs are known | writer, archive |

### D. Suggested ordering and ownership

1. Platform team: WP1, WP2, WP3 (new repos, no dependency on other teams).
2. Plutus-adjacent / Platform: WP7 tap first, with parity check (no Plutus change).
3. Tracking, enrichment, Kosmos and Raptor teams: WP8-WP11 in parallel once the client library from WP1 is published; each rolls out flag-off, then 1%, then 100%.
4. Platform: WP4-WP6 taps, WP12, WP13, then onboard the first consumer.

Each team only has to deliver: add the client dependency, add the emit call(s), add the flag, add tests, and deploy dark. Nothing else in their service changes.

---

## 3. Target architecture (summary)

```mermaid
flowchart LR
  subgraph Existing
    T[jobs-sse-tracking] --> K[Kinesis jobs-sset-events] --> EN[jobs-sset-enrichment] --> EB[job-sset-event bus]
    EB --> KO[kosmos branch] --> HU[hydrated-user-events] --> S3L[S3 logs] --> RA[Raptor] --> PL[Plutus] --> BC[(billableclicks)]
  end
  K -. WP4 tap .-> TAP[Tap Lambdas]
  EB -. WP5 new rule .-> TAP
  HU -. WP6 tap .-> TAP
  BC -. WP7 DDB stream .-> TAP
  T -. WP8 emit .-> LE
  EN -. WP9 emit .-> LE
  KO -. WP10 emit .-> LE
  RA -. WP11 emit .-> LE
  TAP --> LE[Kinesis lifecycle-events key=event_id]
  LE --> W[Writer Lambda] --> ROW[(DynamoDB event_lifecycle)]
  ROW --> CS[DynamoDB stream] --> PIPE[EventBridge Pipes is_final filter] --> EB2[job-sset-event bus source=sset.lifecycle] --> TEAMS[Team rules and targets]
  ROW -- daily archive --> S3[(S3 Parquet)]
```

## 4. WP1: shared contract

### 4.1 Message envelope (design 6.6)
Required: `schema_ver`, `msg_id`, `event_id`, `stage`, `status`, `decision_version`, `decision_ts`, `source_system`. Optional: `trace_id`, `reason_code`, `reason_detail`, `run_id`, `is_correction`, `derived`, `attrs`. Partition key `event_id`, size limit 1 KB (reject larger at the client, truncate `reason_detail`).

Publish the schema as JSON Schema in the contract repo and version it (`schema_ver`). Rules:
- Adding an optional field is backward compatible. Removing or renaming a field needs a new `schema_ver` and a dual-read period in the writer.
- The writer accepts an unknown `reason_code` and stores it unchanged; it rejects a message only when a required field is missing or malformed (DLQ).

### 4.2 `decision_version` rules [PROPOSAL]
| Source | `decision_version` |
|---|---|
| Ingest, enrichment, hydration emits and taps | epoch ms of the decision |
| Raptor | epoch ms of the run's decision time; `run_id` as tie-breaker |
| Plutus tap | stream record `ApproximateCreationDateTime` in epoch ms (Plutus has no version or run id **[CODE]**) |
| Correction (any) | strictly greater than the value it corrects; `is_correction=true` |

Clock skew across services is tolerated because each stage owns its own columns and compares only its own versions. Equal versions are treated as duplicates (ignored).

### 4.3 Reason-code map
One versioned table maps each upstream value to a `SYSTEM.CODE` (design 6.4). Plutus: enum int 1-11 to `PLUTUS.*`, unknown to `PLUTUS.OTHER:<int>`. Raptor derived reasons: `AUTO_CLICK`, `CLICK_SUPERSEDED_BY_APPLY`, `DUPLICATE_APPLY_START`, `CAMPAIGN_NOT_ACTIVE`, `NOT_BILLABLE_EVENT_TYPE`. The raw value always goes to `reason_detail.raw_reason`.

### 4.3a Emit client library (used by WP8-WP11)
A small library per language (Java for tracking, enrichment, hydration, Raptor; the enrichment service is Node/TypeScript **[UNVERIFIED]**, so a TypeScript variant may be needed):
- `emit(envelope)` returns immediately; it never throws into the caller.
- Bounded in-memory queue (default 10,000 messages), batches of up to 500 records or 1 s, `PutRecords` with retries and jitter on throttled or failed records.
- On overflow: drop the oldest and increment `lifecycle_emit_dropped_total`. Never block.
- Feature flag `lifecycle.emit.enabled` (default off), checked per call; kill switch takes effect without restart where the service supports dynamic config.
- Metrics: `lifecycle_emit_sent_total`, `_failed_total`, `_dropped_total`, `_queue_depth`, `_latency_ms`.

## 5. WP2: infrastructure (Terraform, **[PROPOSAL]**)

| Resource | Config | Notes |
|---|---|---|
| Kinesis `lifecycle-events` | Provisioned, key `event_id`, 7-day retention, KMS | Sizing below |
| DLQs (SQS, KMS) | writer, each tap Lambda, Pipes | Alarm on depth > 0 |
| DynamoDB `event_lifecycle` | PK `event_id`; GSIs `trace_id`, `apply_click_id`, `(provider_id, event_date)`; TTL on `ttl`; PITR; stream NEW_AND_OLD_IMAGES | On-demand at launch, then review |
| KMS key | Separate key for restricted columns' table and stream | Design section 9 |
| IAM | Per-component `kinesis:PutRecords` on `lifecycle-events` only; writer role with `dynamodb:UpdateItem` on the table only | Cross-account for hydration and Raptor (Kosmos account) |
| EventBridge Pipe | Source: table stream; filter `is_final=true`; target: `job-sset-event` bus; DLQ | WP12 |
| EventBridge rules | One per tap on the existing bus (WP5), one per consumer team (WP12) | Shared-bus risk in design 4.3 |
| CloudWatch | Dashboards, alarms (section 12) | |

### 5.1 Capacity (from design 3.2/3.3) **[CALC]**
- Volume: ~2M events/day today, 20M/day within a year, ceiling 40M/day (attack day with 50% bots) **[USER]**.
- Messages: about 5-7 per event, so up to ~280M messages/day at the ceiling, ~3.2k msgs/s average; design for 3x peak, about 10k msgs/s at ~1 KB, about 10 MB/s.
- Kinesis: 1 MB/s and 1,000 records/s per shard, so start with 12 shards at the ceiling plan; 4 shards is enough today. Add shards by resharding; alarm at 60% write utilisation.
- Writer Lambda: batch size 100, parallelization factor 4, partial-batch failure reporting enabled, max concurrency capped so DynamoDB is not throttled.
- DynamoDB: one `UpdateItem` per message plus GSI maintenance; on-demand, with hot-key check (one key per event, no hot partition expected).

## 6. WP3: lifecycle writer

Runtime: Lambda on Kinesis (design 4.4); move to ECS/KCL only if batching or cost demands.

### 6.1 Processing steps per batch
1. Parse and validate each record against the contract; invalid records go to the DLQ individually (`batchItemFailures` is reserved for retryable errors only).
2. Group messages by `event_id` and sort by `decision_version` inside the batch, then apply sequentially per event.
3. One conditional `UpdateItem` per message (design 6.7): sets only that stage's columns, `if_not_exists` for event attributes and `ttl`, condition `attribute_not_exists(<p>_version) OR <p>_version < :v`.
4. `ConditionalCheckFailedException` means duplicate or older: count in `writer_stale_total` and continue.
5. Recompute `current_stage`, `final_billable`, `final_reason_code`, `is_final` using the precedence rule in design section 7 (Plutus over Raptor over enrich over ingest) in the same `UpdateItem` using the new stage values plus the stored values returned from a prior read-free expression where possible; otherwise a second conditional update with `ReturnValues=ALL_NEW`. Increment `final_version` only when the final tuple (`final_billable`, `final_reason_code`) changes.
6. Throttling or 5xx from DynamoDB: report only the failed records via `batchItemFailures` so Lambda retries from that sequence number; cap with an `OnFailure` destination to the DLQ after the maximum retry age (default 1 h).

### 6.2 Terminal-state rules
| Condition | `is_final` | `final_billable` |
|---|---|---|
| Ingest `REJECTED` or `BOT` | true | `NOT_APPLICABLE` |
| Enrich `SKIPPED` or `INVALID` | true | `NOT_APPLICABLE` |
| Raptor `INELIGIBLE` | true | `NON_BILLABLE` |
| Raptor `ELIGIBLE` | false | `PENDING` (Plutus decides) |
| Plutus `BILLABLE` / `NON_BILLABLE` | true | as stated |
| Impression/view types with no Plutus path | true at Raptor indexed | `NOT_APPLICABLE` |
| Stuck-row sweep (section 10) | true | `PENDING` with reason `STALLED_AT_<stage>` |

A Plutus flip after `is_final` is a correction: stage columns update, `final_version` increments, and Pipes republishes with `is_correction=true`.

### 6.3 Idempotency summary
`msg_id` is for tracing only. Idempotency comes from the conditional write on `<p>_version`, so replaying `lifecycle-events` (7-day window) or the DLQ any number of times is safe.

## 7. WP4-WP7: tap Lambdas (no code change in existing services)

All tap Lambdas live in one repo (`jobs-sset-lifecycle-taps`), have their own DLQ, and emit the standard envelope to `lifecycle-events` using the library in 4.3a (with a synchronous `PutRecords` and retries, because they are outside any hot path).

### 7.1 WP4: ingest accepted
- **Source:** a new Lambda event-source mapping on Kinesis `jobs-sset-events` with its own consumer position (enrichment's KCL is unaffected) **[KB]: 2 shards, about 4% utilised**.
- **Mapping:** each record (the tracking event) becomes `INGEST/ACCEPTED`, full `attrs` set, `source_system=sse-tracking-tap`, `decision_ts` from the event's ingest time field **[UNVERIFIED: confirm field name in the record]**.
- **Derived skip:** if `event_type` is not in the enrichment allowlist (`job_impr`, `job_view`, `job_click`, `apply_start`, `apply_complete`, `offsite_apply_complete` **[CODE]**), also emit `ENRICH/SKIPPED`, `ENRICH.TYPE_NOT_ALLOWED`, `derived=true`. The allowlist is a config value; add a contract test that fails when the enrichment allowlist and this config differ.
- **Limit [UNVERIFIED]:** per-shard read limits (2 MB/s and 5 GetRecords calls/s) are shared with enrichment; confirm the added Lambda polling does not starve it. Fall back to enhanced fan-out if needed (extra cost).

### 7.2 WP5: enrichment routed and bots
- **Source:** new EventBridge rule on the existing bus delivering to the tap Lambda. Pattern: all lifecycle-relevant SSET event types, plus events carrying the `probable-bot` resource tag **[CODE: bots get only that tag]**.
- **Mapping:** `ENRICH/ROUTED`; for the bot tag `ENRICH/BOT_ONLY` reason `ENRICH.BOT_ROUTED_ONLY`; for enrichment-generated children, `CHILD_GENERATED` with `parent_event_id` and a new row per child `event_id`.
- **Must verify before go-live [UNVERIFIED]:** the existing kosmos/datalake/billing rules in `jobs-sset-infrastructure` are not catch-alls and the new rule neither matches nor is matched by them; the shared bus quota and `PutEvents` throttling headroom.

### 7.3 WP6: hydrated
- **Source:** Lambda mapping on `hydrated-user-events` (Kosmos account; cross-account read through a role in that account, or deliver from the existing Firehose/S3 path if cross-account stream reads are refused **[UNVERIFIED]**).
- **Mapping:** `HYDRATE/HYDRATED` with the hydration status from the record.
- **Gap:** silent drops are not visible here; WP10 closes them.

### 7.4 WP7: Plutus decisions
- **Source:** Lambda mapping on the DynamoDB stream of `monster-jobads-ProdCloud-billableclicks`, using `NEW_AND_OLD_IMAGES` **[KB]**. This stream already feeds `ppc-billing-event-to-s3-lambda` and `ppc-billable-event-to-ecomm-lambda`.
- **Mapping [CODE]:**

| Stream record | Envelope |
|---|---|
| INSERT or MODIFY, `isbillable` true | `PLUTUS/BILLABLE` |
| INSERT or MODIFY, `isbillable` false | `PLUTUS/NON_BILLABLE`, `reason_code` from `billablerejectionreason` int via the map in 4.3 |
| MODIFY where billable flag changed | the above plus `is_correction=true`, previous value in `reason_detail.previous` |
| REMOVE (click deleted because it is missing from a later run) | `PLUTUS/REPROCESSED`, reason `PLUTUS.CLICK_DELETED` |

  `event_id` comes from the stored `EventID`; the row id (`PostingId|ImpressionGroup|ClickType`) goes to `reason_detail.row_key`. Attribute names above are as read from the Plutus code and must be confirmed against the table schema **[UNVERIFIED]**.
- **Blocking risk [UNVERIFIED]:** DynamoDB Streams work best with at most 2 consumers per shard; this would be the third. Test in a lower environment and watch `IteratorAge` on the existing lambdas. Alternatives: switch the table to Kinesis Data Streams for DynamoDB and fan out, or read the existing `mwwnextdataprod-adtech-billable-click-event-stream` in account `594059389080` **[KB]**.

## 8. WP8-WP11: flagged emits in existing services

Common rules: use the library in 4.3a; off by default; no change to existing control flow; emit after the existing action succeeds or fails, never before; failures in the emit path are swallowed and counted; unit test that the service result is identical with the flag on, off, and with the emitter throwing.

| WP | Service | Hook point | Envelope | Source of facts |
|---|---|---|---|---|
| WP8 | `jobs-sse-tracking` | `POST /v1/record` 400 paths; Kinesis `putRecord` failure handler | `INGEST/REJECTED` (reason `INGEST.INVALID_PAYLOAD`, bad `eventTime`, empty payload, unknown type) or `INGEST/ACCEPTED` replaced by `INGEST_PUT_FAILED` | **[CODE]** 400s have no `eventId`: generate one for the emit and mark `event_id_generated=true`. The put is async and the controller returns 202 even when the put fails, so the failure handler is the only place that knows |
| WP9 | `jobs-sset-enrichment` | Validation failure per event; `PutEvents` response check (`failedEntryCount`, per-entry `errorCode`) | `ENRICH/INVALID` (`ENRICH.VALIDATION_FAILED`), `ENRICH/ROUTE_FAILED` | **[CODE]** one invalid event fails the whole publish list, so emit per event in the list |
| WP10 | `kosmos-message-hydration` | H2, H4, H5, H6, H7 (design 5.5) | `HYDRATE/FAILED` with `LISTENER_EXCEPTION`, `ASYNC_CALL_EXCEPTION`, `SUPERSEDED`, `PRODUCER_ERROR` | **[CODE]** these exceptions are swallowed today; needs cross-account `PutRecords` |
| WP11 | `kosmos-raptor` | After the ES bulk index in `BidOptimizer`/index path | `RAPTOR/ELIGIBLE` or `INELIGIBLE` with derived reason | **[CODE]** no reason code exists today; derive from the fields the rules read (`AUTO_CLICK`, `CLICK_SUPERSEDED_BY_APPLY`, `DUPLICATE_APPLY_START`, `CAMPAIGN_NOT_ACTIVE`, `NOT_BILLABLE_EVENT_TYPE`) |

### 8.1 Raptor specifics (WP11)
- Emit per executor partition with `PutRecords` batches; no driver-side collect.
- The ES document id is not `event_id` **[CODE]**; use the `eventid` field of each document. Rows for other events sharing a document key get `RAPTOR/INELIGIBLE` with `DUPLICATE_APPLY_START`.
- Spark retries and speculative tasks resend: `decision_version` is the run's decision time and `run_id` is stable per run, so duplicates are ignored by the writer.
- A failed emit never fails the Spark job; it increments the `lifecycle_emit_dropped_total` accumulator.
- If `event_id` is not kept in Raptor's output, WP11 first needs that change (open question 3 in the design).

## 9. WP12: subscription layer

1. DynamoDB stream (NEW_AND_OLD_IMAGES) on `event_lifecycle`.
2. EventBridge Pipe: filter on `dynamodb.NewImage.is_final.BOOL = true` and (`final_version` changed or new item); input transformer builds the public message; target is the existing `job-sset-event` bus with `source=sset.lifecycle`, `detail-type=LifecycleFinal`; DLQ on the pipe.
3. Public message (versioned, no raw DynamoDB attribute format, no restricted PII): `event_id`, `trace_id`, `event_type`, `event_ts`, `provider_id`, `job_id`, `campaign_id`, `final_billable`, `final_reason_code`, `stages` (status and reason per stage), `version` (`final_version`), `is_correction`.
4. One rule per consuming team (pixel tracking, pricing engine, others) with its own target (Lambda or SQS), retry policy and DLQ. Consumers dedupe on `event_id` + `version`.
5. In-flight state is not pushed; consumers needing it use the read view (WP14).

## 10. WP13: archive, reconciliation, stuck-row sweep

- **Archive:** daily EventBridge Scheduler + Lambda/Glue-free job copies rows older than N days (default 15, configurable, minimum 15 **[USER]**) to S3 Parquet (partition `event_date`, `bucket(32, event_id)`), verifies counts and checksums, then lets TTL (N+1 days) remove them. Corrections after archive are amendment records, not rewrites.
- **Reconciliation (daily):** per `event_date`, compare ingest tap counts with row counts, and row counts per stage with the stage's own emitted/dropped counters. Alert when the gap exceeds the agreed threshold.
- **Stuck-row sweep (every 15 min):** a row with no terminal state older than a per-stage timeout (to be agreed; initial proposal ingest 15 min, Raptor 6 h, Plutus 24 h) is stamped `STALLED_AT_<stage>` and treated as terminal so consumers still receive an artifact. The sweep reads through a sparse GSI on a `pending_since` attribute set by the writer and removed on terminal, so it never scans the table.

## 11. Security and PII
- Restricted columns (`visitor_uid`, `visit_uid`, `ip`, `user_agent`, `fingerprint_id`) are encrypted with a separate KMS key; only the writer and the archive job can read them. Consumer messages exclude them by default; any team needing them gets a per-rule field list approved through the data owner. Whether `visitor_uid`/`visit_uid` are required by pixel tracking and analytics is open question 15 in the design.
- Least-privilege IAM per component (section 5); cross-account roles for hydration and Raptor emit and for the hydrated-stream tap.
- No secrets in code; use SSM/Secrets Manager as in the other SSET repos **[KB]**.
- CloudTrail data events on the table and stream are enabled for audit.

## 12. Observability and alarms
| Signal | Alarm |
|---|---|
| `lifecycle-events` `WriteProvisionedThroughputExceeded`, iterator age | > 60% utilisation; age > 5 min |
| Writer errors, DLQ depth, `writer_stale_total` rate spike | DLQ depth > 0; error rate > 1% |
| Writer p99 age (`processed_ts` minus `decision_ts`) | > 60 s (freshness target A3: under 1 min) |
| `lifecycle_emit_dropped_total`, `_queue_depth` per service | Any sustained non-zero rate |
| Tap Lambdas: errors, iterator age; existing `ppc-*` lambdas' `IteratorAge` (WP7 side effect) | Regression versus baseline |
| Pipes age and DLQ; downstream rule failed invocations | Age > 5 min; DLQ > 0 |
| Reconciliation gap, stalled-row count | Above threshold |

Log standard: structured JSON with `event_id`, `trace_id`, `stage`, `run_id` per `sset-logging-standard-and-trace-contract.md` (PLAT-128391) **[KB]**.

## 13. Testing strategy
1. **Contract tests:** JSON Schema validation for every producer; allowlist-drift test (7.1); reason-map tests for all 11 Plutus enum values and an unknown value.
2. **Writer unit tests:** out-of-order stages, duplicates, older version, correction after final, missing row (upsert), concurrent updates to different stages of one row, `final_*` precedence, TTL set once.
3. **Tap tests:** recorded real records for each source (Kinesis record, bus event with `probable-bot` tag, hydrated record, DynamoDB stream INSERT/MODIFY/REMOVE) mapped to expected envelopes.
4. **Hot-path safety tests (WP8-WP11):** behaviour with flag off equals today; emitter throwing, blocking and slow; queue overflow drops without blocking; latency benchmark shows no regression beyond noise.
5. **Integration (non-prod):** end-to-end happy path and each drop path (rejected, type not allowed, invalid, hydration drop, Raptor ineligible with each derived reason, Plutus each enum reason, Plutus flip, Plutus delete); verify the row, the Pipes output and the consumer rule.
6. **Load test:** replay a day of production-shaped traffic at 3x the planned peak (10k msgs/s) into `lifecycle-events`; require writer iterator age under 60 s, no throttling on the table, no DLQ growth.
7. **Chaos:** kill the writer mid-batch, throttle the table, drop the Pipe target; confirm recovery by redrive with no row corruption.
8. **Parity (phase 4):** compare `plu_*` and `final_billable` with `billableclicks` for an agreed period; target 100% on reason and billable flag for events present in both.

## 14. Rollout plan

| Step | Action | Gate to proceed |
|---|---|---|
| 0 | Resolve the blocking open questions (design 14): Raptor reason and `event_id`, `billableclicks` stream headroom, existing bus rules and bots, `decision_version` sources | Owners sign off |
| 1 | WP1-WP3 in a lower environment; writer fed by synthetic data | Writer tests and load test pass |
| 2 | WP7 (Plutus tap) first: highest value, no code change, shadows `billableclicks` | Parity on a few days; existing `ppc-*` lambdas show no iterator-age regression |
| 3 | WP4-WP6 taps (ingest, bus rule, hydrated) | Row coverage matches ingest counts within the threshold |
| 4 | WP8-WP11 emits, one service at a time, flag off then 1% then 100% | Per-service latency and error comparison; dropped-emit rate acceptable |
| 5 | WP13 reconciliation and sweep; WP12 subscription layer; onboard first consumer team | Freshness and correctness SLAs met; consumer sign-off |
| 6 | WP14 read view and Query API once consumers' query needs are known | Design 4.2a decision |

**Rollback:** every piece is additive. Disable emits with the flag; disable a tap by disabling its event-source mapping or rule; stop the writer to freeze the table; consumers' rules can be disabled independently. The existing pipeline is unaffected by any of these steps.

## 15. Effort estimate (rough, **[PROPOSAL]**, one engineer per package, to be re-estimated after step 0)

| WP | Estimate |
|---|---|
| WP1 contract + client library | 1.5 wk |
| WP2 infra | 1.5 wk |
| WP3 writer | 2.5 wk |
| WP4-WP7 taps | 3 wk total |
| WP8-WP11 emits (each, owned by that service's team) | 1 wk each, plus review and rollout |
| WP12 subscription layer | 1 wk |
| WP13 archive, reconciliation, sweep | 2 wk |
| Testing, load test, rollout, docs | 2 wk |

Critical path: WP1 -> WP2 -> WP3 -> WP7 -> WP12; WP8-WP11 run in parallel after WP1.

## 16. Acceptance criteria
1. For any `event_id`, one query returns each stage's status and reason, and "why non-billable" is answerable from Raptor or Plutus reasons.
2. With the pipeline and all flags on, hot-path latency and error rates of tracking, enrichment, hydration, Raptor and Plutus are unchanged within agreed tolerance.
3. Writer freshness under 1 minute p99 and consumer delivery under 5 minutes at 3x planned peak.
4. Replaying `lifecycle-events` or redriving a DLQ produces no change to rows that were already correct.
5. Reconciliation shows rows within the agreed threshold of ingest counts; stalled rows are stamped and delivered.
6. Plutus parity target (section 13.8) met before any consumer treats the new source as billing-grade.

## 16a. Architect review: required changes to this plan

Verdict: sound direction (tap-first, additive, idempotent writes), but six points need to change before build.

| # | Finding | Failure scenario | Change |
|---|---|---|---|
| 1 | Section 6.1 step 5 computes `final_*` inside one `UpdateItem`, which DynamoDB cannot do because an update expression cannot branch on other stored attributes | Plutus and Raptor messages for one event arrive together; `final_*` ends up stale or wrong | Update the stage columns first with `ReturnValues=ALL_NEW`, then write `final_*` in a second update conditioned on a `row_rev` counter equal to the value just read. Retry on conflict. Alternatively derive `final_*` only in the Pipe |
| 2 | Plutus `decision_version` uses the stream creation time (4.2) | A Plutus replay re-writes the same row, so an older decision can look newer than a legitimate later one | Use `ApproximateCreationDateTime` plus the stream `SequenceNumber` as a tie-breaker and compare the stored `plu_version` pair. Treat a replay with an identical billable flag and reason as no change (no correction event) |
| 3 | The `billableclicks` DynamoDB stream already has two readers (7.4) | A third reader throttles billing exports, the exact impact we promised to avoid | Make the default the Kinesis Data Streams for DynamoDB destination on `billableclicks` (or the existing ecomm Kinesis in account `594059389080`), not a third stream reader. Decide before WP7 starts |
| 4 | The shared bus rule (WP5) invokes a Lambda for every routed event | Extra invocations and `PutEvents`/rule quota pressure on the shared bus | Target an SQS queue or Kinesis Firehose-style batch rather than one Lambda invocation per event; consume in batches of 100+ |
| 5 | The stuck-row sweep uses a sparse GSI keyed on `pending_since` | A single partition key gets hot at peak | Add a shard suffix (`pending_bucket = hash(event_id) % 32`) and sweep each bucket |
| 6 | Emit failures are silent gaps | A service stops emitting and rows stay pending | Reconciliation is mandatory per source, not only at ingest, and the stuck-row sweep must alarm by stage |

Also required before go-live:
- **Backfill/DR:** define a replay path from archived Parquet to `lifecycle-events` and a `PITR` restore drill for `event_lifecycle`.
- **Consumer contract:** publish the `LifecycleFinal` schema with an agreed versioning and deprecation policy; consumers must dedupe on `event_id` + `version`.
- **Cost guard:** add a CloudWatch budget alarm on the table and stream spend; the attack-day ceiling (40M events/day) is the sizing case.
- **Load test target:** 3x planned peak is the minimum; add one 10x spike test for attack-day behaviour.

---

## 17. Open items that block build (owners)
| # | Item | Owner |
|---|---|---|
| 1 | Capacity of the `billableclicks` stream for a third reader; alternatives in 7.4 | Platform / Plutus |
| 2 | Existing bus rule patterns and whether they exclude bots and lifecycle messages (`jobs-sset-infrastructure`) | Platform |
| 3 | Raptor: can it add a reason and does its output keep `event_id` | Raptor team |
| 4 | Tracking ingest timestamp field name in the Kinesis record; enrichment language/runtime for the emit library | Tracking / enrichment teams |
| 5 | Cross-account read of `hydrated-user-events` for the tap | Kosmos / Platform |
| 6 | Confirm `billableclicks` attribute names against the table schema | Plutus team |
| 7 | Stuck-row timeouts per stage; consumer SLAs | Product / consumers |
| 8 | `visitor_uid`/`visit_uid` requirement and deletion obligations | Data owner |

See design section 14 for the full question list and status.
