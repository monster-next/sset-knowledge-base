# SSET Logging Standard and trace_id / run_id Contract

Status: **DRAFT for review** (PLAT-128392, epic PLAT-128391)
Owners to approve: ingress (jobs-sse-tracking / enrichment), Kosmos, billing/Plutus.
Once approved, field names and stage vocabulary are **frozen**; changes need a new revision of this doc.

## 1. Principles

1. Every log line of every SSET component can be tied to an event (`event_id`) and a trace (`trace_id`), or, for batch hops, to a run (`run_id`).
2. One JSON object per line, flat (no nested objects), UTF-8.
3. Additive and backward compatible: new fields are optional; consumers ignore unknown fields.
4. Logs carry identifiers, not payloads.

## 2. Log record

| Field | Type | Required | Notes |
|---|---|---|---|
| `ts` | string | yes | ISO-8601 UTC with millis, e.g. `2026-12-10T06:37:44.412Z` |
| `level` | string | yes | `DEBUG` `INFO` `WARN` `ERROR` |
| `service` | string | yes | Repo/service name, e.g. `jobs-sse-tracking` |
| `env` | string | yes | `dev` `staging` `prod` (local = `local`) |
| `stage` | string | yes | From the vocabulary in section 3 |
| `outcome` | string | yes | `ok` `skipped` `retry` `failed` (section 4) |
| `message` | string | yes | Short human text, no payload/header dumps |
| `trace_id` | string | per-event hops | Section 5. Empty only if the event has none (log a WARN once) |
| `event_id` | string | per-event hops | Existing UUID generated at ingress |
| `event_type` | string | per-event hops | e.g. `job_view`, `apply_start`, `offsite_apply_complete` |
| `provider_id` | string | when known | Partner/provider the event relates to |
| `run_id` | string | batch hops | Section 6 |
| `error_class` | string | on `failed`/`retry` | Exception class or logical category, e.g. `ThrottlingException` |
| `error_code` | string | on `failed`/`retry` | Service/AWS error code or HTTP status when available |

Optional extras are allowed (e.g. `duration_ms`, `count`, `shard_id`, `sequence_number`, `source`) but must be lower_snake_case and must not repeat the fields above under another name.

### Naming mapping (no ambiguity across languages)

| Concept | Log JSON field | Event body | HTTP header | Java MDC / Node context key |
|---|---|---|---|---|
| Trace id | `trace_id` | `meta.traceId` | request `x-b3-traceid` / `traceparent`, response `x-trace-id` | `trace_id` |
| Event id | `event_id` | `eventId` | n/a | `event_id` |
| Run id | `run_id` | `runId` | n/a | `run_id` |

> Current code (jobs-sse-tracking, step 1.1) uses MDC key `traceId`. It will be renamed to `trace_id` when the shared helper lands (PLAT-128395). Enrichment's existing pattern already references `%X{trace_id}`.

## 3. Stage vocabulary

Format: `<area>.<action>`. Exactly one **received** and one **terminal** (`published|sent|routed|skipped|failed|indexed|forwarded`) line per event per component.

| Component | Stages |
|---|---|
| jobs-sse-tracking | `ingress.received`, `ingress.published`, `ingress.rejected`, `ingress.applycomplete.published` |
| jobs-sset-enrichment | `enrichment.received`, `enrichment.routed`, `enrichment.skipped`, `enrichment.failed` |
| jobs-sset-target-kosmos-lambda | `target.kosmos.received`, `target.kosmos.sent`, `target.kosmos.failed` |
| jobs-sset-target-datalake-lambda | `target.datalake.received`, `target.datalake.published`, `target.datalake.failed` |
| kosmos-message-hydration | `hydration.received`, `hydration.indexed`, `hydration.failed` |
| kosmos-raptor / scheduler / emr-step-submit | `raptor.run.started`, `raptor.run.finished`, `raptor.event.decision` (only where per-event is available) |
| kosmos-ada-api | `ada.call.received`, `ada.call.completed`, `ada.call.failed` |
| PlutusWorkerService | `plutus.run.started`, `plutus.decision`, `plutus.run.finished` |
| ppc lambdas | `ppc.billable.sent`, `ppc.billing.written`, `ppc.campaign.written` |
| ecomm-billable-events-connector | `ecomm.connector.received`, `ecomm.connector.forwarded` |
| DLQ / redrive (any) | `dlq.received`, `dlq.redriven` |

Rules:
- Per-event hops log `received` then a terminal stage.
- Batch hops (Raptor, Plutus) log `run.started` / `run.finished` with counts, and one `decision` line per event only where the decision is made per event (Plutus eligibility).
- New stages are added by revising this doc.

## 4. `outcome` values

| Value | Meaning | Typical level |
|---|---|---|
| `ok` | Step completed normally | INFO |
| `skipped` | Intentionally not processed (filtered, duplicate, not eligible). **Always log with ids and reason in `message`** | INFO |
| `retry` | Failed attempt that will be retried | WARN |
| `failed` | Gave up / sent to DLQ / dropped; always with `error_class` | ERROR |

## 5. trace_id contract

1. **Entry point = jobs-sse-tracking** (`/record` and `/applyComplete`) and `jobs-cset-tracking-apply-complete`.
2. Accept an inbound id from `x-b3-traceid` (first value) or W3C `traceparent` (use its 32-hex trace-id part). Accept only `[A-Za-z0-9-]{1,64}`; otherwise discard and generate.
3. Generate when absent/invalid: UUID v4 without dashes (32 lower-case hex).
4. Return it to the caller in response header `x-trace-id`; allow it in CORS headers.
5. Carry it **in the event body** as `meta.traceId` (additive, optional), because Kinesis, EventBridge and SNS drop HTTP headers.
6. **Never regenerate downstream.** Each component reads `meta.traceId` and logs it as `trace_id`. If absent, log WARN once per event and continue (never fail an event over a missing trace id).
7. **apply_complete** reuses the trace id stored with the `apply_start` session so both events share one trace; the current request id is logged only as `request_trace_id` when it differs.
8. **Async work gets its own id per cycle**, not a shared one:
   - KCL batch / Kinesis record: use the event's `meta.traceId`; if processing a batch with no single event, generate a per-batch `trace_id` and log it with `event_id`s.
   - Scheduled jobs/lambdas without an event: generate per invocation (also see `run_id`).
   - SQS/SNS message: use the message's carried id; else generate per message.
9. Thread hand-offs (async callbacks, executors) must re-bind the id to MDC / async context.

## 6. run_id contract (batch hops)

Raptor -> Plutus is a batch (day/provider) hand-off, so per-event trace ids do not apply.

- Format: `<job>-<yyyyMMdd>-<frame>-<shortuuid>`, e.g. `raptor-20261210-h06-a1b2c3`.
  - `job`: `raptor`, `plutus`, `ppc-billing` ...
  - `yyyyMMdd`: business date being processed (UTC).
  - `frame`: processing window, `h00`-`h23` for hourly, `d` for daily.
  - `shortuuid`: 6 hex chars, makes re-runs distinguishable.
- Generated by `kosmos-raptor-scheduler` at run start and passed downstream.
- **SNS message attribute**: `runId` (String) on the Raptor -> Plutus message. Also keep `eventDate` and `providerId` as today.
- Plutus reads `runId`, logs it on every line, and writes it to DynamoDB.
- **DynamoDB `billableclicks` item attributes** (additive, optional): `event_id`, `trace_id`, `run_id`. Existing keys/attributes are unchanged.

## 7. Logging rules

1. **No full payloads or headers at INFO.** Allowed at DEBUG only, and DEBUG is off in prod. The current "Received request to record event {payload}, headers" lines must move to DEBUG.
2. **Skips and failures are always logged** with `event_id`, `trace_id`, `outcome`, `reason`.
3. **One received + one terminal line per event per component.** Avoid per-step noise at INFO.
4. Never log secrets, tokens, full user identifiers beyond what is already in the event id keys, or raw Authorization/Cookie headers.
5. Errors: log once, at the place where the failure is handled, with `error_class`/`error_code` and the stack trace; do not log-and-rethrow.
6. Batch/stream consumers log per-batch summary (`count`, `ok`, `failed`) in addition to per-event lines.
7. Log level in prod: INFO; `ERROR` pages, `WARN` does not.

## 8. Example (one event through the front half)

```json
{"ts":"2026-12-10T06:37:44.412Z","level":"INFO","service":"jobs-sse-tracking","env":"dev","stage":"ingress.received","outcome":"ok","trace_id":"46de3ffbc35040528ebbfa3b91b48fd0","event_id":"9d0c2c0e-5d56-4b8c-9b0e-6a0f0b1b2c11","event_type":"job_view","message":"event accepted"}
{"ts":"2026-12-10T06:37:44.530Z","level":"INFO","service":"jobs-sse-tracking","env":"dev","stage":"ingress.published","outcome":"ok","trace_id":"46de3ffbc35040528ebbfa3b91b48fd0","event_id":"9d0c2c0e-5d56-4b8c-9b0e-6a0f0b1b2c11","event_type":"job_view","shard_id":"shardId-000000000002","message":"published to kinesis"}
{"ts":"2026-12-10T06:37:45.101Z","level":"INFO","service":"jobs-sset-enrichment","env":"dev","stage":"enrichment.routed","outcome":"ok","trace_id":"46de3ffbc35040528ebbfa3b91b48fd0","event_id":"9d0c2c0e-5d56-4b8c-9b0e-6a0f0b1b2c11","event_type":"job_view","message":"routed to kosmos,datalake"}
{"ts":"2026-12-10T06:37:45.480Z","level":"ERROR","service":"jobs-sset-target-kosmos-lambda","env":"dev","stage":"target.kosmos.failed","outcome":"failed","trace_id":"46de3ffbc35040528ebbfa3b91b48fd0","event_id":"9d0c2c0e-5d56-4b8c-9b0e-6a0f0b1b2c11","error_class":"ProvisionedThroughputExceededException","error_code":"400","message":"kinesis put failed"}
```

Search: CloudWatch Logs Insights
```
fields @timestamp, service, stage, outcome, message
| filter trace_id = "46de3ffbc35040528ebbfa3b91b48fd0" or event_id = "9d0c2c0e-..."
| sort @timestamp asc
```

## 9. Component implementation notes

| Stack | Where | Approach |
|---|---|---|
| Java (jobs-sse-tracking, enrichment) | log4j2 | JSONLayout with `properties: true` (MDC keys appear in `contextMap`); shared `LogContext` helper sets `trace_id`, `event_id`, `event_type` in MDC and clears in `finally`; local dev uses a pattern layout `trace_id: %X{trace_id}` |
| Node/TS lambdas | shared logger | JSON logger writing the section 2 fields; takes `trace_id` from `meta.traceId`; one logger instance per invocation/record |
| Spark/Scala (Raptor) | log4j2/slf4j | `run_id` in MDC at job start; per-event ids only where available |
| .NET (Plutus) | existing logging | structured properties `event_id`, `trace_id`, `run_id` |

## 10. Compatibility and rollout

- `meta.traceId`, `runId`, and the DynamoDB attributes are optional and additive; old producers/consumers keep working.
- `commons-avro-schema` gets optional `traceId` and `runId` fields (PLAT-128398) before any component that serialises them.
- Known drop point today: `jobs-sset-enrichment`'s `Metadata` model has no `traceId` and drops it on store/republish; the Kosmos lambda event mapper ignores it. These are fixed in their component stories.
- Roll out in order: this spec -> shared helpers (PLAT-128395) -> avro schema -> P1 core path -> P2 Kosmos/Raptor -> P3 Plutus/billing -> e2e verification (PLAT-128438).

## 11. Open decisions for reviewers

1. Field name style: `trace_id` snake_case in JSON logs (proposed) vs. `traceId`. Existing local pattern and the epic both use `trace_id`.
2. Is W3C `traceparent` required now, or only `x-b3-traceid` (what callers send today)?
3. Kosmos side: confirm schema owners for adding `traceId`/`runId`.
4. Is a per-event `raptor.event.decision` line feasible/desired at Spark volume, or batch-only?
5. `run_id` frame values: hourly vs. daily for each scheduler.
6. Should `provider_id` be required for all per-event hops, or only after enrichment?
7. Retention/PII review for `event_id`/`provider_id` in logs (confirm with security).
