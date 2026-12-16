# SSET Logging and Trace Contract

Version: 1.0
Status: Final, confirmed by the component owners. Every component story in epic PLAT-128391 MUST follow this contract.
Date: 2026-12-14
Applies to: every component in the SSET pipeline, from event ingestion through enrichment, delivery targets, Kosmos, Raptor, Plutus and billing hand-off.

This contract defines how components log, how an event is identified across components, and how batch runs are identified. Anything not listed here is left to each component.

Key words MUST, SHOULD and MAY are used as in RFC 2119.

**Assumptions and their verification status (PLAT-128397).** Details and evidence are in `sset-trace-assumptions-validation.md`.

1. `meta` exists on the current Kinesis event body, so `meta.traceId` can be added without a schema change. **Confirmed in code.** `meta` is not carried past the Kosmos lambda, so the id is re-emitted as a flat field there (4.5).
2. The record endpoint (`/record`) keeps the `x-b3-traceid` header through the gateway. **Confirmed in dev with a live event.** A real event reaching the Kosmos lambda carries `x-b3-traceid` in `meta.headers`, so the gateway path forwards it. The gateway repo also does not strip headers. The service also accepts `traceparent` and generates an id when neither is present.
3. Raptor passes unknown columns (such as `runId`) through to its output. **Not true as-is.** The JSON read path uses a fixed schema, the aggregation SQL lists columns explicitly, and the Elasticsearch mapping is fixed, so Raptor must change all three (section 5).

## 1. Principles

1. Every log line written while handling an event MUST be attributable to that event (`event_id`) and its trace (`trace_id`). Batch work MUST be attributable to a run (`run_id`).
2. One JSON object per line, flat, UTF-8.
3. The contract is additive and backward compatible. New fields are optional, and consumers MUST ignore fields they do not know.
4. Logs carry identifiers, not payloads.

## 2. Identifiers

| Identifier | Scope | Format | Where it lives |
|---|---|---|---|
| `event_id` | One event | UUID, generated once at ingestion, never changed | Event body field `eventId` |
| `trace_id` | One event's journey (and its follow-up events, see 4.7) | 1-64 chars of `[A-Za-z0-9-]`; generated ids are 32 lower-case hex | Event body field `meta.traceId` |
| `run_id` | One batch run | `<job>-<yyyyMMdd>-<frame>-<shortid>` (section 5) | Message attribute / item attribute `runId` |

`event_id` is the primary lookup key. `trace_id` groups an event with related events. `run_id` links a batch run to the events it handled.

### Names per medium

| Concept | Log JSON field | Event body | HTTP header | Log context key (MDC / async context) |
|---|---|---|---|---|
| Trace id | `trace_id` | `meta.traceId` | request: `x-b3-traceid` or `traceparent`; response: `x-trace-id` | `trace_id` |
| Event id | `event_id` | `eventId` | not carried | `event_id` |
| Run id | `run_id` | `runId` | not carried | `run_id` |

## 3. Log record

| Field | Type | Required | Description |
|---|---|---|---|
| `ts` | string | always | ISO-8601 UTC with milliseconds, e.g. `2026-12-10T06:37:44.412Z` |
| `level` | string | always | `DEBUG`, `INFO`, `WARN`, `ERROR` |
| `service` | string | always | Service name, e.g. `jobs-sse-tracking` |
| `env` | string | always | `local`, `dev`, `staging`, `prod` |
| `stage` | string | on stage lines | Value from section 3.1 |
| `outcome` | string | on stage lines | `ok`, `skipped`, `retry`, `failed` (3.2) |
| `message` | string | always | Short human-readable text. No payloads or header dumps |
| `trace_id` | string | per-event hops | If the event has none, log a WARN once and continue |
| `event_id` | string | per-event hops | |
| `event_type` | string | per-event hops | e.g. `job_view`, `apply_start`, `offsite_apply_complete` |
| `provider_id` | string | when known | Partner/provider the event relates to |
| `run_id` | string | batch hops | |
| `error_class` | string | on `retry` / `failed` | Exception class or logical category |
| `error_code` | string | on `retry` / `failed` | Service/AWS error code or HTTP status, when available |

Stage lines are the `received` and terminal lines of section 3.1. DEBUG lines and framework or library lines are not stage lines and carry no `stage` or `outcome`, but keep `trace_id` and `event_id` when an event is being handled.

Components MAY add extra fields (for example `duration_ms`, `count`, `shard_id`, `sequence_number`, `reason`). Extra fields MUST be lower_snake_case and MUST NOT duplicate a field above under another name.

### 3.1 Stage vocabulary

Format: `<area>.<action>`. A per-event component logs one `received` line and one terminal line (`published`, `sent`, `routed`, `skipped`, `failed`, `indexed`, `forwarded` or `written`) per event.

| Component | Stages |
|---|---|
| Event ingestion API | `ingress.received`, `ingress.published`, `ingress.rejected`, `ingress.applycomplete.published` |
| Enrichment | `enrichment.received`, `enrichment.routed`, `enrichment.skipped`, `enrichment.failed` |
| Kosmos target lambda | `target.kosmos.received`, `target.kosmos.sent`, `target.kosmos.failed` |
| Datalake target lambda | `target.datalake.received`, `target.datalake.published`, `target.datalake.failed` |
| Kosmos hydration | `hydration.received`, `hydration.indexed`, `hydration.failed` |
| Run scheduler | `scheduler.run.started`, `scheduler.run.finished`, `scheduler.run.failed` |
| EMR step submit | `emr.step.submitted`, `emr.step.failed` |
| Raptor | `raptor.run.started`, `raptor.run.finished`, `raptor.run.failed` |
| ADA API | `ada.call.received`, `ada.call.completed`, `ada.call.failed` |
| Plutus | `plutus.run.started`, `plutus.decision`, `plutus.billable.changed`, `plutus.run.finished` |
| PPC billable lambda | `ppc.billable.received`, `ppc.billable.sent`, `ppc.billable.failed` |
| PPC billing lambda | `ppc.billing.received`, `ppc.billing.written`, `ppc.billing.failed` |
| PPC campaign lambda | `ppc.campaign.received`, `ppc.campaign.written`, `ppc.campaign.failed` |
| Ecomm connector | `ecomm.connector.received`, `ecomm.connector.forwarded` |
| Dead-letter handling (any component) | `dlq.received`, `dlq.redriven` |

Batch components (scheduler, EMR step submit, Raptor) log run-level lines with counts. `plutus.decision` is logged once per event decided, with `event_id` and `run_id`.

`plutus.billable.changed` is logged once for every stored click whose billable status is flipped (non-billable to billable or the reverse), whether in a normal run or a replay run, with `event_id`, `run_id`, and the previous and new status in `message`. A flip changes what is billed, so each one MUST be traceable.

New stages require a new contract version.

### 3.2 `outcome`

| Value | Meaning | Level |
|---|---|---|
| `ok` | Step completed normally | INFO |
| `skipped` | Intentionally not processed (filtered, duplicate, not eligible). The reason MUST be in `message` or `reason` | INFO, or WARN when the skip is an anomaly worth attention (for example an unexpected duplicate) |
| `retry` | Attempt failed and will be retried | WARN |
| `failed` | Gave up, dropped or sent to a dead-letter queue. `error_class` is required | ERROR |

## 4. trace_id rules

1. **Entry points** are the event ingestion API (record and apply-complete endpoints) and the apply-complete tracking service. Only entry points create a `trace_id`.
2. An inbound id is taken from `x-b3-traceid` (first value) or, if absent, from the trace-id part of W3C `traceparent`. It MUST match `[A-Za-z0-9-]{1,64}`; otherwise it is discarded and a new id is generated.
3. A generated id is a UUID v4 without dashes (32 lower-case hex characters).
4. The API returns the id in response header `x-trace-id`, and that header is allowed in CORS.
5. The id travels **in the event body** as `meta.traceId`, because Kinesis, EventBridge and SNS do not preserve HTTP headers.
6. **Never regenerate downstream.** Each component reads `meta.traceId`, binds it to its log context for the duration of the event, and copies it to every event it emits. A fallback id is generated only when the event or message carries none (see 4.8); that case is logged as WARN, tagged `trace_source=generated`, and never fails the event. An id that was read from the event is never replaced.
7. **Related events:** an `apply_complete` event MUST reuse the `trace_id` stored with its `apply_start` so both share one trace. The id of the request that triggered the completion MAY be logged as `request_trace_id` when it differs.
8. **Asynchronous work gets its own id per cycle:**
   - Stream/queue consumers use the `meta.traceId` of each record. A batch is not a trace: lines about the batch as a whole carry a per-batch `trace_id` generated for that batch and list the `event_id`s they cover.
   - Scheduled jobs and lambdas with no event generate a new `trace_id` per invocation and also set a `run_id` where applicable.
   - Queue/topic messages use the id they carry. Only if the message has none is a fallback id generated per message, under the conditions in 4.6 (WARN, `trace_source=generated`).
9. When work moves to another thread, executor or callback, the log context MUST be explicitly re-bound and restored afterwards.

## 5. run_id rules (batch hops)

Batch hand-offs (such as Raptor to Plutus, grouped by day and provider) are identified by `run_id`, not by per-event `trace_id`.

- Format: `<job>-<yyyyMMdd>-<frame>-<shortid>`, e.g. `raptor-20261210-h06-a1b2c3`.
  - `job`: lower-case job name, e.g. `raptor`, `plutus`.
  - `yyyyMMdd`: UTC business date being processed.
  - `frame`: `h00` to `h23` for hourly runs, `d` for daily runs.
  - `shortid`: 6 lower-case hex characters, unique per run, so re-runs of the same frame are distinguishable.
- The run scheduler generates the `run_id` at run start and passes it to every downstream step.
- SNS/SQS messages carry it as message attribute `runId` (String). Existing attributes are unchanged.
- Consumers log `run_id` on every line of the run and write it to any record they store.
- **Linking Raptor output to Plutus.** Plutus does not read per Raptor run: it reads events from ADA by time window (`efbevents/{provider}/{from}/{to}`). A `runId` message attribute alone therefore does not tie an event to a run. To make the link:
  - Raptor writes `runId` on every BIDOPT/EFB Elasticsearch document it produces.
  - ADA returns `runId` for each event in its responses.
  - Plutus takes `run_id` from the event for its per-event lines (`plutus.decision`, `plutus.billable.changed`) and uses its own `run_id` for run-level lines, logging the Raptor `run_id` where it differs.
  
  The Raptor, ADA and Plutus changes MUST be delivered together.
- Stored billing records (`billableclicks` items) already have `eventid`; it is reused as the event key and no `event_id` attribute is added. They gain only the optional attributes `traceid` and `runid`, in the existing lowercase attribute style. Existing keys and attributes are unchanged.

## 6. Logging rules

1. **No full payloads or headers at INFO or above.** They MAY be logged at DEBUG, and DEBUG MUST be disabled in `prod`.
2. **Skips and failures are always logged**, with `event_id`, `trace_id`, `outcome` and the reason.
3. **One `received` line and one terminal line per event per component.** Avoid per-step noise at INFO.
4. Never log secrets, tokens, or Authorization/Cookie headers.
5. Log an error once, where it is handled, with `error_class`, `error_code` and the stack trace. Do not log and rethrow.
6. Stream and batch consumers log a per-batch summary (`count`, `ok`, `skipped`, `failed`) in addition to per-event lines.
7. `ERROR` is for `outcome=failed`; `WARN` is for `retry` and recoverable anomalies.

## 7. Event body changes

All additive and optional:

| Field | Type | Description |
|---|---|---|
| `meta.traceId` | string | Trace id (section 4). Components that rebuild `meta` MUST preserve it |
| `runId` | string | Only on batch-originated messages/records (section 5), including BIDOPT/EFB Elasticsearch documents and ADA responses |

Schemas that serialize events MUST include these fields as optional, so existing producers and consumers continue to work unchanged.

## 8. Example

```json
{"ts":"2026-12-10T06:37:44.412Z","level":"INFO","service":"jobs-sse-tracking","env":"dev","stage":"ingress.received","outcome":"ok","trace_id":"46de3ffbc35040528ebbfa3b91b48fd0","event_id":"9d0c2c0e-5d56-4b8c-9b0e-6a0f0b1b2c11","event_type":"job_view","message":"event accepted"}
{"ts":"2026-12-10T06:37:44.530Z","level":"INFO","service":"jobs-sse-tracking","env":"dev","stage":"ingress.published","outcome":"ok","trace_id":"46de3ffbc35040528ebbfa3b91b48fd0","event_id":"9d0c2c0e-5d56-4b8c-9b0e-6a0f0b1b2c11","event_type":"job_view","shard_id":"shardId-000000000002","message":"published to stream"}
{"ts":"2026-12-10T06:37:45.101Z","level":"INFO","service":"jobs-sset-enrichment","env":"dev","stage":"enrichment.routed","outcome":"ok","trace_id":"46de3ffbc35040528ebbfa3b91b48fd0","event_id":"9d0c2c0e-5d56-4b8c-9b0e-6a0f0b1b2c11","event_type":"job_view","message":"routed to kosmos,datalake"}
{"ts":"2026-12-10T06:37:45.480Z","level":"ERROR","service":"jobs-sset-target-kosmos-lambda","env":"dev","stage":"target.kosmos.failed","outcome":"failed","trace_id":"46de3ffbc35040528ebbfa3b91b48fd0","event_id":"9d0c2c0e-5d56-4b8c-9b0e-6a0f0b1b2c11","error_class":"ProvisionedThroughputExceededException","error_code":"400","message":"stream put failed"}
```

Lookup in CloudWatch Logs Insights:

```
fields @timestamp, service, stage, outcome, message
| filter trace_id = "46de3ffbc35040528ebbfa3b91b48fd0" or event_id = "9d0c2c0e-5d56-4b8c-9b0e-6a0f0b1b2c11"
| sort @timestamp asc
```

## 9. Implementation guidance

| Stack | Guidance |
|---|---|
| Java (log4j2) | JSON layout with context properties enabled, so MDC keys appear in the output. A shared helper binds `trace_id`, `event_id`, `event_type` to MDC and clears them in `finally`. Local development MAY use a pattern layout such as `trace_id: %X{trace_id}`. |
| Node / TypeScript | A shared JSON logger that emits the section 3 fields, created per invocation or record, taking `trace_id` from `meta.traceId`. |
| Spark / Scala | Put `run_id` in the log context at job start; log per-event ids only where the job handles individual events. |
| .NET | Structured logging properties `event_id`, `trace_id`, `run_id`. |

## 10. Compatibility

- All changes are additive; components can adopt the contract independently and in any order, but a component that rebuilds an event MUST NOT drop `meta.traceId`.
- Until a component adopts the contract, events passing through it may arrive without `trace_id`; later components then log the WARN from rule 4.6 and continue.

## 11. Change control

- This version is frozen. Changes to identifiers, field names, stage names or rules require a new contract version (1.1 for additive changes, 2.0 for breaking ones), agreed with the ingress, Kosmos and billing/Plutus owners.
- A component story that needs a new stage or field MUST request a contract change instead of inventing it locally.
- Delivery notes for the run_id link (section 5): Raptor, ADA and Plutus ship together. Before the Raptor change ships, confirm whether the production runtime option `parquetformat` is on, because it decides which read path (fixed JSON schema or Parquet) the `runId` column must be added to. This affects implementation only, not the contract.
