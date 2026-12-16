# SSET Traceability: Validation of Open Assumptions

Companion to `sset-logging-standard-and-trace-contract.md`. Each check below was answered from source code and IaC in the repositories listed in `README-KT-index.md` (source baseline there). Items that need a live AWS/CloudWatch account are marked **Needs live access** and are not answered here.

Status key: **Confirmed** (read in code), **Partly confirmed**, **Needs live access**.

## 1. Is `meta.traceId` set in production payloads? Where is it generated?

**Confirmed: it does not exist today.** On the committed baseline of `jobs-sse-tracking`, `Metadata` has no trace id field; it holds the opaque `headers` string and `trafficType`. `EnhancedSsetEventDTO` always builds a `meta` object, so `meta` itself is present on the Kinesis event body.

- `x-b3-*` headers are still copied into `meta.headers` as one delimited string (`MetadataUtils` prefix list), not as a field.
- Decision: the trace id is generated or accepted by the ingress API (servlet filter) and written to `meta.traceId`, as the contract defines. No other component creates one.
- Downstream impact: `jobs-sset-enrichment`'s `Metadata` model has no `traceId`, so it drops the field on re-serialization. The Kosmos lambda event mapper also ignores it. Both need changes (see their stories).
- `meta` does not survive past the Kosmos lambda: hydrated logs read by Raptor are a flat schema. After that point the id must be carried as a flat column (see item 4).

## 2. Does the Kosmos target lambda write logs to CloudWatch?

**Corrected by a live check (dev, 2026-12-11): yes, it writes plain-text logs, even though the IaC says otherwise.** `iac/*-ams/main.tf` sets `attach_cloudwatch_logs_policy = false` and adds a `DenyCloudwatchWriteAccess` statement, yet `/aws/lambda/mwwnextdatadev-jobs-sset-target-kosmos-lambda` has current streams. The IaC in the repo therefore does not match what is deployed (or the deny applies to a different principal). Prod was not checked (dev account only).

- Log format is plain text from `console` (`<timestamp> <requestId> INFO Received event: {...}`), not JSON. It logs the whole incoming event, including `meta.headers`.
- Required change (Kosmos lambda story): switch to structured JSON logs with `trace_id`, upgrade the runtime, and reconcile the IaC with what is deployed.

## 3. Which enrichment service is live?

**Confirmed by the team: `jobs-sset-enrichment` runs in production.** The Helm repository also has a deployable chart for it. `jobs-enrichment-service` is a different chart and is not the SSET enrichment. Live events confirm it: the datalake and Kosmos lambdas receive events with `"source":"jobs-sset-enrichment"`.

- `jobs-sset-enrichment` is the only SSET enrichment service. The ticket's mention of `jobs-sse-enrichment` was a mistake: no such service exists, so there is nothing to retire or align.

## 4. Do Raptor output rows keep the event id? What is the Plutus click input and the `billableclicks` item shape?

**Event id: confirmed.** Raptor's hydrated-log schema includes `u_eventid` (`RaptorConstants.UNIQUE_EVENT_ID`), and `BidOptimizer` and `PerfReportPartitioner` read it per row. Whether it is selected into the Elasticsearch documents depends on the aggregation SQL, which is stored in S3, not in the repository: **Needs live access.**

**Unknown columns are not passed through safely.**
- Hydrated logs are read as Parquet (all columns kept) only when the runtime option `parquetformat` is true (default false, `AggregationJobInitializer`). Otherwise they are read as JSON with the fixed schema from `createHydratedLogSchema()`, which drops a new column such as `traceId` or `runId`. The prod value of `parquetformat` is set outside the repository: **Needs live access.**
- The aggregation SQL is in the repository (`raptor-queries/agg-sql/*.sql`) and lists columns explicitly. `bidoptimizer.sql` and `perfrpt.sql` select `u_eventid` (so the event id is kept), but would not select `runId` or `traceId` unless added. `bidoptimizer.sql` uses `SELECT DISTINCT`, so adding a per-run column changes row uniqueness; review this.
- A new field also needs the Elasticsearch index mapping to allow it; a type mismatch with an existing mapping throws.
- Required change (Raptor story): add the column(s) to the schema, the SQL files and the ES mapping, and confirm the production read path.

**Plutus click input.** Plutus reads events from ADA (`efbevents`, by provider and time window) through `BidOptRawEfbEventsProvider`; it does not read Raptor output directly. This is why `run_id` must be stored on the ES documents and returned by ADA (contract section 5).

**`billableclicks` item shape** (`BillableClick.cs`, DynamoDB attributes, all lowercase): `id`, `action`, `actiontimeutcepoch`, `affiliateid`, `countrycode`, `campaignid`, `campaignnextid`, `providernextcode`, `accountid`, `tenantid`, `jobtitle`, `jobcountrycode`, `jobtype`, `cpc`, `exchangerate`, `impgrpid`, `ipaddress`, `isbillable`, `postingid`, `providercode`, `providerid`, `refcode`, `useragent`, `originalcpc`, `overage`, `contractid`, `actioncost`, `billablerejectionreason`, `arbitragetype`, `arbitragesource`, `arbitragediscount`, `actiondate`, `eventid`, `jobnextid`, `timetolive`, `currencycode`. `eventid` already exists, so the contract adds only `traceid` and `runid`.

## 5. Legacy .NET Plutus logging

**Confirmed (code and docs): file logging, not CloudWatch.** PlutusWorkerService logs to `c:\logs\PlutusWorkerService\app.log` and `error.log` through an S3 file logger on a Windows host. Log calls are string-interpolated text (`_plutusLogger.LogInfo($"...")`), not structured.

Decision for the Plutus story:
- Keep the existing logger, and add structured fields to the message text only if the forwarder cannot parse JSON (see item 6).
- Prefer emitting one JSON line per `plutus.decision` / `plutus.billable.changed` event with `event_id`, `run_id` and `outcome`, written to the same file so the existing shipping path is unchanged.

## 6. Sample CloudWatch lines and forwarder behavior

**Partly done (dev account only, 2026-12-11).** Redacted samples:

| Hop | Log group | Format | `trace_id` today |
|---|---|---|---|
| Datalake lambda | `/aws/lambda/mwwnextdatadev-jobs-sset-target-datalake-lambda` | JSON: `{"domain":"ppc","level":"info","message":"Published to SNS topic ... => EventId:<id> ...","release":"1.0.43","service":"jobs-sset-target-datalake-lambda","version":"1.0.43"}` | none |
| Kosmos lambda | `/aws/lambda/mwwnextdatadev-jobs-sset-target-kosmos-lambda` | Plain text: `<ts> <requestId> INFO Received event: {...}` | none |
| ecomm billable connector (reference) | `/aws/lambda/mwwnextdatadev-ecomm-billable-events-connector` | JSON with `domain`, `level`, `message`, `service`, `service.environment`, `trace_id`, `span_id`, `trace_flags` | present (OpenTelemetry-style) |
| ppc billing-to-S3 lambda | `/aws/lambda/mwwnextdatadev-ppc-billing-event-to-s3-lambda` | last stream 2025-02-19 | dormant in dev |

- Lambda JSON lines reach CloudWatch as JSON, so structured fields pass through for lambdas. The datalake lambda also logs the whole event body, including `visitorUid` and `visitUid`; the contract forbids logging those, so the lambda story must stop logging the full payload.
- The ecomm connector already uses the snake_case `trace_id` with `span_id`, which supports the contract's field naming.
- Datadog forwarder and Splunk transform lambdas exist in the account, so a downstream shipper may reshape logs; its behavior was not inspected.

## 6b. Gateway header check (live evidence)

A real dev event (browser to CloudFront to gloo to `jobs-sse-tracking`) arrives at the Kosmos lambda with `x-b3-traceid`, `x-b3-spanid`, `x-b3-sampled` and `x-b3-parentspanid` inside `meta.headers`. The gateway path therefore forwards `x-b3-traceid` (assumption 2 confirmed for dev). These events predate the new ingress code, so the value was generated by the mesh, not by the service.

## 7. Components not yet inspected

**Confirmed from repositories** (a live check is still advisable for the gateway).
- `gloo-api-jobs-sse-tracking-v1`: routes `/v1/record` (exact) and `/v1/applyComplete/{var1}` to `jobs-sse-tracking`, with rewrites. Policies are spike arrest (rate limit), API-key extauth, and hiding internal errors for status 401-599. No header allow-list, removal or rewrite exists, so request headers (`x-b3-traceid`, `traceparent`) are forwarded by default. The response header `x-trace-id` is not removed either. Only a live curl through the public URL can confirm that the proxy layers in front of gloo keep the headers. In-cluster callers (for example `candidates-apply-acquisition-service`) reach `jobs-sse-tracking` directly and bypass the gateway.
- `tracking-gcp-publisher`: a middleware that moves events between AWS (SNS/SQS) and GCP (PubSub), optionally converting JSON to AVRO. It is not on the SSET billing path; out of scope.
- `adtech-event-augmentation`: consumes S3 notifications and event SQS queues, augments adtech events with campaign data, stores them in the event store and publishes to SNS for the GCP publisher. It is on the adtech event path, not the SSET billing path as read; out of scope for this epic.

## Open questions (blocking only)

| # | Question | Why it blocks | Suggested owner | How to answer |
|---|---|---|---|---|
| Q1 | Does prod set Raptor `parquetformat=true`? | The JSON read path drops `traceId`/`runId`; Parquet keeps them. Decides the size of the Raptor change. | Raptor / EMR owner | EMR step arguments or scheduler config in the Kosmos account |
| Q2 | Is the `DenyCloudwatchWriteAccess` in the Kosmos lambda IaC applied in prod? | The IaC and the deployed state disagree; the Kosmos lambda story must reconcile them. | Kosmos lambda owner | Prod lambda role and Terraform state |

## Summary

| Check | Status | Scope change |
|---|---|---|
| 1 `meta.traceId` | Confirmed: not present today | Ingress creates it; enrichment and Kosmos lambda must preserve it |
| 2 Kosmos lambda logs | Corrected: plain-text logs reach CloudWatch in dev; every Kinesis send fails (Node 16 `getRandomValues`) | Kosmos lambda story: JSON logs, runtime upgrade, align IaC |
| 3 Live enrichment | Confirmed: `jobs-sset-enrichment` | No other enrichment service exists |
| 4 Raptor / Plutus / `billableclicks` | Partly confirmed (prod `parquetformat` open, Q1) | Raptor needs schema, SQL and ES mapping change; add `traceid` and `runid` to `billableclicks` |
| 5 Plutus logging | Confirmed: file logger | JSON lines in existing file |
| 6 CloudWatch samples | Partly done (dev lambdas) | Other hops and prod open |
| 7 Gateway and others | Confirmed from repos | Gateway forwards headers (live dev evidence); no access-log configuration in the gateway repo. The two others are out of scope |

## Scope changes for component stories

| Component | Change required by these findings |
|---|---|
| jobs-sset-enrichment | Add `traceId` to its Metadata model so it survives re-serialization |
| Datalake lambda | Emit 	race_id and event_id; stop logging the full event body (contains isitorUid, isitUid) |
| Kosmos lambda | JSON logs with 	race_id; upgrade Node runtime (Kinesis sends fail in dev); reconcile IaC with deployed state; re-emit meta.traceId as a flat field |
| Hydration | No meta/	raceId today; carry the id as a flat field |
| Raptor | Add 	raceId/
unId to the JSON schema, the gg-sql files and the ES mapping; review SELECT DISTINCT in idoptimizer.sql; confirm parquetformat in prod |
| ADA | Return 
unId from efbevents |
| Plutus | Add 	raceid and 
unid to illableclicks; JSON lines in the existing log file |
