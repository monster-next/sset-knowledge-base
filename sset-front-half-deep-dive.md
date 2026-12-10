# SSET "Front Half" Deep-Dive (code-verified)

Scope: `jobs-sse-tracking`, `jobs-cset-tracking-apply-complete`, `jobs-sset-enrichment`, `jobs-sset-target-kosmos-lambda`, `jobs-sset-target-datalake-lambda`.
Method: read-only static review of source, config, IaC, tests. Existing KB docs were not treated as truth. Line numbers are approximate (±3) and refer to the files named.

**Important scoping fact:** the EventBridge **bus, Kinesis stream, KMS key and the EventBridge _rules_ (patterns, targets, tags)** are NOT defined in any of these five repos. They are referenced by name (`jobs-sset-infrastructure-tf`, not present locally). What *is* verifiable here: names, the Lambda permissions that allow those rules to invoke the targets, and the tags the enrichment service emits in `resources[]`. Rule *event patterns* are therefore **unverified** (see §9).

---

## 1. End-to-end picture

```mermaid
flowchart LR
  C[Browser / mobile client] -->|POST /jobs-sse-tracking/v1/record| T[jobs-sse-tracking]
  C -->|GET/POST /applyComplete/&#123;clickId&#125;| T
  C -.same path.-> A[jobs-cset-tracking-apply-complete]
  T -->|PutRecord, pk=eventId| K[(Kinesis mwwnextdata*-jobs-sset-events)]
  A -->|PutRecord, pk=applyClickId| K
  K -->|KCL v2 worker, lease table jobs-sset-enrichment-service| E[jobs-sset-enrichment]
  E -->|apply_start: PutItem PENDING<br/>offsite_apply_complete: Update COMPLETED| D[(DynamoDB offsite-apply-sessions)]
  T -->|GetItem| D
  A -->|GetItem| D
  E -->|PutEvents source=jobs-sset-enrichment, type 'SSET Event', resources=tags| B{{EventBridge bus mwwnextdata*-jobs-sset-events}}
  B -->|rule: tag datalake| DL[datalake-lambda]
  B -->|rule: tag kosmos-enabled| KL[kosmos-lambda]
  DL -->|SNS Publish| S[(SNS ...sset-message-datalake)] --> GCP[GCP / data lake subscriber - outside repos]
  DL -.async fail.-> Q[(SQS ...-dlq)] --> R[redrive-lambda] --> S
  KL -->|STS AssumeRole| X[Kosmos account role] -->|PutRecord pk=eventId| KK[(Kosmos Kinesis ...-raw-user-events)]
```

Delivery semantics overall: **at-most-once at ingest and enrichment** (fire-and-forget), **at-least-once from EventBridge onward** (Lambda async retries, DLQ redrive) — so duplicates are possible downstream; `eventId` is the only dedup key.

---

## 2. Environments / accounts / names

| Item | dev | preprod | prod |
|---|---|---|---|
| AWS account (data, stream/bus owner) | 836432705255 | 815993824818 | 594059389080 |
| Spinnaker IaC account | ams-mww-next-data-dev-us | ams-mww-next-data-preprod-us | ams-mww-next-data-prod-us |
| Spinnaker k8s account (Java apps) | ams-mww-next-app-dev-us | ams-mww-next-app-preprod-us | ams-mww-next-app-prod-us |
| Spring profile | `default`/`dev-ams` (also `local-staging`) | `preprod-ams` | `prod-ams` |
| Kinesis stream (raw) | `mwwnextdatadev-jobs-sset-events` | `mwwnextdatapreprod-jobs-sset-events` | `mwwnextdataprod-jobs-sset-events` |
| EventBridge bus | same string as stream | same | same |
| DynamoDB apply sessions | `offsite-apply-sessions` (no prefix!) | `mwwnextdatapreprod-offsite-apply-sessions` | `mwwnextdataprod-offsite-apply-sessions` |
| KCL lease table / app name | `jobs-sset-enrichment-service` (profile default: `…-local`) | same | same |
| Kosmos target account | 673973395263 | 559204679761 (**"qa" Kosmos account**) | 165537280984 |
| Kosmos assumed role | `arn:aws:iam::673973395263:role/mwwnxtdev-Kosmos-App-IAMRole-custom` | `…559204679761:role/mwwnxtqa-Kosmos-App-IAMRole-custom` | `…165537280984:role/mwwnxtprod-Kosmos-App-IAMRole-custom` |
| Kosmos stream | `mwwnowcoredev-raw-user-events` | `mwwnowcoreqa-raw-user-events` | `mwwnowemrprod-raw-user-events` |
| Kosmos lambda name | `mwwnextdatadev-jobs-sset-target-kosmos-lambda` | `mwwnextdatapreprod-…` | `mwwnextdataprod-…` (hard-coded) |
| Kosmos rule name (in lambda perm) | `mwwnxtdev-jobs-sset-infrastructure-tf-sset-events-kosmos-rule` | `mwwnxtpreprod-…-sset-kosmos-rule` | `mwwnxtprod-…-sset-events-rule` |
| Datalake rule name | `…-sset-events-datalake-rule` | `…-sset-datalake-rule` | `…-sset-datalake-rule` |
| SNS topic | `mwwnextdatadev-sset-message-datalake` | `mwwnextdatapreprod-…` | `mwwnextdataprod-…` |
| Datalake LOG_LEVEL | debug | debug | info |
| Lambda runtime | kosmos `nodejs16.x` (EOL), datalake `nodejs18.x` | `nodejs18.x` | `nodejs18.x` |
| Region | us-east-1 everywhere | | |

Notes: all Kinesis/bus ARNs with account IDs are hard-coded in `application.yaml` of sse-tracking, cset-tracking and enrichment (three copies). Rule-name drift (`…-events-kosmos-rule` vs `…-kosmos-rule` vs `…-events-rule`) across envs suggests rules were hand-renamed per environment in the (external) infra repo; a mismatch silently breaks the Lambda invoke permission.

---

## 3. jobs-sse-tracking

Spring Boot 3.3.2, Java 21, port 8080, package `io.monster.jobs.ssetracking`. Docker base `…/monster/cicd-baselayer-java21`, `MaxRAMPercentage=75`. Jenkins `dockerPipeline` 1.1.

### 3.1 `POST /jobs-sse-tracking/v1/record`
(`controller/JobsSseTrackingController.java`)

Request (`SsetRequestEnvelope`, JSON):

| Field | Type | Rule |
|---|---|---|
| `eventTime` | Long | required, ≥ 0 (L89-99) |
| `eventType` | String | must be one of `apply_start, apply_complete, job_view, job_impr, job_card_impr, job_click, test_event` |
| `payload` | **String** (JSON-encoded string, not object) | non-blank only; content is never parsed/validated except `applyClickId` for apply_start |
| `ver` | String | not validated; passed through |

Response **202** `SseTrackingResponse` (NON_EMPTY): `eventId` (new UUID), `serverTimestamp`, `applyClickId` (only for `apply_start`, taken from `payload.applyClickId`, L123-139).
Errors: validation → 400 `Bad request, errorId=<uuid>` (`GlobalExceptionHandler`); unparsable body → 400; everything else → 500.

Published record (`EnhancedSsetEventDTO`): `eventId, eventTime (client), arrivalTime (server now), eventType, payload (verbatim string), meta{headers, trafficType}, ver`.

### 3.2 `GET|POST /applyComplete/{applyClickID}` — see §4 (same code as cset repo).

### 3.3 Header handling (`utils/MetadataUtils.java` L13-87)
Only whitelisted headers are copied into `meta.headers`, encoded `name=value~~name=value` (first value only):
exact: `origin, referer, user-agent, x-tenant-id, x-sset-state, x-envoy-external-address, accept-language`; prefix: `x-b3-, x-exchange-id, cloudfront-viewer, x-amzn-waf, x-datadome-`.
`meta.trafficType` defaults `DEFAULT`.

Bot detection (`BotMarkingService`, `BotMarkingConfig`): only if header `x-amzn-waf-monster-waf` equalsIgnoreCase `probable-bot` → `trafficType="probable-bot"`. Event is **still published** (tag only). DataDome headers are forwarded, never evaluated.
No cookie / session handling exists: CORS lists `x-set-cookie`, `profile-id`, `x-dd-b` but none enter `meta`. There is no auth on either endpoint.

### 3.4 Kinesis publish (`service/KinesisPublisherService.java`)
Async `putRecord`, partition key = random `eventId` (even spread, no per-user ordering), data = DTO JSON. **The returned future is never awaited**; controller returns 202 regardless (L114-121) → silent loss on throttling/KMS/IAM failure. `putRecords` is dead code ("TODO not needed?").

### 3.5 CORS (`WebConfig`/`WhiteList`)
Monster domains (dev/preprod/prod) + `http://localhost:3000`, `allowCredentials=true`; allowed==exposed header lists; `tagmgr.monster.be` duplicated (L79-81, L104-106). `/applyComplete/**` mapping allows only POST/OPTIONS but controller also serves GET.

### 3.6 Infra / build
Terraform: IRSA role `<app>-irsa-iam-role` (iam-role v2.1.0, aws ~>4.30) with Kinesis put/describe, KMS alias `alias/jobs/jobs-sset-infrastructure-tf`, DynamoDB Get/Put/Update/Describe on apply-session table. IaC tag description says "SSET eventbridge setup" (copy-paste; no EventBridge here). Tests: unit tests for controller, services, DTOs, config; `automatedTests/` contains only `.gitignore` but `Jenkinsfile-test` runs `mvn` there → test stage cannot work.

---

## 4. Apply-complete flow (sse-tracking **and** jobs-cset-tracking-apply-complete)

`jobs-cset-tracking-apply-complete` (`io.monster.jobs.ssetracking_applycomplete`) is a near-verbatim copy of the apply-complete slice of sse-tracking (same `ApplyCompleteController/Service`, `DynamoDbApplySessionRepository`, `KinesisApplyCompletePublisher`, same yaml/IaC). Differences: no `/record`, no bot marking, exception handler covers only `ResponseStatusException`, IaC description "Apply complete eventbridge setup".

Contract: `GET` or `POST /applyComplete/{applyClickID}` (no body needed).

| Case | HTTP | Body (`ApplyCompleteResponse`) |
|---|---|---|
| item missing / `eventPayload` not a map | 404 | `{status:"ERROR", message:"Invalid or expired clickId", applyClickId}` |
| status ≠ PENDING (case-insens.) | **200** | `{status:"Error", message:"offsite_apply has already been marked as completed"}` (note casing `Error` vs `ERROR`) |
| ok | 200 | `{status:"SUCCESS", eventId, applyClickId}` |

Logic (`ApplyCompleteService` L50-113): GetItem (consistentRead) by `applyClickId` → deep-copy stored `eventPayload` → set `ver` (default "2"), `eventType="offsite_apply_complete"`, `applyClickId`, new `eventId`; if `autoGenerate` is an object → replaced by `[]` → envelope `{eventId, eventTime = ORIGINAL apply_start eventTime, arrivalTime = now, eventType, ver, meta (copied from stored), applyClickId, payload = stringified}` → sync `putRecord`, partition key = `applyClickId → clickId → sessionId → eventType`; `IllegalStateException` if shardId null.
**It never writes DynamoDB.** Status flips to COMPLETED only when enrichment later consumes the `offsite_apply_complete` record.

### 4.1 DynamoDB `offsite-apply-sessions`

| Attribute | Value |
|---|---|
| Table | created by **enrichment** IaC (`aws_dynamodb_table.offsite_apply_sessions`): PAY_PER_REQUEST, hash key `applyClickId` (S), no sort key, SSE with KMS alias, PITR on |
| TTL | attribute `ttl` enabled on table, **but `apply-start-ttl-seconds: 0` in all envs → never written → items never expire** |
| Item | `applyClickId, status ("PENDING"/"COMPLETED"), createdAt (ms), completedAt (ms), eventPayload (map = original apply_start payload + eventId, eventTime, arrivalTime, ver, meta), ttl?` |
| Writer | enrichment only: `PutItem` with `attribute_not_exists(applyClickId)` (first apply_start wins), `UpdateItem SET status=COMPLETED` with `attribute_exists` |
| Readers | sse-tracking & cset-tracking `GetItem` (key name hard-coded; enrichment's key name is configurable) |
| IAM | readers are granted Put/Update too (unused) |

```mermaid
sequenceDiagram
  participant UI
  participant TR as sse-tracking
  participant K as Kinesis
  participant EN as enrichment
  participant DB as DynamoDB
  UI->>TR: POST /record apply_start {applyClickId, autoGenerate...}
  TR->>K: PutRecord (async, not awaited)
  TR-->>UI: 202 {eventId, applyClickId}
  K->>EN: apply_start
  EN->>DB: PutItem PENDING (async executor, cond not exists)
  EN->>EN: autogen job_click/job_view..., publish to EventBridge
  Note over UI: user returns from partner site
  UI->>TR: GET/POST /applyComplete/{id}
  TR->>DB: GetItem (consistent)
  DB-->>TR: PENDING + eventPayload
  TR->>K: PutRecord offsite_apply_complete (pk=applyClickId)
  TR-->>UI: 200 SUCCESS
  K->>EN: offsite_apply_complete
  EN->>DB: UpdateItem COMPLETED (async)
  EN->>EN: enrich + EventBridge publish
```

---

## 5. jobs-sset-enrichment

Spring Boot 3.2.5, Java 21, port 8081, KCL 2.6.0, AWS SDK v2 2.25.64 + SDK v1 `Jackson` util, `jobs-svx-dto` 1.0.292. Owner GAIA. Jenkins version 0.0.

### 5.1 HTTP surface
Only `POST /jobs-sset-enrichment/test` (body `EnhancedSsetEventDTO`; headers ignored) → 200 `{enrichedEvents[], eventIds[]}` or 400/500 with raw `ex.getMessage()` (leaks payload). Open in all environments, no auth. Swagger UI exposed (`/swagger-ui.html`).

### 5.2 Pipeline, step by step
```mermaid
flowchart TD
  A[KCL Scheduler on virtual thread] --> B[KinesisMessageProcessor per shard]
  B -->|forEach record| C[SsetMessageProcessorImpl.onMessage]
  C -->|type filter| D{allowed?}
  D -- no --> X[log + skip]
  D -- yes --> E[EnrichmentService.handleEvent]
  E --> F[SsetEventDataFactory by ver + type]
  F --> G[EventEnricherFactory: Generic / Impression]
  G --> H{apply_start or offsite_apply_complete with applyClickId?}
  H -- yes --> I[async runAsync on applyLifecyclePersistenceExecutor -> DynamoDB]
  G --> J[AutogenerationService]
  J --> K[EventBridgePublisher.publish: validate, tag, PutEvents]
  B --> L[checkpoint every 1000 ms]
```
1. **KCL worker** (`KinesisSubscribingService` `@PostConstruct`): `Scheduler` via `ConfigsBuilder`, stream name from config, application name = lease table `jobs-sset-enrichment-service`, worker id `JobsSsetEnrichment-<uuid>`, KCL defaults (initial position LATEST, default polling, no tuning).
2. **Processor** (`KinesisMessageProcessor` L42-51): `records().forEach(listener::onMessage)`; the returned `CompletableFuture` is ignored. Checkpoints latest delivered record at most every `checkpoint-interval=1000 ms`, evaluated only when records arrive. Checkpoint exceptions only logged; `leaseLost` no-op; `shardEnded/shutdownRequested` checkpoint.
3. **Parse/filter** (`SsetMessageProcessorImpl` L56-102): SDK-v1 Jackson → `EnhancedSsetEventDTO`; allowed types (lower-cased): `job_impr, job_view, job_click, apply_start, apply_complete, offsite_apply_complete`. Others (`job_card_impr`, `test_event`, unknown) are logged and dropped. Null `eventType` → NPE.
4. **Payload selection** (`SsetEventDataFactory`): `ver=="2"` → `job_impr`→`ImpressionPayload`, else `ClickViewApplyPayload`; any other/blank `ver` → `LegacyPayload` (phase 2; `setEventType/ActionType` are no-ops so no autogen).
5. **Enrichers**: GenericDataEnricher (apply_start, apply_complete, offsite_apply_complete, job_view, job_click), ImpressionEnricher (job_impr). Mobile-app channel: jobType lower-cased, attribution replaced with `lastTouchChannel="Direct"`, `createdTime=now`, empty utm.
6. **Apply lifecycle** (`persistApplyLifecycleAsync`, `AsyncConfig`: core 2, max 12, queue 1500, AbortPolicy, 30 s graceful shutdown): `apply_start` → `storePendingSession`; `offsite_apply_complete` → `markApplyComplete`; only when payload has non-blank `applyClickId`. Plain `apply_complete` does **not** touch DynamoDB. Failures → warn only. Blank table name (default/local) → skipped.
7. **Autogeneration** (`AutogenerationService`): if payload `autoGenerate` non-empty, for each string: copy enriched event, set envelope + payload `eventType`, new `eventId`, `actionType="auto"`. Same `eventTime/arrivalTime/meta`; `jobInfo` and `meta` shared by reference; copy keeps the `autoGenerate` list; **no validation of requested types**, one level only.
8. **Publish** (`EventBridgePublisher` L54-161): validate each (`ssetEvent!=null && meta!=null`); if any invalid → publish nothing, synthetic failure response (valid ones labelled `SSET_PUBLISHABLE_EVENT`). Else one `PutEvents` for all events: source `jobs-sset-enrichment`, detail-type `SSET Event`, bus per env, `detail = Jackson.toJsonString(event)`, `resources` = tags computed from the **first** event only.
9. **Routing tags** (`collectResourceTags`): `trafficType=="probable-bot"` → `["probable-bot"]` only. Else parse `x-sset-state` (`kosmos-enabled_adtech-disabled` → split `_` then `-`), keep entries whose value ≠ `disabled`, always add `datalake`. Header absent ⇒ only `datalake` (Kosmos off by default). Duplicate keys → `IllegalStateException`; malformed → empty map.
10. **Response never inspected** (`failedEntryCount` ignored) → no retry, no DLQ in enrichment.

### 5.3 Enriched event schema (EventBridge `detail`) — `EnrichedSsetEvent`
`{eventId, eventTime, arrivalTime, eventType, ver, meta{headers, sep:"~~", trafficType?}, ssetEvent: <payload>}`; `JsonInclude.ALWAYS`.

**Payload fields by class**

| Field | Base (all v2) | ClickViewApply (job_view, job_click, apply_start, apply_complete, offsite_apply_complete) | Impression (job_impr) |
|---|---|---|---|
| `ver, fingerprintId, placementId` | ✔ | ✔ | ✔ |
| `attribution{createdTime, lastTouchChannel, entryPageUrl, utm{medium,source,term,content,campaign}, referrer, gclid, gbraid, wbraid}` | ✔ | ✔ | ✔ |
| `channel, profileId, domainLocation, searchId, eventType, page, actionType` | ✔ | ✔ | ✔ |
| `visitor_uid`, `visit_uid`, `device_id` (aliases `visitorUid` etc.) | ✔ | ✔ | ✔ |
| `jobInfo` | — | **object** {jobId, position, providerCode, jobType, ingestionMethod, accountId} | **array** of same; plus `pageSize` |
| `applyClickId` | — | ✔ (apply_start, offsite_apply_complete) | — |
| `autoGenerate` | — | list (serialised null when empty) | — |

Event types:
* `job_impr` – list of impressed jobs, `pageSize`.
* `job_view`, `job_click` – single `jobInfo`.
* `apply_start` – + `applyClickId`, `autoGenerate` (typically `["job_click","job_view"]`; test shows output order apply_start, job_click, job_view).
* `apply_complete` – client-sent; not persisted in DynamoDB.
* `offsite_apply_complete` – synthesized by apply-complete endpoint; `eventTime` = apply_start time.
* **auto events** – same shape as the source with `eventType`, new `eventId`, `actionType="auto"`.
* Legacy (`ver` ≠ "2"): `userId, position, jobId, positionType, jobType, jobPresentationType, placementLocation, placementType, eventTime, utm` + base.

### 5.4 Config / deploy
`application.yaml` per profile (see §2). Preprod profile lacks `server:` (inherits 8081). IaC (`iac/*`): reads (data) existing bus + stream; creates the DynamoDB table and IRSA role: `events:PutEvents` (bus), Kinesis read/subscribe/register-consumer (stream), KMS decrypt/generate/describe (alias), `cloudwatch:PutMetricData` and `kinesis:ListStreams` on `*`, broad DynamoDB (incl. CreateTable/Delete*/Scan) on `table/jobs-sset-enrichment-service*` (KCL lease table) and apply-sessions table. No EventBridge rule/DLQ here.
Tests: unit (processor, enrichers, autogeneration, publisher, models; sample phase2/phase3 JSON); Spock/RestAssured `automatedTests` (health/swagger, validation, debug endpoint autogen: job_view→[job_view,job_click]; apply_start→[apply_start,job_click,job_view]). No test covers failure paths, checkpointing, or DynamoDB race.

---

## 6. jobs-sset-target-kosmos-lambda (TypeScript, Lambda)

Handler `index.handler` (`src/index.ts`): `event.detail` → `EventMapper.mapFromSset` → `KinesisPublisher.send(eventId, kosmosEv)`; any exception is rethrown (Lambda async retry). Async config: max age 100 s, 2 retries, **no DLQ / on-failure destination**. Memory 256 MB, timeout 30 s.

### 6.1 Supported types
`job_impr`, `job_view`, `apply_start`, `apply_complete`. Anything else (`job_click`, `offsite_apply_complete`, `job_card_impr`) → `throw 'No mapper set…'` → retried twice then dropped (unless the external rule filters them out — unverified).

### 6.2 Mapping — Kosmos raw event (`eventMapper.ts`, `consts.ts`, `affiliate.ts`)
Header map comes from `meta.headers.split(meta.sep)`, split on first `=` (robust to `=` in values).

| Kosmos field | Source | Applies to |
|---|---|---|
| `version` | constant `1.21.2` | all |
| `u_eventid` | `eventId` | all |
| `utc_epoch` | `floor(arrivalTime/1000)` (not eventTime) | all |
| `utc_timestamp` | `arrivalTime` formatted UTC `MM/dd/yyyy hh:mm:ss AM/PM` | all |
| `impression_group_id` | `${searchId}-${page ?? '0'}` | all |
| `action` | job_impr→`'1'`, job_view→`'2'`, apply_start→`'3'`, apply_complete→`'5'` | all |
| `j_pg` | `page ?? '0'` | all |
| `dvfpid` | `ssetEvent.fingerprintId ?? ''` | all |
| `channel_id` | `ssetEvent.channel ?? ''` | all |
| `a_affiliate_id` | `deriveAffiliateId`: channel `mobile-app`→`JOBR`; lastTouchChannel `Feeds` & utm.medium ~`/feeds\|appcast/i`→`ccx`; `/feeds\|joveo/i`→`joveoppccx`; else `monster` | all |
| `published_domain` | header `referer` | if present |
| `c_geo_cty / c_geo_st / c_geo_cc / c_geo_zip / c_geo_lat / c_geo_long` | headers `cloudfront-viewer-city / -country-region / -country / -postal-code / -latitude / -longitude` | if present |
| `ip_address` | header `cloudfront-viewer-address` | if present |
| `user_agent` | header `user-agent` | if present |
| `referrer` | `attribution.referrer` | if truthy |
| `j_j` | impression only: per jobInfo `jobId_placementId_(position\|\|-1)_-1_providerCode_st:m`, comma-joined | job_impr, if `jobInfo` is array |
| `actiontype` | `actionType` `manual`→`0`, `auto`→`1`, other/missing→`-1` | click/view/apply |
| `j_postingid` | constant `-1` | click/view/apply |
| `j_jpt` | jobType `duration`→1, `ppc`→2, `aggregated`→3, else −1 | if jobType |
| `j_jobid` | `jobInfo.jobId` | click/view/apply |
| `j_p` | `jobInfo.position` as string | click/view/apply if position truthy (position 0 dropped) |
| `j_placementid` | `placementId` | if non-empty |

Not mapped: `profileId`, visitor/visit/device ids, utm, gclid/gbraid/wbraid, `applyClickId`, `domainLocation`, `pageSize`, `ver`, `meta.trafficType`, `ingestionMethod`, `accountId`.
`ApplyStartMappings`/`ApplyCompleteMappings` are empty stubs (return `{}`).

### 6.3 Publisher (`publisher.ts`) / cross-account
* STS `AssumeRole` (`ASSUMED_ROLE_ARN`, session `kinesisSession`, no ExternalId) → `KinesisClient` with temp creds, `maxAttempts 3`; target `KINESIS_TARGET_ARN`; `PutRecord`, **PartitionKey = eventId**, Data = JSON of Kosmos event.
* Client built lazily in `send` (the "constructor" `public async KinesisPublisher()` is just a method, never called). Creds cached for container lifetime; `ExpiredTokenException` → one rebuild + single retry (no loop).
* Own retry loop (3 attempts, 200 ms·n backoff) keyed on `error.code` for Timeout/Networking/ECONNRESET… — SDK v3 errors use `.name`, so this branch likely never fires (SDK internal retries do the work).
* IAM role `<app>-iam-role` (permission boundary AMS): `AWSLambdaBasicExecutionRole`, **`AWSLambda_FullAccess`**, `sts:AssumeRole` on the Kosmos role.

### 6.4 Build / test
Jenkins `lambdaPipeline` node 20, Spinnaker lambda pipeline (`dryRun: true`, dev first, preprod+prod second). `package.json` `main: build/index.ts` and `bundle` script writes `iac/dev/lambda.zip` (path doesn't exist; dirs are `dev-ams`). Unused Dockerfile (baselayer-node20; `npm start` doesn't exist). Tests (jest): affiliate (9), eventMapper (large, per type/permutation), mappings, publisher, types; `index.test.ts.disabled`.

---

## 7. jobs-sset-target-datalake-lambda (TypeScript, Lambda)

Handler `index.handler` → `handleEvent` → `publishEvent` (`publisher.ts`); redrive handler `redriveIndex.handler`.

### 7.1 Output (`DatalakeSsetEvent`, SNS `Message` JSON)
| Field | Source |
|---|---|
| `eventId, eventTime, arrivalTime, ver` | envelope |
| `eventType` | `ssetEvent.eventType || envelope.eventType` (**payload wins**) |
| `autoGenerate` | array copy or `[]` |
| `channel, domainLocation, actionType, searchId, fingerprintId, placementId` | `ssetEvent` (verbatim) |
| `profileId` | `ssetEvent.profileId || ''` |
| `visitorUid, visitUid, deviceId` | camelCase ?? snake_case; omitted if undefined |
| `applyClickId` | `ssetEvent.applyClickId` (omitted if undefined) |
| `page, pageSize` | only if defined |
| `jobInfo` | array as-is; non-array wrapped `[jobInfo]` (undefined → `[undefined]` → `[null]`) |
| `attribution` | passed through unfiltered |
Not forwarded: `meta.headers` content (only used for attributes), `meta.trafficType`.

### 7.2 SNS publish
Topic `<prefix>sset-message-datalake` (SNS module, KMS alias `alias/tracking-gcp-publisher/encryption-key`). `Subject=sset-event-<envelope eventType>`. MessageAttributes:

| Attribute | Value |
|---|---|
| `entityType` | `sset-event` |
| `entityTypeVersion` | `v2` |
| `domain` | `sset` |
| `b3` | `traceId-spanId-sampled(0 default)[-parentSpanId]` from `x-b3-*` headers |
| `tenantId` | header `x-tenant-id` or `DEFAULT` |
| `entityId` | `eventId` |
| `eventType` | envelope eventType |
| `sourceName` | EventBridge `source` (`jobs-sset-enrichment`) |
| `timestamp` (Number) | `Date.now()` (publish time, changes on retry) |
| `conversionSchemaPath` | `sset/sset-event/v2.0.3/sset-event.avsc.json` (hard-coded `schema('v2.0.3')`) |

The "GCP publisher" is a downstream subscriber of this SNS topic; it is not in these repos.

### 7.3 Failure path, DLQ and redrive (`iac/*/main.tf`)
```mermaid
flowchart LR
  EB[EventBridge rule] --> L[datalake lambda<br/>async: 2 retries, max age 180s]
  L -- success --> SNS[(SNS)]
  L -- exhausted: dead_letter_config --> DLQ[(SQS prefix-app-dlq)]
  L -- exhausted: on-failure destination --> FAIL[(SQS app-fail-dlq)]
  DLQ -->|ESM batch 100, window 5s, maxConc 20, ReportBatchItemFailures| RD[redrive lambda]
  RD --> SNS
  RD -- failures returned --> DLQ
```
* Redrive lambda (`${app}-redrive`, same artifact, handler `redriveIndex.handler`) validates only that `detail` is an object; republishes each record in parallel; returns `batchItemFailures`. ESM `enabled = var.redrive_enabled` (default **true**).
* `fail-dlq` (destination) has **no env prefix** in its name, receives Lambda destination records (wrapper `requestPayload`), which the redrive lambda cannot parse (`detail` missing) and nothing consumes it.
* Queue retention/redrive-policy/maxReceiveCount come from the sqs module defaults — not visible here.
* IAM: SNS publish + broad SNS admin actions, KMS full data-key set, SQS receive/delete.
* Spinnaker dev pipeline still includes feature branch `shivamtandon-monster-dlq-redrive-lambda`.

### 7.4 Tests
jest: `publisher.test.ts` (24: transform, b3, attributes, headers), `redriveHandler` (3), `handler` (2), `index` (4), `logger` (2); sample JSON for impression, view, apply_start incl. UTM nulls.

---

## 8. Cross-cutting contracts

| Concern | Finding |
|---|---|
| Envelope `payload` | string at ingest, `ssetEvent` object after enrichment |
| Event-type vocab | ingest accepts 7 types; enrichment 6; Kosmos 4; datalake any |
| `meta.headers` | `~~`-joined `k=v`; parsers: enrichment `ParsingUtils` (splits on every `=`), Kosmos (first `=`), datalake (every `=`, drops tail) |
| Dedup | none anywhere; only `eventId` (uuid) available; apply sessions dedup via conditional PutItem |
| Ordering | Kinesis pk = random eventId → none |

---

## 9. Bugs, races, gaps (consolidated)

| # | Sev | Where | Issue |
|---|---|---|---|
| 1 | High | sse-tracking `KinesisPublisherService` L144-151 / controller L114-121 | Async put never awaited; 202 returned even on failure → silent event loss |
| 2 | High | enrichment `KinesisMessageProcessor` L42-51 | Publish futures ignored; checkpoint regardless of outcome → at-most-once; ~1 s loss on crash; duplicates on replay |
| 3 | High | enrichment `SsetMessageProcessorImpl` / `forEach` | Only `SdkClientException` caught; any other exception (IllegalArgument, NPE, `RejectedExecutionException`, ServerError) aborts rest of batch (poison-pill loss) |
| 4 | High | enrichment `EventBridgePublisher` | `PutEventsResponse.failedEntryCount` never checked; no retry/DLQ; >10 entries (autogen) or >256 KB breaks PutEvents; invalid event blocks the whole group |
| 5 | High | enrichment `AsyncConfig` | AbortPolicy on a 1500 queue → rejection thrown before publish (see #3) |
| 6 | High | apply lifecycle (§4) | Status flips COMPLETED only via enrichment consuming `offsite_apply_complete`: window for duplicate completes; check-then-act non-atomic in `ApplyCompleteService` (should be conditional UpdateItem). Separate async threads → `markApplyComplete` can run before `storePendingSession` (conditional update silently skipped → stuck PENDING) |
| 7 | High | kosmos IaC `main.tf` L154-165 + `attach_cloudwatch_logs_policy=false` | Explicit **Deny logs:*** on `*` — Lambda cannot write CloudWatch logs; `console.log` output (incl. failures) is lost |
| 8 | Med | enrichment yaml, all envs | `apply-start-ttl-seconds: 0` → no TTL; table grows unbounded; "expired" message misleading |
| 9 | Med | both tracking repos | `/applyComplete` state-changing and served on GET (prefetch/crawler/CSRF risk); CORS mapping only POST/OPTIONS; `applyClickId` is a bearer token, no auth/rate limit |
| 10 | Med | `ApplyCompleteService` | Already-completed returns **200** with `status:"Error"` (vs `"ERROR"` + 404 elsewhere) |
| 11 | Med | duplicated code | apply-complete implemented in both sse-tracking and cset-tracking at the same path → ambiguous routing, drift |
| 12 | Med | `JobsSseTrackingController` L89-99 | `job_card_impr`, `test_event` accepted (202) but dropped by enrichment; `ver`/payload never validated; `eventType` inside payload not tied to envelope type |
| 13 | Med | enrichment `AutogenerationService` | Arbitrary `autoGenerate` strings published as event types; list retained in copies; shared mutable `meta/jobInfo`; Kosmos throws on `job_click`/unknown; datalake passes through |
| 14 | Med | enrichment `SsetEventDataFactory` | Any `ver`≠"2" silently becomes `LegacyPayload` (autogen impossible, schema differs) |
| 15 | Med | enrichment `ClickViewApplyPayload` L54, `ImpressionPayload` | NPE for mobile-app with null jobInfo/jobType; wrapped IllegalArgument leaks full payload |
| 16 | Med | `EventBridgePublisher.collectResourceTags` | Tags from first event only; header absent ⇒ Kosmos off; bots reach no consumer (`probable-bot` tag only); duplicate keys → exception |
| 17 | Med | `MetadataUtils.toMap` / `ParsingUtils` / datalake `extractHeaders` | Split on every `=`: UA/referer values with `=` truncated; datalake `new Map` on pairs without `=` gives undefined values |
| 18 | Med | kosmos `publisher.ts` | Retry predicate uses `error.code` (SDK v3 uses `name`); ExpiredToken single retry; credential cache; no DLQ/destination → permanent drops after 2 retries |
| 19 | Med | kosmos `eventMapper.ts` L79 | `j_j` embeds literal `undefined` for missing `placementId/providerCode`; `position` 0 treated as −1/dropped; `attribution` null → NPE (L132) |
| 20 | Med | kosmos `ApplyStart/CompleteMappings` | Empty stubs; `offsite_apply_complete` & `job_click` unsupported; arrivalTime (not eventTime) used so offsite-complete lands at completion time |
| 21 | Med | kosmos IaC | `AWSLambda_FullAccess` attached; dev runtime `nodejs16.x` EOL; prod function name & rule ARN hard-coded; preprod publishes to Kosmos **QA** account; unused `policies/*.tpl` (`{region}` missing `$`) |
| 22 | Med | datalake publisher | `eventType` in body (payload) vs attribute/subject (envelope) can differ; `timestamp` attr = publish time; SNS duplicates on retry/redrive; no dedup; whole event + headers (IP) logged at INFO/debug |
| 23 | Med | datalake IaC | `fail-dlq` unprefixed and unconsumable by redrive; redrive loops failures until retention; `redrive_enabled` default true; branch in spinnaker; broad SNS admin permissions |
| 24 | Low | enrichment | Test endpoint open in prod; raw exception messages; INFO logs of raw events (`EnrichmentService` L59, `SsetMessageProcessorImpl` L67); SDK v1+v2 mix; preprod missing `server:` |
| 25 | Low | sse-tracking | `automatedTests` has no pom but `Jenkinsfile-test` runs mvn; PII logging (`rhi`/payload at INFO L66-67); duplicate CORS entry; unused `x-tenant-id` default, `putRecords`, `JobSsetRequest`, `SseDebugTrackingResponse`; IAM write perms unused; misleading IaC description |
| 26 | Low | naming | dev table `offsite-apply-sessions` unprefixed vs `mwwnextdata<env>-…` in preprod/prod; account IDs hard-coded in 3 yaml copies; rule-name drift per env; preprod uses `environment: staging` |
| 27 | Info | all | EventBridge rules/patterns/targets/DLQs for bus, tag-based routing (`kosmos-enabled`, `datalake`, `probable-bot`) and bus/stream creation are **outside** these repos — cannot be verified here |

---

## 10. Quick reference: tracing "why didn't event X arrive?"
1. 202 from `/record` ≠ delivered (#1). 2. Event type in enrichment allow-list? (#12) 3. `ver=="2"`? (#14) 4. Batch aborted by a bad neighbouring record? (#3) 5. `x-sset-state` / `probable-bot` tags? (#16) 6. Rule exists & name matches Lambda permission? (§2, #27) 7. Kosmos: supported type, assumed role, log deny (#7) 8. Datalake: `-dlq` depth and redrive ESM state (§7.3).
