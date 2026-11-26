# SSET Event Types & Payload Reference

This doc catalogs every SSET (Server-Side Event Tracking) event type accepted by
`jobs-sse-tracking`, what each one is for, which services recognize/forward it, and
the actual request body shape. Tagged CONFIRMED (code-grounded, with file
references) vs UNKNOWN (no fixture/handler found).

## Envelope (same for every event type)

Clients POST to `jobs-sse-tracking` `/jobs-sse-tracking/v1/record`. The body is an
envelope with a stringified `payload` matching one of the schemas below.

```json
{
  "eventId": "...",
  "eventTime": 1727727705417,
  "arrivalTime": 1727727705418,
  "eventType": "job_impr",
  "ver": "2",
  "meta": {},
  "payload": "<stringified body — see per-type schema below>"
}
```

CONFIRMED: `jobs-sse-tracking/src/main/java/io/monster/jobs/ssetracking/controller/JobsSseTrackingController.java`
(`KNOWN_EVENT_TYPES` allowlist — any other `eventType` is rejected with 400).

## Event type inventory

| Event type | Accepted at ingress | Enrichment handling | Forwarded to Kosmos | Purpose |
|---|---|---|---|---|
| `job_impr` | Yes | Dedicated `ImpressionPayload` | Yes | Page/batch impression — "N job cards rendered on this page" |
| `job_view` | Yes | Shared `ClickViewApplyPayload` (default branch) | Yes | A single job's detail view |
| `job_click` | Yes | Shared `ClickViewApplyPayload` (default branch) | No (not in kosmos-lambda's `SSET_EVENT_TYPE` union) | A click on a single job (card or listing) |
| `job_card_impr` | Yes | Falls to default branch (no explicit case) | No | Per-card **viewability** impression (card scrolled into view) on secondary sections (More jobs like this, Post-Apply Similar Jobs, Smart Apply). Originally gated by the `jobCardIsInViewImpression` Amplitude experiment; gate removed (Jira MCB-2687) so it now fires unconditionally. No payload fixture found in either repo — exact body shape UNKNOWN, presumed to reuse `ClickViewApplyPayload`. |
| `apply_start` | Yes | Shared `ClickViewApplyPayload` (default branch) | Yes | User begins an apply flow; carries `applyClickId` used to correlate the later completion |
| `apply_complete` | Yes | Shared `ClickViewApplyPayload` (default branch) | Yes | User completes an apply flow (client-submitted) |
| `offsite_apply_complete` | **Not client-submitted** — server-generated | Explicit case in enrichment switch, uses `ClickViewApplyPayload` | Unconfirmed | Synthesized by `jobs-sse-tracking`'s `ApplyCompleteService.applyComplete(applyClickId)`: looks up the stored `apply_start` payload by click id, swaps `eventType` to `offsite_apply_complete`, stamps `applyClickId`, clears `autoGenerate`, republishes to Kinesis |
| `test_event` | Yes | N/A — synthetic/non-production | No | Test/synthetic traffic marker |

CONFIRMED sources:
- `jobs-sse-tracking/.../JobsSseTrackingController.java` (ingress allowlist + `extractApplyClickId`)
- `jobs-sse-tracking/.../ApplyCompleteService.java` (offsite_apply_complete synthesis)
- `jobs-sset-enrichment/.../SsetEventDataFactory.java` (switch on `eventType`, only `job_impr` has its own case — everything else, including `job_click` and `offsite_apply_complete`, falls to `ClickViewApplyPayload`)
- `jobs-sset-target-kosmos-lambda/src/consts.ts` (`SSET_EVENT_TYPE = 'job_impr' | 'job_view' | 'apply_start' | 'apply_complete'` — only these 4 are mapped to Kosmos events; action-ID mapping has no `'4'`, a gap in numbering)

## Payload schemas

### `job_impr` (batch impression — `ImpressionPayload`)

```json
{
  "channel": "monster.com", "profileId": "", "domainLocation": "us", "actionType": "manual",
  "jobId": "bc8e51a9-e1c9-4ffc-96a3-6ca9252a66f7", "searchId": "3b60df76-d589-47dd-a416-5384d000094a",
  "fingerprintId": "z4269d1a28c55480afcfa503142465f55",
  "page": 1, "placementId": "", "pageSize": 6,
  "jobInfo": [
    { "jobId": "jobId1", "position": 1, "positionType": "organic", "providerCode": "", "jobType": "duration", "ingestionMethod": "x", "accountId": "" },
    { "jobId": "jobId2", "position": 2, "positionType": "organic", "providerCode": "", "jobType": "duration", "ingestionMethod": "x", "accountId": "" }
  ],
  "attribution": {
    "createdTime": 123567, "lastTouchChannel": "string", "gclid": "string", "gbraid": "string",
    "wbraid": "string", "entryPageUrl": "string",
    "utm": { "medium": "email_alerts", "source": "email", "term": "usen_TSEARCH_ORGANIC", "content": "ViewJob_text_body", "campaign": "nextalerts_lexemeplus" }
  }
}
```
Distinguishing fields vs the shared schema below: `jobInfo` is an **array**, plus `pageSize`.

Source: `jobs-sset-enrichment/src/test/resources/events/phase3/event-job_impr-1.json`

### `job_view` / `job_click` / `apply_start` / `apply_complete` (shared — `ClickViewApplyPayload`)

```json
{
  "autoGenerate": ["job_click", "job_view"],
  "channel": "monster.com", "profileId": "", "domainLocation": "us", "actionType": "manual",
  "jobId": "bc8e51a9-e1c9-4ffc-96a3-6ca9252a66f7", "searchId": "3b60df76-d589-47dd-a416-5384d000094a",
  "fingerprintId": "XYZ", "page": 1, "placementId": "placement_id",
  "jobInfo": { "jobId": "jobId1", "position": 1, "positionType": "organic", "providerCode": "", "jobType": "DURATION", "accountId": "", "ingestionMethod": "x" },
  "applyClickId": "<present on apply_start; carried forward through offsite_apply_complete>",
  "attribution": {
    "createdTime": 123567, "lastTouchChannel": "string", "gclid": "string", "gbraid": "string", "wbraid": "string",
    "entryPageUrl": "string", "referrer": "https://www.monster.it/",
    "utm": { "medium": "email_alerts", "source": "email", "term": "usen_TSEARCH_ORGANIC", "content": "ViewJob_text_body", "campaign": "nextalerts_lexemeplus" }
  }
}
```
Distinguishing fields vs `job_impr`: `jobInfo` is a **single object**; `autoGenerate` lists downstream synthetic event types this event should also trigger (e.g. a `job_view` listing `["job_click", "apply_start"]`).

Sources: `jobs-sset-enrichment/src/test/resources/events/phase3/event-{job_view,apply_start,apply_complete,job_click}-1.json`,
`jobs-sset-target-kosmos-lambda/src/__tests__/payloads/{jobview,apply_start,apply_complete}/*-full-01.json`

### `job_card_impr`

UNKNOWN — no payload fixture exists in `jobs-sset-enrichment` or `jobs-sset-target-kosmos-lambda` test suites. Falls through enrichment's default branch so it is presumed to use the same `ClickViewApplyPayload` shape as above, but this is unverified.

### `offsite_apply_complete` (server-synthesized)

Not submitted by clients. Body is the stored `apply_start` payload (looked up by `applyClickId`) with `eventType` rewritten to `offsite_apply_complete`, `applyClickId` stamped, and `autoGenerate` cleared. See `ApplyCompleteService.applyComplete()` for the exact transform.

### `test_event`

```json
{
  "channel": "monster", "userId": "zcbe04ad3c9038e2b9c67d72d3296a5c1", "profileId": "",
  "domainLocation": "us", "jobId": "b43b333a-5764-4e5f-9a8e-63cccd682c65", "searchId": "f4acc85d-40d9-42c2-bd3c-81187ebb1ad5",
  "position": 15, "placementType": "JSR_CARD_VIEW", "positionType": "paid", "jobType": "duration",
  "jobPresentationType": "DETAILED", "placementLocation": "JobSearchPage",
  "eventTime": 123456789, "eventType": "test_event", "actionType": "manual", "page": 2, "dist": "something"
}
```
Source: `jobs-sse-tracking/src/test/java/io/monster/jobs/ssetracking/BaseTester.java`

## Relationship to Amplitude (clarification)

The SSET event types above do **not** themselves call Amplitude. `amplitude` only
appears as a consumer-routing token inside the `x-sset-state` header (alongside
`kosmos`, `adtech`, `joveo`, `kevel`, `offsiteApply`, `thirdParty`) — it is a routing
flag, not an event name. The actual Amplitude integration lives entirely in
`monster-now/nodejs/apps/SearchMonster` (`amplitude.service.ts`), is unrelated code,
and per Jira (MCB-2344, Nov 2 release) had most B2C event names removed while SSET
tracking was explicitly left untouched — so SSET events firing does not imply
Amplitude events still fire, and vice versa.

---
_Generated from direct code inspection of `jobs-sse-tracking`, `jobs-sset-enrichment`,
and `jobs-sset-target-kosmos-lambda` plus Jira cross-reference (MCB-2687, MCB-2663,
MCB-3392, MCB-2344)._
