# SSET Partner Webhook Dispatcher — Architecture Design

> Context: [PLAT-124334](https://livecareer.atlassian.net/browse/PLAT-124334) "Recruitics Webhook Firing" — Recruitics wants a server-side webhook fired on every `job_view` for their integrated-apply jobs, carrying click/view tracking data. This doc generalizes that single request into a reusable design so future partners with similar needs don't require new infrastructure.
> Builds on: `sset-architecture.md` (pipeline this plugs into).

## 1. Business requirement (from ticket)
- On `job_view` (and potentially `job_click`/`apply_start`/`apply_complete`) for Recruitics-sourced jobs, POST a payload to a partner-supplied webhook URL.
- Payload: `timeOfclick`, `job.jobId` (**partner's own job ID, not our internal UUID**), `job.jobUrl` (apply/redirect URL), `analytics.ip`, `analytics.userAgent`, `analytics.device` (optional).
- No auth required on the webhook. No delivery guarantee required ("just for tracking" — fire-and-forget, no retry/reprocessing needed).
- Applies to both integrated-apply and non-integrated-apply job views (confirmed in ticket comments).

## 2. Design goal
Don't build a one-off Recruitics integration. Build a **reusable partner-webhook dispatcher** so onboarding the next partner (different payload shape, different webhook URL) is a config change, not a new deployment.

## 3. Architecture
```
jobs-sse-tracking  (unchanged — no client/API changes needed)
  -> jobs-sset-enrichment  (unchanged — already emits jobInfo.providerCode + meta.headers in EventBridge detail)
       -> EventBridge rule "partner-webhook" (new, broad & static)
            match: detail.eventType in [job_view, job_click, apply_start, apply_complete]
            -> jobs-sset-target-partner-webhook-lambda   (NEW — one Lambda, reused by all partners)
                 1. parse EnrichedSsetEvent from detail
                 2. look up event.jobInfo.providerCode in cached partner config (see §5)
                      no match -> no-op, return (cheap skip; most events won't match until more partners onboard)
                      match    -> continue
                 3. run that partner's payload mapper (see §6) to build their JSON shape
                      (handles lookups like "external job ID" / "apply URL" that aren't 1:1 field renames)
                 4. POST to partner's webhookUrl per their auth/retry config
                      wrap in try/catch per-partner so one partner's failure never affects another
```

## 4. Key decisions & rejected alternatives

| Decision | Chosen | Rejected alternative | Why |
|---|---|---|---|
| New component vs reuse existing Lambda (`kosmos-lambda`/`datalake-lambda`) | New, dedicated Lambda | Bolt into datalake/kosmos lambda | Those feed billing-/analytics-critical paths. A bug or latency spike in partner-webhook logic must never risk delaying billing or BI data. Blast-radius isolation > fewer components. |
| New component vs always-on background worker (e.g. extend `kosmos-message-hydration`) | Lambda (serverless) | Long-running consumer service | Background worker = 24/7 infra the team must patch/scale/monitor, even at zero webhook traffic. Lambda scales to zero automatically. Also avoids coupling into a revenue-critical process (hydration feeds Raptor → Plutus → Zaura billing). |
| One Lambda per partner vs one generic Lambda | **One generic Lambda**, config-driven | New Lambda + EventBridge rule per partner | Onboarding partner N+1 becomes a config row + a small mapper class — zero new infrastructure, zero new deploy pipeline. Directly matches the pipeline's existing philosophy ("low marginal cost to onboard a new consumer"). |
| Provider filtering: EventBridge rule vs in-Lambda | In-Lambda (config lookup) | Static rule listing every partner's provider codes | Rule pattern is static at deploy time — every new partner would need a rule redeploy. In-Lambda lookup against a hot-reloadable config avoids that. Trade-off: Lambda gets invoked for all trackable events, but a config-miss is a cheap no-op. |
| Config storage | **SSM Parameter Store (Standard tier)** | DynamoDB | DynamoDB bills per read/write even on-demand — expensive at ~150-250 events/sec if hit per-invocation. SSM Standard parameters have **zero storage and zero API-call cost**. This data is small and changes rarely — a config problem, not a transactional-data problem. |
| Config storage | SSM Parameter Store | Bundle config in Lambda code/env var | Bundling is also $0 cost, but every new partner requires a **code deploy**. SSM lets ops/eng update the parameter directly — onboarding becomes a config edit, fully decoupled from the CI/CD pipeline. |
| Avoiding per-invocation SSM calls | **In-Lambda memory cache w/ TTL** | Call SSM on every invocation | Lambda execution environments are reused ("warm") across invocations; a module-level variable persists in memory between them. Caching avoids both unnecessary calls and the account-wide 40 req/sec `GetParameter` throttle limit. Same pattern already used in Hermes (`ProviderDepot`/`PlutusCache`). |
| Payload mapping | Pluggable mapper class per partner | Fully generic JSON templating | Recruitics needs the external/partner job ID resolved via lookup (not a plain field rename) — real logic, not pure data mapping. A generic template engine would break the first time a partner needs non-trivial transformation. |

## 5. Config store shape (SSM parameter, e.g. `/sset/webhook-clients`, JSON string value)
```json
[
  {
    "providerCode": "recruiticsftpin",
    "partnerId": "recruitics",
    "webhookUrl": "https://jsv3.recruitics.com/partner/<id>/webhook",
    "eventTypes": ["job_view"],
    "auth": null,
    "payloadMapperId": "recruitics-v1"
  }
]
```
Onboarding a new partner = append an entry + ship a mapper for its `payloadMapperId`. No redeploy of rule/Lambda infra.

## 6. Caching + mapper pattern (Lambda, TypeScript, no new deps beyond `@aws-sdk`)
```typescript
// module scope — persists across warm Lambda invocations
let cachedConfig: WebhookClientConfig[] | null = null;
let cacheExpiresAt = 0;
const TTL_MS = 5 * 60 * 1000; // 5 min

async function getWebhookConfig(): Promise<WebhookClientConfig[]> {
  const now = Date.now();
  if (cachedConfig && now < cacheExpiresAt) return cachedConfig; // served from memory, $0, no AWS call
  const param = await ssmClient.send(new GetParameterCommand({ Name: "/sset/webhook-clients" }));
  cachedConfig = JSON.parse(param.Parameter!.Value!);
  cacheExpiresAt = now + TTL_MS;
  return cachedConfig;
}

interface IWebhookPayloadMapper {
  map(event: EnrichedSsetEvent): Promise<Record<string, unknown>>;
}
// registry: payloadMapperId -> IWebhookPayloadMapper implementation, one small class per partner
```
(Optional: `@aws-lambda-powertools/parameters` gives this caching in one line via `getParameter(name, { maxAge: 300 })` — not currently used elsewhere in these Lambdas, but a clean fit if the team wants to adopt it.)

## 7. Open items — needs confirmation before implementation
1. **External/partner job ID source**: `jobInfo.jobId` in the SSET event is our internal ID, not the partner's. Need to confirm where the partner's own job ID is resolvable from (job feed record? campaign data? an ES index similar to what `kosmos-message-hydration` already queries?).
2. **`job.jobUrl` (apply/redirect URL) source**: not present in the SSET event payload — needs a data source (likely campaign/feed data keyed by job + provider).
3. **Exact Recruitics provider code(s)** to put in config (confirm via `dbjobs.Providers`/campaign data — likely `recruiticsftpin` or similar, needs verification, not to be confused with the existing Hermes `RecruticsVendor` billing attribute which is a separate concept).
4. **`analytics.device`** — optional per ticket; confirm if/how to derive from `channel`/`jobInfo.jobType` or omit.

## 8. Why this avoids scope creep later
- New partner with a similar need → config row + mapper class. No new Lambda, no new EventBridge rule, no new deploy pipeline, no new DynamoDB/SSM resource.
- New event type needed by a partner → add to the `eventTypes` array in their config entry + ensure the EventBridge rule's `detail.eventType` match list includes it.
- Partner needs auth (future) → extend config schema with an `auth` block (header/bearer/HMAC), handled generically in the dispatch step, not per-mapper.
