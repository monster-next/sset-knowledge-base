---
name: sset-pr-review
description: Review a pull request for the SSET (Server-Side Event Tracking) pipeline and its downstream systems (Kosmos hydration/Raptor, Plutus, PPC billing lambdas, ADA, Ecomm). Checks ticket alignment, pipeline contract impact, billing/cap correctness, observability, tests and security. Use when asked to review a PR, a diff, or "check this change doesn't impact SSET".
---

# SSET PR review

Review a PR against its ticket **and** against how the change affects the event pipeline.
Ground every finding in code (file:line). Do not speculate; mark anything unverified as such.

## Inputs
- PR URL or `owner/repo#number` (use `gh pr view --json title,body,headRefOid,files,baseRefName` and `gh pr diff`).
- Jira ticket (key in the PR title/branch/body; fetch via the Atlassian MCP if available).
- Context: this knowledge base (`README.md`, `sset-architecture.md`, `external-dependencies.md`, `repository-inventory.md`, `jobads-dotnet-services-architecture.md`). Read the sections relevant to the touched component before judging.

## Procedure
1. **Understand intent.** Read the ticket and PR description. List the acceptance criteria. Flag a missing/mismatched ticket.
2. **Scope the diff.** Identify the component(s), the pipeline stage (tracking -> enrichment -> targets -> hydration -> Raptor -> Plutus/billing -> ADA/Ecomm), and what is touched: schema, config, infra, logic, tests.
3. **Check ticket alignment.** Does the diff fully satisfy each acceptance criterion? Any unrelated changes or scope creep?
4. **Check pipeline impact** (see checklist). Trace upstream producers and downstream consumers of every changed field, message, topic, queue, table or API.
5. **Check code quality, tests, security, observability.**
6. **Check CI** (`gh pr checks`) and whether tests actually cover the changed behavior.
7. **Report** using the output template. Post as a PR review only if the user asks.

## Pipeline-impact checklist
**Contracts and schema**
- Added/removed/renamed/retyped fields in events (Kinesis/SNS/SQS/S3/DynamoDB). Who consumes them? Known example: `visitor_uid`/`visit_uid` are dropped at `jobs-sset-target-kosmos-lambda`.
- Default/sentinel values (e.g. CPC `-1` vs `0`, explicit JSON `null` vs missing key). Check how hydration, Raptor and Plutus interpret them.
- Backward compatibility during rollout: old and new producers/consumers running together.

**Idempotency and dedup**
- Hydration has no global event dedup; output keys are random UUIDs and `u_eventid` is only added if missing. Flag any change that assumes dedup, or that could replay/duplicate events or billing.
- Retries, redrive, at-least-once delivery, and DLQ behavior (hydration has no DLQ).

**Billing, caps and budgets**
- Changes to `eligibleforbilling` (Raptor BidOptimizer) or Plutus validators (blacklist IP, geo, daily/lifetime caps, duration).
- Day boundaries: Plutus processes by UTC-day intervals; some code uses `DateTime.Today` (host-local). Flag mixed UTC/local use.
- Lifetime vs daily budget semantics for PPC, DCP and NextDCPC.
- Anything that could over- or under-bill; require a test or evidence.

**External calls**
- Resource Locator: callers must pass the correct application token/app name; check how it is resolved.
- ADA, Elasticsearch, Ecomm, partner APIs: timeouts, retries, auth, error handling, null handling.

**Infra and ops**
- Lambda memory/timeout/concurrency, Kinesis shard/batch settings, EMR/Spark config, IAM, env vars, feature flags, deployment ordering across components.
- Rollback plan; need for shadow mode or staged rollout for billing-affecting changes.

**Observability**
- Logs carry the trace/event identifiers (see `sset-observability-tracing-plan.md`, `sset-log-fix-plan.md`); no PII or secrets in logs; errors are not swallowed; metrics/alarms updated.

## General review checklist
- Correctness, null/edge cases, concurrency, resource leaks, error handling.
- Tests: new behavior and regressions covered; meaningful assertions; no brittle mocks.
- Security: secrets, injection, authz, unsafe deserialization, PII.
- Style/consistency with the repo; dead code; unnecessary dependencies.
- Docs: if behavior or contracts changed, is the knowledge base updated (in `sset-knowledge-base`, not the component repo)?

## Severity
- **Blocker**: breaks the pipeline, billing correctness, data loss, security issue, or fails acceptance criteria.
- **Major**: likely bug or compatibility risk; fix before merge.
- **Minor**: improvement; can follow up.
- **Question**: needs author clarification.

## Output template
```
## PR review: <repo>#<n> - <title>
**Ticket:** <KEY> - aligned / partially / not aligned
**Verdict:** Approve / Approve with changes / Request changes
**Pipeline impact:** None / Low / Medium / High - <one line, stage(s) affected>

### Acceptance criteria
- [x/ ] <criterion> - <evidence file:line>

### Findings
| # | Severity | Location | Issue | Suggested fix |
|---|----------|----------|-------|---------------|

### Downstream/upstream impact
<consumers/producers checked and the result>

### Tests and CI
<what is covered, what is missing, CI status>

### Rollout and risk
<ordering, flags, rollback, things to verify in prod>

### Unverified
<anything not confirmed in code>
```

## Self-learning (every ticket)
- **Before starting:** read `copilot/lessons-learned.md` in `sset-knowledge-base` and apply relevant entries, especially "Review findings that recur".
- **After finishing:** note what was learned (recurring defect types, new checklist items, false alarms, doc/code mismatches). Propose verified, reusable lessons as additions or corrections to `lessons-learned.md` and to this skill's checklist, as a small docs-only PR in `sset-knowledge-base` for the user to approve. Never self-edit installed instructions silently.
- Follow the entry rules in `lessons-learned.md`; no secrets or PII.

## Rules
- Review only; do not modify the component repo or merge. Submit an approval or comments on GitHub only when the user explicitly asks.
- Put any follow-up documentation in `sset-knowledge-base`.
- Do not claim passing tests mean the change is safe; state what was actually checked.
