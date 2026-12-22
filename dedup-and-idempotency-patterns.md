# Dedup / Idempotency Patterns Across the Stack

> Cross-cutting reference: how duplicate events/clicks are (or aren't) handled at each stage,
> across both the modern SSET pipeline (Java/Node/Spark, `monster-next`) and the legacy .NET
> JobAds billing suite (Perforce). Written to answer "where does dedup happen?" without having
> to re-derive it from each service's own doc. Tags follow this repo's convention: **CONFIRMED**
> (cited from code/docs) vs **INFERRED** (plausible from naming/pattern, not verified).

## Modern SSET pipeline (ingestion → enrichment → targets)

- **CONFIRMED — no ordering guarantee is an explicit design choice.** Per `sset-architecture.md`:
  "No ordering guarantee anywhere in the chain (explicit design tradeoff). Consumers must be
  idempotent / order-tolerant." SSET itself does **not** dedup events; every downstream consumer
  is responsible for tolerating out-of-order or duplicate delivery.
- **CONFIRMED — `kosmos-message-hydration`** is called out specifically as needing to tolerate
  out-of-order/duplicate events from the upstream chain (`sset-architecture.md`, "Known
  tradeoffs / risks"). No dedup mechanism inside `kosmos-message-hydration` itself has been
  verified yet — open item if a ticket depends on it.
- **INFERRED — no shared dedup/idempotency library.** `sset-architecture.md` separately notes
  AWS credential/retry logic is duplicated independently per Node Lambda with no shared lib,
  suggesting cross-cutting concerns (dedup included) are generally not centralized across the
  SSET Lambdas — each consumer likely re-implements its own tolerance, if any.

## Legacy .NET JobAds billing suite

- **CONFIRMED — `PlutusService` "ApplyStart dedup."** Before computing billability, PlutusService
  removes duplicate plain-`Click` records in favor of the corresponding `ApplyStart` event when
  both exist for the same interaction. This is a direct anti-double-billing control: without it,
  the same user action could be billed once as a click and again as an apply-start.
- **CONFIRMED — billable-click reconciliation (diff, not raw dedup).** `PlutusService`'s
  billable-click persistence step diffs newly computed billable clicks against previously stored
  DynamoDB records (add / remove / flip-billable) rather than blindly re-inserting — this prevents
  duplicate billable-click records from accumulating across repeated runs over the same window.
- **CONFIRMED — replay safety guard (idempotency on replay, not dedup of individual events).**
  PlutusService's replay path skips replaying a day if the already-stored performance count for
  that day is **≥** the freshly computed count, specifically to avoid regressing/duplicating
  already-correct data during SQS-driven backfill/replay.
  (`jobads-dotnet-services-architecture.md` only documents the `PlutusService`/`PlutusWorkerService`
  overlap risk below; the ApplyStart dedup, billable-click diffing, and replay-safety guard were
  not previously written down anywhere in this repo — this file is their first citation.)
- **CONFIRMED — `PlutusService` vs `PlutusWorkerService` overlap is an *unresolved risk*, not a
  confirmed dedup mechanism.** Per `jobads-dotnet-services-architecture.md`: both services appear
  to process the same Spark-finish/replay SQS queue and pricing logic with separate
  implementations — "confirm which is authoritative in production, and that queue names don't
  collide (risk of duplicate/competing processing)." Treat any assumption that these two already
  dedup against each other as **unverified**.

## Open questions (carry into any ticket touching dedup)

1. Does `kosmos-message-hydration` have its own dedup/idempotency key, or does it rely purely on
   downstream consumers tolerating duplicates? Not yet verified from code.
2. Do `PlutusService` and `PlutusWorkerService` actually share queue state, or can the same SQS
   message be processed by both (true duplicate billing risk)? Flagged but not resolved.
3. No dedup behavior has been traced for `jobs-sse-tracking`, `jobs-sset-enrichment`, or the
   EventBridge targets (`jobs-sset-target-kosmos-lambda`, `jobs-sset-target-datalake-lambda`)
   beyond the general "consumers must be idempotent" design note — if a ticket needs per-Lambda
   detail, that requires a fresh code read of that repo.
