# SSET / Monster.jobs Knowledge Base

Reference documents for the SSET (Server-Side Event Tracking) pipeline and its downstream
ecosystem (Kosmos, Plutus, PPC billing, ADA). Built from direct code/Terraform/config
inspection of the repos listed below, cross-checked against architecture diagrams and
Confluence docs. Read this first when picking up related work on another machine.

## How to use this with Copilot on a new machine

1. Clone/add the following repos as projects (all under org `monster-next`):
   - https://github.com/monster-next/jobs-sse-tracking
   - https://github.com/monster-next/jobs-sset-enrichment
   - https://github.com/monster-next/jobs-sset-target-kosmos-lambda
   - https://github.com/monster-next/jobs-sset-target-datalake-lambda
   - https://github.com/monster-next/kosmos-message-hydration
   - https://github.com/monster-next/kosmos-raptor
   - https://github.com/monster-next/kosmos-emr-step-submit-lambda
   - https://github.com/monster-next/kosmos-ada-api
   - https://github.com/monster-next/adtech-costfile-export
   - https://github.com/monster-next/devops-sftp
   - https://github.com/monster-next/jobs-sset-target-external-api-lambda
   - https://github.com/monster-next/ppc-billable-event-to-ecomm-lambda
   - https://github.com/monster-next/ppc-campaign-event-to-s3-lambda
   - https://github.com/monster-next/ppc-billing-event-to-s3-lambda
   - https://github.com/monster-next/jobs-sse-enrichment
   - https://github.com/monster-next/gloo-api-jobs-sse-tracking-v1
   - https://github.com/monster-next/ds-sset_datalake-ams-dev-emr
   - https://github.com/monster-next/kosmos-raptor-scheduler
   - https://github.com/monster-next/ecomm-billable-events-connector
   - https://github.com/monster-next/ecomm-billable-usage-consumer
   - https://github.com/monster-next/adtech-event-augmentation
   - https://github.com/monster-next/adtech-event-processing
2. The legacy `.NET` suite (PlutusService, PlutusWorkerService, PlutoApiService,
   CampaignService, HermesApiService/ecomm-hermes-api-service, ClickExportService) lives in
   Perforce, not GitHub — get a local P4 workspace checkout if you need to read/trace that code.
3. Feed Copilot `external-dependencies.md` + `sset-architecture.md` +
   `jobads-dotnet-services-architecture.md` as context before asking architecture or
   code-review questions — they contain CONFIRMED (code-cited) vs INFERRED facts.

## Files

- `architecture-overview.md` — high-level narrative of the whole SSET + downstream system, business-level.
- `sset-architecture.md` — detailed SSET pipeline trace (Kinesis → enrichment → EventBridge → targets).
- `jobads-dotnet-services-architecture.md` — legacy .NET suite (Hermes/Plutus/CampaignService) architecture, confirms SSET pipeline is a separate Java/Node stack.
- `sset-partner-webhook-design.md` — design doc for the planned partner-webhook SSET target.
- `external-dependencies.md` / `external-dependencies.xlsx` — per-repo external dependency inventory (AWS resources, vendor integrations, inter-repo links), CONFIRMED/INFERRED tagged with file citations. Most comprehensive single reference.
- `repository-inventory.md` — current GitHub/Perforce repository map, local paths, service roles, and unresolved ownership/relationship gaps.
- `dedup-and-idempotency-patterns.md` — cross-cutting reference for duplicate-event/duplicate-click handling across the SSET pipeline and the legacy .NET billing suite (ApplyStart dedup, replay-safety guard, billable-click reconciliation, open questions).
- `sset-event-lifecycle-pipeline-design.md` / `sset-event-lifecycle-implementation.md` — design and technical implementation plan for the per-event lifecycle pipeline (epic PLAT-129655), with architecture diagram (`sset-event-lifecycle-extended-architecture.drawio`) and review deck.
- `jobads-architecture.drawio`, `sset-partner-webhook-architecture.drawio`, `sset-high-level-diagram-updated.drawio` — draw.io diagrams (open at app.diagrams.net or VS Code draw.io extension).

## Project planning with BMAD-METHOD

This repo has [BMAD-METHOD](https://github.com/bmad-code-org/BMAD-METHOD) installed for
structured, agentic generation of PRDs, architecture docs, and epics/stories (GitHub Copilot
skills under `.agents/skills/`, custom agents under `.github/agents/`). See
[`docs/bmad-setup.md`](docs/bmad-setup.md) for what's installed, how it's configured, and how to
kick off a planning session (`bmad-help`, `bmad-prd`, `bmad-architecture`,
`bmad-create-epics-and-stories`, ...).

## Related Jira

- Epic **PLAT-126572** — SSET operational alerting (10 child tasks: PLAT-126575–126584).
- **PLAT-126516** — Plutus snitch-reason/budget-cap cross-campaign clobber bug (root cause: `PlutoLogService.FlushAsync` deletes provider/day-wide OpenSearch docs instead of upserting only the current batch — see chat history / this repo's issue tracker for full RCA).
