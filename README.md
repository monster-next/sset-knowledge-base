# SSET / Monster.jobs Knowledge Base

Reference documents for the SSET (Server-Side Event Tracking) pipeline and its downstream
ecosystem (Kosmos, Plutus, PPC billing, ADA). Built from direct code/Terraform/config
inspection of the repos listed below, cross-checked against architecture diagrams and
Confluence docs. Read this first when picking up related work on another machine.

## How to use this with Copilot on a new machine

1. Clone/add the following repos as projects (same org, `monster-next`):
   `jobs-sse-tracking`, `jobs-sset-enrichment`, `jobs-sset-target-kosmos-lambda`,
   `jobs-sset-target-datalake-lambda`, `kosmos-message-hydration`, `kosmos-raptor`,
   `kosmos-emr-step-submit-lambda`, `kosmos-ada-api`, `adtech-costfile-export`,
   `devops-sftp`, `jobs-sset-target-external-api-lambda`, `ppc-billable-event-to-ecomm-lambda`,
   `ppc-campaign-event-to-s3-lambda`, `ppc-billing-event-to-s3-lambda`.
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
- `jobads-architecture.drawio`, `sset-partner-webhook-architecture.drawio`, `sset-high-level-diagram-updated.drawio` — draw.io diagrams (open at app.diagrams.net or VS Code draw.io extension).

## Related Jira

- Epic **PLAT-126572** — SSET operational alerting (10 child tasks: PLAT-126575–126584).
- **PLAT-126516** — Plutus snitch-reason/budget-cap cross-campaign clobber bug (root cause: `PlutoLogService.FlushAsync` deletes provider/day-wide OpenSearch docs instead of upserting only the current batch — see chat history / this repo's issue tracker for full RCA).
