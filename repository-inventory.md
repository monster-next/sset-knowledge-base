# SSET ecosystem repository inventory

This inventory records the repositories needed to trace the SSET, Kosmos,
Raptor, billing, and data-lake flows. It distinguishes runtime services from
deployment, test, and historical/support repositories.

## Local layout

- GitHub repositories: `C:\Users\shivam.tandon1\source\monster next`
- Perforce/legacy repositories: `C:\Users\shivam.tandon1\source\monster-now`
- Copilot-managed checkouts under `.copilot\repos` are app copies, not the
  canonical local layout for this project.

## Core SSET path

| Repository | Role | Confidence |
|---|---|---|
| `gloo-api-jobs-sse-tracking-v1` | Gloo/Spinnaker deployment wrapper for the SSET tracking API; contains deployment values/manifests, not the application implementation | Confirmed from repository layout |
| `jobs-sse-tracking` | Client-facing SSET ingress API; writes raw events to Kinesis | Confirmed |
| `jobs-sset-enrichment` | Current Java/Spring enrichment and EventBridge routing service | Confirmed |
| `jobs-sse-enrichment` | Separate repository with the same stated enrichment purpose; relationship to `jobs-sset-enrichment` and production ownership still needs confirmation | Repository purpose confirmed; relationship unknown |
| `jobs-sset-target-kosmos-lambda` | EventBridge target that publishes Kosmos-bound events to raw-user-events Kinesis | Confirmed |
| `jobs-sset-target-datalake-lambda` | EventBridge target that publishes enriched SSET events to the data-lake SNS topic | Confirmed |
| `jobs-sset-target-external-api-lambda` | Intended external-client target; repository currently has no application or infrastructure source beyond its initial commit | Confirmed empty scaffold |
| `ds-sset_datalake-ams-dev-emr` | SSET data-lake/EMR deployment infrastructure; contains Terraform and a packaged transformation Lambda | Confirmed from `iac/` and deployment files |

## Kosmos and Raptor path

| Repository | Role | Confidence |
|---|---|---|
| `kosmos-message-hydration` | Consumes Kosmos raw-user-events, enriches from OpenSearch, and writes hydrated events | Confirmed |
| `kosmos-raptor` | Scheduled Spark/EMR processing for CTR, bid optimization, and Plutus notification | Confirmed |
| `kosmos-raptor-scheduler` | Consumes Raptor day-finish messages, queries ADA for potentially billable providers, and publishes provider-specific Plutus frame-finish messages | Confirmed from README |
| `kosmos-ada-api` | ADA analytics/reporting API over Raptor/OpenSearch data; also publishes EMR step details | Confirmed |
| `kosmos-emr-step-submit-lambda` | EMR step submission support for the ADA/Raptor workflow | Repository present; exact runtime handoff needs code-level verification |

## Billing and Ecomm path

| Repository | Role | Confidence |
|---|---|---|
| `ppc-billable-event-to-ecomm-lambda` | Consumes billable-click DynamoDB Stream records and publishes to the cross-account Adtech Kinesis stream | Confirmed |
| `ecomm-billable-events-connector` | Bridges billable events from the Adtech Kinesis stream to the Ecomm Kinesis stream | Confirmed from README |
| `ecomm-billable-usage-consumer` | Kinesis Data Analytics pipeline that processes billable usage and persists it to S3 | Confirmed from README |
| `ppc-billing-event-to-s3-lambda` | Exports Plutus billable events for Hadoop/S3 processing | Confirmed |
| `ppc-campaign-event-to-s3-lambda` | Stores PPC campaign-generated events in S3; exact relationship to the SSET billable-click path is separate/needs verification | Repository purpose confirmed; relationship unknown |
| `adtech-costfile-export` | Scheduled cost-file export from billable-click DynamoDB data to S3 | Confirmed |

## Adtech and support repositories

| Repository | Role | Confidence |
|---|---|---|
| `adtech-event-augmentation` | Augments Adtech events with campaign data and exposes them to the event store/data lake through SNS | Confirmed from README |
| `adtech-event-processing` | GAIA Karate API automation covering job post → campaign → SSET propagation and validation; not identified as a production event-processing service | Confirmed from README |
| `devops-sftp` | Transfer Family/SFTP infrastructure and logging; downstream relationship to cost-file export remains unconfirmed | Confirmed |
| `sset-knowledge-base` | Architecture and operational reference documentation | Confirmed |

## Legacy Perforce stack

These are not GitHub repositories and must be traced under
`C:\Users\shivam.tandon1\source\monster-now`:

- `PlutusService`
- `PlutusWorkerService`
- `PlutoApiService`
- `CampaignService`
- `HermesApiService` / `ecomm-hermes-api-service`
- `ClickExportService`

The confirmed cross-stack billing handoff is:
`kosmos-raptor` → Plutus SNS/SQS → `PlutusWorkerService` → billable-click
DynamoDB → PPC/Ecomm billing consumers.

## Open investigation items

1. Determine whether `jobs-sse-enrichment` is the predecessor, alternate
   branch, or production deployment source for `jobs-sset-enrichment`.
2. Verify the exact production trigger and handoff for
   `kosmos-emr-step-submit-lambda`.
3. Identify the owner/consumer of `ppc-campaign-event-to-s3-lambda` output.
4. Confirm whether `adtech-event-augmentation` is part of the SSET production
   path or a parallel Adtech event pipeline.
5. Obtain the Perforce depot/workspace mappings for the legacy services.
