# SSET → Kosmos → Plutus → Billing: Master KT Index

Start here. Each deep-dive is code-verified. File:line references are approximate (about ±3 lines).

| Area | Doc |
|---|---|
| Corrected end-to-end flow (short) | `sset-to-billing-verified-flow.md` |
| Ingress, enrichment, EventBridge targets | `sset-front-half-deep-dive.md` |
| Hydration, Raptor, ADA, scheduler, EMR | `kosmos-deep-dive.md` |
| Plutus billing engine (.NET) | `plutus-worker-deep-dive.md` |
| Pluto, Campaign, Contract and other Perforce services and lambdas | `perforce-jobads-services-deep-dive.md` |
| ppc lambdas, cost files, SFTP, CI/CD, accounts, docs vs code | `billing-export-and-infra-deep-dive.md` |

## Reconciled corrections (supersede earlier notes)
- The live Plutus config is `Monster.JobAds.PlutusWorker.Repositories\ConfigurationRepository`. The `PlutusWorker\Repository\ConfigurationRepository` copy and the sync `PlutusService` are **not compiled**. This resolves the "two config copies" concern in the short doc.
- The ADA→Plutus link rests on the .NET harness code, which is verified. The ADA side exposes `efbevents` and the endpoints exist, but its consumer is the Perforce .NET code.
- The cost-file job is an in-process cron on EKS, not EventBridge or Lambda. The S3Sync→vendor SFTP leg is not found in any repo. `devops-sftp` is not linked to cost files in code.

## Top risks across the system (priority order)
1. **Secrets in source:** AWS keys in the PlutusWorker App.config and in the PlutoApiService and CampaignService Web.config.
2. **Silent data loss at the front:**
   - `/record` returns 202 without awaiting the Kinesis write.
   - Enrichment checkpoints regardless of publish outcome.
   - The Kosmos lambda has no DLQ, and its IaC denies CloudWatch logging, so failures are invisible.
3. **Scheduler bug:** it overwrites its provider list per SQS message, so any batch larger than 1 loses earlier messages.
4. **ADA limits:**
   - The `efbevents` queries are capped at 10000 rows with no pagination.
   - ADA has no authentication, and `/reporting/download` reads any S3 path.
5. **Plutus operability:**
   - The DynamoDB claim is non-atomic and has no renewal.
   - It busy-polls SQS and has a visibility-extension precedence bug.
   - Failures are redelivered forever.
6. **Plutus billing semantics:**
   - PPC silently drops clicks with a missing exchange rate.
   - DCP and Duration drop clicks with a missing campaign.
   - DCP has no cap validators.
   - Config flags gate data loading, not validator registration. With defaults, clicks become non-billable `ContractRealized`.
7. **Apply lifecycle:** apply-session TTL is 0 in every environment, so items never expire. Apply-complete never marks the session completed itself.
8. **Dead or unreachable code:** Plutus replay is unreachable. Raptor's optional ADA check calls a nonexistent ADA endpoint.
9. **Monitoring:** there are no CloudWatch alarms in the IaC read. Campaign-lambda DLQs are effectively unused because it swallows errors.

## Still unverified (not in any repo)
- EventBridge bus rules and patterns.
- Firehose and EMR provisioning.
- Raptor property files and EMR step configs. They live in S3.
- ES index mappings.
- The S3Sync→SFTP leg.
- The Ecomm connector, the GCP publisher and Zaura.
- The DCP, Duration and JPW log services and Pluto repositories. They are only partly read.
