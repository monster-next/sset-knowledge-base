# Architecture Overview — Start Here

> Single entry point for "how does this all fit together" questions. Points to the detailed docs/diagram for drill-down. Covers **two stacks owned by the team** that are connected by one confirmed cross-stack link (event tracking -> billing).

## The two stacks
| Stack | Tech | What it does | Detail doc |
|---|---|---|---|
| **JobAds .NET Services** | .NET/C# microservices | Core job ad serving, posting, billing workers, shared libs | `jobads-dotnet-services-architecture.md` |
| **SSET (Server-Side Event Tracking)** | Java/Spring + Node/TS Lambda + Spark/EMR | Captures user interaction events (clicks/views/applies), routes them to ad bidding and billing | `sset-architecture.md` |

## Full end-to-end flow (one diagram)
Open **`jobads-architecture.drawio`** -> tab **"Event-to-Billing Pipeline"**. This is the single picture that shows the complete chain across both stacks, reproduced from the team's own ground-truth diagram:

```
Candidate (user action: click/view/apply)
  -> Jobs-SSE-Tracking (Java)              [SSET stack]
  -> Kinesis -> job-sset-enrichment -> EventBridge
       -> jobs-sset-target-kosmos-lambda -> Kinesis
            -> kosmos-message-hydration                 }
                 -> Amazon Firehose -> S3 (log archive)  }  "Raptor" subsystem
                 -> kosmos-raptor (Spark/EMR, CTR/bidding)}  (SSET stack)
                      -> SNS -> SQS (spark-frame-finish)  }
                                |
                                v
                      PlutusWorkerService                 <-- CROSS-STACK HANDOFF
                        (.NET JobAds stack)
                        -> DynamoDB (billableclicks)
                        -> ppc-billable-event-to-ecomm-lambda
                        -> Kinesis (AdTech-billable-click-event-stream)
                        -> Ecomm-billable-event-connector
                        -> Zaura Billing (3rd-party, final step)
```

The second drawio tab, **"JobAds .NET Services Architecture"**, is the internal-to-.NET-stack detail (all 13 services, shared libs, datastores) — use it when the question is scoped to .NET only, not cross-stack.

## Which reference to use for which question
- **"How does an ad click end up on a client's bill?"** -> this overview + the Event-to-Billing Pipeline diagram tab.
- **"Why is service X in the .NET stack behaving a certain way / what does it depend on?"** -> `jobads-dotnet-services-architecture.md`.
- **"How does event tracking/ingestion work, what's the SLA, what happens if a consumer is down?"** -> `sset-architecture.md`.
- **"Is there really a link between the Java/Spark pipeline and the .NET billing pipeline?"** -> Yes, confirmed: `kosmos-raptor` -> SNS -> SQS -> `PlutusWorkerService`. Documented in both `sset-architecture.md` (Pipeline section) and the diagram.

## Key takeaway for leadership/business questions
`kosmos-raptor`'s batch (EMR/Spark) output is not just an ad-bidding analytics input — it is a **revenue-critical input to client billing** via `PlutusWorkerService` -> Zaura. An outage, delay, or data-quality issue in the Kosmos/Raptor subsystem can affect billing accuracy, not only ad ranking.
