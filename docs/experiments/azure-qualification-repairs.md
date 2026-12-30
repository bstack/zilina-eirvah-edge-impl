# D3 qualification repairs — local validation

The 30 December D3 qualification remains blocked. Its original evidence and verdicts are retained unchanged. These changes prepare a new capture; they do not retrospectively certify that run.

## Recovery

Broker links and the cloud coordinator bound each RabbitMQ connection attempt to five seconds. This prevents a connection opened while the broker is absent from remaining stuck in the operating system's TCP timeout after the broker returns. The existing robust connection/channel/consumer restoration is retained. Durable queues retain unacknowledged work. Existing command identities, approval checks, writer retention and deadlines remain enforced.

The recovery probe observes one correlated reply subscription for up to 45 seconds. This is a test observation window, not a command lifetime or an industrial latency requirement. Ordinary control calls retain their 12-second observation window.

## E0 evidence

A nonpassing collector is retained as nonpassing. It may be followed by another collector only after the child has exited, the collector explicitly confirms restoration, the plant has been parked/drained, replicas match and the capture-time deployment identity is unchanged. An active child or unconfirmed restoration still stops collection and retains the lock. Package errors remain visible to the combined evaluator.

Azure lab observation inputs, including public contract probes, use the existing publisher credentials; observation and receipt reads use the consumer credentials. No broker account or permission is added. Publisher credentials travel only in private probe input and are not written to reports.

Recovery input selection includes the administrative clock-read round trip in its freshness upper bound, preventing fresh packets from appearing future-dated due solely to remote exec latency. Submitted command IDs are retained in ledger queries even when the caller receives no reply.

Motor fault probes wait for feedback after the mailbox acknowledgement, including the reset endpoint; the acknowledgement can precede feedback register publication. These bounded eight-second observation windows are engineering checks, not industrial response-time requirements. Unsettled endpoints are retained and fail their checks.

Recovery, fault, traffic and inspection correctness checks reconcile command/event identity, journal order, durable ownership and native effect counts. They retain each actor's clock-domain identity but do not require one physical monotonic clock across VMs. They do not subtract monotonic timestamps across hosts or establish latency/UTC accuracy. Cross-host timing and deadline-margin claims still require the separate calibrated timing checks. Source-side held-command boundaries use the source's own command time coordinate.

The ontology pin comparison accepts only LF/CRLF representations of the same pinned file. A changed ontology still fails. Original raw hashes and failed reports are retained; re-evaluation after the checker fix is saved separately.

## Restart assessment

Capture records pod UID and lifetime restart-count baselines after warmup and before measurement. Counters must remain unchanged during measurement. New pods have no historical allowance. A restart, a regressing counter, or nonzero history without a baseline invalidates the run. Resource coverage and all scientific acceptance thresholds remain enforced.

## Validation

Local test and rehearsal results are recorded separately under `results/two-cluster` and in the operator's private repair logs. A local pass cannot qualify the Azure deployment. No Azure provisioning is part of these repairs.

## Local results — 30 December 2026

| Check | Result |
| --- | --- |
| Functional route, broker recovery, gateway restart, clock-probe recovery and automatic controls | 46 assertions passed |
| C03/C09 contract and history checks | Nine selected checks passed on retained-capture re-evaluation after the LF/CRLF fix |
| Recovery | 9/9 passed |
| Inspection and rejection | 45/45 passed |
| Conveyor reset and capper stop/reset | Fresh confirmation: 5/5 passed |
| Mixed traffic and broker recovery | 5/5 passed |
| Focused regression suite | 416 passed |
| Disposable RabbitMQ integration suite | 9 passed |
| Changed application/control modules | Type checks passed; lint and formatting checks passed |

The original local route report retains its pre-fix ontology-comparison failure. The first motor capture also retains its feedback-timing failure; a new capture confirms the correction. These are engineering validation results across two local kind clusters on one machine. They are not a combined Azure qualification or formal experimental results.

All live validation cases confirmed restoration. No Azure resources were provisioned or changed. A fresh published build and Azure qualification are still required before formal collection.
