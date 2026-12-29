> Historical v1 draft. Sizing, schedule and costs are superseded by [schedule and Azure budget v2](experiment-schedule-and-azure-budget-v2.md). Scientific acceptance criteria are retained unchanged in the v2 planning JSON.

Current D3 infrastructure/budget revision: [version 3, Sweden Central](experiment-schedule-and-azure-budget-v3.md), companion to protocol v1.12. The earlier baseline below is retained for review history; D1/D2 allocations remain provisional.
# Paper 1: draft acceptance criteria and Azure budget

Status: proposed for pilot review, 8 December 2026. These values are research benchmark proposals, not validated industrial requirements. This document and the accompanying JSON are planning artefacts; current runners do not enforce them. Existing runtime profiles remain unchanged.

## Agreed constraints

Use the personal Azure account, North Europe, with a total spending ceiling of USD 200. Azure hosts the simulated edge, public-cloud cluster and the host for real, self-installed OpenStack. Plan USD 150 of activity and hold USD 50 in reserve. No infrastructure has been provisioned as part of this plan.

OpenStack does not require a commercial software licence. Its Azure host, disks and networking still incur charges. This setup demonstrates private-cloud software and service placement within Azure; it does not demonstrate independent providers, physical factory edge hardware or private-infrastructure sovereignty.

## VM layout

Each k3s cluster has one control-plane VM (2 vCPU, 4 GiB) and two workers (4 vCPU, 16 GiB each): 10 vCPU and 36 GiB in total. Kubernetes runs on these VMs, not AKS. HPA changes pod replicas, not Azure VM counts.

| Role | Proposed Azure size | Disk |
| --- | --- | --- |
| Direct Azure control plane | Standard_F2s_v2, 2 vCPU / 4 GiB | 64 GiB P6 Premium SSD |
| Direct Azure worker | Standard_D4s_v5, 4 vCPU / 16 GiB | 64 GiB P6 Premium SSD |
| Separate experiment driver | Standard_F2s_v2, 2 vCPU / 4 GiB | 64 GiB P6 Premium SSD |
| OpenStack parent host | Standard_D16s_v5, 16 vCPU / 64 GiB | 64 GiB P6 OS + 512 GiB P20 data |

The private cluster comprises three OpenStack guest VMs with the same CPU/RAM allocations. Their disks come from the parent data disk; guests are not billed again as Azure VMs. The 64 GiB direct disks reflect Azure disk tiers rather than the earlier 40/60 GB requests. One control plane is adequate for these experiments but does not demonstrate control-plane high availability.

| Scenario | Azure resources | OpenStack guests | Azure vCPU quota |
| --- | --- | --- | --- |
| D1: private + edge | Edge cluster 3 VMs, OpenStack parent, driver: 5 VMs | Private cluster: 3 | 28 |
| D2: hybrid + edge | Edge 3, public 3, OpenStack parent, driver: 8 VMs | Private cluster: 3 | 38 |
| D3: public + edge | Edge 3, public 3, driver: 7 VMs | None | 22 |

Peak D2 needs 32 DSv5-family vCPU and 6 FSv2-family vCPU. Availability and actual subscription quotas must be checked before applying Terraform. Credits do not establish quota.

### Service placement

All scenarios retain the simulated plant, OPC UA/Modbus/S7 adapters, integration/contextualization, local NATS, MQTT publisher/broker, RabbitMQ, fixed process decisions and native writer with final checks and persistent ledger at the edge.

- **D1:** remote MQTT/RabbitMQ, command ingress, validation, coordination, detailed audit, central metrics and Grafana run in private OpenStack.
- **D2:** remote command RabbitMQ, ingress, validation, coordination and detailed evidence run privately. MQTT exists privately and publicly, with only the declared subset exported publicly. Central metrics and Grafana run publicly with approved metrics/labels. Device journals stay at the edge.
- **D3:** remote services and central monitoring run publicly. No private-cloud dependency is required.

Protected broker routes, topic filters, credentials, command identity/approval binding and expiry checks remain required. Adding brokers does not by itself establish these routes or grant offline command authority.

## Proposed acceptance criteria

Keep run validity separate from hypothesis support. A valid experiment showing no improvement is still a usable result.

| Area | Proposed criterion | Interpretation |
| --- | --- | --- |
| E0 conformance | All mandatory valid cases and deliberately invalid cases produce their expected verdicts | Missing mandatory evidence prevents a pass. An expected unknown outcome under a declared fault can be correct behaviour. |
| Accounting | Every offered input and command ID is reconciled | Report unique work separately from attempts, retries, refusals, expiry and unknown outcomes. |
| Command correctness | Zero invalid writes or unintended duplicate effects in the tested scope | Limited to the declared identity, retention and recovery policy. |
| Supervisory command latency | p95 at most 1 second | Same-driver monotonic time from submission at the authenticated boundary to correlated acknowledged result; not physical settling time. |
| Completion | At least 99% of valid commands and valid industrial-data inputs complete | Valid-work refusals, unresolved timeouts and unknown outcomes count as noncompletion. Report latency together with completion, avoiding success-only conclusions. |
| Offered load | At least 98% of scheduled load is actually offered | Otherwise identify the generator limit; do not claim system capacity from that run. |
| Drain | At most 180 seconds | Retain unfinished IDs after this window. |
| Native response | Correct target/value readback within 5 seconds of acknowledged result | Apply the device-specific policy and record distinct observations. |
| Warmer response | Within 0.75 degrees C in 45 seconds, across 3 distinct source updates | Three polls of one unchanged sample do not count as three updates. |
| Resource capture | 5-second samples; at least 95% coverage; no relevant gap above 15 seconds | Preserve CPU, memory, replicas, restarts, load and backlog trajectories. |

For backlog, count unique accepted inputs without their defined terminal canonical output. Proposed end-minus-start tolerance is max(5, ceil(0.001 Ãƒâ€” offered valid records)); the final-five-minute backlog slope must be no greater than 0.001 Ãƒâ€” offered records/second. These are bounded-run tolerances, not proof of queue stability for all time. Queue depths remain useful diagnostics but must not be added together as if they were unique unfinished work. Define boundary windows and output accounting before enforcing this criterion.

Use p95 as the primary tail statistic. Leave p99 disabled unless observation count and uncertainty justify it; the existing 100-completion guard alone does not establish precision. For distributed expiry/order checks, retain clock bounds: an interval overlapping the deadline yields unknown, not an assumed ordering.

### Proposed effects to test

- **E1 fixed replicas:** three replicas achieve at least 1.5 times the qualifying capacity of one replica.
- **E1 isolation:** separate processing reduces processing-request p95 by at least 20% under matched total CPU, RAM, worker and queue budgets, without a correctness/completion tradeoff. This endpoint is distinct from protected native-command latency; measure that command stream separately.
- **E1 HPA:** ready capacity increases within 120 seconds of sustained above-target load and reduces within 180 seconds of sustained low load. A candidate benefit is at least 20% lower replica-vCPU-time than fixed-three, with no more than 10% worse p95 and the operational budgets still met. Record whether the scaling trigger actually occurred.
- **E2 semantics:** all golden cases preserve the specified identity, unit, type, quality and version, or produce the specified rejection. Retain the existing 1e-6 numeric tolerance and protocol quantization rules; do not widen them to obtain a pass.
- **E2 source addition:** the canonical variant needs zero downstream consumer code/configuration changes. A consumer-stability benefit requires a legitimate change in the source-specific baseline; if both need zero, report that result. Also count adapter/mapping changes and manual steps.
- **E3 deployment:** propose three trials of each scenario with correct placement, protected routes, export policy, declared fault outcomes and the same preselected nominal workload. These are bounded deployment demonstrations, not provider performance rankings.

For comparative improvement claims, the paired run-level interval must exclude no improvement as well as meeting the proposed practical effect. Agree the statistical method and final repetition count before main collection. Five blocks are provisional, not a guarantee of statistical power. Do not treat every message as an independent experiment.

### Run design

Propose 120 seconds warm-up, 600 seconds measurement and up to 180 seconds drain, with five paired blocks. Calibrate four common absolute load rates in the pilot. Use one controlled supervisory command per second alongside separately identified automatic decisions. Randomize/counterbalance paired variants while retaining equivalent software, workloads, resources and instrumentation.

The existing E1 plan contains 65 runs: 40 fixed-replica, 15 waveform and 10 isolation runs. Their nominal maximum run windows total 16.25 hours, excluding deployment, capture and analysis overhead. The proposed D3 allocation must also cover E2 and rehearsals; confirm feasibility after the pilot.

Current engineering checks use distinct warmer windows: E2 uses 45 seconds and the split rehearsal allows 60 seconds. Keep historical scopes explicit. Align the main experiment runner with the chosen 45-second criterion before freezing it; do not reinterpret historical passes.

## Cost estimate and spending allocation

Azure retail Linux pay-as-you-go prices retrieved on 8 December 2026 for North Europe were USD 0.096/hour for F2s_v2, 0.214/hour for D4s_v5 and 0.856/hour for D16s_v5. P6 LRS was USD 10.207/month and P20 LRS USD 73.22/month. Disk hourly estimates below use monthly price divided by 730 for planning. Actual charges, taxes, network traffic and retained resources must be checked against the subscription.

| Scenario | Compute/hour | Approx. compute + disks/hour | Padded planning rate/hour |
| --- | --- | --- | --- |
| D1 | $1.476 | $1.65 | $2.50 |
| D2 | $2.000 | $2.21 | $3.00 |
| D3 | $1.144 | $1.24 | $2.00 |

Planning rates are allowances, not quotes or enforced caps. Run the primary E1/E2 comparisons on direct-Azure D3. Restrict nested OpenStack to bounded E3 demonstrations so nesting overhead is not presented as an architectural scaling effect.

| Activity | Allowance |
| --- | --- |
| D3 first pilot, 4 hours | $8 |
| OpenStack installation and KVM smoke checks, 8 hours | $10 |
| D3 main runs and rehearsals, 36 hours | $72 |
| D1 campaign, 8 hours | $20 |
| D2 campaign, 8 hours | $24 |
| Retained storage/network allowance | $10 |
| Unallocated within planned envelope | $6 |
| Contingency reserve | $50 |
| **Total** | **$200** |

The OpenStack setup allowance assumes roughly $1.25/hour for its parent plus driver. Eight hours may span sessions. If setup exceeds the allowance, revise the plan before consuming the reserve. Batch paired runs and E3 demonstrations into sessions rather than reinstalling OpenStack for every run. Do not leave its 512 GiB disk allocated for weeks under the assumption that storage is free.

## Terraform lifecycle and readiness gates

1. Check the personal subscription, remaining credit and expiry, North Europe SKU availability and regional/family quotas. Do not upgrade billing automatically. The standard free-account credit expires after 30 days; confirm the actual offer on this account.
2. Provision the Azure parent layer, then install a pinned OpenStack lab release and provision its private guests as a separate stage. Verify hardware-assisted KVM and a real guest boot before proceeding. Dsv5 supports nesting, but actual guest/security configuration must be checked. Do not silently substitute software CPU emulation.
3. Establish explicit outbound and protected inter-cluster networking. OpenStack guest networking needs a tested NAT/routed/overlay design; do not assume Azure transparently bridges nested guest MAC addresses. Avoid unneeded always-on managed networking services.
4. Extend the main driver and capture tools for actual multi-host contexts. Demonstrate complete input/output accounting, clock evidence, resource sampling and no execution-journal overflow. The current bounded journal defaults to 4,096 records per process, so long campaigns need prospective collection/capacity management. Merely exporting records does not reset its overflow state.
5. Keep instrumentation, images, workloads and policy versions fixed within paired blocks. Preserve device journals, inboxes and recovery ledgers during the recovery tests; do not clear them to manufacture a pass.
6. Use a proposed six-hour default session limit, with a watchdog and cooperative stop/export/cleanup. Export evidence and checksums outside the ephemeral stack before destruction. Keep Terraform state and credentials out of Git; retain state and results in separately managed storage.
7. Destroy nested private guests before destroying the OpenStack parent, then remove ephemeral Azure resources. Check for remaining disks, IPs, snapshots and storage. If cleanup fails, stop/deallocate compute and record the incomplete cleanup; retained disks still cost money.
8. Check actual spending after each session. Azure budget alerts are delayed notifications, not a hard cap. Runtime limits and resource inventory must supplement them. Cleanup and watchdog enforcement are not implemented by this draft.

Freeze the numerical criteria, workload rates, repetitions and analysis after the pilot and before main collection. Record deviations explicitly. Repeat an entire affected paired block when infrastructure invalidates a run; retain failures caused by the system under test.

## Sources and companion files

- [Azure Dsv5 specifications](https://learn.microsoft.com/en-us/azure/virtual-machines/sizes/general-purpose/dsv5-series)
- [Azure Fsv2 specifications](https://learn.microsoft.com/en-us/azure/virtual-machines/sizes/compute-optimized/fsv2-series)
- [Azure Retail Prices API](https://learn.microsoft.com/en-us/rest/api/cost-management/retail-prices/azure-retail-prices)
- [VM states and billing](https://learn.microsoft.com/en-us/azure/virtual-machines/states-billing)
- [Azure budget behaviour](https://learn.microsoft.com/en-us/azure/cost-management-billing/costs/tutorial-acm-create-budgets)
- [Azure free account](https://azure.microsoft.com/en-us/pricing/purchase-options/azure-account)
- [DevStack development/testing scope](https://docs.openstack.org/devstack/latest/)
- Planning JSON: `config/experiments/acceptance-criteria-azure-v1.draft.json`.
- Raw retail API snapshots and estimate: `results/azure-planning/2026-12-08T21-23-39-039699Z/` (local results, normally excluded from Git).
