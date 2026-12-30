# Paper 1 experiment schedule and Azure budget

Version 3 review draft, updated 30 December 2026. Companion to protocol v1.12. This revises the D3 selection and its price calculation; v2 retains the earlier North Europe baseline.

D3 uses **Sweden Central, five Standard_D2s_v6 VMs (2 vCPU/8 GiB each), and two Standard_D4s_v6 cloud workers (4 vCPU/16 GiB each)**: two independent three-node k3s clusters and one separate experiment driver. See the [E1 resource/protocol addendum](e1-worker-capacity.md). Every D3 host uses accelerated networking, an NVMe disk controller and a 64 GiB Premium LRS OS disk. Select the verified Gen2 Ubuntu image `Canonical:ubuntu-24_04-lts:server:24.04.202612220` and recheck availability before a session.

| D3 allocation | Machines | vCPU | RAM | OS disks |
| --- | ---: | ---: | ---: | ---: |
| Simulated edge cluster | 3 | 6 | 24 GiB | 192 GiB |
| Public-cloud cluster | 3 | 10 | 40 GiB | 192 GiB |
| Separate driver | 1 | 2 | 8 GiB | 64 GiB |
| Total | 7 | 18 | 72 GiB | 448 GiB |

Each cluster has one tainted control-plane VM and two application workers. Edge workers remain 2 vCPU/8 GiB; only the two cloud workers increase to 4 vCPU/16 GiB. Keep hardware, placement and resource budgets consistent within comparisons. The earlier read-only preflight approved only 14 regional and DSv6-family vCPUs. Recheck both quotas for at least 18, plus D4s_v6 eligibility and capacity, before deployment. No new account check or capacity reservation was performed for this revision.

## D1 and D2 remain provisional

Their earlier North Europe plan retains F2s_v2 controls/driver, D2s_v5 workers and an E8s_v5 OpenStack host with three private guests. This revision does not approve their SKU availability or reprice those environments. Recheck the OpenStack host, direct Azure VM choices, region, KVM and costs before those sessions; align edge allocations where feasible and document any differences. No provider-performance ranking is claimed.

## Experimental schedule retained

There are still 65 E1 runs, a proposed 20 E2 timed runs, five paired blocks and three E3 trials per scenario. The main run windows remain 120 s warm-up, 600 s measurement and up to 180 s drain. Hypotheses, acceptance/effect thresholds, trial definitions and session durations are unchanged. The source-addition effort record remains descriptive single-operator evidence. The first pilot reviews rates, variance, repetition counts and timing allowances before main collection.

The full machine-readable session table and unchanged research criteria are in [acceptance/budget v3](../../config/experiments/acceptance-criteria-azure-v3.draft.json). This planning profile is not loaded by the current bounded D3 pilot runner, which enforces its separate selected pilot profile. It is not a cloud session scheduler or spending cap.

| Session | Case | Duration (min) | Activity | Estimated USD |
| --- | --- | ---: | --- | ---: |
| S01 | D3 | 240 | First cloud pilot: deploy and smoke checks (90m), calibrate (120m), review/export/cleanup (30m) | 4.42 |
| S02 | D3 | 360 | E0 suite (180m), E2 golden/semantic checks (60m), two source-addition tasks (90m), preflight/export/cleanup (30m) | 6.63 |
| S03 | D3 | 319 | Paired block 1: 13 E1 + 4 E2 runs (255m), 17 resets (34m), session preflight/export/cleanup (30m) | 5.88 |
| S04 | D3 | 319 | Paired block 2: 13 E1 + 4 E2 runs (255m), 17 resets (34m), session preflight/export/cleanup (30m) | 5.88 |
| S05 | D3 | 319 | Paired block 3: 13 E1 + 4 E2 runs (255m), 17 resets (34m), session preflight/export/cleanup (30m) | 5.88 |
| S06 | D3 | 319 | Paired block 4: 13 E1 + 4 E2 runs (255m), 17 resets (34m), session preflight/export/cleanup (30m) | 5.88 |
| S07 | D3 | 319 | Paired block 5: 13 E1 + 4 E2 runs (255m), 17 resets (34m), session preflight/export/cleanup (30m) | 5.88 |
| S08 | D3 | 180 | Three E3 trials (135m), deployment checks and final export/cleanup (45m) | 3.32 |
| S09 | D1 | 480 | Provision all D1 hosts; install fresh OpenStack/k3s, verify KVM and protected connections; checkpoint/export/deallocate | 9.32 |
| S10 | D1 | 300 | Prepare or restore D1 (90m), three E3 trials (135m), verify/export/cleanup (75m) | 5.83 |
| S11 | D2 | 480 | Provision all D2 hosts; separate fresh OpenStack/k3s installation, KVM and route verification; checkpoint/export/deallocate | 12.26 |
| S12 | D2 | 360 | Prepare/restore D2 and verify private/public export policy (150m), three E3 trials (135m), verify/export/cleanup (75m) | 9.19 |

D3 totals 39h 35m, D1 13h and D2 14h. The two separate eight-hour OpenStack bootstrap allowances and two deallocated 16-hour checkpoints are retained. The whole schedule is still an allowance-based plan, not measured execution time or a power calculation.

## D3 retail snapshot and cost

Public Linux pay-as-you-go prices from the [Azure Retail Prices API](https://prices.azure.com/api/retail/prices), Sweden Central, 30 December 2026:

| Item | Price |
| --- | ---: |
| D2s_v6 | $0.107/hour |
| D4s_v6 | $0.214/hour |
| P6 Premium LRS managed OS disk | $11.2272/month |
| Standard IPv4 public address | $0.005/hour |

Five D2s_v6 and two D4s_v6 compute instances cost $0.963/hour; OS disks add about $0.108/hour using month/730; public IPs add $0.035/hour. The baseline is **$1.105658/hour**, about **$4.42 for the four-hour S01 allowance** and **$43.77 for all scheduled D3 sessions**. Enlarging the two cloud workers adds $0.214/hour, or $8.47 across the unchanged D3 schedule.

These figures exclude tax, data transfer, optional disk/service meters, extra storage/resources and elapsed-time overruns. They are public retail estimates, not an account invoice or confirmation of remaining trial credit.

## Whole-study planning total

| Component | Estimated USD |
| --- | ---: |
| Scenario sessions | 80.36 |
| Historical D1/D2 checkpoint disks/IPs | 7.16 |
| Additional storage/network/rounding allowance | 10.00 |
| Operating estimate before tax | 97.52 |
| Separate contingency reserve | 50.00 |
| Working allocation including reserve | 147.52 |
| Uncommitted headroom under $200 ceiling | 52.48 |

**This is a mixed-date planning total:** only D3 is repriced here; D1/D2 retain their 20 December North Europe estimates. It is not a revalidated full-study forecast. Recheck their access and costs before relying on the combined amount. Credit balance and expiry remain unverified by these files. The $200 ceiling and numerical research criteria are unchanged.

## Execution boundary

No Azure resources were deployed for this revision. Use the private image catalogue, explicit personal subscription, a dedicated D3 workspace, reviewed SSH/operator inputs and an exact image version. Before a paid session, review a saved plan, confirm an attended runtime/spend allowance and verify an off-VM evidence destination. Export evidence and verify it before teardown. Stopped-but-allocated VMs still bill compute; deallocated disks and IPs can continue to cost money. No automatic shutdown or hard spend watchdog has been added.
