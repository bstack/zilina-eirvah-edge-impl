# Paper 1 experiment schedule and Azure budget

Version 2 review draft, 20 December 2026. Supersedes the v1 budget and the host-sizing assumptions in protocol v1.9; companion protocol v1.10 incorporates this revision.

The calculated baseline contains 65 E1 runs, a proposed 20 E2 runs and nine E3 deployment trials. It budgets 39h 35m on D3, 13h 00m on D1 and 14h 00m on D2: 66h 35m across 12 sessions. Measurement windows are calculated; setup and manual-work durations remain allowances pending the pilot.

This is an experimental plan, not an executable Azure schedule or a guarantee of statistical power. The current automation supports local rehearsals; cloud orchestration and cleanup still require end-to-end verification. No resources are provisioned by this document or its JSON.

| Role | Selected allocation |
| --- | --- |
| Cluster control plane | F2s_v2: 2 vCPU / 4 GiB; 64 GiB OS disk |
| Each of two workers | D2s_v5: 2 vCPU / 8 GiB; 64 GiB OS disk |
| Each active k3s cluster | 3 VMs; 6 vCPU / 20 GiB; same guest allocation in OpenStack |
| Separate driver | F2s_v2: 2 vCPU / 4 GiB; 64 GiB OS disk |
| OpenStack host, D1/D2 | E8s_v5: 8 vCPU / 64 GiB; 64 GiB OS + 512 GiB data |

The three private guests share the OpenStack host capacity; they are not extra Azure-billed VMs. The smaller host retains RAM and halves its CPU allocation. Pilot KVM, CPU/memory headroom and the full private cluster before main collection. E8s_v5 needs accelerated networking and its own ESv5-family quota [2].

Estimated scenario sessions: $70.20. Add $7.16 for two 16-hour deallocated checkpoints and $10 for other storage/network/rounding: $87.36 before tax. Keep $50 contingency: $137.36 allocated, with $62.64 uncommitted under the $200 ceiling. Actual credit balance and expiry remain unverified.

# How the experiment time is calculated

| Evaluation | Design | Runs | Window |
| --- | --- | --- | --- |
| E1 fixed replicas | 2 counts x 4 rates x 5 blocks | 40 | 10h 00m |
| E1 elasticity | fixed 1, fixed 3, HPA x 5 blocks | 15 | 3h 45m |
| E1 isolation | shared/separate x 5 blocks | 10 | 2h 30m |
| E2 timed checks (proposed) | 2 variants x before/after addition x 5 blocks | 20 | 5h 00m |
| Total timed E1/E2 | 85 x 15 minutes | 85 | 21h 15m |

Each timed run retains 2 minutes warm-up, 10 minutes measurement and up to 3 minutes drain. Budget the full drain even when it finishes early. Add 2 minutes between runs for reset/readiness: 85 x 2 = 170 minutes. These reset durations are allowances, not measured guarantees.

Each of five main blocks contains 13 E1 runs and four E2 runs. That is 255 minutes of run windows, 34 minutes of resets, and 30 minutes for session preparation/export/cleanup: 319 minutes (5h 19m) per block. Counterbalance variants and preserve whole paired blocks when a rerun is needed.

E2 covers both primary protocols, OPC UA and Modbus, within the applicable cases at one calibrated nominal workload; it does not multiply the timing matrix by protocol again. The before/after comparison uses retained source/configuration revisions. Add a separate one-hour allowance for golden and negative semantic checks; S7 remains supplementary.

Record one real source-addition engineering task per variant, allowing 45 minutes each. Retain patches, manual steps and active/elapsed time. This is two single-operator observations, not five independent developer trials; do not make a statistical effort-reduction claim from them.

E3 has three trials per scenario, nine in total. Budget 45 minutes per trial: 15 nominal workload, 15 fault/recovery and 15 restore/verification. All required checks must finish; exceed the allowance rather than omit evidence. Repeated application deployments are not independent provider samples.

# Session order and active infrastructure time

| ID | Case | Work | Time |
| --- | --- | --- | --- |
| S01 | D3 | First cloud pilot: deploy and smoke checks (90m), calibrate (120m), review/export/cleanup (30m) | 4h 00m |
| S02 | D3 | E0 suite (180m), E2 golden/semantic checks (60m), two source-addition tasks (90m), preflight/export/cleanup (30m) | 6h 00m |
| S03 | D3 | Paired block 1: 13 E1 + 4 E2 runs (255m), 17 resets (34m), session preflight/export/cleanup (30m) | 5h 19m |
| S04 | D3 | Paired block 2: 13 E1 + 4 E2 runs (255m), 17 resets (34m), session preflight/export/cleanup (30m) | 5h 19m |
| S05 | D3 | Paired block 3: 13 E1 + 4 E2 runs (255m), 17 resets (34m), session preflight/export/cleanup (30m) | 5h 19m |
| S06 | D3 | Paired block 4: 13 E1 + 4 E2 runs (255m), 17 resets (34m), session preflight/export/cleanup (30m) | 5h 19m |
| S07 | D3 | Paired block 5: 13 E1 + 4 E2 runs (255m), 17 resets (34m), session preflight/export/cleanup (30m) | 5h 19m |
| S08 | D3 | Three E3 trials (135m), deployment checks and final export/cleanup (45m) | 3h 00m |
| S09 | D1 | Provision all D1 hosts; install fresh OpenStack/k3s, verify KVM and protected connections; checkpoint/export/deallocate | 8h 00m |
| S10 | D1 | Prepare or restore D1 (90m), three E3 trials (135m), verify/export/cleanup (75m) | 5h 00m |
| S11 | D2 | Provision all D2 hosts; separate fresh OpenStack/k3s installation, KVM and route verification; checkpoint/export/deallocate | 8h 00m |
| S12 | D2 | Prepare/restore D2 and verify private/public export policy (150m), three E3 trials (135m), verify/export/cleanup (75m) | 6h 00m |

S01 calibrates the reduced baseline. Review rates, repetitions, timing allowances and numerical criteria before S02-S08 main collection. Freeze the final profile and retain any deviations. Five blocks and the proposed E2 matrix are pilot-review choices, not a power calculation.

S09 and S11 each budget a separate eight-hour OpenStack bootstrap. Current D1/D2 Terraform workspaces create separate hosts; no reusable OpenStack image or cross-scenario installation is assumed. All scenario VMs/IPs/disks are costed throughout these windows. Eight-hour bootstraps are explicit exceptions to the normal six-hour session allowance.

Work locally before provisioning: build images, review mappings, validate manifests and prepare analysis. The session clock starts when billable resources exist and ends after cleanup, including waiting and manual work. Analysis/writing should happen after export with disposable cloud resources removed.

# Rates and calculated operating cost

North Europe Linux pay-as-you-go public prices were retrieved on 20 December 2026 through Azure Retail Prices API [1]. All figures are USD, before tax. They do not establish an account discount, credit balance or VM allocation availability.

| Item | Retail price |
| --- | --- |
| F2s_v2 compute | $0.096/hour |
| D2s_v5 compute | $0.107/hour |
| E8s_v5 compute | $0.564/hour |
| 64 GiB P6 Premium SSD | $10.21/month |
| 512 GiB P20 Premium SSD | $73.22/month |
| Standard IPv4 public address | $0.005/hour |

| Case | Compute/h | Disks/h | IPs/h | Total/h | Hours | Cost |
| --- | --- | --- | --- | --- | --- | --- |
| D3 | $0.716 | $0.098 | $0.035 | $0.849 | 39.583 | $33.60 |
| D1 | $0.970 | $0.170 | $0.025 | $1.165 | 13.000 | $15.15 |
| D2 | $1.280 | $0.212 | $0.040 | $1.532 | 14.000 | $21.45 |

| Budget component | USD |
| --- | --- |
| Scenario sessions | $70.20 |
| Two deallocated 16-hour checkpoints: disks/IPs | $7.16 |
| Other storage/network/rounding allowance | $10.00 |
| Operating estimate before tax | $87.36 |
| Separate contingency reserve | $50.00 |
| Operating estimate plus reserve | $137.36 |
| Uncommitted headroom to $200 ceiling | $62.64 |

Disk estimates use monthly price / 730 hours. No second charge is added for private guest virtual disks. Public IP counts are D1=5, D2=8 and D3=7. No managed NAT gateway, Bastion, paid support, registry subscription or extra load balancer is included.

For exactly this same session schedule, the earlier D4s_v5 workers and D16s_v5 host would cost $103.80 for compute/disks/IPs versus $70.20 now: a saving of $33.60. The saving is conditional on unchanged session lengths.

# Automation, uncertainty and spending control

The plan does not automatically start any resources. Existing local tools generate workloads, repeat checks and capture evidence; Terraform and installation/application automation provide separate building blocks. The complete cloud sequence, resets, capture and teardown still need an end-to-end pilot. Source-addition engineering work remains manual and recorded.

Manual waiting costs money while VMs are allocated. Extra full-scenario hours are approximately D3 $0.85, D1 $1.17 and D2 $1.53. Use actual billable elapsed time to update the estimate after each pilot. Slow setup or insufficient memory can erase savings from a smaller VM.

Keep each scenario stack between its installation and campaign: checkpoint/export and deallocate VM compute after S09/S11, then resume S10/S12. Budget a 16-hour gap for each. Retained disks and public IPs cost $7.16 across both gaps. Destroy after S10/S12. Destroying earlier may require another installation; longer gaps and reruns must be added explicitly. No always-on compute is assumed.

Before main collection: verify remaining credit/expiry, current offer, regional and VM-family quotas (peak D2: 22 total vCPU, comprising 8 DSv5 + 8 ESv5 + 6 FSv2), eight Standard public IPs, E8s_v5 availability, KVM and protected routes. An upgrade or quota request is separate from deployment approval.

Preserve the acceptance thresholds from v1. Keep valid null/negative findings. Recalibrate rates if hardware changes; record the revision before main collection. Do not remove repetitions, checks or warm-up merely to fit a monetary target. The pilot may justify a different repetition count or longer durations.

No budget alert, automatic shutdown, watchdog or hard spending cap is implemented by this planning JSON. Export evidence and journals before destruction; remove guests before the OpenStack parent. After cleanup, check for residual VMs, disks, IPs, snapshots and storage. Account for taxes and exchange rates separately.

[1] Azure Retail Prices API: https://learn.microsoft.com/en-us/rest/api/cost-management/retail-prices/azure-retail-prices

[2] Azure Esv5 specifications: https://learn.microsoft.com/en-us/azure/virtual-machines/sizes/memory-optimized/esv5-series

Companion planning JSON: config/experiments/acceptance-criteria-azure-v2.draft.json. Raw price snapshots and sessions.csv: results/azure-planning/2026-12-20-reduced-schedule/. These are planning artefacts, not experimental results.
