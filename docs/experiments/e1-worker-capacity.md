# E1 worker capacity and scheduling

30 December 2026. Resource addendum to the draft experimental protocol and D3 schedule. This replaces the earlier seven-identical-D2s_v6 D3 allocation; it does not change the hypotheses or acceptance thresholds.

## Selected D3 allocation

| Role | VMs | Size per VM | Total vCPU / RAM |
| --- | ---: | --- | --- |
| Edge cluster | 3 | D2s_v6: 2 vCPU / 8 GiB | 6 / 24 GiB |
| Cloud control plane | 1 | D2s_v6: 2 vCPU / 8 GiB | 2 / 8 GiB |
| Cloud workers | 2 | D4s_v6: 4 vCPU / 16 GiB | 8 / 32 GiB |
| Experiment driver | 1 | D2s_v6: 2 vCPU / 8 GiB | 2 / 8 GiB |
| Total | 7 | Five D2s_v6 and two D4s_v6 | 18 / 72 GiB |

Only the two D3 cloud workers increase. Edge, control planes, driver, OpenStack and provisional D1/D2 allocations stay unchanged. All selected DSv6 hosts retain accelerated networking, NVMe and the existing scoped VXLAN checksum-offload correction.

The previous 14-vCPU quota approval is insufficient: recheck regional and DSv6-family quota for at least 18 vCPUs, plus D4s_v6 availability, before creating a new saved plan. This revision does not query the account, approve a paid session or deploy resources. Existing private configuration can still override the example sizes: review those values and the actual saved plan rather than assuming it uses new defaults.

## Equal benchmark budgets

Every E1/E2 benchmark worker requests and is limited to 1 vCPU and 2 GiB of memory, including the parent and both spawned processes. Reserving the full memory cap prevents the scheduler treating these as 512-MiB pods. Shared and separate modes retain two compute processes and 128 total queue slots. Fixed-one reserves 1 vCPU/2 GiB; fixed-three reserves 3 vCPU/6 GiB; HPA remains one through three equal-budget pods at the existing 60% CPU target. The native source fixture and NATS budgets are unchanged.

Benchmark workers exclude control-plane/master nodes, require Linux/amd64, and prefer different worker hosts. Three replicas may share the two workers. Spread is preferred, not hard anti-affinity that would incorrectly require three worker nodes.

Before fixture reset and capture, a read-only gate accounts for Ready worker allocatable CPU, memory, pod slots, existing pod requests, init containers, sidecars and pod overhead. It excludes tainted, cordoned or pressured nodes and reserves another 0.25 vCPU/512 MiB per usable node. It checks placement for three workers and the fixture NATS broker, including when a one-replica case is selected. Other pending non-fixture pods block admission. Only the matching owned fixture is treated as replaceable. Preflight retains `fixture-capacity.json`.

This is a conservative capacity snapshot, not a reservation or full scheduler simulation. Kubernetes remains authoritative; actual placement, readiness, restart counts, OOM events and resource coverage must pass on Azure. Future competing workloads and unrequested memory use are not guaranteed by this gate.

## Scientific scope

The proposed 0.5-vCPU alternative was not selected. The experiment keeps the original per-replica CPU budget. Calibrate common load rates on the selected final deployment before freezing them; do not choose new rates after inspecting formal effect results. Keep VM sizes, source/image digests, pod budgets, placement policy and background services consistent within paired comparisons. Report the resulting capacity and latency as measurements of this configuration, not general industrial capacity.

## Incremental cost

The public Azure retail API returned Sweden Central Linux on-demand rates of $0.107/hour for D2s_v6 and $0.214/hour for D4s_v6 on 30 December 2026. Replacing two hosts adds $0.214/hour: $0.856 for four hours, or $8.47 over the planned 39 hours 35 minutes of D3 sessions. OS disks, IP count and session durations are unchanged. D3 rises from $35.29 to $43.77; the mixed-date whole-study working allocation including its $50 reserve rises from $139.05 to $147.52. Taxes, overruns and previous expenditure are outside these estimates. Neither these prices nor quota eligibility reserve capacity or enforce a spend cap.

Local validation is engineering evidence only. Rebuild/pin the application image, rerun Azure qualification, collect compatible E0 evidence and freeze the profile before formal collection.
