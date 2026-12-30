# D3 offline cloud readiness

Baseline: commit `1eea113`. Companion: [D3 pilot runbook](d3-pilot-runbook.md). This audit is preparation evidence, not an E0/E1/E2/E3 result.

## Verdict

**The D3 infrastructure/deployment building blocks pass offline validation. The complete cloud pilot still needs execution preparation; unattended execution and the formal Azure campaign are not ready.** Resolve the blockers below before creating paid resources.

No Azure/OpenStack API, SSH connection, live Kubernetes operation, VPN activation, infrastructure apply or image publication was performed. Terraform tests use mocked providers and plan-only runs. Scenario rendering uses local `kubectl kustomize`, without a cluster connection. Linux syntax checks ran in an ephemeral local Docker container with networking disabled and the repository mounted read-only. Preparing its isolated Ansible packages downloaded tools from PyPI, not Azure. Existing research clusters and retained histories were not changed.

## Verification results

| Check | Result | Boundary |
| --- | --- | --- |
| Terraform format, Azure/OpenStack validation | Pass | Local configuration only |
| Azure mocked Terraform plans | 10 passed | Includes D3 sizing and protected-overlay ingress; no real plan |
| OpenStack mocked Terraform plans | 2 passed | Regression coverage; D3 does not use this root |
| Bootstrap inventory/template/guard tests | 23 passed | Synthetic data; no installation |
| Scenario, split and two-cluster render/guard tests | 56 passed | Local rendering and mocked actions |
| D3 plan and apply without execution flag | Pass | Pure plan output; apply prints NOT EXECUTED |
| Four bootstrap wrappers without execution flag | Pass | Connections/k3s/verify/access print NOT EXECUTED |
| Linux Ansible syntax checks for those four D3 stages | 4 passed | Ansible Core 2.20.12, Python 3.12; no host tasks |
| Bootstrap shell parsing | 4 passed | `bash -n`; no script body executed |
| D3 resource/placement render | Pass as configuration | Synthetic image references in memory; no registry verification |

Logs and machine-readable results are retained in ignored `results/cloud-readiness/d3-offline-1eea113/`: `readiness-summary.json`, individual command logs, `linux-syntax-final.json`, controller package versions, synthetic inputs and `rendered-capacity.json`. An initial nonexistent test filename and a Linux check attempted before tool copying finished are retained separately; the corrected/final runs above passed. These were validation setup errors.

## Resources and placement

D3 requests seven Azure VMs in North Europe: two independent three-VM k3s clusters plus a separate driver. Each cluster has a 2-vCPU/4-GiB control plane and two 2-vCPU/8-GiB workers. Total: 14 vCPU/44 GiB, seven 64-GiB OS disks and seven Standard public IPv4 addresses. No OpenStack host/data disk or nested guests are included.

The server template taints the control plane; applications select the intended placement label. The edge retains the plant, adapters, integration, local brokers/NATS, decisions and final writer/journals. Cloud holds command ingress, validation/coordination, remote brokers and central monitoring. NATS stays local to each cluster; the driver is the protected-network hub.

| Baseline application requests | Edge | Cloud |
| --- | --- | --- |
| Deployments / desired replicas | 18 / 20 | 10 / 10 |
| CPU requests | 0.615 vCPU | 0.330 vCPU |
| Memory requests | 2.5625 GiB | 1.0000 GiB |
| PVC requests | 13 GiB | 7 GiB |

These are summed baseline application requests, not measured consumption or capacity. They exclude Kubernetes/OS overhead, init-container effects and transient rollout/load peaks. CPU limits, per-node PVC placement, actual memory use and replica distribution require the pilot. The two workers provide 4 vCPU/16 GiB before overhead; fitting requests does not prove three-replica/HPA scaling headroom. Local-path PVCs stay tied to nodes.

## Remaining preparation

| ID | Finding and source | Required action | When |
| --- | --- | --- | --- |
| R1 | `azure-images.example.json` has eight placeholders; application build requires a Python base digest | Review/build/publish the application in separately authorized work; resolve actual application/broker/monitoring digests and registry access; retain provenance | Before paid pilot |
| R2 | `setup-controller.sh` supplies Ansible dependencies only; cloud-init supplies basic Python/curl/jq | Prepare the Linux driver tool recipe: Git, kubectl, pinned uv, separate controller venv and locked experiment/service runtime. The application image does not contain `scripts/` | Before paid pilot |
| R3 | `study_suite.py` accepts only local scope and `kind-eirvah-edge`, limits data rates to 400/s and has local stage bindings. `two_cluster_rehearsal.py` loads the owned local fixture | Add a separate D3 pilot execution path using reusable control/capture/reset helpers and explicit edge/cloud bindings. Preserve local ownership guards. Include authenticated operator access, finite execution, resource/clock capture and external export | Pilot adapter before paid pilot; full campaign adaptation before main collection |
| R4 | Acceptance/budget v2 JSON is planning-only; the local suite supports only a subset of budget fields | Connect the selected cloud profile to accounting/evaluation; test pass/fail/unknown on sufficient, failing and incomplete evidence. Separate valid hypothesis misses from invalid runs. Finalise rates/repetitions after the pilot | Interpretable pilot evidence; frozen-profile enforcement before main collection |
| R5 | Azure account/offer, credits/expiry, current prices, quota and image/SKU availability were not checked | Perform personal-account read-only preflight. D3 needs 14 regional vCPU, 8 DSv5-family and 6 FSv2-family vCPU and seven public IPs. Check the exact Ubuntu image and actual k3s download/checksum availability | Before paid pilot |
| R6 | No spend watchdog, automatic shutdown, cloud session scheduler or verified end-to-end export/destroy sequence | Assign an attended session limit, external evidence destination and cleanup owner; review matching-workspace destroy commands. Prove export and cleanup in the pilot before unattended sessions | Before/within paid pilot |
| R7 | Linux parsing cannot prove installation, routing, DNS, registry pulls, storage/restarts, clock uncertainty, metrics coverage or driver/transport headroom | Exercise these explicitly on the real D3 hosts and retain failures and runtime evidence | Paid pilot |

These are execution-preparation tasks, not a need for more bottling controls or dataset-replay experiments. Existing local conformance checks remain regression evidence; their verdicts do not transfer to Azure automatically.

## Release decision

Before a D3 deployment/smoke pilot: resolve R1/R2, the pilot portion of R3, R5 and an attended R6 procedure, then obtain explicit authorization to create resources. Record pilot criteria even where evaluation is manual; the planning JSON does not enforce them. R4 and the full campaign part of R3 must be completed/tested before main collection. A deliberate threshold miss can be useful evidence; missing command identities, unmeasured loss or unknown scope cannot establish a pass.

Use the first session to verify installation, five controls, speed-dependent arrivals, automatic warmer/rejection, protected links, selected failure/restart cases, measurements and cleanup. Update elapsed time, cost, rates and any required sizing changes before freezing the main profile. The planned 65 E1 runs, proposed 20 E2 timed runs and E3 trial schedule remain planning choices, not a newly executed or automatically scheduled campaign.

## Recommended next work

1. Prepare and offline-test the Linux driver tool recipe and D3 pilot adapter, including explicit binding/ownership checks and finite execution.
2. Add/reuse the pilot evidence exporter and selected acceptance checks; test complete, failed and interrupted evidence packages locally.
3. Prepare the real immutable image catalogue and perform personal-account read-only preflight in separately authorized work.
4. Review the completed runbook and authorize one attended D3 pilot. No resources are created by these documents.


## Driver/pilot implementation follow-up

The working tree now adds `scripts/driver_setup.py`, `deploy/bootstrap/setup-driver.sh`, `scripts/d3_pilot.py`, its evidence/resource helpers and `config/experiments/d3-pilot.json`. See [usage and boundaries](d3-driver-and-pilot.md). These changes follow the original audit baseline above; they do not imply that the baseline commit already contained them.

- **R2 recipe:** implemented with owned Ubuntu-driver validation, isolated environments, checksum-verified kubectl, locked runtime and installation receipt. Real target-host installation remains a pilot check.
- **R3 pilot path:** implemented with D3 ownership/API preflight, a separately guarded local fixture, finite commands, five controls, automatic paths, TLS/MQTT checks, resource/clock/journal evidence and final parking. The full comparative E1/E2 cloud campaign remains separate.
- **R4 selected pilot checks:** implemented for offered/complete work, descriptive command latency, resource coverage/gaps and incomplete evidence. The complete main-study acceptance/budget draft remains planning-only.
- **R6 exporter:** implemented as a checksum-verified private filesystem copy with overwrite/symlink guards. Off-VM durability, infrastructure cleanup and spending limits remain operator/session responsibilities; no Terraform or unattended teardown was added.

Images, live personal-subscription quota/credit checks and real Azure VM/network validation are still outstanding. Nothing in this follow-up deploys to Azure. Local integration results and any retained failures are recorded in the implementation validation section of the driver/pilot guide.

Local follow-up: the bounded two-cluster pilot completed with 30/30 commands and valid resource coverage; its descriptive p95 was 5.299 s and **missed** the selected 1 s budget. This is retained as a valid pilot finding, not a latency pass or an Azure result. See the [validation record](d3-driver-and-pilot.md#local-implementation-validation).


## Image publication follow-up

R1 is now complete for the selected D3 application revision: the [GHCR publication record](ghcr-image-publication.md) identifies the successful build, exact digest, eight-entry private catalogue and anonymous full-pull verification. Offline rendering accepted the catalogue without cluster access. Original findings above describe the earlier audit baseline. Actual Azure-node pulls, account checks and host/network validation remain outstanding.


## Sweden Central D3 revision

The 29 December read-only preflight confirmed Pay-As-You-Go, 14 regional and 14 DSv6-family vCPU, 20 Standard public IPv4 addresses, no D2s_v6 region/zone restrictions, and an active compatible Gen2 Ubuntu image. The D3 configuration now selects seven D2s_v6 hosts in Sweden Central, with accelerated networking and NVMe controllers. See the [revised schedule/budget](experiment-schedule-and-azure-budget-v3.md) and [current runbook](d3-pilot-runbook.md). Original North Europe findings above remain historical. Actual allocation, installation and live routes are untested; no deployment was performed. D1/D2 OpenStack access and cost still require separate review.


## 30 December E1 capacity revision

The later selection uses two D4s_v6 cloud workers and five D2s_v6 hosts elsewhere: 18 vCPU/72 GiB total. Earlier 14-vCPU checks above are historical and insufficient for the new selection. Recheck regional/family quota and D4s_v6 availability before deployment. See [E1 worker capacity](e1-worker-capacity.md); no Azure deployment was performed for this revision.
