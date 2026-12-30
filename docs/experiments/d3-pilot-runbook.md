# D3 Azure pilot runbook

Status: preparation only. No deployment is authorized by this runbook. Do not execute the future provisioning, SSH, installation, application-apply or cleanup blocks until a pilot session is explicitly authorized. The offline readiness findings are in [D3 readiness](d3-offline-readiness.md).

The pilot tests whether the existing architecture and experiment machinery work on the reduced Azure allocation. It is not main hypothesis collection. A slow or unsuccessful pilot is retained evidence for revising the setup; do not lower correctness requirements to obtain a pass.

## Selected D3 setup

| Location | Machines | Applications |
| --- | --- | --- |
| Simulated edge | Three D2s_v6 VMs (one control plane, two workers) | Five process controls, OPC UA/Modbus/S7, integration/contextualization, local NATS/MQTT/RabbitMQ, process decisions, final writer and retained journals |
| Public cloud | One D2s_v6 control plane and two D4s_v6 workers | Command ingress, validation/coordination, remote brokers/gateway, central Prometheus and Grafana |
| Experiment driver | One D2s_v6 | Trusted Linux controller, workload driver, private capture and evidence export |

D3 requests seven Azure VMs: 18 vCPU and 72 GiB RAM in total, seven 64 GiB OS disks and seven Standard public IPv4 addresses. Sweden Central is selected. All seven hosts use accelerated networking and NVMe disk controllers. There is no OpenStack host or private guest cluster in D3. The edge cluster has two workers providing 4 vCPU/16 GiB; cloud workers provide 8 vCPU/32 GiB before system overhead; the control plane is tainted against ordinary application scheduling.

Use `eirvah-d3-edge` and `eirvah-d3-cloud` for both contexts and namespaces. The simulated edge is also in Azure: this does not demonstrate a physical factory edge, an independent provider or WAN diversity. Do not change the work subscription or the existing local kind fixtures.

## Gate 0: preparation before any paid resource

Complete and record these items first:

- [ ] Approve the pilot session, its personal subscription, maximum duration/spend, operator and evidence destination. S01 currently allows four hours; that is an allowance, not a measured runtime or automatic shutdown.
- [x] Record the verified D3 Gen2 image `Canonical:ubuntu-24_04-lts:server:24.04.202612220`. Keep the reviewed k3s binary/checksum and recorded software revisions; recheck all three before the actual session. `latest` is not accepted.
- [x] Build/publish the application image and fill all eight private catalogue entries with fixed digests. [Publication and verification record](ghcr-image-publication.md): the actual catalogue is `C:/research-private/eirvah/d3/images.json`. The example remains a template. Confirm the selected image revision when preparing the session.
- [x] Prepare a reviewed Linux driver tool recipe (implemented in `setup-driver.sh` / `driver_setup.py`): Git, Python 3.12/venv, pinned uv, kubectl, the separate Ansible controller environment and the application/experiment environment. `setup-controller.sh` installs Ansible dependencies only; cloud-init does not install all these tools. Execute and verify it on the actual driver during the authorized pilot.
- [x] Implement the separate bounded D3 pilot adapter (`d3_pilot.py`): explicit edge/cloud bindings, authenticated command access, reset/park, bounded workloads, resource/clock capture and evidence export. Reuse the existing helpers while preserving local mutation guards. `study_suite.py` and `two_cluster_rehearsal.py` remain local execution commands; the formal comparative Azure campaign still needs adaptation.
- [ ] Name who will stop/export/destroy if a run fails. Current automation has no spending watchdog or automatic cleanup. An attended pilot must have a reviewed manual cleanup path; unattended execution remains blocked.
- [ ] Retain the SSH private key outside Git and disposable VMs. Use an agent and verified host keys; forward the research agent only into the trusted disposable driver. Review registry access and any required pull credentials before creating VMs.

The bounded driver setup and D3 pilot runner are now implemented; see [driver and pilot commands](d3-driver-and-pilot.md). They have explicit execution and ownership checks. The main comparative study runner remains local-only. This runbook is a session checklist: failure/restart campaigns, HPA and complete formal acceptance integration extend beyond the bounded pilot runner.

## Gate 1: personal Azure account preflight

Future read-only commands below run on the Windows operator machine. Select the personal subscription explicitly; do not silently reuse a work default. The 29 December 2026 read-only preflight confirmed the Pay-As-You-Go subscription, 14 regional vCPU, 14 DSv6-family vCPU, 20 Standard IPv4 addresses, registered providers and no D2s_v6 location/zone restrictions. That approval covered the old smaller layout. Recheck regional and DSv6-family quotas for at least 18 vCPUs, plus D4s_v6 eligibility, before provisioning; capacity is not reserved.

```powershell
Set-Location C:\research\zilina-eirvah-edge-impl
az account show --query '{subscription:id,name:name}'
az provider show --namespace Microsoft.Compute --query registrationState
az provider show --namespace Microsoft.Network --query registrationState
az vm list-usage --location swedencentral --output table
az vm list-skus --location swedencentral --resource-type virtualMachines --all --output table
az vm image list --location swedencentral --publisher Canonical --offer ubuntu-24_04-lts --sku server --all --query '[].version' --output tsv
```

Check every command's exit code. Confirm the selected offer/credit balance and expiry, 14 regional vCPU and at least 14 DSv6-family vCPU, seven Standard public IPs, the selected VM sizes and the exact image in Sweden Central. Recheck current prices before agreeing the session budget; the schedule contains a dated estimate. Do not upgrade the account, register providers or change sizes as an implicit part of this gate.

## Gate 2: provision the reviewed D3 plan

These are future billable actions, not commands run during the audit. On the operator machine:

1. Copy `deploy/terraform/azure/examples/d3.tfvars.example` to a private location outside Git. Set `scenario=D3`, the personal subscription UUID, a unique prefix, operator public IPv4 `/32`, SSH public key and exact Ubuntu image. Keep the reviewed seven-host D2s_v6 selection and `enable_protected_overlay=true`. Require accelerated networking and NVMe on every D3 VM in the saved plan. Leave unneeded cross-boundary NSG rules empty.
2. Retain the local Terraform state and lock file securely. Use a dedicated `d3` workspace. Create it once; select it on subsequent sessions. Do not confuse it with an existing D1/D2 state.
3. Run and review a saved plan. A saved plan is private, not a publishable evidence report. Expect seven VMs, no OpenStack data disk and no application/Kubernetes ports exposed to the internet.

```powershell
$D3Private = 'C:\research-private\eirvah\d3'
terraform -chdir=deploy/terraform/azure init -input=false -lockfile=readonly
# First session only: terraform -chdir=deploy/terraform/azure workspace new d3
terraform -chdir=deploy/terraform/azure workspace select d3
terraform -chdir=deploy/terraform/azure plan "-var-file=$D3Private\d3.tfvars" "-out=$D3Private\d3.tfplan"
terraform -chdir=deploy/terraform/azure show "$D3Private\d3.tfplan"
# After reviewing this exact plan and authorizing the pilot:
terraform -chdir=deploy/terraform/azure apply "$D3Private\d3.tfplan"
if ($LASTEXITCODE -ne 0) { throw 'Provisioning failed; retain state and inspect resources' }
$D3Inventory = terraform -chdir=deploy/terraform/azure output -json inventory
if ($LASTEXITCODE -ne 0) { throw 'Inventory export failed' }
$D3Inventory | Set-Content -Encoding utf8 "$D3Private\azure.json"
```

Stop after any failed native command; check `$LASTEXITCODE` before continuing to the next step. Start recording billable elapsed time when resources exist. Retain Terraform state, plan, inventory, subscription and actual SKUs privately. A successful apply establishes host creation only. The D3 plan must show seven Standard_D2s_v6 VMs in Sweden Central, 14 vCPU/56 GiB total, seven accelerated NICs, NVMe controllers and 64 GiB Premium LRS OS disks. Do not execute it as part of offline validation.

## Gate 3: prepare the Linux driver and install the two clusters

Use the reviewed driver tool recipe from Gate 0 first. Securely transfer the matching repository checkout and exported `azure.json` to the driver. Verify SSH host fingerprints through an independent trusted channel. Confirm the checkout revision before execution. No key copying or public application ingress is required.

The following blocks use **Bash on the Linux driver**, not Windows cmd/PowerShell. Use absolute private paths outside the checkout; these examples assume `/private/eirvah/d3` has already been created for the operator with private permissions.

```bash
set -euo pipefail
umask 077
export D3_PRIVATE=/private/eirvah/d3
# Run from the matching repository checkout.
sh deploy/bootstrap/setup-driver.sh install --prefix "$HOME/eirvah-driver" --revision "$(git rev-parse HEAD)" --execute
. "$HOME/eirvah-driver/environment.sh"
. "$EIRVAH_DRIVER_PREFIX/controller/bin/activate"
python scripts/infra_bootstrap.py render \
  --azure-output "$D3_PRIVATE/azure.json" \
  --output-dir "$D3_PRIVATE/bootstrap-001" --controller-on-driver
```

Set `kubeconfig_output_dir` in the generated private `bootstrap-vars.json` to `/private/eirvah/d3/kubeconfigs`. Preserve the exact D3 host inventory and protected-ingress setting. Do not set OpenStack disk/image options for D3.

First inspect each wrapper command without `--execute`. Linux Ansible syntax checks do not connect to hosts:

```bash
python scripts/infra_bootstrap.py run --inventory "$D3_PRIVATE/bootstrap-001/inventory.json" --vars-file "$D3_PRIVATE/bootstrap-001/bootstrap-vars.json" --stage connections
python scripts/infra_bootstrap.py run --inventory "$D3_PRIVATE/bootstrap-001/inventory.json" --vars-file "$D3_PRIVATE/bootstrap-001/bootstrap-vars.json" --stage k3s
python scripts/infra_bootstrap.py run --inventory "$D3_PRIVATE/bootstrap-001/inventory.json" --vars-file "$D3_PRIVATE/bootstrap-001/bootstrap-vars.json" --stage verify
python scripts/infra_bootstrap.py run --inventory "$D3_PRIVATE/bootstrap-001/inventory.json" --vars-file "$D3_PRIVATE/bootstrap-001/bootstrap-vars.json" --stage access
```

After authorization, execute those same four commands in that order with `--execute` appended, stopping on failure. `connections` installs the protected transport; `k3s` installs clusters; `verify` checks them; `access` exports private kubeconfigs. No OpenStack or guest-root stage is needed.

```bash
export KUBECONFIG="$D3_PRIVATE/kubeconfigs/edge.yaml:$D3_PRIVATE/kubeconfigs/cloud.yaml"
kubectl --context eirvah-d3-edge get nodes -o wide
kubectl --context eirvah-d3-cloud get nodes -o wide
kubectl --context eirvah-d3-edge top nodes
kubectl --context eirvah-d3-cloud top nodes
```

Require three Ready nodes per cluster, the pinned version, correct scenario/placement labels, control-plane taint, working DNS and metrics. Check host time synchronization and record usable clock uncertainty for distributed timing checks. Require current WireGuard handshakes and the declared route allowlist. Retain the host bootstrap provenance. These checks do not prove application conformance or HPA scaling.

## Gate 4: render and deploy the reviewed applications

Use the controller environment for scenario rendering. Keep the image catalogue, trust and generated manifests private; manifests contain Secrets. Use a fresh render directory and reuse the retained trust directory on retries.

```bash
python scripts/scenario_deployment.py plan --config config/deployments/azure/d3.json
python scripts/scenario_deployment.py render \
  --config config/deployments/azure/d3.json --images "$D3_PRIVATE/images.json" \
  --state-dir "$D3_PRIVATE/trust" --output-dir "$D3_PRIVATE/render-001"
# Future execution only, after reviewing the plan and all preceding gates:
python scripts/scenario_deployment.py apply \
  --config config/deployments/azure/d3.json --images "$D3_PRIVATE/images.json" \
  --state-dir "$D3_PRIVATE/trust" --execute
```

Verify all actual image digests, pod locations, rollout status, PVC bindings, collector health and gateway connections. Require the device writer and journals at edge and command validation/coordination in cloud. NATS remains local to each cluster; MQTT and command links use their declared protected routes. If apply partly succeeds, preserve state and journals, diagnose and rerun with the same trust. Do not rotate credentials or delete volumes merely to reset the test.

## Gate 5: bounded functional and measurement pilot

Run the bounded pilot with the matching checkout and locked runtime prepared above. Save the command line, profile and bindings. Use a new private output and an export destination outside the disposable VMs; the runner verifies copy hashes, while the operator verifies off-VM durability.

```bash
# Future execution only, after authorization and completed deployment gates:
# "$EIRVAH_DRIVER_PREFIX/runtime/bin/python" scripts/d3_pilot.py run --execute --driver-prefix "$EIRVAH_DRIVER_PREFIX" --state-dir "$D3_PRIVATE/trust" --output "$D3_PRIVATE/runs/pilot-001" --export-dir /mounted-external/eirvah/d3
```

The table below is the wider pilot-session checklist. The bounded runner covers the five controls, arrivals, automatic paths, TLS/freshness, replay/refusal, a finite capper-command workload and selected resource/clock/journal capture. Host/broker interruption campaigns, deployment restart tests and HPA experiments are not silently included in its verdict.

| Pilot check | Evidence and expected outcome |
| --- | --- |
| Deployment and transport | Seven expected VMs, two independent three-node clusters, intended worker placement, actual digests, current TLS verification and expected denied routes/credentials |
| Five controls | Warmer setpoint; conveyor stop/speed/start; filler close/open; capper speed/start/stop; valid bottle-specific rejection, with correlated results and native readback |
| Arrival model | Configured 0.25 m spacing; nominal 1.6 bottles/s at 0.4 m/s and 3.2 at 0.8 m/s; declare count-window tolerance before measurement; zero new arrivals after stop settles |
| Automatic paths | Both warmer recipe transitions, fresh observations, failed inspection to confirmed rejection, no unintended extra rejection |
| Selected E0 cases | Valid command, invalid command, exact replay, deliberate stale/expired work and selected broker/writer interruption; preserve expected unknown outcomes and all source/command identities |
| Persistence | Retained journals and ledger across selected application restart; no data deletion within a recovery case |
| Measurements | Offered versus achieved work, completed/refused/expired/unknown IDs, backlog, per-run latency, CPU/RAM, replicas, restarts, driver/transport overhead and clock evidence |
| Scaling mechanics | Fixed-replica sharing and deliberate HPA trigger/response with the reviewed Azure E1 profile; HPA changes pods, not VM count |
| Export and cleanup | Complete private evidence bundle copied off the driver, checksums verified and disposable resources removed |

Begin with a modest nominal workload. Increase offered load in bounded steps to identify useful rates and the actual bottleneck; monitor driver/WireGuard, brokers and collectors as well as application workers. Do not count delivered copies as unique work. Distinguish process-command latency from thermal settling and from synthetic processing-request latency.

The proposed main-study profile specifies 120 seconds warm-up, 600 seconds measurement and up to 180 seconds drain, followed by reset/readiness. Shorter diagnostic probes must be labelled as such. Pilot rate discovery is not part of the five formal paired blocks. Provisional targets include command p95 <= 1 second, valid completion >= 99%, offered-schedule achievement >= 98%, resource coverage >= 95% at five-second sampling and no relevant gap above 15 seconds. The bounded runner enforces its selected `d3-pilot.json` fields and separates functional, measurement and budget outcomes. It does not load every main-study acceptance/budget field; complete that integration before the formal campaign.

Keep the 45-second formal thermal criterion and the older 60-second local rehearsal limit explicitly separate. Three distinct source updates are required by the proposed formal criterion; repeated polls of one unchanged sample do not establish three updates. Missing distributed timing bounds remain unknown. A threshold miss can be a valid measured finding; missing identities, instrumentation or scope is an evidence/validity problem. Any unexpected invalid write or unintended duplicate effect stops the affected test for diagnosis.

## Gate 6: park, export, verify and destroy

1. Stop generators and park the conveyor through the authenticated command path. Allow only the recorded drain window; preserve unresolved work.
2. Save raw outcomes, trace/journal fences, device and writer ledger evidence, resource samples, logs, pod/host/image inventory, clock samples, profile/mappings and exceptions. Record the dirty diff if the implementation changed after the pinned revision.
3. Copy the evidence to a private durable location outside all seven disposable VMs. Separately back up Terraform state and the trust/credential material needed for recovery. Keep private keys/passwords out of shareable research reports.
4. Check file counts, hashes, expected measurement coverage and readability at the external destination. Export failure blocks destruction; it does not justify leaving VMs unattended without recording responsibility and elapsed cost.
5. Review and apply a saved destroy plan for the matching D3 workspace. D3 has no OpenStack guest root. Example future operator PowerShell:

```powershell
terraform -chdir=deploy/terraform/azure workspace select d3
terraform -chdir=deploy/terraform/azure plan -destroy "-var-file=$D3Private\d3.tfvars" "-out=$D3Private\destroy.tfplan"
terraform -chdir=deploy/terraform/azure show "$D3Private\destroy.tfplan"
# Only after verified external evidence export and review:
terraform -chdir=deploy/terraform/azure apply "$D3Private\destroy.tfplan"
if ($LASTEXITCODE -ne 0) { throw 'Cleanup incomplete; retain state and investigate' }
```

Check exit codes after each command, then inspect the specific research resources and billing for leftover VMs, disks, IPs, snapshots or storage. Do not bulk-delete unrelated resources or discard state to conceal an incomplete teardown. Deallocation stops VM compute billing only when actually deallocated; retained disks/IPs can still cost money.

## Pilot completion and next decision

The pilot is complete when the selected functional checks and accounting work, measurements can be interpreted, external evidence is verified, cleanup is confirmed, and actual elapsed time/cost are recorded. Review sizing, transport/driver overhead, rates, thresholds, repetitions and any failed/unknown cases before freezing the main protocol. Then run the planned D3 E0/E1/E2 campaign. D1/D2 OpenStack work and the bounded E3 trials remain later sessions.

Companions: [Azure deployment](azure-deployment.md), [installation automation](../../deploy/bootstrap/README.md), [Terraform](../../deploy/terraform/README.md), [schedule and budget](experiment-schedule-and-azure-budget-v3.md), and `config/experiments/acceptance-criteria-azure-v3.draft.json`.

## Local runner validation before the Azure pilot

The new runner completed an owned two-cluster kind rehearsal: functional and measurement checks passed, 30/30 generated commands completed, and the evidence copy verified. The descriptive p95 was 5.299 s, exceeding the selected 1 s draft budget. Preserve this distinction when reviewing the first Azure pilot; a valid run may miss a performance target. See the [local validation and retained limitations](d3-driver-and-pilot.md#local-implementation-validation). Real VM installation, subscription checks and the wider session checklist above are still required. Image publication and anonymous registry access are now complete; see the [publication record](ghcr-image-publication.md).


## 29 December pilot and automation follow-up

The attended Sweden Central pilot deployed the seven D2s_v6 VMs, exercised the two clusters and completed a successful second bounded run: 33 selected checks passed, 30/30 workload commands completed, descriptive p95 0.490 s from 30 observations, and 100% selected resource-sample coverage. The failed first run, repair history and final reports were retained privately. Evidence hashes were verified off the disposable VMs before teardown; the D3 and automatically created Network Watcher groups were then removed and an independent check found zero Azure resources. These are pilot results, not formal E0/E1/E2/E3 conclusions.

For the next session, use the integrated [selected-host VXLAN correction](../../deploy/bootstrap/README.md#selected-azure-vxlan-correction) and [node-derived NodePort policy](azure-deployment.md#nodeport-source-addresses-discovered-at-apply-time), rather than replaying the manual repairs. The bootstrap runs the selected correction before checking DNS/metrics, and application apply binds the gateway `/32` sources only after every cluster passes preflight. Keep the controller environment activated so `ansible-playbook` is on PATH.

The revised automation has only been checked locally since the pilot. Verify interface-recreation/reboot persistence and retain the resolved policies in the next separately authorized Azure session. No new deployment is authorized by this follow-up.

## Formal campaign orchestration

The [D3 campaign runner](azure-campaign-runner.md) adds bounded multi-case orchestration and independent acceptance evaluation. It does not convert the pilot into a formal experiment. Formal execution remains blocked until calibrated rates, a frozen profile, the full E0 requirement inventory and qualified Azure E1/E2 capture adapters are supplied. Offline planning and synthetic runner tests are available now; this addition does not authorize deployment.
