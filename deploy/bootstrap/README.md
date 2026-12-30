# OpenStack and k3s installation automation

Status: D3 host installation, protected connections and application deployment were exercised in the attended Azure pilot on 29 December 2026, followed by verified export and teardown. The host/network automation changes below have been tested offline after that pilot and have not been redeployed. D1/D2 OpenStack installation remains outside that live validation.

## What the stages do

| Stage | Targets | Action when explicitly executed later |
| --- | --- | --- |
| `render` | Local files only | Convert Terraform inventory outputs into Ansible inventory and installation variables. |
| `openstack` | The D1/D2 OpenStack parent only | Check host ownership, Ubuntu/CPU/RAM/KVM; prepare the selected data disk; create host-local lab networks; install pinned Kolla; configure TLS; deploy OpenStack; initialize its external pool and record provenance. |
| `image` | The same parent | Download a separately chosen Ubuntu 24.04 qcow2 image with an explicit SHA-256, import it, verify metadata and export nonsecret private-VM input values. |
| `k3s` | The selected edge/public/private VMs | Install the same checksum-verified k3s binary, configure independent clusters, preserve join tokens and verify nodes plus metrics. |
| `verify` | Cluster control planes | Recheck host ownership, exact node membership, version, readiness, DNS and metrics; no installation. |

D1 creates edge/private clusters, D2 all three, D3 edge/public. Render D1/D2 once before OpenStack installation, then **render again into a fresh directory after the private guests exist**. The wrapper refuses a D1/D2 k3s run without the private cluster inventory. The driver remains outside Kubernetes. The new optional `connections` stage configures it as the protected-network hub; use `--controller-on-driver` only when executing the controller on that owned VM.

Separate [D1-D3 application and protected-connection automation](../../docs/experiments/azure-deployment.md) is now implemented and offline-validated. D3 was exercised in the Azure pilot; the revised automation still requires its next live check. It does not run Terraform apply or destroy. Existing local kind clusters and application settings remain unchanged.

Cloud-init must finish with status `done` and no errors. The preflight policy accepts exit code 2 only for the exact recorded Azure IMDS reprovision-data 404 warning, refusing any unfamiliar warning or error, including stage errors. Accepted status and warnings are retained at `/var/lib/eirvah-bootstrap/cloud-init.json` with root-only permissions. See the [startup check review](../../docs/experiments/d3-startup-checks.md) for the offline tests.

## Pins and reproducibility

`versions.json` records the selected k3s version and upstream release SHA-256, Kolla/Python-client/Ansible versions, OpenStack release and an exact Kolla collection commit. The controller and Kolla use separate Python environments; application dependencies are unchanged. Ansible is GPLv3, Jinja is BSD-licensed and the selected OpenStack components use open-source licences.

The controller requires Linux and Python 3.12+. Native Windows supports inventory rendering and offline validation, not Ansible execution. Use a separate Linux controller/WSL installation for a future run. The available Docker Desktop WSL distribution is not an Ubuntu controller.

The Kolla container release tag is fixed, but it is not an immutable digest lock for every service image. Installation captures actual image identities and `pip freeze`; collection dependencies can also resolve additional versions. Freeze/retain those artefacts and the actual container digests before main experimental collection. These initial pins are installation candidates, not a claim that the combination has already passed a live pilot.

## OpenStack on a single Azure NIC

The Azure management NIC is never bridged, stripped of its address or repurposed as Neutron's external interface. This all-in-one lab uses:

- The existing Azure NIC for SSH and outbound internet.
- An owned dummy management interface `eirvah-mgmt`, 10.89.0.2/24, with Kolla's internal VIP 10.89.0.3. The OpenStack API uses a generated internal CA and TLS. API endpoints stay host-local until a protected route is configured.
- An owned veth pair: `eirvah-ext` is Neutron's unnumbered external interface, while its peer `eirvah-gw` has 10.90.0.1/24.
- A flat Neutron external network on `physnet1`, with lab floating addresses 10.90.0.100-199.
- Scoped host NAT for 10.90.0.0/24 through the Azure NIC. The script adds owned rules; it never flushes the firewall or adds a blanket inbound allow.

OpenStack private guests remain on Terraform's 10.92.0.0/24 network. The host can reach their lab floating addresses. The controller reaches them over SSH through **driver -> OpenStack parent -> guest**, with host-key verification enabled and no private-key copying. Other application traffic and multi-endpoint OpenStack API access from external tools still need the subsequent protected-connectivity stage. NAT alone does not provide those routes.

The network helper is a persistent systemd service. This topology is an Azure-hosted single-node lab, not a production private cloud or independent-provider test. KVM is mandatory: the preflight uses the real `/dev/kvm` API and refuses software emulation. A successfully installed OpenStack API is still not proof of guest boot; the provenance record explicitly leaves `guest_boot_verified` false until guests are created and checked.

## Disk and credential handling

The OpenStack role accepts only the attached data disk `/dev/disk/azure/scsi1/lun0`, approximately 512 GiB. It refuses existing filesystems/partitions, mounted disks, conflicting mount configuration and nonempty Docker data. A fresh blank disk requires `openstack_format_blank_disk: true` in the private installation variables. This is intentionally false after rendering. Subsequent runs reuse the recorded filesystem UUID and refuse a different disk. The data disk mounts at `/var/lib/docker`, covering Kolla container data and the image cache; no Cinder service is installed.

Host packages and data are changed only after explicit execution. No automatic uninstall or ledger reset is provided. Kubernetes configuration, node tokens, kubeconfig and OpenStack credentials are root-only. The server generates and retains its token; agents receive the correct server's token through no-log tasks. Kolla fills missing credentials without replacing an existing password file, and certificate generation skips the existing internal certificate. The automation never disables TLS verification or SSH host-key checking.

The renderer refuses overwriting existing inputs. Store generated files under ignored `results/` or an external private directory. Protect and export OpenStack credentials/CA material and Terraform state outside the disposable host before destruction. Administrative credentials must not be copied into a research evidence report.

## Future workflow - no deployment authorized yet

### 1. Prepare a controller later

On Linux, explicitly prepare an isolated environment:

```sh
# Installs local Python tools only; does not connect to any host.
sh deploy/bootstrap/setup-controller.sh /path/outside/repo/eirvah-controller
. /path/outside/repo/eirvah-controller/bin/activate
```

Have SSH public-key access and verify host-key fingerprints against the Azure/guest console or another trusted channel. ProxyJump uses the controller's key; do not copy private keys to the driver or OpenStack parent.

### 2. Capture Terraform outputs after the separately approved infrastructure creation

From the repository root, an example PowerShell export is:

```powershell
New-Item -ItemType Directory -Force results/bootstrap-d3 | Out-Null
terraform -chdir=deploy/terraform/azure output -json inventory > results/bootstrap-d3/azure.json
python scripts/infra_bootstrap.py render --azure-output results/bootstrap-d3/azure.json --output-dir results/bootstrap-d3/inputs
python scripts/infra_bootstrap.py run --inventory results/bootstrap-d3/inputs/inventory.json --vars-file results/bootstrap-d3/inputs/bootstrap-vars.json --stage k3s
```

The last command **prints its invocation and does not execute**. Export only `output -json inventory`, not full Terraform state or output containing credentials. The renderer accepts UTF-8 and PowerShell UTF-16 exports.

A future Linux invocation adds `--execute` only after review/approval. That flag is also required for remote verification because it opens SSH connections. Direct playbook execution is blocked unless `bootstrap_execute=true` is explicitly supplied. Check mode is rejected; it cannot establish installation or readiness.

### 3. For D1/D2 install OpenStack before creating private guests

Render from the matching Azure output and inspect `bootstrap-vars.json`. Verify the discovered Azure NIC name; the default `eth0` must match the host. Review the data disk and set `openstack_format_blank_disk` true only for the fresh disposable parent. Then, on the future controller:

```sh
# Prints only; add --execute later when deployment is authorized.
python scripts/infra_bootstrap.py run --inventory /private/d1/inventory.json --vars-file /private/d1/bootstrap-vars.json --stage openstack
```

After installation, choose a dated/versioned Ubuntu 24.04 amd64 qcow2 image. Set `guest_image_url` and `guest_image_sha256` from its published checksum; `/current/` URLs are rejected. The `image` stage verifies the SHA-256 before importing it. It does not guess an image or disable verification.

```sh
# Prints only.
python scripts/infra_bootstrap.py run --inventory /private/d1/inventory.json --vars-file /private/d1/bootstrap-vars.json --stage image
```

The parent stores external-network details and nonsecret image/project IDs in `/var/lib/eirvah-bootstrap/`. The private Terraform values also use the observed parent-to-floating-IP source 10.90.0.1/32 and a public DNS resolver; review DNS against the final network policy. Add the SSH public key and prefix before applying the guest root. Authenticate to the host-local OpenStack API from the parent, or establish the separately protected API route; do not expect those endpoints to be reachable from the Windows machine yet. Never destroy the parent before exporting private guest Terraform state.

Use the existing separate Terraform root to create the private guests after the API/image are ready. Capture its `output -json inventory`, then regenerate the Ansible inventory:

```sh
python scripts/infra_bootstrap.py render --azure-output /private/d1/azure.json --private-output /private/d1/private.json --output-dir /private/d1/full-inputs
# Again prints only; a later --execute installs all required k3s clusters.
python scripts/infra_bootstrap.py run --inventory /private/d1/full-inputs/inventory.json --vars-file /private/d1/full-inputs/bootstrap-vars.json --stage k3s
```

The private Ubuntu cloud-image SSH user is `ubuntu`; direct Azure VMs use Terraform's configured username. No Kubernetes token is placed in Terraform state.

### 4. Verify before deploying workloads

Each cluster has one tainted control plane and two workers. Default ingress/ServiceLB are disabled; DNS, local-path storage and metrics-server remain. Distinct cluster/service CIDRs avoid collisions:

| Cluster | Pods | Services |
| --- | --- | --- |
| Edge | 10.100.0.0/16 | 10.101.0.0/16 |
| Public | 10.102.0.0/16 | 10.103.0.0/16 |
| Private | 10.104.0.0/16 | 10.105.0.0/16 |

Verification requires exactly the expected three node names, Ready status, the pinned kubelet version, available DNS/metrics deployments and live node metrics. Metrics availability is a prerequisite for HPA; it does not prove that the E1 application scaling policy works. Re-running `verify` saves nonsecret node/version/metrics evidence under `/var/lib/eirvah-bootstrap/` on each server. No kubeconfig/token is exported by default; use an approved SSH tunnel or protected API route later, keeping certificate verification enabled.

Next stages remain protected cross-boundary routes, EirVah scenario placements, persistence/capture validation, and the Azure pilot. The live pilot must verify KVM guest boot, NAT and DNS, reboot persistence, certificate trust, node readiness, metrics, journal persistence, CPU/RAM capacity and actual spend. Terraform teardown stays guests-first, parent-last, after evidence export.

## Offline validation performed here

The tests exercise scenario inventories, SSH hops, role/address mismatches, private/public separation, refusal to overwrite inputs, explicit execution guards, template rendering, KVM/TLS settings and credential/CA preservation. Validation dependencies are isolated from the application environment:

```powershell
uv venv results/bootstrap-validation/.venv --python 3.12
uv pip install --python results/bootstrap-validation/.venv/Scripts/python.exe -r deploy/bootstrap/requirements-validation.txt
results/bootstrap-validation/.venv/Scripts/python.exe -m pytest -c deploy/bootstrap/pytest.ini deploy/bootstrap/tests/test_bootstrap.py -q
```

All Ansible YAML and rendered templates are parsed, and shell scripts are checked with `bash -n`. The later [D3 offline audit](../../docs/experiments/d3-offline-readiness.md) ran Ansible Core 2.20.12 syntax checks for `connections`, `k3s`, `verify` and `access` successfully in an isolated Linux container with networking disabled. This does not establish target-host installation. D1/D2 OpenStack and image playbook syntax remains outside that D3 check. Recheck the relevant playbooks with the final private inventory/variables on the future controller before execution:

```sh
cd deploy/bootstrap
ansible-playbook --syntax-check -i /private/inventory.json k3s.yml --extra-vars @/private/bootstrap-vars.json
ansible-playbook --syntax-check -i /private/inventory.json openstack.yml --extra-vars @/private/bootstrap-vars.json
ansible-playbook --syntax-check -i /private/inventory.json image.yml --extra-vars @/private/bootstrap-vars.json
```

The offline checks are not experimental conformance results or proof of deployability.

## Upstream references

- [Kolla 2026.2 deployment/evaluation guide](https://docs.openstack.org/kolla-ansible/2026.2/user/quickstart)
- [Released Kolla package](https://pypi.org/project/kolla-ansible/23.0.0/)
- [K3s configuration](https://docs.k3s.io/installation/configuration)
- [K3s requirements and networking](https://docs.k3s.io/installation/requirements)

## Protected connections and API contexts

The `connections` stage installs the selected WireGuard hub/spokes and pre-DNAT flow allowlist; `access` exports private kubeconfigs with the protected API endpoints. Both require explicit execution, and connections requires the Terraform protected-ingress inventory flag. See the [complete staged workflow](../../docs/experiments/azure-deployment.md). Regenerate inputs for private guests and select an explicit private Linux kubeconfig output directory before running access. Neither stage was executed here.


## Dedicated D3 experiment driver

[Driver setup and bounded pilot](../../docs/experiments/d3-driver-and-pilot.md) adds `setup-driver.sh`, which defaults to planning and requires explicit installation on the owned D3 Ubuntu driver. It installs the missing driver tools and keeps controller and experiment environments separate. It does not provision infrastructure, install a Kubernetes server or replace the staged cluster bootstrap above.


## Selected Azure VXLAN correction

The DSv6 pilot exposed cross-node broker timeouts that cleared after disabling `tx-checksum-ip-generic` on `flannel.1`. Azure accelerated networking stayed enabled. Inventory rendering now selects `k3s_disable_vxlan_tx_checksum_offload: true` only for direct Azure cluster nodes whose exported size is `Standard_D2s_v6` or `Standard_D4s_v6`. Other sizes, the driver, OpenStack parent and nested guests are not selected automatically.

The `k3s_network` role runs after all workers join and before cluster verification. It installs ethtool, saves an owned udev rule for `flannel.1` creation/recreation, reloads the device rules and corrects an already-present interface only when necessary. It verifies both the live setting and the persistent rule and records nonsecret settings in `/var/lib/eirvah-bootstrap/vxlan-offload.json`. The separate `verify` stage reads and checks those settings without repairing them. Physical NICs and `eirvah0` are not modified.

Use a fresh disposable fixture when changing the selected hardware profile or disabling this correction; the installer does not guess the original offload setting or implement an in-place hardware migration. Persistence through a real VM reboot remains a check for the next authorized pilot. Local tests cover selection, rule scope, installation order and read-only verification; Linux Ansible syntax checks do not prove a reboot.
