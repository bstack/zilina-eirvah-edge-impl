# Azure research infrastructure (D1-D3)

Status: resource definitions implemented and tested with mocked providers. **No Azure/OpenStack resources have been deployed or live-planned.** This is the Terraform infrastructure stage. Separate [OpenStack/k3s installation automation](../bootstrap/README.md) is now implemented and offline-validated; live installation and application deployment remain pending.

## What is included

- `azure/`: scenario-selected Linux VMs, disks, public IPs, separate role subnets, NSGs, fixed private addresses, basic cloud-init and an inventory output.
- `openstack/`: the three private Kubernetes guest VM definitions, their flavors, keypair, network, router, security rules and lab floating addresses. Use only after real OpenStack is installed and its external networking works.
- Providers are pinned and checksum lock files are committed. Terraform 1.7+ is required for mocked tests; validation here used Terraform 1.15.8 on Windows.
- No VM passwords, private keys, cluster tokens or cloud credentials are generated or committed.

The previous kind clusters, manifests, running services and experiment profiles are unchanged.

## Scenario selection

| Scenario | Azure-billed VMs | OpenStack guests inside parent | Azure vCPU, reduced workers |
| --- | --- | --- | --- |
| D1 private + edge | Edge control + 2 workers; OpenStack parent; driver = **5** | Private control + 2 workers = **3** | **16** |
| D2 hybrid + edge | Edge 3; public 3; OpenStack parent; driver = **8** | **3** | **22** |
| D3 public + edge | Edge 3; public 3; driver = **7** | **0** | **14** |

D3 defaults to **Sweden Central with five Standard_D2s_v6 hosts (2 vCPU/8 GiB) and two Standard_D4s_v6 cloud workers (4 vCPU/16 GiB)**. The edge cluster retains 6 vCPU/24 GiB; the cloud cluster has 10 vCPU/40 GiB; the separate driver retains 2 vCPU/8 GiB. D3 totals are 18 vCPU/72 GiB, seven 64 GiB Premium LRS OS disks and seven Standard IPv4 addresses. All seven DSv6 NICs enable accelerated networking and VMs select NVMe; the recorded Gen2 Ubuntu image supports both. See the [E1 capacity addendum](../../docs/experiments/e1-worker-capacity.md).

D1/D2 retain the earlier, separately proposed North Europe allocation: F2s_v2 controls/driver, D2s_v5 workers and an E8s_v5 OpenStack host with a 512 GiB data disk. Their private guests remain one 2-vCPU/4-GiB control and two 2-vCPU/8-GiB workers inside the parent. D1/D2 totals remain 16 vCPU/88 GiB and 22 vCPU/108 GiB, including the parent rather than counting its guests again. Their exact SKU eligibility, region and costs need a separate revision; this D3 update does not establish D1/D2 deployment readiness.

These defaults are proposed resources, not measured minimum requirements. Before main collection, pilot the complete baseline and confirm memory headroom, stable brokers/monitoring, a driver that sustains the workload, and usable capacity for 1-versus-3 replicas and HPA. Identify the measured service as the bottleneck rather than an unrelated broker, driver or monitoring limit. Match resources within comparisons, preserve predeclared acceptance criteria, and record any sizing/profile revision before collecting main results. D4s_v5 remains an explicit override; private worker inputs remain independent. Recalculate cost estimates for the selected sizes before deployment.

## Network and security boundary

All Azure roles share one research VNet with separate subnets:

| Role | CIDR |
| --- | --- |
| Edge | 10.80.10.0/24 |
| Public cloud | 10.80.20.0/24 |
| OpenStack parent | 10.80.30.0/24 |
| Driver / management | 10.80.40.0/24 |
| Nested private guests | 10.92.0.0/24, inside OpenStack |

Each Azure VM has a Standard public IP for **explicit outbound connectivity**. Those IPs incur charges, but no managed NAT Gateway/Bastion/load balancer is added. Subnet default outbound access is disabled. Only the driver accepts internet SSH, restricted to the operator's supplied IPv4 `/32`; use SSH ProxyJump to reach other hosts through the driver. Other public IPs do not permit unsolicited ingress. The optional `enable_protected_overlay` setting permits selected-peer UDP 51820 on the driver only; no application ports become publicly reachable. NSGs permit intra-group traffic and driver SSH, then explicitly deny other inbound traffic, including Azure's default VNet allowance.

`cross_boundary_rules` permits only selected source/destination subnets and ports. It defaults to empty: **broker, Kubernetes API, dashboard and experiment connections across groups do not work until their routes are explicitly selected**. For example, the test fixture uses TCP 5671 as one scoped link; it does not establish RabbitMQ TLS, credentials, forwarding or a complete broker design. NSGs are network filtering, not transport encryption or approval authentication. Driver API/metrics access also needs explicit rules or SSH tunnels. Do not expose 6443/3000/9090 or broker ports to the internet to bypass this design.

OpenStack lab floating IPs are not Azure public IPs and are not automatically reachable from the driver. Configure and verify nested NAT/routing or an authenticated overlay, the observed management source address, DNS and return paths during bootstrap. The parent NIC enables forwarding, but that alone does not configure routes, NAT, tunnels, guest bridges or Azure route tables. Do not assume Azure bridges nested guest MAC addresses. Network CIDRs are fixed for this isolated fixture; do not peer independent scenario VNets or existing overlapping networks without redesign.

## Before any real deployment

1. Use the **personal** research subscription. For D3, confirm remaining credit/expiry, Sweden Central D2s_v6/D4s_v6 eligibility, at least 18 DSv6-family and 18 regional vCPU, and seven Standard IPv4 addresses. The 29 December preflight covered the old 14-vCPU/D2s_v6 allocation only; the larger worker selection needs a new check and does not reserve capacity. D1/D2 still need separate verification of their historical North Europe VM choices, including the OpenStack host. Do not silently upgrade the subscription or change SKUs.
2. Verify required resource providers `Microsoft.Compute` and `Microsoft.Network` are registered. The provider uses `resource_provider_registrations = "none"` to avoid registering services automatically.
3. For D3, the verified exact Gen2 image is `Canonical:ubuntu-24_04-lts:server:24.04.202612220` in Sweden Central. Recheck it and use the same image within comparisons. D1/D2 image/host compatibility remains a separate check. `latest` is rejected. Check that this image and the eventual pinned OpenStack installer release are compatible.
4. Create/select an RSA SSH key of at least 2048 bits. Supply only its public text. Keep the private key outside the repository; use SSH agent/ProxyJump rather than copying the private key to the driver.
5. For D1/D2, verify the selected OpenStack host's nested virtualization/KVM with an actual guest boot and supported host security settings. This host template deliberately disables vTPM/Secure Boot. If KVM is unavailable, stop rather than silently switching to software emulation.
6. Set explicit session time/cost limits and export locations. This implementation has **no budget alert, watchdog, automatic shutdown or hard spending cap**. Public IP, disk, traffic and retained storage charges must be included in the pilot update to the budget. A stopped-but-allocated VM still bills compute; destroyed disks cannot recover journals.

Read-only commands to run later, after selecting your account (not executed during implementation):

```powershell
az account show --query '{subscription:id,name:name}'
az vm list-usage --location swedencentral --output table
az vm list-skus --location swedencentral --resource-type virtualMachines --all --output table
az provider show --namespace Microsoft.Compute --query registrationState
az provider show --namespace Microsoft.Network --query registrationState
az vm image list --location swedencentral --publisher Canonical --offer ubuntu-24_04-lts --sku server --all --query '[].version' --output tsv
```

Do not run `az login`/`az account set` against an unrelated work subscription by accident. Both the CLI selection and the explicit Terraform `subscription_id` must be the personal account when eventually deployed.

## Offline validation (safe now)

From the repository root:

```powershell
terraform -chdir=deploy/terraform/azure init -backend=false -input=false
terraform -chdir=deploy/terraform/azure fmt -check -recursive
terraform -chdir=deploy/terraform/azure validate
terraform -chdir=deploy/terraform/azure test

terraform -chdir=deploy/terraform/openstack init -backend=false -input=false
terraform -chdir=deploy/terraform/openstack fmt -check -recursive
terraform -chdir=deploy/terraform/openstack validate
terraform -chdir=deploy/terraform/openstack test
```

Initialization downloads providers only. All supplied tests use mock providers and `command = plan`, so no cloud credentials, live resource refresh, provisioning or deletion is exercised. Tests verify D1/D2/D3 composition, reduced worker defaults, selected E8s_v5 OpenStack host, DSv6 NVMe/accelerated networking, D3 region selection, independent public-worker override, explicit outbound, default-deny ingress, selected links, pinned image, key authentication and invalid input rejection. They do not establish Azure quota, actual networking, bootstrap success, cost or destroy behaviour against real resources.

## Future create workflow - DO NOT execute until deployment is approved

Keep one Terraform workspace per scenario in **each root**. Never change `scenario` in an existing scenario's workspace. Workspaces keep state separate, not concurrent spending limits. Run one scenario at a time; D2 already includes all three environments.

Example future D3 preparation, using a personal input file outside Git:

```powershell
$azureRoot = 'deploy/terraform/azure'
$inputs = 'C:/research-private/eirvah/d3.tfvars'
# First copy azure/examples/d3.tfvars.example to $inputs and fill every placeholder.
terraform "-chdir=$azureRoot" init -input=false
if ($LASTEXITCODE -ne 0) { throw 'Terraform init failed' }
terraform "-chdir=$azureRoot" workspace select -or-create d3
if ($LASTEXITCODE -ne 0) { throw 'Workspace selection failed' }
terraform "-chdir=$azureRoot" plan "-var-file=$inputs" -out=session.tfplan
if ($LASTEXITCODE -ne 0) { throw 'Plan failed' }
terraform "-chdir=$azureRoot" show session.tfplan
# Review subscription, region, counts, network access and all proposed changes first.
# terraform "-chdir=$azureRoot" apply session.tfplan
```

Use matching `d1`/`d2` examples and workspaces for the other scenarios. Keep state and saved plans protected and backed up outside the disposable resource group. The initial local backend is deliberate: it does not create an always-on storage account or require cloud credentials just to validate. For shared/CI use, migrate to a separately managed protected backend before concurrent operations. State/plan/tfvars files and `.terraform` are ignored; `.terraform.lock.hcl` remains tracked. Ignoring files does not encrypt them.

For D1/D2, subsequent stages are:

1. Wait for cloud-init; inspect the driver/host inventory with `terraform output -json inventory`.
2. Bootstrap the pinned OpenStack release on the dedicated parent. Use the separate [installation playbooks](../bootstrap/README.md) for guarded Kolla installation, data-disk preparation and host-local external networking. These have not been executed against live hosts. The 512 GiB disk is attached but never automatically formatted, avoiding destructive guesses about storage layout.
3. Prepare a versioned guest image, external lab network/pool, reachable DNS and protected guest routes. Obtain the authenticated research project UUID. Private flavor creation/access needs OpenStack administrator permission in this self-managed lab.
4. Authenticate to that OpenStack using `OS_*`/external `clouds.yaml`; do not disable certificate validation. Copy `openstack/private.tfvars.example` to a private path and supply the matching project/image/network values. Initialize that root and select the same scenario workspace; plan/review/apply separately. The provider must be configured from the working OpenStack API, not a guessed endpoint during Azure creation.
5. Install pinned k3s using a separate Ansible/bootstrap stage, then deploy EirVah using scenario-specific Kustomize and explicit protected routes. The separate bootstrap stage now automates k3s installation and node/metrics checks; separate scenario application/protected-connection automation is now implemented and offline-validated; live validation remains pending. Existing split manifests are a starting point, not an implemented D1/D2/D3 placement system.
6. Verify cluster/node inventory, routing, command security, journal persistence and capture completeness before experimental runs.

Do not represent a successful Terraform apply or mock test as an E0/E1/E2/E3 result.

## Future teardown - evidence first, guests before parent

After stopping workloads, export journals, retained evidence, resource/image inventory and checksums outside the disposable stack. Confirm export is complete before destruction. Retain persistent state throughout recovery tests; teardown between complete sessions is not a substitute for durable recovery inside a test.

For D1/D2: destroy the **OpenStack guest root first**, while its API is still reachable. Select the matching workspace and use the same private variable file. Only then destroy the Azure root. D3 has no guest-root operation.

```powershell
# Example only: complete these after evidence export and review.
# terraform -chdir=deploy/terraform/openstack workspace select d1
# terraform -chdir=deploy/terraform/openstack plan -destroy -var-file=C:/research-private/eirvah/private-d1.tfvars -out=destroy.tfplan
# terraform -chdir=deploy/terraform/openstack show destroy.tfplan
# terraform -chdir=deploy/terraform/openstack apply destroy.tfplan
# Stop if any command fails; do not proceed to parent deletion on an export/guest failure.

# terraform -chdir=deploy/terraform/azure workspace select d1
# terraform -chdir=deploy/terraform/azure plan -destroy -var-file=C:/research-private/eirvah/d1.tfvars -out=destroy.tfplan
# terraform -chdir=deploy/terraform/azure show destroy.tfplan
# terraform -chdir=deploy/terraform/azure apply destroy.tfplan
```

Terraform owns all Azure VM OS disks, the additional OpenStack disk and every public IP in this fixture. The resource-group deletion guard rejects removal when unknown resources remain. Do not bypass it by bulk-deleting the group: investigate, retain required evidence, then remove only approved resources. Review resource inventory and actual billing afterwards for remaining allocations. Never delete Terraform state to make a failed destroy look complete.

## References

- [Azure default outbound behaviour](https://learn.microsoft.com/en-us/azure/virtual-network/ip-services/default-outbound-access)
- [Azure Dsv5 and nested virtualization](https://learn.microsoft.com/en-us/azure/virtual-machines/sizes/general-purpose/dsv5-series)
- [Azure Linux VM provider documentation](https://registry.terraform.io/providers/hashicorp/azurerm/4.54.0/docs/resources/linux_virtual_machine)
- [OpenStack guest provider documentation](https://registry.terraform.io/providers/terraform-provider-openstack/openstack/3.0.0/docs/resources/compute_instance_v2)
- [Terraform mock-provider testing](https://developer.hashicorp.com/terraform/language/tests/mocking)

Protected overlay and application workflow: [D1-D3 deployment automation](../../docs/experiments/azure-deployment.md). The new Terraform examples opt into selected-peer WireGuard ingress; the variable itself defaults false. No live plan or deployment has been run.

## Calculated execution schedule and cost

See [schedule and Azure budget v3](../../docs/experiments/experiment-schedule-and-azure-budget-v3.md) and its planning JSON for the 65 E1 runs, proposed 20 E2 runs, nine E3 trials, setup allowances and the revised D3 prices. D1/D2 retain historical unverified quotes. This is a plan, not an implemented cloud scheduler. E8s_v5 is provisional until host/KVM and subscription preflight pass.
