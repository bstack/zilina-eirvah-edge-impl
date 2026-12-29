# D1-D3 protected connections and application deployment

Status: an attended D3 Azure pilot completed on 29 December 2026, with a successful second bounded run after deployment repairs. Evidence was exported and verified and all resources were removed. The confirmed repairs are now represented in the local automation; this revised automation has not been redeployed. D1/D2 and the formal comparative campaign remain separate validation. The immutable [GHCR image catalogue](ghcr-image-publication.md) is unchanged.


## Selected realization

This is one experimental realization supported by the framework, not a requirement that every UNS deployment use all these products. Existing local kind fixtures are unchanged.

| Placement | D1 private + edge | D2 hybrid + edge | D3 public + edge |
| --- | --- | --- | --- |
| Edge | Simulated plant, adapters, integration, local NATS/MQTT/RabbitMQ, process decisions, native writer, local metrics | Same | Same |
| Private/OpenStack | Command ingress, validator, coordinator, broker-link, local NATS, remote RabbitMQ/MQTT, central Prometheus/Grafana | Same command services and private MQTT, local full metrics; only permitted exports leave | Absent |
| Public cloud | Absent | MQTT receives the named synthetic signal subset; central Prometheus receives aggregate resource metrics; Grafana | All remote command services/brokers and central monitoring |

NATS stays local to the edge and command-authority clusters. Cross-cluster commands and outcomes reuse the existing RabbitMQ link, preserving signed ingress, approval identity, deadlines and final native-write checks. There is no cross-cluster NATS port or new native-device write path. MQTT uses one-way outbound bridges with explicit filters, persistent sessions and bounded queues. The native writer and device/consumer journals remain at edge.

Profiles are `config/deployments/azure/d1.json`, `d2.json`, `d3.json`. Dedicated context/namespace names are fixed to `eirvah-dN-zone` to avoid touching an unrelated cluster or original plant. D2's `public_exports_approved` defaults false: review the synthetic public topic and aggregate metric policy before a later explicit apply. It is not approval to export arbitrary production data.

## Protected network

The existing driver acts as a WireGuard hub; every Kubernetes VM and the OpenStack parent is a peer. Installing on every node lets pods scheduled on either worker reach the protected endpoints without assuming an Azure route through a control-plane VM. Spokes initiate connections to the driver, including private guests behind nested NAT. PersistentKeepalive is 25 seconds; the interface MTU is 1380.

| Role | Protected address |
| --- | --- |
| Driver | 10.200.0.1 |
| Edge control / workers | 10.200.0.10 / .11 / .12 |
| Public control / workers | 10.200.0.20 / .21 / .22 |
| Private control / workers | 10.200.0.30 / .31 / .32 |
| OpenStack parent | 10.200.0.40; advertises the host-local 10.89/24 and 10.90/24 lab networks |

Terraform's `enable_protected_overlay` is false by default and true in the new scenario example files. It opens only driver UDP 51820 from selected Azure peer public/private IPs. Private guest traffic is NATed through the OpenStack parent. No broker, Kubernetes API, Prometheus or Grafana port is opened to the public internet. The connection playbook refuses installation without the corresponding Terraform inventory flag.

The host firewall checks inner WireGuard traffic **before kube-proxy translates NodePorts**. It allows only the declared source/destination/port tuples; rule replacement uses a temporary drop guard so it fails closed. It does not flush unrelated firewall chains. Peer public keys bind the accepted source IPs; existing private keys are reused. The playbook records handshakes, tool/kernel versions and public identities, never `wg show ... dump` or private keys.

| Traffic | Protected destination |
| --- | --- |
| Edge broker-link -> command authority | AMQPS NodePort 30671 |
| MQTT outbound bridge -> selected remote broker | MQTT/TLS NodePort 30883 |
| Local metrics collector -> central receiver | HTTP remote-write NodePort 30909, encrypted/authenticated by WireGuard |
| Trusted controller -> Kubernetes | HTTPS 6443, certificate SAN includes the protected control-plane address |
| Trusted controller -> monitoring | Prometheus 30909; Grafana 30300, within WireGuard |
| Trusted controller -> OpenStack API | TLS endpoints at 10.89.0.3: 5000/9292/9696/8774/8778 |

Broker clients additionally validate the server CA/endpoint and authenticate with scoped random credentials. The RabbitMQ TLS listener uses password authentication, not mutual client certificates. There is no `bridge_insecure true` or TLS verification bypass. Plaintext NATS, AMQP and MQTT listeners remain **inside the controlled cluster namespace**, which is an explicit trust assumption. The namespaces have ingress NetworkPolicies; this is not a production zero-trust certification or an independent-provider deployment.

The hub is also a shared dataplane resource: monitor its CPU/network in the pilot. If it limits E1 traffic, resize or redesign the transport before freezing the study; do not attribute hub saturation to application scaling. Keep the same transport and instrumentation across paired comparisons.

## Monitoring and evidence

Every cluster has its own persistent Prometheus collector, namespace service scraping, broker/exporter scraping where present, kube-state-metrics and API-server-proxied cAdvisor collection. Node/cAdvisor read permissions are scoped by a dedicated named ClusterRole in this otherwise dedicated study cluster. Remote write has bounded queues; central Prometheus explicitly enables its receiver.

D1/D3 forward the selected local metrics to their central backend. D2 forwards **only two recording-rule aggregates**: CPU rate and working-set memory, summed by container. Public labels are limited to metric name, container, placement and scenario; raw pod/asset IDs, namespace/IP labels, command payloads, journals and detailed private traces are not exported. The private collector retains full local measurements for protected collection. Public Grafana will therefore not show every private process measurement; that is intentional. The public MQTT bridge exports only the explicitly named synthetic signal.

Metrics retention is initially 24 hours with a 5 GiB PVC per cluster. Broker/consumer/writer PVCs are retained by the existing manifests. These are pilot allocations, not validated retention/capacity guarantees. Kubernetes local-path volumes are tied to nodes and do not provide cross-node storage HA. Record and test restart/host-loss behaviour separately. Dashboards, rollout readiness and aggregate exports do not replace experimental evidence or complete conformance captures.

## Images and controller tools

Every application, broker and monitoring image must use a registry reference **with a sha256 digest**. `deploy/k3s/azure-images.example.json` intentionally contains placeholders; no image digest is invented. The first experimental image has now been built using `deploy/study-application.Dockerfile`, an explicit Python 3.12 base digest and the existing `uv.lock`, then published to GHCR. See the [publication record and actual catalogue location](ghcr-image-publication.md). For later revisions, use the manual pinned-source workflow. Public registry images need no pull secret; a private registry needs separately provisioned pull credentials before use.

Example future build (do not run until publishing is authorized):

```sh
# docker build --build-arg PYTHON_BASE_IMAGE=python@sha256:REVIEWED_BASE_DIGEST -f deploy/study-application.Dockerfile -t YOUR_REGISTRY/eirvah:REVISION .
# docker push YOUR_REGISTRY/eirvah:REVISION
# Resolve the published digest and fill the private image catalogue.
```

The operator controller environment now includes pinned Ansible, PyYAML and cryptography, without installing the experiment/service runtime just to render deployments. The inherited local renderer's root-directory import was decoupled from experimental imports; its behaviour/fixture remains unchanged. Use `setup-controller.sh` on the future Linux controller, not the application venv.

## Future end-to-end sequence

The D3 sequence was exercised during the pilot. Every new session still requires its own quota/budget review and explicit execution authorization; D1/D2 remain separate trials.

1. Review the Azure plan in the personal account and include `enable_protected_overlay=true`. Start with D3. Apply only after quota/cost checks and approval, using the existing Terraform workflow.
2. Export Azure's `output -json inventory`. Render installer inputs with `--controller-on-driver` if running the future controller on the owned Azure driver. This makes the driver a local target, uses direct management SSH to Azure nodes, and only the parent hop for private guests. Host ownership checks still reject a different machine. Use a dedicated research SSH agent forwarded into this trusted driver rather than copying the private key there.
3. Prepare the separate Linux controller tools and verify host keys. Run installation commands first **without** `--execute` to inspect the intended commands. The playbooks require the explicit execute guard for any actual SSH/changes.
4. Install OpenStack for D1/D2 and prepare the guest image as previously documented. Run `connections` for the currently available hosts so the driver can reach the protected OpenStack API. Securely configure the OpenStack client CA/admin credentials on that controller; credentials remain in private files, outside Git. Create private guests through the separate Terraform root. Re-render a fresh complete inventory and rerun `connections` to include their keys/routes.
5. Run `k3s` on the complete scenario inventory. The server config now includes the protected API SAN and nodes carry placement/scenario labels. Verify exactly three Ready nodes and metrics per cluster. An older installation must be reconciled with these additions before application deployment.
6. Set an absolute private Linux `kubeconfig_output_dir` in the installer variables and run `access`. It copies separate root-only administrative kubeconfigs to the trusted controller, preserving certificate verification and scenario-specific contexts. It does not modify global current-context. Select those files with `KUBECONFIG` on the controller; never commit them.
7. Review the scenario profile and immutable image catalogue. For D2, explicitly approve only its declared synthetic export policy. Generate private retained trust and render the manifests offline. Inspect the nonsecret plan; keep manifests private because they contain Secrets.
8. Once deployment is authorized, run `apply --execute` from Linux on the protected controller. It verifies all API endpoints and exact node/scenario labels before mutating any cluster, rejects foreign namespace/object ownership, and refuses live credential mismatches. It uses server-side apply without force-conflicts. A failed multi-cluster apply can leave earlier stages deployed; retain the same trust/PVCs, diagnose and rerun rather than resetting evidence. Available deployments are a prerequisite, not a functional-test pass.
9. Rehearse command generation, native readback, warmer correction, bottle-specific inspection/rejection, bounded failure cases and retained capture. Validate denied routes/TLS credentials/topic exports as well as allowed routes. Re-run the current E0/E1/E2 tools against explicit deployment bindings; saved local kind evidence is not evidence for this realization.
10. Export evidence, private trust/state and journals before the existing guests-first Terraform teardown. No namespace prune, automatic PVC deletion, budget watchdog or surprise cloud cleanup is added by this change.

## Commands that are safe now

These render/print only:

```powershell
python scripts/scenario_deployment.py plan --config config/deployments/azure/d2.json
python scripts/scenario_deployment.py apply --config config/deployments/azure/d3.json
```

The second prints NOT EXECUTED and does not even generate trust or call kubectl. A future installer connection command similarly defaults to print-only:

```sh
python scripts/infra_bootstrap.py run --inventory /private/scenario/inventory.json --vars-file /private/scenario/bootstrap-vars.json --stage connections
python scripts/infra_bootstrap.py run --inventory /private/scenario/inventory.json --vars-file /private/scenario/bootstrap-vars.json --stage access
```

A future private offline render uses real reviewed images:

```sh
python scripts/scenario_deployment.py render --config config/deployments/azure/d3.json --images /private/images.json --state-dir /private/d3-trust --output-dir /private/d3-render-001
# Only after review, deployment authorization and actual cluster/transport readiness:
# python scripts/scenario_deployment.py apply --config config/deployments/azure/d3.json --images /private/images.json --state-dir /private/d3-trust --execute
```

`render` runs only local `kubectl kustomize`, never `get`/`apply`. Private output must be outside the repository or inside ignored `results/`/`local/`. Existing output is not overwritten. Trust is saved with private permissions and reused; missing/local-vs-live mismatched credentials stop a deployment instead of rotating them. Leaf certificates have a finite lifetime; explicit coordinated renewal is required before expiry. Config/ACL changes trigger pod-template hashes while preserving credentials and journals.

## Verification boundaries

Offline checks cover the D1-D3 manifests, image pin requirements, secret references, topic direction/filters, aggregate-only hybrid exports, retained trust, endpoint/ownership guards, print-only commands, WireGuard templates, installer inventory and mocked Terraform ingress. Existing two-cluster/split authentication/render checks are regression-tested separately. The offline checks do not contact Azure, start Docker or a VPN, execute remote playbooks or establish runtime TLS/routing/performance. The four revised D3 stages pass Ansible's syntax check in a network-disabled Linux container. The earlier Azure pilot exercised host installation, real image pulls and the bounded application path, but the revised persistent-rule and automatic policy-binding implementation has not been redeployed. D1/D2 OpenStack playbook syntax was not assessed by that D3 check.

## Sources

- [WireGuard quick start and keepalive](https://www.wireguard.com/quickstart/)
- [Mosquitto bridge options](https://mosquitto.org/man/mosquitto-conf-5.html)
- [Prometheus remote-write filtering](https://prometheus.io/docs/prometheus/latest/configuration/configuration/)


## Bounded D3 pilot execution

The [driver/pilot guide](d3-driver-and-pilot.md) supplies a dedicated driver installer and D3 functional runner. Planning is local; cloud execution is explicit and validates the owned D3 topology. A separate local mode is restricted to the owned two-kind-cluster fixture and labels its evidence accordingly. The first bounded Azure pilot completed; the full comparative cloud campaign remains separate.


## NodePort source addresses discovered at apply time

The D3 packet trace showed that kube-proxy can translate a protected NodePort connection to the forwarding node's Flannel gateway address before it reaches the destination pod. Allowing only WireGuard and management-subnet sources therefore blocked an intended connection under the pod NetworkPolicy.

During an explicitly executed application apply, the deployment tool now reads each selected cluster's actual node inventory, checks its protected API endpoint, ownership, readiness and exact node membership, then derives the three gateway `/32` addresses from `spec.podCIDR`. Each allocation must be a distinct IPv4 `/24` inside the configured cluster pod range; missing, duplicate, inconsistent, dual-stack or out-of-range data stops the entire multi-cluster preflight before the first apply.

Only those three `/32` sources are added to the existing protected-ingress rule, on TCP **5671, 8883, 9090 and 3000**. The rule's ports and existing same-namespace access are preserved. No whole pod subnet, plaintext broker port, new public ingress or cross-cluster NATS route is added. Reapplying derives the addresses again and replaces stale gateway entries.

`plan`, `render` and apply without `--execute` remain offline. A rendered bundle deliberately cannot predict future node allocations; its final node-specific policy sources are resolved from the verified live inventory during apply. Save the resulting live NetworkPolicies with the session evidence.

The retained pilot startup fixes are also part of rendering: Mosquitto reads its ACL through a read-only file mount, RabbitMQ restores owner-only cookie permissions without replacing its contents, and the Modbus receipt subscriber uses the scoped consumer credentials. That consumer can publish only the exact signed `inspection_receipt` topic; receipt signature verification and freshness bounds are unchanged.
