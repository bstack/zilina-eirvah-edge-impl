# Two independent local edge/cloud clusters

This is an additional reference deployment for Paper 1. The existing single-cluster plant and namespace-split rehearsal are retained. The framework permits other broker arrangements; this fixture does not establish that its topology is universally preferable.

## What runs where

| Edge cluster | Cloud cluster |
| --- | --- |
| Simulated equipment, OPC UA/Modbus/S7 adapters | Command ingress, validator and coordinator |
| Conversion, contextualization and integration orchestration | Independent local NATS |
| MQTT publisher and local Mosquitto | Mosquitto receiving the selected UNS topic subset |
| Local RabbitMQ and broker-link gateway | RabbitMQ and broker-link gateway |
| Fixed warmer/rejection decisions | No native equipment writer |
| Native writer, persistent command ledger and consumer recovery | Persistent remote broker data |

NATS stays internal to each cluster. The cloud validator and coordinator no longer depend on reaching edge NATS for their internal conversations.

```text
EDGE                                              CLOUD
MQTT observations -- selected MQTT/TLS topics --> remote MQTT

Decision --> edge RabbitMQ --> signed ingress --> cloud RabbitMQ
                                                       |
                                             local NATS + validator/coordinator
                                                       |
Native writer <-- local NATS <-- approved write/TLS -- gateway
       |                                               |
       +--- correlated result -------------------------+
Decision <-- edge RabbitMQ <-- forwarded outcome -------+
```

The gateway is a transport adapter, not another decision maker. Only the validator issues approvals. The unchanged native writer verifies approval binding, expiry and writer identity immediately before native I/O and retains the existing command ledger policy. A broker handoff or missing acknowledgement is not proof of a physical effect.

## Run from PowerShell

Docker Desktop, kind, kubectl and the existing Python workspace must be available.

```powershell
cd C:\research\zilina-eirvah-edge-impl
uv run python scripts/two_cluster_deployment.py up
# Use the deployment output directory printed above:
uv run python scripts/two_cluster_rehearsal.py --deployment results/two-cluster/<deployment-run>
```

The script creates only `eirvah-link-edge` and `eirvah-link-cloud`, each with one node. Namespaces are `eirvah-split-link-edge` and `eirvah-split-link-cloud`. Existing clusters with those names must carry the fixture ownership label; unrelated clusters and namespaces are refused. The current kubectl context is restored after cluster creation. There is no automatic cluster deletion or volume reset.

The local image contains the existing workspace for convenient rehearsal; production service images remain separate. Its tag fingerprints the selected source. `up --no-build` reconciles the fixture with an already built matching image. The Dockerfile-specific ignore file excludes experiment results, local environments and private artifacts from the image build context.

## Forwarding and trust

* MQTT exports only the filters in `config/deployments/local-two-cluster.json`. The initial choice is the synthetic line-A namespace, forwarded edge to cloud at QoS 1. Topic names and payloads are preserved. No reverse bridge is configured, preventing a forwarding cycle. This is a declared synthetic-data export policy, not approval to export every production topic.
* Cross-cluster AMQP and MQTT use TLS with a generated local CA and server certificates. AMQP forwarding uses a dedicated broker account; cloud MQTT uses separate bridge and observer accounts and topic ACLs. Development RabbitMQ administrator credentials are removed from this fixture.
* The edge gateway authenticates the original producer from RabbitMQ's validated `user_id`, then signs the command's ingress identity. The cloud gateway verifies that evidence. Copying an arbitrary requester field is insufficient. The edge ingress gateway is therefore a trusted identity issuer; the gateway does not receive the approval key in its process environment or file mounts.
* The edge writer receives the approval verification key. The cloud validator receives ingress and approval keys. RabbitMQ mounts broker definitions and its required TLS files, not approval keys. Credentials and private keys stay in Kubernetes Secrets and are not written to reports or rendered manifests. Kubernetes Secrets are not an encrypted vault by themselves.
* Receivers may request one asynchronous clock catch-up wait of at most 50 milliseconds for authenticated ingress or approval evidence. Binding and signature checks run before waiting; the same strict timestamp checks run again afterward. Larger offsets and a clock that remains behind are refused. This is an engineering policy, not a measured clock guarantee or a command-deadline extension. Scheduler delay can exceed the requested sleep; expiry is checked again. The native writer still checks approval and expiry synchronously immediately before I/O. Expired requests may reach the validator for refusal or retrieve a retained writer result under the existing replay policy; they cannot initiate a new native write. Qualification must verify clock behaviour on the actual hosts.
* Gateway queues hold at most 256 messages with a 60-second broker retention limit and reject new publishes on overflow. Native command deadlines still apply. Delivery can repeat after reconnection; command IDs are retained and writer-side duplicate handling remains authoritative. There is no exactly-once physical-effect claim.
* RabbitMQ and MQTT use persistent volumes and non-overlapping replacements. RabbitMQ has a stable node name so a replacement pod reuses its broker database. Do not delete the fixture clusters if their local volume history is still needed.

The local CA is valid for 30 days. Reconciliation retains existing credentials and refuses a changed cloud node address rather than silently rotating trust. Renewal and address changes require an explicit future operation. Internal NATS and ordinary in-cluster broker listeners retain the local trusted-network assumption; this profile does not install an enforcing network-policy CNI or demonstrate production network isolation.

## Checks and evidence

Use floating-point temperature values (for example `24.0`) for the existing OPC UA Double target. A second distinct command for an already rejected bottle can retain an unknown write outcome under the existing conservative policy; the native rejection counter and mailbox acknowledgement are checked separately to confirm no additional effect. This differs from exact-ID replay.

The rehearsal checks TLS trust rejection, selected MQTT delivery, five command targets, native readback, policy refusal, invalid approval refusal, replay, a remote broker interruption, expired buffered work, fresh recovery, gateway restart, automatic warmer responses and automatic bottle rejection. It captures command IDs, outcomes, native observations, pod/image/PVC identities, selected private execution journals and ledger rows. Failed or incomplete runs remain visible; a passing local summary is not whole-study E0 conformance.

`architecture.json` records how the selected logical responsibilities and channels map to the two clusters and transport adapters. The mathematical reference is not loosened by this deployment. Evaluate applicable E0 rules against this mapping and retained evidence; do not label an unevaluated rule as passing.

These clusters share one computer, Docker daemon and underlying network. This verifies selected functional boundaries, not independent hardware failure domains, real WAN conditions, formal cloud scalability or a public/private/hybrid infrastructure result. A cloud RabbitMQ restart is a service interruption, not a calibrated WAN-partition experiment. Prometheus-compatible application endpoints remain available, but this bounded broker fixture does not install a new central Prometheus/Grafana backend.

## Related work

Broker layout is a deployment choice. The centralized and distributed MQTT alternatives are discussed alongside the framework/realization distinction in Experimental Protocol v1.8. Relevant sources are [Díaz et al., UNS concepts and design guidance](https://doi.org/10.1109/MIOT.2025.3633944) and [Díaz et al., architectural design performance comparison](https://doi.org/10.1016/j.iot.2026.102076). Their findings do not make RabbitMQ or NATS mandatory framework components.

The rehearsal parks its isolated conveyor after successful completion and retains broker, simulator and writer history. It also retains the two gateways' Prometheus metrics; this does not create a central monitoring backend.

## Local verification, 6 December 2026

The final selected rehearsal passes: `results/two-cluster/2026-12-06T18-35-58-014711Z/rehearsal-2026-12-06T19-28-18-569516Z/report.md`.

The deployed image is `eirvah-local-link:65bb4ec3c51c3a04`, matching the selected application source fingerprint. All five targets, native readback, policy and approval refusal, replay, cloud-broker interruption, expiry, fresh recovery, gateway restart, automatic warmer/rejection paths, local NATS settings and both gateways' metrics passed. The conveyor was parked afterward. The three retained core execution-journal segments pass their sequence/process fences. This does not establish calibrated distributed timing or whole-study conformance.

The regression suite passed 737 tests with 16 skips. The 21 new focused tests, Ruff and strict configured mypy checks pass. `verification.json` retains source hashes, the Git baseline and the uncommitted-worktree status. Earlier failed/partial runs are retained, including startup corrections, a Windows MQTT event-loop issue and clock/log-window interruptions; they were not relabelled as successful.

Re-run the selected fixture with:

```powershell
uv run python scripts/two_cluster_deployment.py up --no-build
# Use the new deployment output directory printed above:
uv run python scripts/two_cluster_rehearsal.py --deployment results/two-cluster/<deployment-run>
```

`--no-build` requires an already built matching source image. After application source changes, omit it to rebuild. Always use explicit contexts for manual commands: `kind-eirvah-link-edge` or `kind-eirvah-link-cloud`.


## Local pipeline allocation and warmer diagnostics

This functional fixture uses two replicas of the contextualization orchestrator.
Each replica handles its own messages sequentially in the existing NATS queue group.
With one replica, the combined OPC UA, Modbus and S7 observations accumulated a
backlog: the decision consumer recorded conveyor observations as stale, preventing
warmer recipe selection. The two-replica allocation keeps this local rehearsal
separate from E1 capacity/scaling claims. Freshness limits remain unchanged.

The warmer check still allows 60 seconds, within 0.75 degrees C for three polls.
The report retains each trial's temperature and setpoint samples on failure as
well as success, plus the controller logs. These polls do not prove independent
process updates. Previous failed reports remain unchanged.

### Verified warmer repair, 6 December 2026

The live consumer audit showed conveyor observations arriving several minutes old
and being refused as stale. After applying the fixed two-replica orchestrator
allocation, a sampled conveyor observation was accepted at an age of 0.36 seconds.
No broker queues, device journals or retained reports were purged.

The new deployment record is `results/two-cluster/2026-12-06T20-54-59-864129Z`.
Its `rehearsal-2026-12-06T20-55-44-691527Z/report.md` reports **34 checks passing**,
including broker interruption/recovery, gateway restart, automatic rejection and
both warmer transitions. The 26 C check met the unchanged 0.75 C tolerance for
three polls in approximately 23 seconds; the 22 C check did so in approximately
20 seconds. The 60-second limit and observation freshness policy were unchanged.
Temperature samples and controller logs are retained in the JSON report.

The corresponding assessment is
`results/conformance/2026-12-06T21-00-04-653079Z/report.md`: 21 selected checks pass;
C08 deadline timing remains unknown without justified clock-uncertainty bounds.
The wider study remains incomplete. This local repair is not a scalability result.
Focused regression validation: 85 tests pass; Ruff and configured mypy pass.

Clock capture is now integrated with the evaluator. See the two-cluster timing section in conformance.md. The optional --command-timing-only profile reports automatic process checks as not run and must not be cited as a full functional pass.

6 December timing follow-up: the command-timing profile passed, but a new full-functional run timed out with stale conveyor observations. The two-replica allocation is not yet a demonstrated long-running fix. See conformance.md for both retained captures and their distinct outcomes.

## Verified observation-flow repair - 6 December 2026

The full protocol traffic exposed several constraints. One serial callback per
NATS subscription forced pipeline and MQTT acknowledgement waits to occur in
sequence. The edge NATS server also had only a 200m CPU limit: a live cgroup
snapshot showed 49,217 throttled periods out of 93,915, and the node statistics
showed it running at approximately that cap. The single contextualizer was also
being throttled. Adding pipeline replicas alone did not remove these constraints.

The selected local fixture now uses:

| Service | Replicas | Concurrent callbacks per replica | CPU limit per replica |
| --- | --- | --- | --- |
| Edge NATS server | 1 | Not applicable | 1 CPU |
| Integration orchestrator | 2 | 4 | 500m |
| Contextualizer | 2 | 1 | 500m |
| MQTT publisher | 1 | 4 | 500m |

Concurrency is configurable and bounded from 1 to 64; the service defaults remain
one callback outside this fixture. Multiple subscriptions join the same NATS queue
group, so they share work rather than intentionally broadcasting copies. MQTT QoS
remains 1. Different observations may finish out of order; the existing consumer
position/freshness guards remain active. Standalone NATS deployments use Recreate
so an update does not temporarily create two independent buses behind one Service.
These are engineering allocations, not equal-budget E1 comparative results.

The observation services expose `eirvah_pipeline_pending_messages`,
`eirvah_pipeline_source_age_seconds` and
`eirvah_worker_pending_messages{worker="mqtt-uns-publisher"}`. Source age includes
time spent waiting before the pipeline callback; the older pipeline-latency
metric alone did not show that backlog.

The stricter checks also found that the OPC UA adapter could stay Ready after its
server was replaced: its subscription loop waited on an unrelated Future.
It now checks the client connection once a second, clears readiness on leaving
the subscription, and returns transport failures to the existing reconnect loop.
No sampling rates or observation freshness/command-expiry limits were relaxed.

The broker-recovery rehearsal allows up to eight 12-second reply windows with
two-second pauses for reconnection. Each retry retains the same immutable command
ID, target, payload and deadline; reply timeouts remain explicit unknown transport
attempts. This collection window is not a longer command deadline or an industrial
latency SLA.

The final deployment is `results/two-cluster/2026-12-06T22-20-52-369007Z`, using
source-pinned image `eirvah-local-link:3b5e0876cc93362d`. Initial rollouts are
interrupted engineering sessions; transient application buffers are not a durable
history guarantee. After the final allocation change, retained drain-window
checks showed two successive fresh windows without purging observation queues.
Old reports and durable command/event stores remain retained.

Verification:

- Full rehearsal `rehearsal-2026-12-06T22-30-37-609134Z/report.md`: **37 checks pass**,
  including initial/final freshness, both warmer recipes, automatic rejection,
  command refusal/replay, broker recovery and gateway restart. No automatic checks
  were omitted. Warmer checks took approximately 32 and 17 seconds respectively,
  within the unchanged 60-second limit and 0.75 C tolerance.
- Five-minute check `results/observation-freshness/2026-12-06T22-30-38-994103Z/report.md`:
  all five selected OPC UA/Modbus/S7 streams pass across 4,542 observations.
  Median source age is 0.432 s, p95 is 0.842 s and maximum age is 2.373 s.
  All three sampled pipeline/publisher queues were empty in the final snapshot.
- Conformance `results/conformance/2026-12-06T22-36-38-948245Z/report.md`:
  all 22 selected checks and timing calibration pass. Six rule families pass and
  seven retain wider study obligations; universal conformance is not established.
- Regression validation: the broader suite passed 785 tests with 16 skips before
  the final OPC UA addition; 47 focused checks passed after that repair and 36
  passed after the final resource configuration. Configured mypy and Ruff pass.

Earlier failed freshness/rehearsal packages remain unchanged. The five-minute
result is finite local evidence, not a long-term reliability or cloud-capacity
claim. Run a longer read-only freshness check with:

```powershell
uv run python scripts/observation_freshness.py --deployment PATH_TO_DEPLOYMENT --duration 300
```


## Compatibility rehearsal

Add `--contracts` to the full rehearsal to capture the installed-version matrix, live observation/command refusals and writer isolation checks. See [the compatibility protocol](conformance.md#two-cluster-contract-and-version-compatibility) for the case counts, source pause/restoration, evidence requirements and limits.

The full compatibility rehearsal at `results/two-cluster/2026-12-06T23-03-55-704093Z/rehearsal-2026-12-06T23-19-13-603632Z` passes all 39 functional checks and all six compatibility checks. The independent E0 assessment retains an unknown final-command deadline check after a stopped clock probe; see the verification record in conformance.md.


The clock collector now reconnects after transport interruption. Add `--interrupt-clock-probe` to a local rehearsal to terminate its private clock connection and check recovery. See [the timing recovery protocol](conformance.md#clock-transport-recovery--7-december-2026) for the command, retained diagnostics and unchanged evidence bounds.

Verified timing recovery: `rehearsal-2026-12-07T08-12-20-267227Z` under deployment `2026-12-06T23-03-55-704093Z` passes all 33 selected checks, including a forced clock-connection interruption. Assessment `results/conformance/2026-12-07T08-16-12-362080Z` calibrates all 64 writer records and passes all 22 selected deployment checks, including deadlines. This is the command/timing profile; automatic process checks are explicitly not run.


Add `--assurance` to the full rehearsal to include all-binding C03 semantic checks, four live receiver-topic samples and C09 isolated retention/recovery checks bound to the current writer. This includes `--contracts`; it cannot be combined with `--command-timing-only`. See [the C03/C09 protocol](conformance.md#two-cluster-c03c09-assurance).

Verified C03/C09 assurance: `rehearsal-2026-12-07T08-56-36-879054Z` passes all 41 functional checks and all 30 selected deployment checks. Assessment `results/conformance/2026-12-07T09-04-30-681815Z` passes C03/C09 for the selected profile and calibrates all 112 writer records; C04/C05/C06/C10/C11 remain separate obligations. See conformance.md for evidence scope and the retained incomplete first attempt.


### Recovery rehearsal

`recovery_case.py --deployment <paired-deployment-folder>` now targets this two-cluster arrangement. It stops the cloud `broker-link` ingress to create pending work, retains edge databases through adapter/source/consumer restarts, tests an edge MQTT outage, and checks state freshness and sequence guards in the deployed consumer. It restores the original controls and replicas and never deletes volumes. See [C05/C06 recovery](conformance.md#c05c06-recovery-on-the-two-cluster-fixture) for commands, evidence and limits.


### Command-fault rehearsal

Run `fault_case.py --deployment <paired-deployment-folder>` for the six existing C10 failure/recovery cases through the two-cluster command route. The runner pauses automatic decisions, temporarily installs a loopback native fault proxy beside the edge writer, tests immutable retries and retained uncertain outcomes, and restores the original writer template, conveyor controls and replicas. The expiry case holds the actual cloud gateway. See [C10 command faults](conformance.md#c10-command-faults-on-the-two-cluster-fixture) for the capture and independent evaluator commands.


### C11 mixed-traffic rehearsal

`traffic_case.py --deployment <paired-deployment-folder>` runs the pinned local mixed-traffic, cloud RabbitMQ outage and isolated queue-capacity cases. It captures both stateless pipeline replicas, matches synthetic ingress samples at both MQTT brokers, checks overlapping authenticated commands and expired buffered work, and restores the fixture. It does not change queue policies, run HPA or flood the live command queue to saturation. The edge request queue remains unbounded; the capacity probe covers the deployed bounded cloud link-queue policy. See [C11 protocol and limits](conformance.md#c11-bounded-mixed-traffic-and-broker-recovery).


### Staged C04/E2 rehearsal

`two_cluster_e2.py --deployment <paired-deployment-folder> --native-run <native-run>` reuses independently passing OPC UA/Modbus/S7 acquisition and gateway-addition evidence, replays the acquired values through the deployed edge/cloud data path, and exercises the existing six paired operator commands through cloud coordination and edge writing. It restores the warmer setpoint and automatic consumer without resetting application history. This is staged input/operator replay, with automatic end-to-end lineage and controlled comparative experiments still outside its scope. See [the E2 protocol](interoperability.md#staged-e2-extension-for-the-current-two-cluster-fixture).
