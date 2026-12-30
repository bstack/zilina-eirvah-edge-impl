# Azure D3 E0 collectors

`scripts/azure_e0_collect.py` runs the existing E0 collectors against the selected D3 edge and cloud clusters. It does not create VMs, install Kubernetes, alter broker permissions or call Azure APIs. Planning is offline. Collection requires a prepared Linux experiment driver, an existing owned D3 deployment, its private trust directory and `collect --execute`.

This change has been tested locally with controlled inputs and simulated Kubernetes/process boundaries. It has **not** been run on Azure. The source registration remains `requires_deployment_qualification`.

## What is collected

| Package | Existing collector | Main checks |
| --- | --- | --- |
| `route` | `two_cluster_rehearsal.py` | Protected route, timing and clock-stream recovery; contract/version compatibility; C03 semantics and C09 retention assurance |
| `recovery` | `recovery_case.py` | C05/C06 state, inspection delivery and durable consumer recovery |
| `faults` | `fault_case.py` | C10 command failures, retries and uncertain outcomes |
| `traffic` | `traffic_case.py` | C11 mixed traffic and isolation of command effects |
| `e2` | `two_cluster_e2.py` | C04 meaning preservation and source addition, followed by deployed replay and controlled writes |
| `command_negatives` | `two_cluster_command_negatives.py` | Invalid, altered, expired or unauthorised commands |
| `state` | `two_cluster_state.py` | Remaining positioned-state ordering, freshness, quality and restart checks |
| `inspection` | `two_cluster_inspection.py` | Remaining inspection ordering, duplicate, expiry and recovery checks |
| `operations` | `two_cluster_operations.py` | Conveyor reset and capper stop/reset |

These supply the existing 204-obligation C01–C13 map. Structural checks and deliberate offline architecture violations are recomputed by the existing evaluator. Collecting all packages does not itself mean they passed: the final report independently evaluates the retained raw evidence.

The route collection adds 30 distinct valid temperature-setpoint commands, alternating between 24 and 25 °C while the automatic controller is paused. This supplies the existing minimum command-coverage requirements without depending on incidental automatic traffic. It is an E0 coverage cohort, not a throughput experiment or a statistical latency sample-size justification. The original local command defaults are unchanged.

## Prerequisites

- The selected D3 deployment: `eirvah-d3-edge` and `eirvah-d3-cloud`, each used as both context and namespace. Existing preflight checks verify the Kubernetes endpoints, node and namespace ownership, readiness and immutable images.
- The prepared Linux driver's installation receipt and private scenario `trust.json`. Use the same checkout/build revision as the deployed applications. Session and trust files must have private permissions; credentials never enter the evidence bundle.
- A current, independently passing native E2 run **with source addition**. Run `scripts/e2_native.py --source-addition` on a Docker-capable local machine and transfer its complete evidence directory to the driver. Its checker must pass against the selected source revision. The driver setup does not install Docker. This input demonstrates the isolated native-protocol fixture; it is not labelled Azure acquisition evidence. The D3 replay, broker transport, validation and native-writing evidence are collected separately on D3.
- A private campaign configuration with the pinned E0 policy and complete expected-verdict map. Calibration and a frozen E1/E2 profile are not required to collect this E0 prerequisite. They are still required before formal performance collection.

## Plan locally

From the repository, using the checked-in campaign example:

```powershell
uv run python scripts/azure_e0_collect.py plan `
  --native-run C:\private\native-e2 `
  --output C:\private\d3-e0-next
```

This reads configuration and prints the nine steps. It does not read the native fixture, inspect private trust, contact Kubernetes or create the output directory. `collect` without `--execute` also only prints the plan.

Use `--campaign-config PATH` for your private campaign configuration. An E0-only prerequisite request is generated from that configuration, so this step can precede E1/E2 rate calibration. Alternatively, `--request PATH` uses an existing request whose configuration hash, target bindings and mandatory case map must agree.

## Collect on the driver, when separately authorised

The following is a future execution example, not part of local validation:

```bash
umask 077
uv run python scripts/azure_e0_collect.py collect \
  --campaign-config /private/campaign.json \
  --state-dir /private/d3-trust \
  --driver-prefix /opt/eirvah-driver \
  --native-run /private/native-e2 \
  --output /private/d3-e0-next \
  --max-seconds 14400 \
  --execute
```

Run with the verified driver environment and its existing kubeconfig. Paths are examples; use the actual prepared prefix and retained trust directory. Use the same `lock_directory` as the campaign runner. The collector takes its deployment lock, so it cannot overlap a campaign using that configuration.

The four-hour default is a collection allowance, not a measured runtime estimate or a billing cap. The maximum supported allowance is five hours, below the current six-hour E0 freshness limit. On timeout, the runner requests cooperative cancellation and allows up to 120 seconds for the child's cleanup. Kubernetes snapshots and parking also take time. VM teardown and spending limits remain the responsibility of the separately authorised infrastructure session.

## Evidence and cleanup

Each collector gets a fresh directory, a D3 architecture mapping and before/after deployment snapshots recorded around its actual execution. The original local ownership guards remain the default; Azure execution requires the explicit private session and `--execute`.

MQTT observer credentials and the server CA are read from the existing trust material and checked against the owned deployment. Compatibility aliases are created only in memory. No account, Secret, ACL or NetworkPolicy is added or changed. Port-forwards use the authenticated Kubernetes API; cross-cluster application traffic keeps the deployed TLS/WireGuard routes.

Journal capture waits up to 90 seconds for the runtime-owned checkpoint before taking its first clock fence. The wait is retained separately as `journal_ready.wait_s`; it is a startup allowance, not a command-latency budget. The probe does not import the service or create a journal. Missing evidence still prevents a complete capture, and a process change between readiness and the first fence is refused.

C05 also allows up to 90 seconds for the restarted consumer to confirm its actual MQTT subscriptions. This startup check does not change the five-second observation-age policy.

C05 state injections use the credentials already configured on the edge MQTT publisher. They are read through authenticated `kubectl exec`, passed to the private probe over stdin and kept out of retained results. The consumer account keeps its existing read/receipt permissions. MQTT publish acknowledgements alone are not proof of consumer delivery: each case still requires its correlated durable consumer audit and the selected cloud observation.

The runner parks and drains the simulated line through the existing protected command path. It never clears command ledgers, consumer inboxes or inspection queues. Collectors retain their restoration checks; the wrapper also checks original replica counts. Changed deployment identity, failed probes, incomplete reports, interruption or unconfirmed cleanup prevents a complete bundle. If cleanup is uncertain, the deployment lock is retained for inspection. Do not remove that lock while a collector might still be running.

Outputs include:

- Private child logs, raw reports, source/deployment metadata and original provenance brackets for each package.
- `index.json` and the portable `bundle/` inventory with file hashes.
- `evaluation.json`, recomputed by the existing E0 provider.
- `collection.json`, recording completion and cleanup. `ready: false` remains a blocker.

The exported E2 checker reads the retained `native-input.json`, verifies its hash and reconciles the command outcomes. It does not follow an absolute input path from the original machine. Raw reports are not rewritten to make them portable.

Point the private campaign's `adapter_options.e0_bundle` at the completed bundle. Campaign preflight obtains a fresh live snapshot and recomputes the checks again. Evidence must still match the running deployment, source revision, policy and freshness window. Recreating the VM clusters or journal volumes invalidates that deployment-bound evidence.

## What remains before formal experiments

Run this collection on the authorised D3 driver and resolve any real deployment findings. Then rehearse the E1/E2 adapters, calibrate the common load rates, review and freeze the acceptance/analysis profile, and qualify the exact source registration. Local test results and a generated catalogue do not substitute for those steps.
