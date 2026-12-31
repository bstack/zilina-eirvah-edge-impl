# Azure E1/E2 capture adapters

The D3 campaign now has concrete capture code in `scripts/azure_capture.py`. It requires `--execute` for **every** cluster action; without that flag it prints the selected action and namespaces without contacting Kubernetes. Terraform, VM creation and Azure billing are outside the adapter.

## What runs where

| Location | Experiment work |
| --- | --- |
| Edge cluster, owned `eirvah-d3-e2` namespace | An isolated source fixture serves equivalent speed, temperature and count values over real OPC UA, Modbus TCP and S7 connections. |
| Cloud cluster, owned `eirvah-d3-e1` namespace | A private NATS broker and workers reuse production contextualization, command-policy validation, conversion, observation contracts and consumer rules. |
| Experiment driver | Generates the committed arrival schedule, reads the native sources, submits processing work, sends protected commands and collects evidence. |
| Existing D3 application namespaces | The protected command path still uses the deployed RabbitMQ ingress, remote validation/coordination and edge native writer. Application journals and the command ledger are retained. |

All new Services are ClusterIP. NetworkPolicies restrict benchmark traffic to the fixture namespace and DNS. Pods have no service-account token. The driver reaches fixtures through authenticated Kubernetes API port-forwards, so there is no new public ingress or unprotected cross-host broker listener.

**Measurement scope:** E1 measures the selected processing stage and its replica/pool allocation, alongside a constant protected command workload. E2 measures native-source reads plus the selected canonical/source-specific processing path. Those fixture requests travel through the driver and Kubernetes API tunnels; they do not measure throughput of the production MQTT bridge or a direct edge-to-cloud NATS connection. Protected command results still traverse the actual D3 application path. Keep these endpoints distinct in the protocol and results.

## Supported cases

- **Fixed replicas:** one or three cloud workers, each requesting and limited to one vCPU and 2 GiB of memory. NATS queue groups share work. Responses retain worker identity.
- **Waveform/HPA:** the committed low/high/low schedule, HPA bounds 1ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬ÃƒÂ¢Ã¢â€šÂ¬Ã…â€œ3, CPU utilisation target 60%, and a 30-second downscale stabilisation window. Capture retains scaler observations and contemporaneous Deployment availability; desired replicas alone are not readiness evidence. Reaction time starts at the offered-load step, so scaler detection delay is included.
- **Processing isolation:** one pod with the existing equal-budget shared or separate process-pool implementation. The declared workload contains industrial data and commands. An inspection-event load is not silently added without a defined rate/profile revision.
- **Interoperability:** actual native reads supply speed, temperature and count to production conversion/contextualization or a source-specific consumer mapping. Both paths return semantic identity, units, types, values and the production control proposal.
- **Source addition:** the same conveyor-speed signal gains the planned gateway alias. Canonical integration updates upstream conversion/ontology aliases while retaining its downstream semantic contract. The source-specific consumer must add the new mapping. Tests demonstrate that removing that mapping breaks its after-addition case. This is an alias-integration task, not a new physical machine.

The semantic comparison uses a common comparison time for both variants; it does not establish producer timestamp accuracy or source freshness. Those remain E0/C05 obligations. Native values and actual transport durations are retained separately.

The native measurement source uses a valid high-speed recipe vector from the golden profile. The existing exhaustive boundary/negative semantic checks remain required through the E0/C04 coverage provider. This capture does not turn a single valid steady vector into evidence for every golden boundary case.

## Timing, accounting and recovery

Processing start/end timestamps are measured on **one worker monotonic clock** and bound to the returned worker and correlation ID. The driver measures that processing request's round trip independently. The evaluator checks the worker duration against the enclosing request/reply interval; it never subtracts worker timestamps from driver timestamps. Legacy driver-only synthetic spans are accepted only in local validation.

The primary protected-command endpoint remains driver submission at the authenticated AMQP boundary to the correlated acknowledged result. A comparison policy response is not authority to write: the actual command still undergoes the normal deployed approval checks. The capture uses protected warmer setpoint commands, holds 22 ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â°C during warmup and requests 26 ÃƒÆ’Ã¢â‚¬Å¡Ãƒâ€šÃ‚Â°C during measurement. Native setpoint readback is separate from thermal response; source timestamps distinguish successive temperature updates. Both response windows use driver submission as a conservative upper-bound origin, rather than understating write-to-response time by starting at the later acknowledgement.

Before measurement the automatic decision agent is paused after a known parked/drained baseline. It is restored afterwards, including on failure. This prevents unrelated automatic commands from contaminating the command accounting; manual ingress, validation and writing remain active. Benchmark workers stop at the end of capture. Parking removes only campaign-owned fixture namespaces and restores the plant through its controlled reset path. It does not delete the plant's ledger, observations or device history.

Writer evidence retains before/after process fences and contiguous raw records. Initiated writes must reconcile with native acknowledgements. An initiation without an acknowledgement remains an uncertain effect and invalidates reconciliation. An acknowledgement is evidence of a native operation; it is not proof of an exactly-once physical outcome for every possible industrial actuator.

The scheduler bounds concurrent work at 32,768 and retains all planned IDs, including unsent/failed/unresolved work. Refusals record whether the in-flight bound or measurement window prevented submission. Incomplete metrics-server responses can use authenticated kubelet statistics, retaining both raw sources and any remaining missing values. Requests above 1,000,000 measured IDs, 1,200,000 total retained rows including warmup, or 720 retained command rows are refused before fixture I/O. Schedule counts are checked without allocating the schedule. The [offline memory review](azure-capture-memory.md) records the measured envelope; arbitrary larger payloads or command floods require a new review. Actual drain overruns remain visible. Resource sampling retains expected pod identities and raw metric timestamps; missing usage is not filled with zero. The final resource boundary allows normal sampling jitter of half the five-second interval, and allocation integration clips to the declared measurement interval. Repeated metrics-server values are not independent samples.

## Between-run writer journals

Every executed adapter reset parks the plant, then calls `azure_writer_reset.py` before preparing benchmark workers. This applies to both the formal campaign runner and calibration. It requires a single ready writer with `Recreate` deployment strategy and a bound PVC covering the configured ledger path.

Each reset saves private `writer-reset/before.tgz` and `after.tgz` archives containing the retained execution journal, a consistent read-only SQLite backup (including committed WAL rows), and an inventory of hashes. Runtime snapshots and `receipt.json` record the old/new process and pod, deployment policy, and PVC/PV identity. The writer is restarted only after the first archive is verified. Success requires a fresh, non-overflowed journal and an unchanged logical command ledger, software, deployment policy and persistent volume. Neither the ledger nor device counters are cleared, and the 4,096-record journal guard is unchanged.

Parking and the deployment lock establish the controlled starting conditions; concurrent actuation is not permitted during reset. Unsettled commands, retention pruning, concurrent ledger changes, archive failures or an unconfirmed restart refuse the next capture and retain the evidence for review. A prior journal overflow remains recorded and does not make an earlier incomplete capture valid. Reset work is outside measurement and remains subject to the existing runner time allowance; this change does not revise acceptance budgets or qualify a deployment.

The helper is checked locally with coordinator failure tests and a real SQLite/WAL backup test. No Azure deployment is needed for those checks.

## Registration and current readiness

The [post-calibration qualification update](d3-post-calibration-qualification.md) reconciles the saved six-run calibration and E0 evidence with the current sources, records focused local reset/catalogue checks, and pins `azure-capture-post-calibration/` into the formal review configuration. It replaces stale outstanding-work descriptions with explicit first-reset and deployment-bound requirements; it does not mark unexecuted automation as Azure-tested.

The [30 December evidence reconciliation and targeted calibration plan](d3-targeted-calibration-plan.md) records the accepted E0/HPA engineering evidence, unchanged-source checks, reviewed measured-ID allowance and remaining formal gates. The current source-pinned pending registration is under `config/experiments/azure-capture-calibration/`; the earlier startup, memory and `azure-capture-11e2642/` registrations remain historical. The [calibration configuration](azure-targeted-calibration.md) permits this pending registration only for explicitly marked engineering calibration; formal qualification is unchanged. The [startup checks](d3-startup-checks.md) reuse the deployed broker-ready event before a new baseline.

A generated source-pinned registration is under `config/experiments/azure-capture/`. It sets `requires_execute: true` so the campaign explicitly authorises its child adapter. Its qualification record deliberately says **requires_deployment_qualification**. Local tests do not qualify an Azure deployment or freeze the draft acceptance profile.

After an intentional source change, regenerate into a new revision directory, rather than editing SHA-256 values by hand:

```powershell
uv run python scripts/azure_capture_catalogue.py --output config/experiments/azure-capture-next
```

The generator refuses an existing output directory. Review the dependency inventory and use the new adapter object in the private campaign configuration only when ready. The checked-in campaign example remains blocked.

The adapter's preflight checks the live D3 deployment, resolves immutable images from that deployment and renders the fixture plan. It now calls the [mandatory E0 provider](campaign-e0-preflight.md), which recomputes the pinned checks from a compatible retained bundle. No old local verdicts are promoted to Azure results; missing or incompatible evidence blocks collection.

Before formal collection, also verify the new fixtures and restoration paths on the selected Azure driver, calibrate the common rates, and agree/freeze the acceptance and analysis profile. No Azure run was performed for this implementation.

## Local verification

```powershell
uv run python -m pytest tests/scripts/test_azure_capture.py tests/scripts/test_azure_campaign.py -q

# Requires Docker and the already-cached application and NATS images; never pulls images.
$env:EIRVAH_CAPTURE_LIVE = '1'
uv run python -m pytest tests/scripts/test_azure_capture_live.py -q
Remove-Item Env:EIRVAH_CAPTURE_LIVE
```

The container tests exercise real OPC UA, Modbus, S7, NATS, spawned worker pools, production semantic processing, policy responses and worker timing. They test both shared/canonical and separate/source-specific paths after alias addition. They use loopback-published ports, verify ownership before cleanup and check removal of every created container. They do not exercise Azure networking, live Kubernetes HPA scheduling or the complete deployed protected write path; those require the separately authorised Azure rehearsal.

Worker pools are prewarmed before readiness in the capture fixture. This avoids charging process-spawn and ontology initialization to the first timed command. The existing local E1 fixture keeps its default behaviour unless `E1_EAGER_START=1` is selected.

## E0 integration follow-up

Preflight now calls the [mandatory E0 evidence provider](campaign-e0-preflight.md); the earlier empty-verdict placeholder has been removed. Set the private `adapter_options.e0_bundle` only to a newly captured compatible bundle. The complete mandatory map is in the campaign example. Source-pinned registration remains unqualified until the selected Azure deployment is rehearsed.


## Pilot repairs and source reproducibility

Native E2 acquisition matches both the node ID and source endpoint. This prevents a delayed sample from the previous protocol being selected when protocols reuse node IDs. The evaluator checks the endpoint independently. Automatic image discovery reads the application image from the edge cluster and NATS from the cloud cluster.

Repository text uses LF line endings on Windows and Linux. Capture registration still hashes exact file bytes; changing line endings invalidates a pin. After changing registered sources, regenerate the pending catalogue with `scripts/azure_capture_catalogue.py --output config/experiments/azure-capture --refresh-pending`. A refreshed catalogue still requires deployment qualification; local tests do not qualify it for formal collection.

The Linux experiment-driver installer prepares `/var/lib/eirvah-study/campaign-locks`, owned by the driver user with mode `0700`. Verification checks that directory without creating it. Existing lock files are preserved, and unsafe ownership, permissions or symbolic links cause setup to fail. A custom campaign lock path needs its own matching preparation.

The subsequent E1 capacity revision is described in [E1 worker capacity](e1-worker-capacity.md). It retains one-vCPU benchmark replicas, reserves 2 GiB each and uses larger D3 cloud worker VMs. It still requires deployment qualification before formal experiments.
