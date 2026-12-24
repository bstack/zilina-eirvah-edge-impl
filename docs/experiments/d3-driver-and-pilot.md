# D3 driver setup and bounded pilot

Implemented for local validation; no Azure resources have been created or changed. This supplies a pilot execution path, not the full comparative E1/E2 campaign or an infrastructure scheduler. The original local study/rehearsal mutation guards are retained.

## Linux driver preparation

Use a clean committed checkout on the Terraform-created Ubuntu 24.04 x86_64 D3 driver. Keep the installation prefix outside the checkout. The installer checks `/etc/eirvah-infrastructure.json` for D3 and the experiment-driver role before changing the host. It installs Git and basic Python tools, then verifies the selected source commit and clean tree before creating environments.

```bash
# Local planning only; no installation or host connection.
sh deploy/bootstrap/setup-driver.sh plan --prefix "$HOME/eirvah-driver" --revision "$(git rev-parse HEAD)"
sh deploy/bootstrap/setup-driver.sh install --prefix "$HOME/eirvah-driver" --revision "$(git rev-parse HEAD)"
# Future installation, only on the owned driver after authorization:
# sh deploy/bootstrap/setup-driver.sh install --prefix "$HOME/eirvah-driver" --revision "$(git rev-parse HEAD)" --execute
```

The controller, pinned uv tools and experiment runtime have separate environments. The runtime is installed from `uv.lock` using `uv sync --frozen`. The driver gets a checksum-verified k3s binary used only as a kubectl client wrapper; no Kubernetes server is started. Terraform, Azure CLI and Docker remain operator-side tools. The installer uses noninteractive sudo for apt packages and does not SSH, provision or publish images.

A successful install writes a private `receipt.json`, including source/lock identity, tool verification and installed runtime package versions. A failure retains an incomplete receipt and prefix for diagnosis; it does not pretend to have rolled back host package installation. Select a fresh prefix after inspecting a failed attempt. No private research key is copied by this installer.

```bash
# After an authorized successful installation:
. "$HOME/eirvah-driver/environment.sh"
"$HOME/eirvah-driver/runtime/bin/python" scripts/driver_setup.py verify --prefix "$HOME/eirvah-driver"
```

Use the explicit controller Python for installation/scenario commands and the explicit runtime Python for the pilot, avoiding accidental dependency mixing. Review required DNS/package/registry access before starting a paid session.

## Plan before execution

```powershell
.\.venv\Scripts\python.exe scripts/d3_pilot.py plan
.\.venv\Scripts\python.exe scripts/d3_pilot.py run
.\.venv\Scripts\python.exe scripts/d3_pilot.py plan --local-rehearsal
```

Both `plan` and `run` without `--execute` read configuration only. No cluster commands, credential reads or application writes occur. The profile is `config/experiments/d3-pilot.json`: finite active duration, at most 120 seconds of generated workload, at most two generated commands/s and no more than 240 scheduled commands. The default has 30 seconds at one command/s and a 600-second active-operation limit. The older thermal engineering check retains its own 60-second timeout.

## Authorized D3 pilot

Use the two private kubeconfigs exported by bootstrap access, and source the driver environment. The external evidence directory must be outside the checkout; select mounted or synchronized storage outside all disposable VMs and verify that separately. File hashes alone do not prove off-VM durability.

```bash
export KUBECONFIG=/private/eirvah/d3/kubeconfigs/edge.yaml:/private/eirvah/d3/kubeconfigs/cloud.yaml
# Future execution only, after infrastructure/application deployment authorization:
# "$EIRVAH_DRIVER_PREFIX/runtime/bin/python" scripts/d3_pilot.py run --execute --driver-prefix "$EIRVAH_DRIVER_PREFIX" --state-dir /private/eirvah/d3/trust --output /private/eirvah/d3/runs/pilot-001 --export-dir /mounted-external/eirvah/d3
```

The runner verifies the driver receipt, both protected API endpoints, exactly three expected Ready nodes per cluster, D3 ownership labels, immutable images and available deployments before control traffic. It uses explicit `eirvah-d3-edge` and `eirvah-d3-cloud` contexts/namespaces. It does not create resources, generate/rotate trust, scale VMs, install HPA, execute Terraform or perform cloud teardown. The retained scenario trust file must already exist and remain private; credentials are not copied into reports.

## Local rehearsal

This mode accepts only the existing owned `kind-eirvah-link-edge` / `kind-eirvah-link-cloud` fixture. It uses the same bounded pilot workflow but labels every report `local_rehearsal`. It never counts as Azure or independent-host evidence. It does not create/reconcile those clusters.

```powershell
.\.venv\Scripts\python.exe scripts/d3_pilot.py run --local-rehearsal --execute --output results/d3-pilot/UNIQUE-RUN --export-dir C:/research-private/eirvah/pilot-exports
```

Choose a new output name. Existing runs/exports are not overwritten. A checkout-local lock prevents overlapping invocations from that checkout; this is not distributed multi-driver locking. Inspect any retained stale lock only after confirming its driver has stopped. Use one attended driver per fixture.

## What the pilot checks and captures

- Verified broker TLS and refusal of an untrusted CA; fresh selected MQTT observations reaching cloud.
- Five controls and native readback; out-of-range refusal; exact-ID replay; native bottle selection for a manual rejection. Manual target selection is a fixture check, not an assertion that the bottle passed an inspection.
- Conveyor rates at 0.8 and 0.4 m/s with predeclared two-bottle count-window tolerance and 0.25 m spacing; stop behavior; automatic warmer and inspection/rejection paths.
- A finite scheduled capper command stream alongside the plant's native telemetry. This is not a synthetic E1 throughput stress generator.
- Command IDs, publish confirmations, unresolved work and driver monotonic submission/result times; selected writer/validator journal segments and replay ledger evidence.
- Resource samples from metrics-server or authenticated kubelet-summary fallback, with source timestamps, pod UIDs, missing-container accounting and the backend recorded. No metrics-server install, insecure kubelet TLS flag or monitoring deployment is needed for fallback. The API identity needs node-proxy read access when fallback is used.
- Driver process CPU/RAM, clock probes and source hashes. This is not complete host/kernel/WireGuard profiling. Distributed clock-calibration conclusions remain for the existing rule evaluator; this runner retains raw clock evidence.

The active timeout stops further planned work and attempts parking. Each command/read/capture is also bounded. Cooperative finalization may take additional time for parking, sampler shutdown and at most five bounded journal probes plus a ledger read. This is not a hard spend cap or VM shutdown watchdog. Any unconfirmed park, interrupted capture or export failure remains explicit and blocks a complete successful invocation. It does not delete broker, source or command journals.

## Verdicts and exported evidence

`report.json` and `report.md` keep functional status, measurement validity and selected budget outcomes separate. Missing capture, duplicate workload IDs or insufficient offered load prevent a valid measurement. A valid latency-budget miss is retained as a budget failure, not discarded or relabelled as a functional failure. The descriptive p95 is reported with its observation count; it is not a precision or hypothesis claim. Full E0 obligations, E1/E2 comparisons, failure campaigns and E3 demonstrations remain outside this pilot verdict.

The runner reads/enforces the selected fields in `d3-pilot.json`; it does not claim to enforce every field in the main acceptance/budget draft. The 60-second warmer engineering check uses polls and does not establish the proposed formal 45-second, three-distinct-source-update criterion.

Every completed or interrupted run attempts a separate checksum-verified export, including raw report/resource/journal evidence and the readable report. The export directory contains `export-manifest.json`; the source gets `export-receipt.json`. A report's functional/measurement status does not establish export success: require the verified receipt and successful invocation. An export failure retains source evidence and produces a nonzero exit. The operator must verify the destination is off the disposable infrastructure before Terraform teardown.

Exit codes: 0 means the selected pilot checks and measurement coverage passed and the copy verified; selected budget misses are still visible. 1 indicates an explicit functional failure. 2 indicates unknown/incomplete evidence or a setup/export refusal. A valid main-study hypothesis result is not inferred from any of these codes.

The [application image and catalogue](ghcr-image-publication.md) are now published and verified locally. Live Azure quotas/credits, real VM/bootstrap validation, the comparative campaign adapter and main-study acceptance integration remain separate work. See the [pilot runbook](d3-pilot-runbook.md) for the full future provisioning/export/destroy sequence.

## Local implementation validation

The owned two-kind-cluster fixture was exercised with the default profile: 30 seconds at one command/s. The completed run is `results/d3-pilot/local-driver-fifth/`; a separate verified copy is under the operator's temporary `eirvah-d3-pilot-exports` directory. That temporary copy is on the same machine and is not an off-machine backup.

| Result | Observed |
| --- | --- |
| Functional checks | Pass, including five controls, arrivals, both automatic paths, protected links, selected cloud-validation/edge-write trace and exact replay |
| Command accounting | 30 scheduled, 30 published, 30 completed; unique workload IDs |
| Measurement validity | Pass; both cluster resource captures met the selected coverage/gap criteria; no capture errors |
| Selected latency budget | **Fail: descriptive p95 5.299 s, 30 observations, against 1 s** |
| Final state/export | Conveyor parked; separate copy checksums verified |

This is a usable local engineering pilot, not evidence that the draft latency target was achieved or that Azure performance is known. The pilot status separates functional/measurement validity from budget outcomes. The readable report and command-line summary now display budget outcomes explicitly; that reporting-only change was unit-tested after the live run. The original captured/exported run was preserved.

Four earlier attempts remain retained. They exposed sparse Modbus observations and inadequate workload scheduling. Restarting only the local Modbus subscriber restored its configured observation cadence; the precise cause of that live adapter state was not established. No journals were deleted and no freshness policy was relaxed. The runner now journals small command events rather than repeatedly rewriting the full capture and schedules submissions independently of replies, with at most 40 commands in flight. Replies are collected with existing bounded command timeouts; missed slots and unresolved work remain visible.

Validation includes the driver/pilot unit tests, existing control/scenario/study/resource/deployment regressions, Ruff checks, and Linux shell/plan-only checks with networking disabled. The installer execution path was tested with mocked host/package operations; a real Ubuntu driver installation still needs validation. No Azure resource, VM installation, registry publication or cloud application deployment was performed. Full E1/E2 comparisons and the remaining real-host checks in the runbook remain outstanding.
