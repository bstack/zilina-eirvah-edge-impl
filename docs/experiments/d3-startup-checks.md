# D3 startup fixes

Both known startup follow-ups are implemented and tested locally. No Azure resource was created or contacted, and the application image and scientific acceptance budgets are unchanged. The source-pinned adapter under `config/experiments/azure-capture-startup/` remains pending deployment qualification.

## Cloud-init completion

Bootstrap requests `cloud-init status --wait --format json`. Its Ansible filter requires completed status and empty error lists, including any reported initialization/configuration/final stages. A nonzero exit is accepted only for code 2 accompanied by the exact Azure IMDS reprovision-data 404 warning captured in the previous session. Other warnings, severities, errors, incomplete status and malformed JSON still fail. A clean successful boot remains accepted.

After host ownership checks, the accepted raw status and return code are retained in `/var/lib/eirvah-bootstrap/cloud-init.json`, owned by root with mode 0600 inside the existing 0700 evidence directory. Unknown failures are not suppressed or converted into successful bootstrap evidence.

## Broker-ready startup gate

The existing decision agent emits `decision_agent_ready` only after connecting to RabbitMQ, binding/consuming its result queue, connecting to MQTT and subscribing to its configured topics. The driver now waits for that existing event rather than treating an available pod as sufficient.

The read-only gate requires exactly one nonterminating Running/Ready decision-agent container. It reads current-container logs from that container's start time, rejects older events and requires the same pod UID, container ID, restart count and start time in two observations two seconds apart. A restart, replacement or transient query failure resets the stability check. The wait is bounded to 90 seconds; command execution, journals and measurement baselines do not begin when it fails.

Successful preflight retains the pod/container identities, event/start timestamps, stable-observation count and log hash under `preflight.edge.decision_agent_startup`. The shared D3 preflight is used by the functional pilot and campaign/capture paths. Planning without `--execute` remains offline.

This is startup admission, not a continuous broker-health guarantee. Subsequent disconnects and command recovery retain their existing handling and evidence requirements. If the current container's readiness event is unavailable, the gate fails closed rather than inventing a pass.

## Local verification

The bootstrap tests evaluate the actual YAML `failed_when` expression with the shipped filter, including clean boots, the exact warning, nested warnings, actual/stage errors, unknown warnings/severities, invalid return codes and malformed JSON. These are local policy/YAML tests, not an Ansible installation on a remote host.

Driver tests cover delayed initial broker readiness despite pod availability, stale/unstructured events, duplicate/terminating/unready pods, replacement/restart identities, transient log-query failures, and a failed gate stopping the real pilot orchestration before any baseline or native I/O. Capture and campaign regression tests exercise the dependent paths without Azure access.

```powershell
.venv/Scripts/python.exe -m pytest deploy/bootstrap/tests/test_bootstrap.py tests/scripts/test_d3_startup.py tests/scripts/test_d3_pilot.py tests/scripts/test_azure_capture.py tests/scripts/test_azure_campaign.py tests/scripts/test_azure_capture_capacity.py -q
```

The remaining next session is targeted calibration with fresh deployment-bound E0 evidence and reviewed source pins. These local startup fixes do not freeze the draft profile, qualify a new deployment or request another full HPA run.
