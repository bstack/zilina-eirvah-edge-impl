# D3 campaign runner

The current D3 collection design is the [frozen protocol and analysis plan](d3-formal-protocol-frozen.md). Use the frozen profile with the [administrative reset amendment](d3-reset-administration.md) and its explicit operating configuration; earlier draft/review descriptions below are retained for context. Freezing does not authorise deployment or waive runtime qualification.

The campaign runner is separate from Terraform and application deployment. It operates on an **existing, explicitly bound D3 deployment**. Planning and evaluation work offline. Execution requires `run --execute`; a command without that flag only prints the plan.

## What is implemented

- A reproducible schedule: eight fixed-replica E1 cases, three waveform/HPA cases, two processing-isolation cases and four E2 cases per paired block. Five blocks produce 65 E1 and 20 E2 runs. Variant order alternates; the rate order uses a recorded seed. Each source-addition comparison retains before-then-after order.
- Session time checks, per-deployment locks, progress output, reset/capture/park actions, cooperative cancellation and evidence export. Unconfirmed cleanup retains the lock and prevents another campaign from proceeding. Journals must survive resets and parking.
- Independent checks of raw per-ID schedules, submissions, completions, native-write journals, readback values, resource samples and unfinished-ID trajectories. A successful child exit or a saved `pass` summary is insufficient.
- E2 identity/unit/type/behaviour comparisons, consumer code/config hashes and three **distinct source updates** for the warmer response. Repeated polls of the same update do not qualify.
- Separate command-processing and protected end-to-end command latency. Worker CPU allocation is integrated over time; CPU usage is retained separately and is not substituted for allocation.
- Offline re-evaluation across sessions and paired run-level effect analysis. A passing highest tested load leaves capacity censored. Partial blocks cannot establish the complete comparison. The supported analysis implementation is a seeded 95% paired percentile bootstrap with at least 10,000 resamples; its use and final block count still require prospective approval.

A valid capture can miss a performance budget. Such a run is retained as `completed_with_budget_misses`, rather than discarded or retried until it passes. Safety violations and invalid measurements stop further cases. Missing evidence remains invalid/unknown.

## Targeted calibration

The separate [targeted calibration configuration](azure-targeted-calibration.md) uses the existing reset/capture/E0/export lifecycle while selecting at most six engineering captures. It does not require freezing the draft profile before choosing rates. Calibration reports are explicitly excluded from formal pooling; all formal gates below remain in force.

## What still blocks formal collection

The [post-calibration D3 protocol review](d3-formal-protocol-review.md) now records the selected E1 rates (125/375/750/1,125), the separate 5/s E2 workload and the confirmed ten-minute formal measurement window. Its separate v4 profile remains ready for freeze review; the original draft and historical reports below are retained.

The [30 December qualification review and targeted calibration plan](d3-targeted-calibration-plan.md) supersedes the earlier pending-engineering status. The completed D3 deployment produced ready E0 evidence and a valid, accepted HPA-only capture after the driver repair. Eight short steady captures remain diagnostics because they do not establish the five-minute backlog criterion.

Formal collection is still deliberately blocked: the profile is a draft, common rates and prospective analysis are unset, and a reviewed source-matched qualification record and actual-deployment E0 bundle are required. The [offline memory review](azure-capture-memory.md) now supports a finite 1,000,000 measured-ID allowance, with separate warmup and command bounds. It resolves the record-memory prerequisite for the proposed calibration rates; deployment qualification, common-rate selection and profile approval remain outstanding. Scientific acceptance thresholds are unchanged.

Before a formal run:

1. Calibrate four common rates on the selected VM deployment. Agree the measurement/analysis design and final block count, then save a separately reviewed frozen profile. Do not edit the draft status merely to bypass the gate.
2. Qualify the implemented E1/E2 capture adapter against the contract below on the selected driver. Review the benchmark endpoints, native-source comparison, source-addition task, protected writes, resource collection and restoration paths. The generated registration remains blocked pending that rehearsal.
3. Pin the complete mandatory E0 case/expected-verdict inventory, including negative cases. It must cover C01ÃƒÂ¢Ã¢â€šÂ¬Ã¢â‚¬Å“C13 in `conformance-reference-v2.2.json`; family coverage alone is not evidence that every obligation has been exercised.
4. Review the adapter qualification record and its complete dependency inventory. Confirm the equivalent-work comparison, workload generation, journal reconciliation and timestamp origins. Qualifying a source hash is an engineering review, not a security sandbox or a proof of scientific validity.
5. Deploy through the existing separately authorized procedure, verify the integrated host/network corrections, and prepare the owned Linux experiment driver. Those steps are outside this runner.

D1/D2 and OpenStack execution are not added by this D3 implementation. Existing time/cost estimates remain estimates. The runner does not create, destroy or deallocate VMs, inspect billing, or implement a monetary spending cap. The session deployment/teardown watchdog remains a separate responsibility. A timed-out process can outlive cancellation; the runner records that uncertainty instead of claiming cleanup.

## Offline commands

From the repository in PowerShell:

```powershell
uv run python scripts/azure_campaign.py plan `
  --config config/experiments/azure-campaign-d3.example.json

uv run python -m pytest tests/scripts/test_azure_campaign.py -q
```

The first command currently lists the collection blockers and schedules no invented rates. The tests use deliberately synthetic records and temporary subprocess adapters. They do not contact Kubernetes or Azure and do not produce scientific evidence.

After qualification, an attended **Linux driver** execution would take this form. These are instructions only, not commands run by this change:

```bash
python scripts/azure_campaign.py run --execute \
  --profile /private/acceptance-frozen.json \
  --config /private/campaign-d3.json \
  --driver-prefix /private/prepared-driver \
  --blocks 1 \
  --output /private/campaign/block-01 \
  --export-dir /mounted-durable-evidence/block-01
```

Use a new output and export directory for every session. Keep all campaigns for the same deployment on the **same lock directory**. If a lock survives, inspect the recorded PID, child processes, remote workload and private evidence before resolving it; do not delete it simply to retry. Verify that the export destination is actually outside disposable VMs. The copy receipt verifies file hashes, not the physical durability of the destination. Windows local test directories do not substitute for Linux permissions on formal driver evidence.

Re-evaluate and combine exported blocks without cloud access:

```bash
python scripts/azure_campaign.py analyse \
  --profile /private/acceptance-frozen.json --config /private/campaign-d3.json \
  --runs /evidence/block-01 /evidence/block-02 /evidence/block-03 /evidence/block-04 /evidence/block-05
```

Pooling rejects changed profiles/configurations, duplicate case IDs, foreign bindings and changed exported files. It recomputes assessments from raw evidence, ignoring saved assessment summaries. An interrupted or partial set remains incomplete. Source-addition effort still requires the retained human task record; repeated workload blocks are not independent developer-effort trials.

## Adapter contract

The campaign passes no secrets on the command line. A reviewed Python entrypoint receives only:

```text
--action preflight|reset|capture|park --request REQUEST.json --output FRESH_DIRECTORY
```

The adapter inherits the prepared driver's environment and explicit Kubernetes bindings. Retrieve credentials through the existing protected mechanisms; never put credentials or command payload secrets into stdout/stderr. Logs and raw evidence are private. The runner verifies the entrypoint and every declared input SHA-256 before **each** action. The inventory must include capture helpers, golden profiles and relevant configuration; undeclared imports are not automatically discovered.

Adapter registration:

```json
{
  "scope": "azure_formal",
  "entrypoint": {"path": "scripts/azure_capture.py", "sha256": "REPLACE_WITH_REVIEWED_SHA256"},
  "inputs": [{"path": "config/experiments/e2-golden.json", "sha256": "REPLACE_WITH_SHA256"}],
  "qualification": {"path": "config/experiments/azure-capture/qualification.json", "sha256": "REPLACE_WITH_SHA256"},
  "control_timeout_s": 120,
  "cancellation_grace_s": 30
}
```

Use the generated registration under `config/experiments/azure-capture/`; its qualification status deliberately remains pending. Qualification JSON requires `status: qualified`, `scope: azure_formal`, the exact `entrypoint_sha256`, and `input_sha256` computed by `azure_campaign.digest(inputs)`. The configuration's pinned `conformance_reference` identifies the revised mathematical mapping. The complete mandatory case map uses IDs such as `C08.expired-command` with expected `pass` or `fail`, not a list of success-only checks.

Every action writes `evidence.json`, bound to the exact `request_sha256`, with `cleanup_confirmed: true` only after it has stopped its owned temporary work. The runner uses `study_child.py` to request cooperative cancellation so adapter `finally` blocks can run. Action-specific requirements:

| Action | Required evidence |
| --- | --- |
| `preflight` | Read-only readiness and exact bindings; all mandatory E0 case IDs with expected/observed verdicts. Each proof has a safe relative `evidence_path`, SHA-256 and copied JSON containing `case_id`, `observed` and this preflight's `request_sha256`. Re-evaluate the underlying existing checks against the live deployment; do not relabel old local reports. |
| `reset` | `reset: pass`, `history_preserved: true`; establish the case's declared baseline through the controlled paths. Revert the source-addition fixture to its correct before/after condition without clearing execution ledgers. |
| `capture` | The raw fields below, including warmup/measurement/drain fences and native outcome evidence. |
| `park` | `parked: true`, `history_preserved: true`; stop owned generated traffic and restore a declared plant state. |

Capture JSON has schema version `1.0`, scope, case ID and request hash. Raw arrays:

- `window`: `clock: driver_monotonic`, `warmup_s`, `measurement_s`, `drain_s`. Primary submission-to-correlated-ack latency uses the same driver clock. Formal execution also rejects a capture process that exits before its claimed warmup and measurement period.
- `requests`: **one record for every planned identity**, including unsent/failed/unresolved work. Include `id`, `flow` (`command`/`data`), `scheduled_s`, `submitted_s`, `completed_s`, `status`, `native_effect_count`. Missing times are JSON null. Times are offsets on the declared measurement clock; schedule offsets must match the committed constant-rate or low/high/low segments. For completed commands include `native_readback_s`, `expected_native_value`, `observed_native_value`. Isolation cases additionally require a correlated `processing_span` with worker-local start/end nanoseconds, clock domain and worker identity, plus driver processing-request/reply times. Cross-host clock subtraction is not accepted. Legacy driver-only synthetic spans are restricted to local validation.
- `native_journal`: scoped raw effect records with unique `effect_id`, `command_id`, `authorized`; reconcile per-ID effects. `safety` also contains `journal_reconciled`, `invalid_writes`, `duplicate_effects`. Unexpected writes and duplicate effects have zero allowance. This relies on a complete, qualified native-journal capture, not just application approvals.
- `resources`: one sample per target/slot containing `target` (`edge`/`cloud`), `t_s`, expected pod UIDs, a `pods` map and `allocated_vcpu`. Each pod has `cpu_cores`, `memory_bytes`, `requested_vcpu` and an explicit `benchmark_worker` boolean. Summed selected-worker allocation must equal `allocated_vcpu`. Retain expected identities even when a scrape fails. The evaluator checks coverage and gaps per target and integrates allocation with a left-step convention.
- `backlog`: measurement-wide `t_s`/`unfinished` points at the resource interval. Retain the actual ID reconciliation that produced the trajectory. The growth allowance and final-five-minute least-squares slope are implemented explicitly; profile strings are never evaluated as code.
- For E2, `semantics` covers OPC UA, Modbus and S7, each with expected/observed identity, unit, type and behaviour; `consumer_before`/`consumer_after` contain comparable nonempty code/config SHA-256 maps. `thermal` contains command ID, setpoint and ordered updates with distinct source-update IDs, elapsed seconds and temperature. Time originates at the correlated setpoint write. Record uncertainty/clock evidence in the adapter's retained supporting files.
- For HPA cases, `hpa.up` and `hpa.down` contain trigger/readiness times and desired/ready replica counts. Retain the underlying scaler observations alongside this normalised form.

Three separate conclusions remain visible: **capture validity**, **acceptance budgets**, and **paired effects**. None of these by itself proves the whole thesis or substitutes for the retained conformance obligations.

## Mandatory E0 preflight

The [E0 provider](campaign-e0-preflight.md) now connects the pinned C01Ã¢â‚¬â€œC13 obligation map to raw evidence replay, deployment/freshness checks and retained request-bound proofs. Preflight stays read-only. Compatible Azure evidence is still required; saved local reports are not promoted to Azure results.

The remaining live E0 collectors now have an explicit D3 execution path: see [Azure E0 collection and prerequisites](azure-e0-collectors.md). Collection is separate from the read-only campaign preflight. The saved engineering E0 bundle passed on the completed Azure deployment; a recreated deployment must satisfy the current identity and freshness checks with matching runtime evidence.
