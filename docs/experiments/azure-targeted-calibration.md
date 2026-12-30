# Running the targeted D3 calibration

The runnable configuration is [d3-targeted-calibration.json](../../config/experiments/d3-targeted-calibration.json). It pins the draft acceptance profile, agreed calibration design, runner, complete E0 policy and current adapter registration. Calibration does not require inventing four formal rates or marking the draft frozen: selecting those rates is its purpose.

This preparation did not contact or deploy to Azure. The configuration is executable once the actual D3 deployment, prepared driver, fresh E0 bundle and authorised session details are supplied. It does not create VMs, enforce a dollar limit or destroy Azure resources. Use the existing authorised infrastructure lifecycle and external budget/deadline watchdog, including off-VM export and teardown.

## Safe local preview

From the repository in PowerShell:

```powershell
.venv/Scripts/python.exe scripts/azure_calibration.py plan
```

This validates source pins and prints the first 500/s probe, six-capture ceiling and remaining private inputs. It does not contact a cluster. `run` without `--execute` also stays offline and reports `NOT EXECUTED`.

## What the runner selects

| Stage | Maximum | Rule |
| --- | ---: | --- |
| Fixed one replica | 3 captures | Start at 500/s. After a valid pass use 1,000/s; after a valid budget miss use 250/s. Bisect an observed pass/miss bracket on the 25/s grid, or use 1,500/s if both first probes passed. |
| Fixed three replicas | 1 capture | Use the next 25/s grid point at or above 1.5 times the observed one-replica upper miss rate, only if a pass/miss bracket exists and the rate is at most 1,600/s. |
| E2 canonical/before | 1 capture | Common nominal rate of 5/s, using the existing native-read comparison. |
| E2 source-specific/before | 1 capture | The same 5/s rate and measurement settings. |

Every Azure capture retains 120 seconds of warmup, 600 seconds of measurement, up to 180 seconds of drain, one protected command/s and the existing five-second resource sampling. Resets and native journals use the established adapter. No HPA, isolation, source-addition-after or formal paired-block runs are added.

A valid budget miss is retained and can bracket the next rate. Invalid coverage, identity or safety evidence stops collection. Two initial misses leave an upper/censored bound; the runner does not invent a lower pass point or spend the third probe guessing. Three passing one-replica probes leave a lower/right-censored bound. If a valid bracket or permitted high rate is unavailable, the three-replica check is skipped, both independent E2 checks can still run, and the report requires rate review. No high rate is clipped to make an improvement claim easier to satisfy.

The report proposes four common E1 rates only when the observed bracket and high-rate check support four distinct increasing points. The first two are the nearest 25/s grid points to 25% and 75% of the lower pass bound, with half-grid ties rounded upward. E2 needs the same accepted nominal rate for both variants. A valid three-replica budget miss is usable evidence. Proposed rates remain subject to review; no profile is modified or frozen.

## Private inputs for a future authorised session

Copy [the private template](../../config/experiments/d3-targeted-calibration.private.example.json) outside the checkout. Supply:

- `adapter_options.e0_bundle`: the newly captured compatible E0 bundle for the actual deployment.
- `lock_directory`: the existing deployment-wide campaign lock directory, normally `/var/lib/eirvah-study/campaign-locks`.
- `calibration_session.started_at_utc`: the actual infrastructure-session start, including provisioning time.
- `collection_deadline_utc`: no later than three hours after that start.
- `session_deadline_utc`: no later than four hours after that start and at least one hour after the collection cutoff.

Use timezone-qualified ISO timestamps. Private overrides cannot change the reviewed rates, profile, source pins or selection rules. Null template values deliberately block execution. Check quota, VM availability, SSH access and the fresh Terraform plan separately before authorising that session. There is no standing spending approval in this configuration.

Once the deployment, driver, runtime E0 evidence and external watchdog are ready, the future Linux-driver command is:

```sh
.venv/bin/python scripts/azure_calibration.py run \
  --private-config /private/d3-calibration.json \
  --driver-prefix /opt/eirvah-driver \
  --output /var/lib/eirvah-study/calibration/SESSION \
  --export-dir /mnt/eirvah-evidence/calibration-SESSION \
  --execute
```

Use fresh, private output/export directories outside the checkout. The export path must be separate from the run directory. A verified copy on the driver is not automatically an off-VM backup: transfer and verify evidence outside the VM before teardown, or use an appropriate mounted evidence destination. This command runs measurements against existing resources; it does not provision infrastructure or confirm Azure cleanup.

The runner accounts for time already spent before launch. It stops admitting new full captures before the absolute collection cutoff, preserves parking/export time and never shortens a scientific window to fit. Administrative overhead can reduce the number of completed captures. There is no automatic retry-until-pass or resume; partial and failed runs remain retained for review.

## Evidence and formal-result separation

The existing read-only driver/deployment preflight and all 204 mandatory E0 expected verdicts remain required before fixture changes. A pending source-matched adapter registration is permitted specifically for engineering calibration; the formal runner still requires a qualified registration, frozen profile, calibrated rates and approved analysis.

Top-level reports use `azure_calibration` (or `local_calibration` in software tests), `formal_results: false`, explicit case choices and calibration-only assessments. Requests keep the existing Azure adapter wire scope for compatibility but carry `calibration_only` and `rehearsal_only` markers. Formal campaign configuration and raw-result pooling reject these records. Calibration is not pooled into the formal paired blocks.

Each capture retains requests, raw evidence and independent assessment; the session retains its profile/configuration, report and verified export. Valid budget misses remain visible. Missing cleanup confirmation preserves the existing lock and partial evidence instead of launching further work.

## Local verification and memory compatibility

Local tests run real subprocesses using the established synthetic adapter fixture and a declared reduced local rate scale. They exercise six-step selection, reset/capture/assessment/parking/export, censored outcomes, invalid evidence, cleanup failure, absolute cutoffs, dry-run behavior, all mandatory E0 mappings and exclusion from formal pooling. Synthetic/native-field fixtures are software tests, not Azure or industrial measurements. Reduced local windows/loads are refused for Azure calibration.

The incremental JSON writer, strict reader, bounded capture implementation, evaluator and raw-evidence release behavior are retained. The campaign file changed to add calibration control flow; its historical memory-review source hash is not relabelled as a new measurement. The readiness record verifies that the measured writer/reader code and capture sources are unchanged. No application image rebuild is required.

The [readiness record](../../config/experiments/d3-calibration-readiness.json) retains source/configuration hashes, local test results and the remaining lease-specific inputs.
