# Frozen D3 formal protocol and analysis plan

The D3 E1/E2 settings and analysis are frozen by Billy Stack's explicit study-owner instruction, before main collection. This approval does not assert supervisor approval and does not authorise Azure deployment or spending. D1/D2 and OpenStack remain separate deployment demonstrations.

The [freeze receipt](../../config/experiments/d3-formal-freeze-v1.json) records the approval, file digests, deterministic schedule digest and offline validation. The [frozen profile](../../config/experiments/acceptance-criteria-azure-v4.d3.frozen.json), [campaign configuration](../../config/experiments/azure-campaign-d3.frozen.json) and [analysis plan](../../config/experiments/d3-analysis-plan-v1.frozen.json) are separate revisions. The preceding drafts, reviews and saved engineering evidence are preserved.

## Collection settings

| Setting | Frozen value |
| --- | --- |
| E1 common rates | 125, 375, 750 and 1,125 records/s |
| E2 nominal rate | 5 records/s for both variants and both source-addition phases |
| Protected commands | 1/s |
| Warmup / measurement / maximum drain | 120 / 600 / 180 seconds |
| Resource sampling | Every 5 seconds |
| Repetitions | Five paired blocks, 17 runs per block |
| Timed comparisons | 40 fixed-replica, 15 waveform/HPA, 10 isolation and 20 E2 runs: 85 total |
| Order | Existing alternating variant order and seeded rate order; E2 before precedes after |
| Analysis | Paired run-level percentile bootstrap, 95% intervals, 10,000 resamples, seed 20261230 |

Scientific acceptance budgets and practical effect thresholds are unchanged. In particular: command p95 <=1 second, data and command completion >=99%, achieved schedule >=98%, complete ID accounting, and zero unexpected invalid writes or duplicate effects. All existing backlog, native response and resource-coverage checks remain in force. Implementation policy deadlines are not industrial SLAs.

Each normal reset parks the plant, archives the writer journal and verifies a fresh writer with the same durable command ledger/PVC before the next capture. A reset failure prevents measurement. No ledger clearing is permitted to manufacture recovery success.

## Frozen analysis decisions

The experimental unit is a paired run comparison within a block. Bootstrap the five block effects with replacement and report their mean, all five effects and the unadjusted per-effect 95% interval. Messages and repeated polls are not independent experimental replicates. Five blocks do not guarantee statistical power or precise coverage; these intervals do not establish an omnibus claim across endpoints.

For fixed capacity, the within-block effect is the three-replica highest accepted grid rate divided by the one-replica rate, minus one. The practical threshold is 0.5. Both variants require a monotonic pass/miss bracket; an all-pass, all-miss or nonmonotonic grid leaves capacity unknown. The highest accepted grid rate is not an exact continuous maximum. The highest three-replica calibration rate passed, so censoring remains a realistic outcome on this grid. Retain the supported-load bounds and do not invent a maximum.

For processing isolation, the effect is `1 - separate/shared` worker-processing p95; the practical threshold is 20%. For HPA compute saving, use `1 - HPA/fixed-three` allocated benchmark-worker vCPU-time; the practical threshold is 20%. Keep CPU usage distinct from allocated compute. For these bootstrap endpoints and bracketed capacity, support requires the mean effect to meet its practical threshold and the lower interval bound to exceed zero improvement. This does not claim the entire confidence interval exceeds the practical threshold.

The HPA command-latency check uses the mean paired p95 penalty relative to fixed-three, with a maximum of 10%; it is a descriptive budget check, without a bootstrap confidence claim for that endpoint. Worker-local processing p95 and protected end-to-end command p95 remain distinct metrics. Use p95; p99 is disabled.

E2 compares the same native workload and semantics for OPC UA, Modbus and S7. The consumer-stability claim requires zero canonical downstream consumer changes and at least one legitimate source-specific change after addition, across complete paired observations. Review the retained before and after semantic checks before declaring that claim; a generated support label does not override a semantic failure. Source-addition effort is descriptive evidence from one task per variant by one operator; workload repetitions are not independent developer-effort trials.

Keep capture validity, acceptance budgets and paired effect support separate. Valid performance misses remain in the data. Preserve failures, planned IDs, unresolved work and missing resources. Do not impute missing observations, zero-fill missing usage or count unfinished requests as zero latency. Report p95 alongside completion/failure/unresolved counts.

Calibration, local synthetic tests and earlier engineering qualifications are excluded from formal pooling. Pool only compatible frozen profile/configuration revisions with retained raw evidence and confirmed export/parking/cleanup provenance. Missing or invalid pairs remain unknown; a valid negative result is still a usable result. Do not retry valid misses until they pass or silently substitute technical attempts. Any replacement selection or substantive protocol change needs an explicit recorded revision/rationale before further collection. Do not overwrite this freeze.

## What remains before execution

Profile and analysis approval are now recorded. The [saved-evidence qualification reconciliation](d3-post-calibration-qualification.md) remains valid within its recorded scope; its earlier outstanding freeze item is resolved by this receipt, without rewriting that historical review.

The remaining release checks are source-matched adapter qualification, confirmation of the automated first reset on the actual writer, and current deployment-bound startup/E0 evidence. These can be addressed during the next authorised preparation phase. Freezing does not promote the pending adapter registration to deployment-qualified.

A block allows up to 289 minutes (4 h 49 min) for runs, drain and resets, before provisioning, E0, export and teardown. The five blocks allow 24 h 5 min in total for those run/reset windows. The inherited six-hour runner ceiling is a technical maximum, not a new authorised session. Agree time/spend limits and the external watchdog/export/teardown procedure separately before deployment. Historical infrastructure prices remain dated estimates.

## Offline planning command

```powershell
.venv/Scripts/python.exe scripts/azure_campaign.py plan `
  --profile config/experiments/acceptance-criteria-azure-v4.d3.frozen.json `
  --config config/experiments/azure-campaign-d3.frozen.json
```

Both explicit paths matter: the CLI default still refers to the historical draft. This command only plans locally. Runtime E0 remains a reported blocker, and the independent adapter validator rejects the pending qualification record. No Azure operations were performed to freeze or validate this plan.

Offline verification: the real CLI produced all 85 cases; every request passed the adapter validator without executing it; scientific acceptance budgets were unchanged; source/plan pins matched; pending qualification remained refused. Thirteen existing analysis, censoring, pooling and E2-rate regression cases passed. No application, runner or evaluator code was changed by the freeze.
