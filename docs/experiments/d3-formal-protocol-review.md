# D3 formal experiment settings after calibration

This historical review is superseded for formal D3 collection by the [frozen protocol and analysis plan](d3-formal-protocol-frozen.md), approved by the study owner. The review below is retained as recorded before the freeze.

Status: ready for freeze review. No Azure run or spending is authorised by this document. The original draft and saved calibration remain unchanged.

This records the settings for the next collection phase. The user confirmed retaining ten-minute formal measurement windows. Final review of the analysis and repetition count is still required; no approval from Ales is asserted.

## Selected settings

| Setting | Value |
| --- | --- |
| E1 common data rates | 125, 375, 750 and 1,125 records/s |
| E2 common nominal rate | 5 records/s for both variants, before and after source addition |
| Protected commands | 1/s throughout measurement; same workload across variants |
| Warmup / measurement / maximum drain | 120 / 600 / 180 seconds |
| Resource sampling | Every 5 seconds |
| Proposed repetitions | Five paired blocks |
| Proposed analysis | Paired run-level percentile bootstrap, 95% interval, 10,000 resamples, seed 20261230 |
| Safety | Zero unexpected invalid writes or duplicate effects; complete ID accounting |
| Existing performance budgets | Command p95 <=1 s; command and data completion >=99%; offered schedule >=98%; existing backlog, resource and native-response checks |

The full budgets and effect thresholds are copied unchanged from v3 into the [v4 review profile](../../config/experiments/acceptance-criteria-azure-v4.review.json). These are experimental criteria, not validated factory SLAs. The [campaign configuration](../../config/experiments/azure-campaign-d3.review.json) includes the complete 204 expected E0 verdicts and the proposed analysis. The profile remains unfrozen and analysis approval remains false.

E2 has its own explicit `run_design.e2_nominal_rate`. It does not inherit the 375/s E1 point. Both integration variants cover OPC UA, Modbus and S7 at the same nominal workload; source addition remains a before/after comparison. Older draft profiles retain their planning fallback, while a frozen profile without an explicit E2 rate is blocked.

## Why these rates

The [calibration review](../../config/experiments/d3-calibration-rate-review.json) records the six valid assessments and evidence archive hash. One replica passed at 500/s and missed the performance budgets at 750/s and 1,000/s. All work completed at 750/s, but backlog/stability limits were missed. Three replicas passed the 1,125/s check. Both E2 variants passed the nominal 5/s checks.

125 and 375 are 25% and 75% of the 500/s lower pass point. 750 is an observed budget miss and 1,125 is 1.5 times that rate. These points are selected for the formal comparisons; they are not established maximum capacities.

The first two calibration measurements lasted 600 seconds; the other four lasted 300 seconds with a shorter drain. They support exploratory rate selection only. Formal comparisons will all use the same 600-second measurement window. Calibration observations are excluded from the formal paired analysis, and the earlier incomplete journal-overflow attempt stays excluded.

The highest three-replica rate passed, so its maximum capacity is not bracketed. The current capacity estimator can therefore return **unknown** on this grid. Report the observed supported-load bounds and that limitation. Do not invent a maximum, convert a missing bound into a pass, or add rates after seeing formal results without a separate recorded protocol revision. Other E1 comparisons remain assessable.

## Collection and analysis

Each block contains eight fixed-replica cases, three waveform/HPA cases, two processing-isolation cases and four E2 cases: 17 runs per block, 85 runs in total. The existing runner seeds rate order and alternates variant order; E2 source addition always follows its before condition. Source-addition effort remains one recorded task per variant, descriptive evidence from one operator.

Each reset parks the plant, archives the writer journal and verifies a fresh writer process with the same durable command ledger before preparing the next case. A failed reset stops collection. Ledgers are not cleared within recovery checks.

Retain raw schedules, completions, failures, unfinished work, device effects, resource samples and reset receipts. Distinguish invalid evidence from a valid budget miss. A valid miss is retained; technical failures are diagnosed and any replacement attempt linked explicitly. Do not repeat valid runs until they pass. Missing pairs or censored capacity remain visible in the report.

Run-level paired effects are the statistical units; individual messages are not independent experimental repetitions. Five blocks and a bootstrap interval do not guarantee statistical power. The proposed method and final count must be reviewed before freezing. Use p95; p99 is disabled. Compare effect estimates and intervals with the existing practical thresholds, including results showing no improvement.

## Time and remaining release gates

At maximum drain and the existing two-minute reset allowance, a block needs 289 minutes (4 h 49 min) before provisioning, E0, export or teardown. Across five blocks that is 24 h 5 min of run/reset allowances. Drain may finish sooner; resets and administrative work may take longer. These are scheduling allowances, not a new cost quote or an extension of a previous session authorisation. A complete block does not fit the previous four-hour session limit. Agree bounded sessions and watchdog limits before deployment.

Remaining gates are:

1. Review the final analysis/count and record the freeze in a separate profile revision. Rates and the ten-minute window are now explicit.
2. Qualify the current source-matched capture adapter, including the new writer reset, and supply E0 evidence matching the actual deployment. Historical runtime evidence from destroyed VMs does not qualify a new deployment.
3. Refresh the Azure session inputs and obtain execution authorisation for its time/spend limit, export and teardown. No blanket repeat of unrelated engineering checks is prescribed here.

D1/D2 and real OpenStack remain separate deployment demonstrations. This D3 review does not qualify or run them.

## Offline preview

```powershell
.venv/Scripts/python.exe scripts/azure_campaign.py plan `
  --profile config/experiments/acceptance-criteria-azure-v4.review.json `
  --config config/experiments/azure-campaign-d3.review.json
```

This prints the 85-case schedule and remaining blockers. It performs no cluster I/O and provisions nothing. `profile_reference` in the review configuration records provenance; the CLI still requires the explicit `--profile` argument. The review configuration now includes the source-pinned adapter and [saved-evidence qualification update](d3-post-calibration-qualification.md). Its registration remains pending deployment qualification; actual deployment-bound E0 evidence is deliberately absent.
