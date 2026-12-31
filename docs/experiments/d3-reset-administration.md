# D3 administrative reset amendment

The first formal block stopped before its second measurement. That reset returned success and preserved history, but took 129.38 seconds against a 120-second administrative limit. The writer-journal restart itself took about 52 seconds, followed by fixture preparation. The runner correctly rejected the late result; the second capture never began.

## What changes

Reset gets its own **180-second** allowance. Preflight and parking retain 120 seconds, and capture retains the original scientific window plus 120 seconds of collection overhead. A successful child still fails if it exceeds its own allowance. Cleanup confirmation and cancellation checks remain in force.

The shared `administrative_schedule` calculation now drives the offline plan, initial admission, per-case admission and reset/capture dispatch. After preflight, the runner checks again that the complete selected block fits. Before every reset, it reserves a complete case plus parking/export time. It stops before another mutation if that time is unavailable.

| Reservation | Seconds |
| --- | ---: |
| Reset | 180 |
| Capture: warmup 120 + measurement 600 + drain up to 180 + overhead 120 | 1,020 |
| One complete case | 1,200 |
| Preflight, parking and export reserve | 360 |
| One 17-case block | **20,760 (5 h 46 min)** |

These are scheduling reservations, not measured durations. Infrastructure setup, startup/E0 collection outside the campaign, off-VM export and teardown also need time in the separately authorised session. The six-hour campaign ceiling is unchanged. All 85 cases cannot run in one such session; select the intended block.

## Scientific settings stay frozen

The frozen profile, original configuration, analysis plan, freeze receipt and protocol document are unchanged. E1 rates remain 125/375/750/1,125 records/s; E2 stays 5/s. Warmup, ten-minute measurements, drain bounds, five paired blocks, case ordering, budgets and analysis methods are unchanged. The new operating configuration explicitly records the administrative amendment and a new source catalogue; it does not rewrite the earlier freeze or imply that the historical whole-runner hash still matches.

The saved attempt `formal-b01-20261231T124703Z` remains incomplete. Its first case is a valid budget miss, and its evidence stays retained. This amendment does not relabel the block as complete or silently pool it with a different configuration.

## Use the amended operating configuration

Offline planning (no Azure connection):

```powershell
.\.venv\Scripts\python.exe scripts/azure_campaign.py plan `
  --profile config/experiments/acceptance-criteria-azure-v4.d3.frozen.json `
  --config config/experiments/azure-campaign-d3.admin-v1.json
```

The output includes `block_required_seconds` and the administrative breakdown. Any external session controller must use this calculation instead of the earlier hardcoded formula based on two identical control allowances. The previous private controller must be updated before reuse.

The new catalogue remains `requires_deployment_qualification`. Local tests do not approve a live deployment or replace fresh deployment-bound startup/E0 evidence. No Azure deployment, quota change or spending is authorised by this amendment.

## Local verification

- 181 tests passed across campaign, calibration, capture and writer-reset suites (72 + 109).
- Reproduced the 129.38-second successful reset with an injected clock: rejected with a 120-second limit and accepted with 180 seconds.
- Exercised a complete 17-case local block with reset-only expansion, and refused insufficient time before startup, after preflight and before the next reset. Completed evidence was exported and retained.
- Verified all 85 adapter requests and the unchanged frozen schedule digest. Frozen profile, configuration, analysis-plan and protocol-document byte pins still match the original receipt.
- Verified current source/catalogue pins and the calibration configuration offline; the pending catalogue still refuses formal execution.
- Ruff lint/format and Git whitespace checks passed. No Azure operations were performed.
