# D3 qualification update after calibration

Freeze follow-up: the study owner has now approved the [formal settings and analysis plan](d3-formal-protocol-frozen.md). This resolves the settings-approval item below; deployment-bound E0 and adapter qualification requirements remain.

The saved engineering evidence is reconciled with the current source catalogue. This is an offline review, not a new Azure run or authorisation to deploy.

## Evidence retained

| Item | Finding |
| --- | --- |
| Export | Archive SHA-256 verified again; all 1,864 manifest-listed files and the embedded manifest checked |
| E0 | 204/204 expected verdicts matched on the completed deployment: 199 passes and five expected failures, no evaluator errors |
| Calibration | Six valid assessments: four budget passes and two valid budget misses; all retained |
| Three-replica fixture | Rehearsed at 1,125/s on the selected larger cloud workers |
| E2 native fixtures | Canonical and source-specific before-addition cases both exercised at 5/s |
| Cleanup | Saved evidence confirms zero remaining Azure resources and zero managed Terraform instances; no fresh Azure query was made |

The [reconciliation record](../../config/experiments/d3-post-calibration-qualification-review.json) retains the archive/artifact digests, source comparison, local checks and exact remaining obligations. Raw requests, infrastructure state, credentials and device journals remain private. Mixed-duration calibration is not pooled into formal results; the incomplete journal-overflow attempt remains excluded.

## Source changes and local checks

120 of the 123 saved catalogue entries are unchanged. The other three are the capture adapter, campaign planner and catalogue generator. The writer-reset helper and this review are additional inputs. The saved catalogue matches the reported tested commit `19d5b13`; old and current hashes are retained. Application services, industrial protocol handling, benchmark worker and independent capture evaluator are unchanged.

The capture change calls the archive/restart verification between runs. The planner uses an independent E2 rate and refuses a frozen profile without one. The catalogue generator can now pin an evidence review using `--evidence-review`; that review is itself a checked input. Including a review cannot promote the registration to deployment-qualified or erase the remaining gaps.

Focused local regression: **24 passed**, covering real SQLite/WAL backup, archive checksums, journal/ledger/PVC preservation, reset failures and catalogue provenance. The existing E2-rate regressions passed during the preceding change. These software tests do not claim a new Azure restart rehearsal.

The new [source catalogue](../../config/experiments/azure-capture-post-calibration/adapter.json) and [qualification record](../../config/experiments/azure-capture-post-calibration/qualification.json) are pinned into the [formal review configuration](../../config/experiments/azure-campaign-d3.review.json). The engineering calibration registration is refreshed to the same runtime inputs. Historical qualification records remain untouched.

## What the next deployment must confirm

The catalogue remains `requires_deployment_qualification`. The normal first reset must demonstrate the new automated path on the actual writer: verified before/after archives, fresh journal, unchanged durable ledger and persistent claim. A failure prevents measured repetitions. This targeted confirmation can use the normal preparation/reset path; this review does not prescribe another blanket run of unrelated qualification captures.

Startup, ownership, scheduling/capacity and mandatory deployment-bound E0 checks still apply to newly created VMs. The old namespace, pod and volume identities cannot qualify a new deployment. Carry forward the compatible engineering findings above without claiming their runtime identities are current.

Final profile/analysis freeze and an explicit source-matched adapter qualification review remain release gates. This update records no supervisor approval. It does not change scientific budgets, authorise a session, claim maximum three-replica capacity or establish the formal after-addition/isolation/HPA effects.

## Reproduce the catalogue offline

```powershell
.venv/Scripts/python.exe scripts/azure_capture_catalogue.py `
  --output config/experiments/azure-capture-post-calibration `
  --refresh-pending `
  --evidence-review config/experiments/d3-post-calibration-qualification-review.json
```

This regenerates only a pending catalogue. It never deploys, qualifies a deployment or validates changed source against old evidence automatically. After a substantive source change, review compatibility again before regenerating; update dependent configuration hashes and the copied adapter registration together.
