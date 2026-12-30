# D3 qualification review and targeted calibration

Status: offline preparation, 30 December 2026. **No Azure deployment or new spending is authorised.** The previous session finished, its evidence was exported and all Azure resources were removed.

The [qualification review](../../config/experiments/d3-qualification-review-2026-12-30.json) records the source/evidence hashes and scope. The [calibration specification](../../config/experiments/d3-targeted-calibration-plan.json) is a planning document, not a configuration that the campaign runner can execute. The [runnable configuration and commands](azure-targeted-calibration.md) now implement that plan with the existing campaign lifecycle; actual private session inputs and live evidence remain required.

## What the saved evidence establishes

| Area | Reconciled result | Scope |
| --- | --- | --- |
| E0 | All 204 expected verdicts matched: 199 passes and five expected failures from invalid controls; no unknowns or evaluator errors | Selected completed D3 deployment |
| Functional pilot | Fresh attempt passed; all 30 measured commands completed | Initial startup failure remains retained |
| Repaired HPA capture | Valid and accepted; all 216,480 data requests and 84 commands completed; 1 to 3 to 1 replicas | One 420-second engineering measurement, at a 1,200/s high rate and 0.2 protected commands/s |
| Resource capture and safety | Both clusters had 85/85 complete samples; no invalid writes or duplicate effects | Same targeted HPA capture |
| Eight steady adapter captures | Completed and restored, but invalid for the five-minute backlog criterion | Their one-minute windows remain diagnostics, not formal comparison results |
| Cleanup | Export hashes verified for 1,065 files; zero remaining Azure resources | No running experiment environment remains |

The two committed driver files in `11e2642` match the exact bytes used in the repaired HPA capture. The application image was unchanged. The review links the private archive by hash without committing raw records, keys or kubeconfigs.

A [fresh pending adapter registration](../../config/experiments/azure-capture-11e2642/adapter.json) pins the source bytes reviewed at reconciliation. Its qualification status remains `requires_deployment_qualification`. The review does not change it to `qualified`, approve the statistical analysis or freeze the draft profile. The memory changes now have a separate pending registration at `config/experiments/azure-capture-memory-1m/`. Neither registration is promoted to deployment-qualified by local tests.

## Resolve these items offline first

**Measured-ID allowance: resolved offline.** The adapter now allows **1,000,000 measured IDs**, with separate limits of **1,200,000 retained measurement plus warmup rows** and **720 command rows across both windows**. At 600 seconds and one protected command/s, the largest whole steady data rate is 1,665/s. The proposed 1,600/s ceiling fits without shortening the measurement window.

The [memory review](azure-capture-memory.md) exercised one million measured records, 200,000 warmup records, 32,768 pending tasks, resource/journal data, production JSON I/O and the independent evaluator. Incremental JSON writing removed a measured allocation spike. E2 capture peaked at 1.59 GiB and evaluation at 2.04 GiB; adding those peaks conservatively gives 3.63 GiB, below the 4 GiB process budget on the 8 GiB driver. Raw evidence is released before the next case. This is an offline software check, not an Azure qualification or throughput result. Keep the 20-second data reply timeout, command deadlines and scientific budgets unchanged.

**Bootstrap and startup: resolved offline.** The [startup fixes](d3-startup-checks.md) now accept only the recorded Azure IMDS warning after successful cloud-init completion and no errors. Preflight waits for the current decision-agent container's existing broker-ready event and two stable identity observations before baseline capture. Genuine bootstrap errors, absent readiness and stale pre-restart events remain failures. No application image or scientific budget changed. The new pending source registration is `config/experiments/azure-capture-startup/`; this does not promote local tests to Azure qualification.

**New-deployment E0 evidence.** The existing formal gate compares namespace, node, deployment/configuration and volume identity, requires all nine runtime packages with original brackets, and limits capture age to six hours. The old VM deployment was destroyed. Its pass remains engineering assurance, but its runtime bundle cannot qualify newly created VMs under the current policy. This plan does not implement selective runtime-package reuse or waive that gate. Reuse unchanged code/contract evidence after compatibility review; obtain the runtime evidence the existing gate requires for the actual new lease.

## Targeted calibration sequence

Use the agreed D3 hardware and the same payloads, endpoints and resource budgets across variants. Each new calibration capture uses **120 s warmup, 600 s measurement and up to 180 s drain**, alongside **one protected command/s** and five-second resource sampling. The HPA assurance above used 0.2 commands/s, so it is not substituted for this full-window workload.

No HPA repeat or eight-case repeat is scheduled by this plan. A relevant future change may require scoped revalidation, with the reason recorded first.

| Phase | Maximum captures | Selection and decision |
| --- | ---: | --- |
| Fixed one-replica bracket | 3 | After the ID-budget prerequisite, start at 500/s. If valid and accepted, probe 1,000/s; if the first is a valid budget miss, probe 250/s. Use the third capture to bisect an observed bracket on a 25/s grid, or make the next bounded probe if both passed. |
| Fixed three-replica check | 1 | Check a common high rate of at least 1.5 times the observed fixed-one upper miss rate, rounded up to the grid, within the reviewed record/generator envelope and no more than 1,600/s in this proposal. |
| E2 nominal check | 2 | One canonical/before and one source-specific/before capture at a proposed common 5/s, with OPC UA, Modbus and S7 included in each. Retain the existing E0/C04 source-addition semantics evidence. |

A **valid system budget miss is useful calibration evidence**. It must not be discarded or retried until it passes. A generator, identity, coverage or safety failure cannot establish worker capacity: stop that branch and diagnose it. If all tested rates pass, report a lower bound/right censoring, not a maximum capacity. If three probes do not establish a usable bracket, retain the result and review the plan rather than invent four calibrated rates.

Select four increasing common E1 rates after review: a low rate near 25% of the fixed-one lower pass bound, an upper nominal rate near 75%, an actually observed upper miss rate, and the checked common high rate. The high grid point must be at least 1.5 times the upper miss point to make that capacity-ratio claim identifiable from the formal grid. A valid three-replica budget miss is retained; success of the improvement hypothesis is not a condition for retaining a valid experiment. No calibration result is pooled with formal paired blocks.

The E2 nominal rate is separate from the four E1 rates because native reads are included in its endpoint. Use one common rate for both integration variants. Do not select a favourable rate independently for each variant. The after-addition timed runs belong to formal collection; this plan does not repeat all four E2 stages as another blanket rehearsal.

## Session boundary and completion

A future four-hour session is a proposal requiring fresh account/quota/IP/plan checks, an agreed spending limit and explicit execution authorisation. It does not inherit the completed session's authorisation. No new price quote was obtained in this offline task.

Reserve 25 minutes for provisioning/startup, 45 for the current deployment-bound E0 requirement and up to 102 for six captures with resets. Stop collection at three hours; reserve the final hour for export, verified teardown and contingency. If fewer captures fit, retain an incomplete calibration. Do not shorten measurement windows or extend time/spend implicitly.

After calibration, record the four E1 rates and common E2 rate. Agree the final paired-block count and prospective run-level analysis with Ales; the current proposal is five blocks and a seeded 95% paired percentile bootstrap with at least 10,000 resamples. Create a separately reviewed frozen profile and complete source-matched adapter qualification only when the evidence and approvals support them. The current draft and deliberately blocked formal example remain unchanged.

D1/D2 and OpenStack qualification remain separate. This plan prepares D3 calibration, not formal effect claims or deployment-flexibility comparisons.
