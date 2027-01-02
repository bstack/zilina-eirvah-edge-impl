# Worker completion and bounded queue-drain capture

This capture revision separates three observations: a reply received within the original request deadline, processing independently confirmed after the caller has stopped waiting, and processing still unconfirmed when observation ends. It does not retry work, change the 20-second benchmark reply timeout, enlarge worker CPU/memory, or extend the configured maximum drain.

## Implementation

`e1_processing.py` enables benchmark telemetry only when `E1_CAPTURE_ID` is set. The owned Azure benchmark fixture sets it to the request hash. Other E1 workers retain their existing behaviour. The worker adds process-epoch and completion-sequence headers to its normal replies and exposes a capture-bound NATS status subject. There is no second per-request completion publication and no new external dependency.

The capture subscribes independently to its own NATS request inbox prefix before sending warmup work. That subscriber can retain a normal reply even after the original request future has timed out. Identity, cohort, worker epoch and sequence are reconciled; an observer overflow, duplicate, foreign response or missing published reply cannot be treated as clean coverage.

Status probes include application queues, NATS subscription buffers, callbacks waiting for queue admission, active process-pool work, and processing/reply counters. Drain is confirmed only when all registered processing requests have independently observed terminal outcomes and the live worker queues/buffers/waiters/in-flight work are empty. Processing errors are reported separately from successful processing.

Warmup and measurement remain separate cohorts. Warmup queue state is recorded without silently draining it to manufacture an empty start. During measurement recovery, worker probes share the existing `measurement end + drain_s` deadline; earlier client waiting is included in that same allowance. Missing probes remain unknown; a known nonempty queue at cutoff remains not drained. The capture still stops its owned workers and restores the decision authority through existing bounded cleanup.

The observer establishes processing through the worker's published reply, not through a durable independent execution journal. If the worker computes an outcome but its reply cannot be observed, that identity remains unconfirmed. This conservative evidence does not establish a general zero-loss, exactly-once or durable-replay guarantee. Worker restarts and removed replicas must not be used to manufacture a completed drain.

## Evidence and presentation

| Evidence | Meaning |
| --- | --- |
| Existing request records | Original client status/timing; a timeout stays a timeout. |
| `worker-completions.jsonl` | Independent processing reply identities, worker epoch/sequence, cohort, result and observer timing. |
| `evidence.json.worker_processing` | Raw completion events, warmup identities and queue/counter snapshots for independent assessment. |
| `worker-processing-close.json` | Compact close/partial-capture receipt, observed/registered counts and last worker snapshot. |
| `worker_processing` metrics | Separate warmup and measurement totals: submitted, confirmed, successful, errors, confirmed without a timely reply and unconfirmed. |
| `worker_queue_drained` check | Reconciled processing outcomes plus actual empty worker queues; not simply an empty client-futures set. |

Use descriptive headings such as **response-time target**, **processing completion**, and **recovery within the observation limit**. A response-time/stability target miss is not a verdict that the reference architecture failed. Keep the original machine-readable acceptance values and report the dimensions together. Late processing confirmation does not rewrite the timely-completion budget or historical Azure results.

## Verified local bounded overload and recovery

Local engineering test: `results/worker-drain/20270102T110340Z/worker-drain-local-7c4a3f125561/`. This is a Docker/NATS test with a 1-vCPU/2-GiB worker and production processing, not a formal Azure repetition.

| Observation | Result |
| --- | --- |
| Control warmup | 625/625 requests received timely replies and independent processing confirmation. |
| Bounded measurement burst | 32,000 requests offered at 1,600/s for 20 seconds; no further arrivals after the burst. |
| Timely measurement replies | 4,800/32,000. |
| Processing confirmed without a timely reply | 27,200/32,000; original client timeout outcomes retained. |
| Independent successful measurement processing | 32,000/32,000; zero unconfirmed and zero processing errors. |
| Short-cutoff negative control | Correctly reported `not_drained`. |
| Recovery | Confirmed within the existing 180-second maximum after the burst. Last independent processing reply was observed about 103.2 seconds after burst end. |
| Final queue state | Application queues, all three NATS subscriptions, admission waiters and active processing all zero. |
| Cleanup | Both owned containers removed; existing local clusters untouched. No Azure operations. |

The successful observation demonstrates bounded overload recovery for this tested case; it is not evidence that indefinitely sustained overload will drain, that Azure has identical capacity, or that every old Azure request completed. The completion journal is approximately 6.4 MB raw for 32,625 control/burst requests; full-rate driver memory and capture overhead remain qualification items.

Reproduce using cached images only (Docker must be running):

```powershell
$env:EIRVAH_CAPTURE_LIVE = '1'
$env:EIRVAH_CAPTURE_IMAGE = 'ghcr.io/bstack/zilina-eirvah-edge-impl@sha256:1b97d4bf6f4984152ab3f64ce0d6737227322f0d42944de2dc97c6820fe074d1'
$env:EIRVAH_COMPLETION_OUTPUT = '.\results\worker-drain\local-check'
.\.venv\Scripts\python.exe -m pytest tests/scripts/test_azure_capture_live.py::test_bounded_overload_recovery_tracks_late_completions_over_real_nats -q
```

## Registration and release boundary

The new pending registration is `config/experiments/azure-capture-worker-drain/adapter.json`; the corresponding configuration is `config/experiments/azure-campaign-d3.worker-drain-v1.json`. It requires worker completion evidence explicitly. Its qualification remains `requires_deployment_qualification`, and its deployment-bound E0 bundle is absent. Neither registration nor local success authorises Azure deployment/spending or silently promotes a new formal study revision.

Frozen profiles/settings and original evidence remain unchanged. The earlier offline review and timeout investigation remain separate working documents. This implements their worker-outcome/drain recommendation, not the separate E2 or hypothesis-analysis recommendations.
