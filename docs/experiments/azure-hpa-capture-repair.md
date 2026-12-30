# D3 HPA capture repair

The 30 December qualification established ready E0 evidence: 199 passes and five expected failures from deliberately invalid controls. This repair changes the experiment driver, not the deployed application image or those E0 checks.

## Retained HPA finding

The original low/high/low waveform used 2 / 1200 / 2 requests per second, with 60 / 180 / 180 seconds of measurement. HPA scaled 1 → 3 → 1, and all 84 native control commands completed safely.

Of 216,480 planned data requests, 199,054 were submitted and completed. The other 17,426 were not submitted during the first minute of high load. Reconstructed outstanding requests reached the driver's hard-coded limit of 128. Submission lag among offered requests was small; this was bounded admission during scale-up, not evidence that submitted requests were lost.

Cloud resource coverage was 78/85 complete samples. The seven incomplete samples lacked metrics-server measurements for newly added worker pods. The largest complete-sample gap was about 25 seconds. The original invalid verdict is retained.

## Changes

- Raise the finite driver in-flight limit to 32,768 for all comparison variants. Retain the separate 250,000-ID capture limit and 20-second data reply timeout. Commands retain their existing deadlines and approval checks.
- Record whether a request was not submitted because the in-flight limit was reached or the measurement window ended, together with the observed time and pending count.
- Use authenticated kubelet statistics when metrics-server returns incomplete data and kubelet provides more measurements. Retain both raw sources. If statistics are still missing, keep them missing; do not insert zeros or relax coverage requirements.
- Record the driver's in-flight limit in capture evidence.

## Verification

Focused local regression suite: **107 passed**. Lint, formatting and diff checks passed.

A single targeted HPA rerun uses the original waveform, deadlines, VM sizes and acceptance criteria. The two changed driver files are hash-verified and retained with their patch; the application image stays unchanged. The targeted rerun was **valid** and **passed**: all 216,480 data requests and 84 native commands completed, with no invalid writes or duplicate effects. Both clusters had 85/85 complete resource samples. Native command p95 was 0.167 seconds. The driver retained up to 13,411 concurrent submitted requests, below the new bound. Data response p95 was 13.64 seconds while HPA absorbed the backlog; the unchanged 20-second data timeout was respected (maximum observed response 15.90 seconds). This is corrected workload accounting, not a claim that queue latency improved. No E0 rerun or eight-case repeat is part of this repair.

The original one-minute steady adapter captures remain engineering diagnostics. They cannot establish the evaluator's five-minute backlog criterion. Main experiment requests already use longer windows; use an adequate window for any future accepted steady capture.
