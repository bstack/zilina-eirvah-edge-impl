# E0: scoped architecture and execution checks

Written alignment: [Study Plan v2.2 specification and contract mapping](specification-and-contract-mapping.md) documents the implemented receipt and message/configuration bindings. Use `--reference config/architecture/conformance-reference-v2.2.json` for that document revision; historical references and captures are retained.

Current combined audit: [E0 coverage against Definitions 1–8, 8 December 2026](e0-combined-coverage-2026-12-08.md). It recomputes nine selected packages and distinguishes current gaps from the historical implementation notes below.

The offline evaluator implements selected checks from Study Plan v2.1 Definitions 1–8 and Conformance Matrix v1.0 C01–C13. It consumes the declared architecture and retained scenario evidence; it does not send commands, query secrets, change the cluster or modify the original evidence. No rebuild or redeployment is required.

## Run

Check the declared graph/configuration alone:

```powershell
uv run python scripts/conformance.py
```

Evaluate a saved scenario run that included `--collect-traces`:

```powershell
uv run python scripts/conformance.py --run results/scenarios/YOUR_RUN_DIRECTORY
```

For a new run, first use the scenario runner:

```powershell
uv run python scripts/scenario.py --context kind-eirvah-edge --repetitions 2 --collect-traces
```

Output is a new directory under `results/conformance/`, containing `report.json` and a readable `report.md`. Use `--output NEW_DIRECTORY` to choose the location. An existing directory is refused. Input paths and SHA-256 fingerprints, including the evaluator source, are retained alongside the evaluator Git revision and dirty-worktree flag.

Exit codes are **0 = all reported rule families pass**, **1 = at least one detected counterexample**, **2 = unknown remains without a detected failure**. Exit 2 is expected while the study still has evidence gaps; it is not a transport or deployment error. An invalid pinned reference stops evaluation because there is no trusted rule set to check against.

## Verdict semantics

- **Pass:** supplied evidence satisfies the named check within its stated scope and assumptions.
- **Fail:** sufficient supplied evidence demonstrates a contradiction, with offending edge/route or record/command IDs retained.
- **Unknown:** evidence, binding, ordering or clock bounds are insufficient. Missing records do not establish that an operation never happened.

Whether an experiment was **not run** is recorded separately in the `execution` field. A rule family aggregates its subchecks: a failure takes precedence; otherwise an unknown remains unknown. For example, C02 can pass its declared-route check while its runtime-boundary protection remains unknown. C01 passing does not make the deployed system conformant.

The evaluator always reports `universal_conformance=not_established`. Finite observations cannot prove the universal trace inclusion of Definition 7. It trusts the supplied records and configurations as evidence inputs; it does not independently attest signatures, firmware, deployed images or physical effects.

## Check coverage

| Matrix rule | Executable checks in this version | Evidence still needed for the complete rule |
| --- | --- | --- |
| C01 / Definitions 1, 2, 4, 7 | Nonempty typed graph, unique IDs, declared roles, permitted triples, edge/contract kinds, channel/component references and source bindings | Runtime realization is a separate claim |
| C02 / Definitions 3–5, 7 | Every pinned required route exists; removing namespace/executor-role vertices cannot leave a bypass path; deleting a requirement cannot silently weaken the check | Isolated unapproved-writer refusal with independent native/device evidence |
| C03 / Definitions 3–5 | Selected five-control topics have valid syntax, declared command version, admission policy and native/OPC UA mappings | Full industrial identity/description semantics and supported receiver versions across every flow |
| C04 / Definitions 3, 5 | Explicitly not run when equivalent native inputs/outputs are absent | Versioned golden dataset and semantic comparisons from E2 preparation |
| C05 / Definition 6 | Pinned consumer replay checks latest timestamps, equal-time conflicts, late/future/bad samples, stale/missing state and fresh consumer recreation on three consumed streams | State has no source epoch/sequence; real publisher/pod restarts and complete deployed-stream coverage remain separate |
| C06 / Definition 6 | Consumer replay checks immutable retained inspection IDs, duplicate/bottle suppression, expiry, capacity/retention, sequence gaps/regression and source-session changes. Existing command traces separately check bottle-specific counter/identity feedback | Real delivery/effect accounting and restart recovery remain unestablished by component replay; snapshots are not a durable event log |
| C07 / Definitions 5–6 | Observed writer and target policy; same-process admission for the same attempt and immutable fields; matching prior validator approval under trusted-record assumptions | Bounded cross-component ordering, full authority-binding and negative writer cases; logs alone do not cryptographically attest approval |
| C08 / Definition 6 | Initiation time interval compared with the command deadline | A justified bound on UTC clock uncertainty at the execution boundary |
| C09 / Definition 6 | Recorded binding consistency and duplicate initiation detection within the declared window; identical collected records are deduplicated by record ID | Complete history and selected ledger/restart/retention boundary cases |
| C10 / Definition 6 | Typed reported outcomes and acknowledged-completion timestamps; known write uncertainty cannot be labelled a definite refusal | Full fault/device reconciliation is explicitly not run without case evidence; the whole rule remains unknown |
| C11 / Definitions 3, 5–6 | Explicitly not run without loss/mixed-traffic traces | Broker loss, reconnect, congestion, declared delivery/ordering policies and mixed workloads |
| C12 / Definitions 6–7 | Record integrity, contradictory copies, named missing stages, per-action counts and generated/observed command-ID reconciliation | Complete capture across gaps/restarts, actual build/configuration attribution and clock policy |
| C13 / Definition 8 | Every deployed component maps to a nonempty declared host set | Runtime placement/build validation and agreed distributed deployment demonstrations |

The deferred experiments are not replaced by the checker. They are inputs to be developed in the subsequent failure, interoperability, scaling and deployment work. Their absence is visible rather than interpreted as success. Existing unit and local cluster tests remain engineering evidence; this version does not import a historical `pass` summary as proof of a full rule.

## Reference and evidence boundaries

`config/architecture/conformance-reference.json` pins the selected profile and required routes independently from the submitted manifest. It records the study/matrix document names and fingerprints. `--manifest PATH` can evaluate another realization; `--reference PATH` deliberately selects another explicit reference. Editing only the realization cannot authorize a new role/flow triple or remove a required route. Reference format version, architecture format version and individual message contract versions are separate concepts.

Static configuration checks inspect the repository's declared bindings, not whatever configuration may currently be running. The original manifest's `conformance_verdict` remains unchanged. The report is the scoped evaluation artifact, not a permanent certification written into the architecture model.

Execution checks use the records from [execution records](execution-records.md):

- Monotonic ordering is used within a component/process instance or a verified matching Linux clock domain. Otherwise temporal ordering uses UTC intervals with finite, nonnegative uncertainty bounds; a verified approval ticket can separately establish causal issuance-before-admission. Null, invalid or infinite bounds do not become zero.
- For C08, the whole initiation interval before or on the deadline supports pass; the whole interval after expiry is a violation; overlap or absent bounds is unknown. Completion time is never substituted for initiation time.
- Admission requires an attributable approval identity and a matching writer/attempt. A missing admission is unknown, not automatic proof of bypass. Known later refusal of the specific selected approval is a counterexample; ambiguous cross-component ordering stays unknown.
- C09 counts application initiation records, not the multiple native frames used by one operation. Rejected conflicting requests do not count as admitted mutations. Two initiations provably within the declared window fail; when the relationship or expired-ledger state is uncertain, the result stays unknown.
- Unknown command outcomes are not themselves failures. They can be correct recovery behaviour. Native acknowledgement is distinct from observed process response; simulator feedback is not a measured real plant.
- Record IDs copied across current/previous logs are counted once. Conflicting copies are an evidence-integrity failure. Retained logs cannot establish that no other records were lost.

The current logger deliberately emits `clock_uncertainty_s=null`. Consequently the real run's absolute deadline and cross-component admission ordering checks remain unknown. The evaluator does not assign an invented clock tolerance to make them pass.

## Deliberate violation checks

Run the maintained checker regressions:

```powershell
uv run python -m pytest tests/scripts/test_conformance.py -q
```

Cases cover missing endpoints, undeclared roles, contract-kind/version mismatches, profile drift, bypasses, missing routes, missing policy data, invalid observed writes, bounded-clock expiry, ambiguous clock intervals, absent admission, admitted payload mutation, duplicate initiation, retention limits, uncertain outcomes mislabelled as refusal, dropped records and conflicting record copies. A deliberate violation is successful as a test when the evaluator reports the expected failure. Synthetic fixture clock bounds are test inputs, not measured bounds for the live cluster.

## Local validation — 4 November 2026

The full regression suite passed with **445 tests and 16 skips**, including **43 evaluator cases**. Strict mypy, Ruff and diff checks passed. Deliberate endpoint/route, policy, expiry, identity, duplicate-initiation and outcome errors were detected; missing and ambiguous evidence stayed unknown. The actual CLI was also checked with a retained scenario package, a deliberately broken manifest and malformed JSON.

For the retained two-iteration scenario, C01 passed and the overall verdict was **unknown**: one rule family passed and twelve remained unknown. Positive subchecks included required routes, selected command bindings, observed policy checks, binding/initiation consistency where records existed, outcome representation, record integrity, visible-stage coverage and generated/observed ID reconciliation. Whole-family verdicts preserve the remaining runtime boundary, timing, completeness and experiment obligations.

Readable local report: `results/conformance/2026-11-04T23-00-47-888816Z/report.md`; detailed evidence and fingerprints are in `report.json`. The source run is `results/scenarios/2026-11-04T22-29-09-224589Z`. These paths are gitignored engineering artifacts. Evaluation was offline and did not alter the cluster or the retained run.

### Follow-up: distinguish false unknowns from missing experiments

The warmer policy omits `value_type` because `NodePolicy` declares `double` as its default. The evaluator now applies that same declared default rather than treating those records as incomplete. Both the valid default and an incorrect declared type have regression coverage; all 45 evaluator cases pass. The corrected report is `results/conformance/2026-11-04T23-05-47-465330Z/report.json`.

The remaining overall unknown is not evidence of a failed functional run. The report aggregates the full selected study obligations, including semantic/state/event, fault/mixed-traffic and distributed-placement experiments that this control scenario did not perform. Actual timing/capture gaps require new measurements; the saved records cannot retrospectively establish a clock bound or recover missing actions. Local command-case results and whole-study evidence coverage should remain separately scoped when the next E0 experiment package is defined.


## Bounded command capture and deployment transfer

`scripts/e0_capture.py` collects the prospective case in `config/architecture/local-e0-case.json`. It exercises five controls, exact replay, an out-of-range refusal, an already-expired fresh request and a direct writer request without approval. It pauses the automatic controller for isolation and restores its previous replica count in `finally`. It keeps native simulator feedback and read-only writer-ledger evidence separate from reported acknowledgements.

```powershell
uv run python scripts/e0_capture.py --context kind-eirvah-edge --repetitions 1
```

Private, bounded process journals are read through authenticated `kubectl exec`; no evidence HTTP endpoint is exposed. Start/end sequence fences, process identity, pod/image identity, selected source/configuration hashes and the ledger volume identity are retained. Restarts, missing sequences or journal capacity overflow prevent a complete-capture verdict. The journal is temporary pod-local evidence, not an archive across pod replacement; export it before replacement. Its current capacity is 4096 records per process, intended for bounded engineering cases.

Raw records retain unknown clock uncertainty. Derived copies use before/after causal clock probes, timestamp resolution and the capture client's observed wall/monotonic relationship. The recorded model assumes no unobserved excursion outside that envelope during the bounded run; it does not establish external UTC accuracy. Shared Linux monotonic clocks are used only when kernel boot identity and time namespace match. Different machines are not assumed to share a clock. Matching verified approval fingerprints provide causal approval-before-admission evidence without comparing cloud and edge timestamps. Deadline checks still require a sufficient time bound and remain unknown if the interval overlaps expiry.

The local-case report evaluates only its pinned checks. The whole-study report retains unperformed state, event, fault, interoperability, scaling and deployment obligations as unknown. A passing local case is neither full architectural conformance nor proof of physical plant safety.

### Private, public and hybrid deployments

Collection is independent of provider-specific APIs. `--targets PATH` selects contexts and namespaces per component; an omitted component inherits the default. Broker service names and ports can also be overridden. Copy `config/architecture/deployment-targets.example.json` and replace its placeholders with explicitly selected research contexts. The same four command-service images and evidence format apply; native protocol reads run on the capture host through loopback port-forwards to each simulator's configured location, and the ledger is read at the writer's location. Clients are warmed before creating short-lived commands, so repeated container imports do not consume their deadlines.

```powershell
uv run python scripts/e0_capture.py --targets PATH_TO_YOUR_TARGET_MAPPING.json
```

This supports Kubernetes-based research deployments with Linux service containers and suitable authenticated kubectl permissions. It does not provision cloud networking or make a single-cluster service name reachable across clusters: deployed broker URLs, routes, authentication, secret distribution and persistent storage must be configured for the actual topology. The edge writer remains the sole authoritative writer for its ledger; moving it requires preserving the declared recovery/retention policy. The example mapping describes collection locations, not a deployment manifest or a completed hybrid experiment.

Prometheus remains useful for rates, latency histograms, resource use and scrape coverage. Its aggregate series supplement command journals; they cannot replace command identity, verified approval binding, native feedback or missing-record checks. Use the same metric names and bounded labels across deployments; avoid command IDs as metric labels. Retain the chosen monitoring topology and scrape/export configuration in each experiment package.

The four command deployments use a bounded startup probe before normal readiness/liveness checks. Local image startup under CPU limits exceeded the previous liveness grace period; runtime probe/resource policies are retained with the pod inventory. This prevents startup restarts from being treated as a valid evidence window and does not relax normal post-start liveness checks.


## Bounded capture validation — 5 November 2026

Two completed captures passed the pinned 21 local command-case checks. The first retained 15 submissions and 110 correlated records; the repeat with two scenario iterations retained 29 submissions and 212 records. Both had no detected sequence/build/configuration/clock-bracket capture errors and confirmed restoration of the automatic controller. Conditional healthy-reset skips explain the submission counts. Each capture also tested a separate unsigned writer request.

- First package: `results/e0-capture/2026-11-05T08-30-24-093670Z/`.
- Repeat package: `results/e0-capture/2026-11-05T08-32-06-277107Z/`.

Each contains raw start/end capture, inventory, scenario journal, native read-back snapshots, read-only ledger export, clock calibration, controller restoration state, local-case report and whole-study report. The whole-study verdict remains unknown. Earlier stopped attempts were retained separately and were not reclassified as successful; no command was blindly resent to turn an unknown into a pass.

The regression suite passed with 460 tests and 16 skips. Strict mypy checks passed for capture/scenario/conformance and the changed contracts, observability and service code. Provider-routing tests cover distinct component contexts/namespaces and native transport/ledger targeting; actual public, private and hybrid runs have not yet been performed. Capture journal I/O and measurement overhead must be included when preparing the later scalability experiments.


## State and event checks — C05/C06

Run the production consumer code against the prospective finite case plan, without connecting to a broker or cluster:

```powershell
uv run python scripts/state_event_case.py
```

The runner creates a new `results/state-event-e0/<timestamp>/` package with `evidence.json`, `report.json`, `report.md` and frozen copies of the relevant source, policy and case files. Existing output directories are refused. Inputs, injected evaluation times, actual consumer-instance identities, decisions, latest-state snapshots and generated command objects are retained. The commands are never published or written to a device. The small inspection capacity of two is an isolated stress-case setting; the deployed default remains 4096.

Include that evidence in the whole-study evaluator, optionally alongside a saved command run:

```powershell
uv run python scripts/conformance.py --data-evidence results/state-event-e0/YOUR_RUN/evidence.json
# To combine with existing command evidence, also supply --run PATH_TO_COMMAND_RUN
```

`config/architecture/state-event-policy.json` pins the selected policy and `config/scenarios/state-events.json` pins 31 cases and their expected outcomes. The offline checker does not import the runtime implementation to compute its expected answers: it compares retained decisions to this independent case oracle. Changed inputs, contradictory snapshots, unexpected commands, missing sequence diagnostics, reused command IDs and unrecorded consumer-instance changes are checked. Missing evidence stays unknown. An expected refusal of an injected invalid input is a passing consumer test, not a claim that the invalid input conforms to its contract.

### State policy and its boundary

The selected streams are conveyor speed setpoint, rejection count and last rejected bottle, as consumed by the decision service. Valid good-quality samples can update a stream only with a strictly newer source timestamp. Equal-time identical values are duplicates; equal-time changed values are conflicts. Neither can overwrite the current value. Future, stale, out-of-order or bad-quality samples are ignored. State age is checked against the five-second profile: snapshots become stale when updates are missing and start unknown after a consumer is recreated. A stale snapshot retains its last known value with an explicit stale status; it is not a fresh observation.

Existing SOSA state messages contain no publisher sequence or epoch. The implementation therefore applies this narrower timestamp policy; it cannot prove order across a publisher clock reset or authenticate a new source epoch. The publisher-restart case is an input marker followed by old/new timestamp samples, not a measured restart of a deployed publisher. The snapshot accessor is available to the runner; this change does not claim a new live Grafana freshness alarm or monitoring endpoint.

### Inspection policy and its boundary

An inspection's session/sequence ID binds its retained bottle ID, result and inspection time. A repeated retained event or a second inspection for the same retained session/bottle does not generate another command. A changed retained identity is refused explicitly. The observed sequence frontier advances within a retained source session. A fresh, unique event with an older/equal inspection time may still be processed when it arrives late: events do not inherit latest-state overwrite rules. A backwards sequence paired with a newer inspection time is refused as inconsistent source progression; wrap must use a new session. Late unique events are diagnosed separately and cannot move the frontier backwards. Source progress is tracked separately from command admission so an observed-but-refused delivery is not counted as a missing snapshot. A gap emits a missing-sequence diagnostic; it does not establish how many physical bottles were affected.

Freshness is strictly less than two seconds in this profile; deduplication entries are retained for the existing age-plus-ten-second interval. Capacity exhaustion refuses work without evicting live identities. Cases check the boundary and subsequent capacity recovery. Recreating a consumer clears its in-memory state: replay of a still-fresh inspection can create a new command ID. This is explicitly captured as the current limitation, not presented as durable deduplication or at-most-one physical effect across restarts. A changed source session is exercised as an input-identity case, not proof of a device restart or an ordering relation between opaque sessions.

The consumer report can pass while C05/C06 whole-family verdicts remain unknown. Broker replay/reconnect, real consumer/device restarts, complete sampled-event coverage and independent command/acknowledgement/rejection-counter reconciliation belong to the following recovery experiments. The new evidence is repeatable component-level conformance evidence, not a performance measurement, distributed timing result or universal proof.

### Consumer changes and verification

The state checks exposed an equal-timestamp conflict that could select two production modes. The consumer now refuses that conflict. Inspection checks add explicit diagnostics for identity mutation, sequence regression, gaps and bounded capacity; default retention and memory-only restart behaviour remain explicit. These service changes require rebuilding/redeploying `decision-agent-stub`; the offline replay/evaluator tools do not require a deployment. No new public message fields, dependency, listener or provider-specific API was introduced.


### Verification — 5 November 2026

The final retained package is `results/state-event-e0/2026-11-05T17-09-51-826752Z/`: 30 cases and 70 input/restart/snapshot steps passed their consumer checks. Its `combined-report/` includes the earlier two-iteration command package and correctly retains the whole-study unknown verdict. The intentionally corrupted `checker-counterexample.json` and `deliberate-violation-report/` demonstrate detection of a stale-state acceptance violation; they are labelled checker fixtures, not real observations.

The full regression suite passed with 474 tests and 16 skips. Strict mypy passed for the six touched production/evaluator modules; Ruff and diff checks passed. Missing early observations were specifically tested to remain unknown rather than creating false later failures. Exact topic binding, source fingerprints, incomplete cases, duplicate evidence, stale-state contradictions and namespace changes have regression coverage.

The updated `decision-agent-stub` image was built and deployed only to `kind-eirvah-edge/eirvah-edge` using its existing Recreate policy. Live source fingerprints matched the checkout and the service emitted its ready event; all 21 pods were Ready. This is a deployment smoke check, not a live execution of the 31 injected cases or proof of physical restart recovery. No commands were sent by the new replay runner. Changes remain uncommitted until requested.


### Verification of the state/event extension — 5 November 2026

The final retained package is `results/state-event-e0/2026-11-05T17-16-00-308555Z/`: 31 cases and 73 input/restart/snapshot steps passed their consumer checks. `combined-report/` includes the previous command package and correctly retains the whole-study unknown verdict. The deliberately corrupted `checker-counterexample.json` and `deliberate-violation-report/` demonstrate stale-state violation detection; they are checker fixtures, not runtime observations.

The full regression suite passed with 475 tests and 16 skips. Strict mypy passed for the six touched production/evaluator modules; Ruff and diff checks passed. Missing initial observations remain unknown rather than producing a false later failure. Regressions also cover state conflicts, fresh unique late events, exact topic/command binding, source attribution, incomplete cases, duplicate evidence and sequence/capacity diagnostics.

Only the decision consumer was rebuilt and redeployed to `kind-eirvah-edge/eirvah-edge` using its existing Recreate policy. Live source fingerprints matched the final checkout; all 21 pods were Ready. This is a deployment smoke check, not a live execution of the 31 injected cases or proof of physical restart recovery. The new replay runner sends no commands to brokers or devices.


## Persistent observation identity and retained inspection recovery

The deployed recovery profile extends the legacy memory-only consumer cases above. Each protocol adapter records a stable producer identity, a persistent connection epoch and per-node observation sequence on its own PVC. Conversion, contextualization and MQTT publication preserve this position. The boundary is the **adapter observation**, not an invented PLC sample sequence. The consumer retains accepted positions and rejects previous epochs after restart. A publisher restart does not create a source epoch. MQTT publisher client IDs include the pod hostname to avoid overlapping restart clients disconnecting one another.

The Modbus simulator now commits an immutable inspection and its simulated process state before exposing it. HR60�69 supplies the oldest retained event; HR32 remains the legacy latest snapshot. The adapter republishes the FIFO head until the consumer commits durable ownership. A separately provisioned HMAC receipt binds that exact event ID and digest; the adapter verifies it before acknowledging the native head through HR70�74. Receipt fields alone are insufficient. Both HMAC holders, native access and Kubernetes administrators remain trusted; this does not authenticate arbitrary MQTT state publishers.

Consumer ownership and the original command ID, target, payload and deadline are committed together. Restart/replay reuses that immutable command; the existing authoritative writer ledger prevents a completed command from starting again within retention. Unknown native outcomes are not retried as new commands. Expired inspections remain explicitly recorded and receipted without starting a late rejection. Thus event delivery coverage is separate from timely successful process actuation.

The source retains pending events on `modbus-source-journal`; the consumer retains inbox/outbox/high-water state on `decision-recovery`. Adapter positions use their named observation-position PVCs. SQLite uses WAL and synchronous FULL. Services remain single authorities with Recreate placement. Source generation pauses at 4096 pending events rather than overwriting them; consumer command ownership refuses capacity above 128 pending requests. Protection assumes retained, SQLite-compatible storage and the declared 24-hour retention. Independent active replicas, PVC loss and exactly-once real-plant effect are not claimed.

### Bounded live recovery case

```powershell
uv run python scripts/configure_actuation_security.py --context kind-eirvah-edge
uv run python scripts/recovery_case.py --context kind-eirvah-edge
```

Ensure `actuation-security` has `inspection-receipt-key` before deploying the upgraded adapter and consumer. The configuration helper adds the missing key without rotating existing ingress/approval keys. Rebuild the three adapters, Modbus simulator, decision consumer and four state pipeline images together because the shared position metadata traverses the pipeline. Apply the base configuration and import the rebuilt `:local` images into the selected kind cluster before restarting those deployments. Do not delete existing command-ledger or recovery volumes.

The runner requires one active consumer and broker and explicitly selected research targets. It controls only the conveyor and named research deployments (including temporary command-ingress suspension), retains volumes, temporarily disables random simulator jams, and restores desired conveyor controls, jam configuration and replica counts. It performs real adapter, publisher, consumer and source pod replacements, a broker outage, old-epoch injection, replay of a completed inspection, interruption of an owned pending command while command ingress is paused, and a forged receipt. Source-generated IDs are reconciled with durable ownership, immutable writer records and independently committed simulated rejection-counter effects. Native acknowledgements are not presented as measurements from a real plant.

Each new output directory retains raw database snapshots, clock domains, pod/PVC identities, source hashes, non-secret source snapshots, commands, restoration status and an independently evaluated report. Collection uses authenticated `kubectl exec`, with no evidence HTTP listener. Five live checks supplement the 31 legacy replay cases. Missing records, a different clock domain without measured bounds, or incomplete restoration prevent a passing recovery verdict. These finite local checks do not make E1 scalability, E2 interoperability, E3 distributed placement or the entire study pass.

The same `--targets` component mapping as the bounded command collector supports collection across Kubernetes-based private, public and hybrid deployments. Actual networking, secure key provisioning and storage topology must be configured there. Shared local clocks are not assumed across machines. Different clock domains require a later measured-clock extension; the current runner keeps those conclusions unknown.

During local bring-up, the publisher's 100m and integration orchestrator's 200m CPU ceilings caused stale observations. Both baseline limits were increased to 500m after observing the saturation. This is an engineering prerequisite for the recovery rehearsal, not a scalability experiment or evidence for an HPA claim.

To combine the retained consumer and live recovery evidence with a command capture:

```powershell
uv run python scripts/conformance.py --run PATH_TO_COMMAND_CAPTURE --data-evidence PATH_TO_LIVE_RUN/consumer-replay/evidence.json --recovery-evidence PATH_TO_LIVE_RUN/evidence.json
```

The five legacy limitation entries are replaced only by their independently evaluated live equivalents. Omitted or malformed recovery evidence cannot silently create a pass. Other unmet study obligations remain visible.


### Live recovery verification � 6 November 2026

The expanded run `results/live-recovery/2026-11-06T16-31-26-189840Z/` passed all five bounded live checks. Its 118 source-created inspections reconciled with 118 durable consumer records: 49 passed inspections, 8 completed rejections, 56 expired inspections and 5 refused commands. The eight completed rejections matched eight independently committed simulated native counter increments. No pending or unknown commands remained in the captured window. Expired/refused work was preserved explicitly; delivery coverage is not a claim that every failed bottle was rejected during outages.

Adapter and publisher restarts, a source restart with retained counters/events, consumer restart, replay, broker outage and forged receipt were exercised. A separate pending inspection command was owned before command ingress was paused and the consumer restarted; recovery retained the original ID, payload and deadline and refused the expired request. Shared Linux clock-domain evidence was recorded for this local case. Original replica counts, simulator jam configuration and desired conveyor controls were restored, and all 21 pods were Ready afterwards.

`report.md` contains the five live verdicts; `combined-report/report.md` combines these records with the 31 consumer cases and the previous bounded command capture. **C05 and C06 pass within this selected profile.** The full study remains unknown (three rule families pass, ten remain unknown), with no failed rule family in that combined report. Unperformed interoperability, mixed-flow/fault, distributed-placement and other evidence obligations remain separate. Earlier partial captures are retained and have not been relabelled as successful.

Final validation: **500 tests passed, 16 skipped**; strict mypy passed for 19 selected runtime/evaluator modules; changed Python files passed Ruff; `git diff --check` passed; the base deployment passed Kubernetes server-side dry-run validation. These are local engineering results, not controlled scaling measurements or real-plant validation.


## Bounded command fault cases

`scripts/fault_case.py` exercises the prospective profile in `config/architecture/command-fault-case.json` through the authenticated AMQP command path. The selected physical boundary is the Modbus simulated rejection mailbox. This extends E0 outcome/recovery evidence; it does not establish equivalent fault behaviour for OPC UA/S7, mixed-flow congestion or distributed performance.

| Case | Required observation |
| --- | --- |
| Caller reply subscription lost | Writer completes once; exact replay returns its original completion and causes no further effect. |
| Disconnect before the first write | Writer eventually records a retryable pre-write failure with zero effects. The caller may initially time out; exact replay can complete once after that history is established. |
| Sequence commit dropped | Payload staging has begun, so the writer reports unknown. Independent source evidence shows zero committed effects; replay must not start another attempt. |
| Native success acknowledgement lost | Source records one effect while writer/caller report unknown. Exact replay remains unknown and causes no additional effect. |
| Writer restart after effect, before acknowledgement | Real pod replacement retains the ledger PVC and interrupted identity. Replay remains unknown; independent source evidence shows one effect, not two. |
| Valid command delayed past expiry | A still-valid command is published while ingress is paused. After expiry and resumed ingress it is refused without entering native transport. |

The distinction between zero-effect and one-effect unknown cases is deliberate. `unknown` is an honest application outcome, not a failed test and not proof that no effect occurred. Administrative inspection of simulated effect records provides experiment evidence; it does not automatically resolve that uncertainty in the application or claim an exactly-once physical guarantee.

### Execution and isolation

```powershell
uv run python scripts/fault_case.py --context kind-eirvah-edge
```

The runner pauses automatic decisions, stops the simulated conveyor and selects six distinct available bottle IDs. It temporarily adds a sidecar to the existing single writer pod, using the same image and ledger PVC. A private ConfigMap redirects only the rejection target through a mailbox-restricted TCP proxy listening on **127.0.0.1 inside that pod**. There is no proxy Service, ingress, public evidence API or new application fault switch. Plans and bounded evidence files are read/written through authenticated `kubectl exec`. Simulator/device access, administrative access and the existing broker trust boundary remain declared assumptions.

Normal device timeouts are retained for the ordinary interruption cases. Only the restart barrier temporarily extends the selected target timeout to let the experiment interrupt an in-flight write after a successful device acknowledgement has been withheld. That setup change itself restarts the writer before the interruption case. These timings coordinate fault placement; they are not performance measurements. Every case waits for the prior native attempt to settle before changing its fault plan, even if the caller has already timed out.

Cases retain the full original command for replay, source snapshots and effect serials, private proxy decisions, bounded writer journal snapshots, deployed-source hashes, writer ledger rows, clocks and pod/PVC identities. The pre-restart snapshot is a complete journal prefix at its recorded fence, not a claim that the terminated process tail was exported. The independent evaluator checks source counter deltas, exact native values/sequences, approval-bound initiation counts, immutable command digests and recovery outcomes. Missing/overflowed journals, changed writer code, inconsistent records, unresolved clocks or incomplete restoration cannot silently pass. Checks use explicit conditions and also remain active with Python optimization enabled.

`finally` restores the original writer pod template before removing the temporary ConfigMap, restores the original conveyor controls/fault state and original consumer/ingress replica counts. It never deletes recovery volumes or rewrites old command identities. Each run has a new evidence directory; partial and failed runs remain retained. A restoration failure is recorded explicitly and prevents a passing capture.

```powershell
uv run python scripts/conformance.py --run PATH_TO_COMMAND_CAPTURE --data-evidence PATH_TO_CONSUMER/evidence.json --recovery-evidence PATH_TO_RECOVERY/evidence.json --fault-evidence PATH_TO_FAULT_RUN/evidence.json
```

The fault evidence supplements C10 outcome checks. C11 mixed-traffic/congestion experiments and the broader study obligations remain separate. Passing these finite cases is not universal conformance, safety certification or a real-plant result.


### Command-fault verification � 6 November 2026

`results/command-faults/2026-11-06T18-28-37-532757Z/` passed all six prospective fault cases. Exact replay produced one effect for the lost caller reply and pre-write disconnect cases; retained unknown for the dropped commit (zero effects), lost native acknowledgement (one effect) and writer restart (one effect); and refusal without native initiation for the delayed expired request. The delayed request was confirmed published before its deadline and held beyond it. The successful capture used a two-second request budget; the runner now uses ten seconds and a twelve-second hold to provide more setup margin without changing the predicate. This is fault placement, not a latency result.

Four native effects in total matched four source counter increments, with no duplicate initiation in the retained command records. Real writer pod replacement preserved the ledger volume. Restoration was confirmed, the temporary proxy/ConfigMap were removed, and all 21 pods were Ready. Previous setup/sequence failures remain retained as incomplete or failed rehearsals rather than being rewritten.

The combined report, using a fresh consumer replay plus the retained command and recovery packages, has **C01, C05, C06 and C10 passing within the selected profile**, nine remaining rule families unknown and no failing rule family. The full study remains unknown. Mixed-flow congestion (C11), interoperability and distributed evaluation are still separate obligations; neither the source effect audit nor the pre-restart journal prefix establishes a real-plant exactly-once guarantee.

Final checks passed: **525 tests, 16 skipped**, strict mypy for the four new/updated evaluator-runner modules, Ruff and `git diff --check`. No production service source change or cluster rebuild was needed; the live experiment used temporary configuration around the existing writer image.


## Standalone E0 assurance: contracts, admission and evidence coverage

The selected local profile adds explicit checks for C02 (runtime bypass), C03 (contract compatibility and meaning), C07 (admission), C08 (expiry), C09 (identity and retained history) and C12 (capture coverage). These are bounded E0 checks, not universal conformance.

`config/architecture/contract-catalogue.json` binds contracts to versions, flow kinds, sources and receivers. Internal envelopes emit version 1.0 and reject explicitly unsupported versions; an omitted internal version retains the documented v1 compatibility default. Public SOSA observations require explicit version and value type. Native mappings have catalogue versions without inventing version fields in PLC registers.

Before acting, the decision receiver validates namespace topic, sensor, feature, property, unit, value type, timestamp and inspection meaning against its deployed ontology. The contextualizer also rejects normalized unit/type mismatches. This validates declared meaning, not arbitrary MQTT publisher authenticity. Administrators, native-device access and provisioned HMAC-key holders remain trusted.

### Running the selected profile

```powershell
uv run python scripts/e0_capture.py --context kind-eirvah-edge --assurance
```

Rebuild the shared-contract consumers together: three protocol adapters, Modbus simulator, four state-pipeline workers, four command actors and decision consumer. Apply the decision observation-contract ConfigMap/mount. Preserve ledger/recovery PVCs. The converter CPU limit is now 500m after its previous 100m ceiling caused stale observations; this is engineering preparation, not an E1 result. The standalone contextualizer load generator now derives units and types from the ontology.

The capture exercises unsigned, tampered, wrong-writer, expired and envelope-mismatched direct writer requests. Evidence checks rejection, absence of admission/ledger/native initiation, and unchanged selected native feedback. Keys and operative approval signatures are never retained. Automatic decisions and random jams are temporarily paused/disabled and restored afterwards. Native snapshots select available test bottles while the durable inspection consumer is paused; this is setup, not E2 interoperability evidence.

C12 checks actor-journal sequence fences, raw/calibrated record correspondence, clock bounds, exact submitted/observed command IDs, pod/image/config/PVC identities, deployed source hashes and restoration. Incomplete or unrelated evidence cannot close another run's unknowns. Complete no-write evidence allows a verified refusal to satisfy an execution-only admission/deadline implication without claiming a write occurred.

Production SQLite ledger checks use an isolated results directory and injected times before, exactly at and after the declared 24-hour retention boundary, plus preparing/started/completed recovery and stale-token fencing. This is an accelerated component check combined with bounded live evidence, **not a 24-hour soak or complete lifetime history**. Live identities and recovery volumes are preserved.

```powershell
uv run python scripts/conformance.py --run PATH_TO_CAPTURE/run --assurance-evidence PATH_TO_CAPTURE/assurance-evidence.json --data-evidence PATH_TO_RECOVERY/consumer-replay/evidence.json --recovery-evidence PATH_TO_RECOVERY/evidence.json --fault-evidence PATH_TO_FAULT/evidence.json
```

Independent checkers evaluate retained evidence rather than trusting runner success. C04 interoperability, C11 mixed-flow/congestion and C13 distributed placement remain separate obligations.


### Standalone assurance verification - 6 November 2026

The bounded capture `results/e0-capture/2026-11-06T20-28-20-218466Z/` passed its local case with 102 execution records and 14 submissions, including five direct-writer negative cases. Its contract, bypass, retention and capture-coverage checks pass within the selected profile. The new public-wire contracts were also exercised in fresh recovery and fault reruns: `results/live-recovery/2026-11-06T20-34-40-215679Z/` passed all five recovery checks; `results/command-faults/2026-11-06T20-41-07-566450Z/` passed all six fault checks.

The combined report at `results/conformance/2026-11-06-final-standalone-assurance/report.md` records ten passing rule families, three unknown and no failed family. C02, C03, C07, C08, C09 and C12 now pass in this bounded local profile. C04, C11 and C13 remain unknown because interoperability, mixed-flow/congestion and distributed-placement experiments have not been supplied. The study-wide verdict therefore remains unknown. Historical partial captures are retained unchanged.

Validation: 563 tests passed and 16 skipped; strict mypy passed for 16 changed/related modules; changed Python files passed Ruff; `git diff --check` and Kubernetes server-side deployment dry run passed. Recovery/fault restoration was confirmed and all 21 pods were Ready. The retention boundary was checked with injected time, not a 24-hour live soak. Code remains uncommitted until requested.

## Two-cluster deployment evidence

The evaluator can now assess the reference deployment using independent edge and cloud clusters:

```powershell
uv run python scripts/conformance.py --deployment-evidence results/two-cluster/<deployment-run>/<rehearsal-run>
```

The default manifest is the `architecture.json` paired with that rehearsal's parent deployment. An explicitly supplied manifest must match the paired model. Other realization evidence packages cannot be mixed into this run to fill its gaps.

The adapter reads the raw execution-journal segments, commands, native readbacks, ledger rows, ConfigMap hashes and runtime pod identities. It does not import the rehearsal's reported pass as proof. `config/architecture/two-cluster-e0-case.json` pins the selected actor responsibilities separately from the submitted model; the architecture reference and permitted interaction rules remain unchanged.

The mapping to the mathematical definitions is:

| Definitions | Selected evidence and checks |
| --- | --- |
| 1, 2, 4 and 7: responsibilities and permitted interactions | Existing C01/C02 typed-graph, contract-kind and required-route checks remain active. |
| 3 and 5: namespace and contracts | C03 checks the selected UNS/native bindings, matching deployed configuration hashes and preservation of command fields through observed gateways. Full industrial semantics remain an E2 obligation. |
| 6: execution | C07 matches verified validator approval and writer admission; C08 checks bounded initiation times when clock evidence permits; C09 checks selected identity/ledger consistency; C10 reconciles outcomes with retained completions and fresh native readbacks. |
| 7: finite conformance evidence | C12 checks core and gateway journal fences, actor provenance, named stages and input identities. Negative cases are assessed separately from normal admission routes. |
| 8: placement | C13 compares the paired deployment mapping with actual pod/container identities in both clusters at capture endpoints. This is not independent hardware or provider evidence. |

The capture runner retains gateway segments on both sides of its deliberate cloud-gateway restart and records the explicit ledger query scope. Invalid approval tests include native observations before/after refusal. A bounded recovery retry retains the same command ID, payload and deadline; each reply timeout remains an unresolved transport attempt in the raw report.

Older rehearsal packages remain usable, but missing gateway segments, runtime inventories or negative-case observations stay unknown. They are never invented from counters or historical pass summaries. Missing absolute clock bounds still leave C08 initiation timing unknown, even when an expired-command functional refusal is observed. No arbitrary clock tolerance is assigned.

Whole-study rule families retain their outstanding semantics, state/event recovery, fault, mixed-load and deployment obligations. The adapter supplements the existing checks; it does not certify every framework realization or promote finite tests to universal conformance.

### Two-cluster assessment, 6 December 2026

The updated evaluator and capture adapter were checked against the retained original run and a fresh capture. The fresh assessment is `results/conformance/2026-12-06T20-46-40-703819Z/report.md`: 21 selected checks pass and C08 absolute initiation/deadline timing remains unknown because the records have no justified absolute clock-uncertainty bound. The whole-study result remains unknown, with five rule families passing and eight retaining wider obligations. No reference constraints were relaxed.

The input capture is `results/two-cluster/2026-12-06T18-35-58-014711Z/rehearsal-2026-12-06T20-40-20-133325Z`. Its functional rehearsal failed at the automatic warmer's 60-second settling check. That failure is preserved and displayed in the conformance report; passing command-safety/placement checks do not override it or establish process-response performance. The capture did not retain the failed settling samples, so its physical-response cause cannot be established from this package alone.

Validation: 82 focused conformance/deployment regressions pass, including altered forwarded commands, missing gateway records, wrong placement, duplicate writers, ledger mismatch, missing native observations, malformed evidence and timed-out submissions. Ruff and strict configured mypy pass. The broader regression suite passed 748 tests with 16 skips before the final additional focused cases. The new route checks use raw evidence, not the functional summary verdict.

### Passing functional rerun after warmer repair

The subsequent capture at
`results/two-cluster/2026-12-06T20-54-59-864129Z/rehearsal-2026-12-06T20-55-44-691527Z`
passes all 34 functional checks, including both warmer recipes. The local fixture
now uses two contextualization-orchestrator replicas to keep the combined sensor
traffic fresh; freshness and warmer settling budgets were not relaxed. See
`two-cluster-local.md` for the diagnosis and measured response. Failed-run samples
and controller logs will now be retained. The earlier failed package is unchanged.

Its conformance assessment is
`results/conformance/2026-12-06T21-00-04-653079Z/report.md`: 21 selected checks pass,
with deadline timing still unknown. The whole-study result remains unknown.

## Two-cluster timing capture and evaluator integration

The rehearsal now collects bounded clock probes through one persistent, authenticated
`kubectl exec` session in the selected writer pod. The remote probe uses only the
Python standard library: importing application instrumentation would initialize a
journal and must not be used by a read-only probe. The collector includes the
reference clock's monotonic resolution in its causal brackets.

`config/architecture/two-cluster-timing.json` pins the method, assumptions,
250 ms sampling interval, five-second maximum probe gap and sample capacity.
These are evidence-collection settings, not command deadlines or industrial SLAs.
The reference is the capture client's UTC coordinate. External UTC accuracy and
unobserved excursions outside the measured envelope are not established.

The evaluator validates the timing profile and writer pod/UID, the complete writer
journal fence, probe sequence/ordering and clock-domain continuity. Each writer
record must have nearby probes on both sides. It reuses the causal-envelope
calibration to derive a timestamp interval. The existing C08 rule then compares
that complete interval with the unchanged command deadline. Missing or ambiguous
bounds remain unknown; sufficiently late intervals fail. No numeric tolerance is
invented to obtain a pass.

Raw probes are retained in `clock-probes.json` and the rehearsal report. Original
execution records remain unchanged. The assessment writes fingerprinted
`calibrated-records.json`, the timing model, per-record bounds and source input
hashes alongside its normal report. Older captures without this paired timing
package retain their unknown timing result.

For a command/timing rehearsal independent of automatic process settling:

```powershell
uv run python scripts/two_cluster_rehearsal.py --deployment PATH_TO_DEPLOYMENT --command-timing-only
uv run python scripts/conformance.py --deployment-evidence PATH_TO_NEW_REHEARSAL
```

This explicit profile exercises the five controls, a valid two-second-deadline
command, invalid approval refusal, replay, broker recovery and gateway restart.
It marks automatic warmer settling and automatic bottle rejection as not run.
Omit `--command-timing-only` to run the full functional profile. A scoped passing
command case does not override a failed full-functional rehearsal.

This change integrates timing evidence into the existing two-cluster evaluator.
Recovery/contract, E2 and mixed-traffic evidence integration remains subsequent
work; older single-cluster packages are not silently merged into this realization.

### Timing verification, 6 December 2026

The command-timing capture is
`results/two-cluster/2026-12-06T20-54-59-864129Z/rehearsal-2026-12-06T21-24-46-840452Z`.
It passes 29 selected functional checks, including a valid two-second-deadline
command, with 630 retained clock probes and no sampler errors. Its assessment is
`results/conformance/2026-12-06T21-28-02-929175Z/report.md`.
All 60 writer records calibrate; uncertainty bounds are approximately 50-62 ms.
All 22 selected deployment-command checks, including C08, pass under the recorded
local reference-clock assumptions. Six rule families pass and seven retain wider
obligations; whole-study and universal conformance remain unestablished.

The full-functional attempt at
`results/two-cluster/2026-12-06T20-54-59-864129Z/rehearsal-2026-12-06T21-17-22-724992Z`
remains failed. Its temperature samples show the recipe stayed at 25 C, and a
subsequent consumer audit found conveyor observations approximately 425 seconds
old and refused as stale. The earlier two-replica change did not establish stable
long-running freshness; that pipeline backlog remains a separate functional issue.
Its timing capture also used the first probe implementation, which imported
application instrumentation and changed the current journal pointer. The evaluator
correctly rejected the resulting process-instance mismatch. The probe now uses
only the standard library, with a regression verifying no application import or
journal write. No old journal files or failed reports were deleted or rewritten.

Automatic warmer/rejection checks were explicitly not run in the passing
command-timing profile; its pass does not replace the full-functional failure.
The earlier original passing full rehearsal remains evidence for that earlier
finite run, not a guarantee of later long-running behaviour.

Validation: 113 focused regressions pass, including CLI input/output integration,
raw evidence immutability, deadline pass/fail/unknown, wrong pod/domain, missing or
reordered probes, broad/gapped brackets and coarse reference-clock resolution.
Ruff, configured mypy and diff checks pass. No application image rebuild was needed.


### Passing full rehearsal after observation-flow repair

The final full-functional capture is results/two-cluster/2026-12-06T22-20-52-369007Z/rehearsal-2026-12-06T22-30-37-609134Z: all 37 checks pass and no automatic process checks are omitted. The corresponding assessment at results/conformance/2026-12-06T22-36-38-948245Z/report.md passes all 22 selected checks, including C08, under the recorded timing assumptions. The separate five-minute freshness check passes across 4,542 observations (median 0.432 s; p95 0.842 s; maximum 2.373 s). See two-cluster-local.md for the constrained callback processing, NATS CPU budget, contextualizer capacity and OPC UA reconnect repairs, final resource settings and retained failed runs. Wider E0/study obligations remain unknown.


## Two-cluster contract and version compatibility

Run this after deploying the current source build to the owned local fixture:

```powershell
.venv/Scripts/python.exe scripts/two_cluster_rehearsal.py --deployment results/two-cluster/<deployment-folder> --contracts
.venv/Scripts/python.exe scripts/conformance.py --deployment-evidence results/two-cluster/<deployment-folder>/<rehearsal-folder>
```

The compatibility profile is `config/architecture/two-cluster-contracts.json`.
The report separates these checks:

- **Catalogue:** the contracts, versions, sources and receivers match the paired logical architecture.
- **Installed parsers:** seventeen contract models are checked inside a receiver pod in each cluster. Each has a supported version, unsupported version and missing-version case: 102 cases in total. Internal models currently default a missing version to 1.0; an explicit unsupported version is refused. Public observations require an explicit version.
- **Observation meaning:** ten component cases and ten actual MQTT messages check version, unit, sensor, feature, property, type, topic binding and timestamp format. A correlated receiver log establishes receipt and contract acceptance/refusal. Contract validity is separate from freshness, ordering and duplicate acceptance.
- **Command receivers:** twelve unsupported-version cases exercise the edge RabbitMQ ingress, cloud coordinator/validator/gateway and edge writer, including nested command and signed-evidence contracts. A timeout does not count as a refusal: the receiver must return or log a correlated ValidationError.
- **No unintended actuation:** a normal version-1 command goes through the full route as the positive control. A sequence-fenced writer window, paired ledger query, native feedback and a distinct positive setpoint change must reconcile exactly that one write and no negative-case execution.

Source adapters are temporarily paused for the compatibility phase, with the conveyor parked, to avoid mixing normal traffic with injected observations. Original adapter replica counts are restored even after a failure, and the full runner checks restored stream freshness. No queues, device journals or retained reports are purged.

Parser probes import only contract modules. Importing an application service or execution logger in a read-only container probe can reset that process's journal metadata and is prohibited. Reports record pod UID, image identity, installed source hashes and ontology hash. Active signing keys and approval signatures are not retained in compatibility case payloads.

The offline evaluator recomputes C03 catalogue/parser/receiver checks and C12 contract isolation from retained inputs; it does not trust a saved pass summary. Missing cases, receipt or attributable capture remain unknown. Contradictions fail. These are bounded local compatibility results, not E2 protocol-equivalence results, scalability measurements or proof for every supported deployment.

The compatibility aggregate is `C03.version_compatibility`. It does not replace the wider `C03.full_semantics` obligation: the finite probes do not establish every contract field and industrial meaning across all flows.

The OPC UA simulator counter records observed setpoint changes, not every native I/O call. The positive control therefore requests a distinct permitted value; incompatible commands request the earlier value. A complete writer journal establishes the number of write initiations, while native feedback and the change counter provide separate corroboration. Same-value writes cannot be counted from this metric alone.


### Compatibility verification record

The first full rehearsal, `results/two-cluster/2026-12-06T23-03-55-704093Z/rehearsal-2026-12-06T23-09-16-398102Z`, passed all 39 functional checks and the parser/receiver cases, but failed the independent counter check. Its positive command repeated the current setpoint, which this simulator does not count as a setpoint change. The failed report is retained. Profile v2 makes the distinct-value positive control and counter semantics explicit; the journal check remains unchanged and still requires exactly one write initiation in the isolated window. Old evidence is not silently relabelled under the new profile.


### Passing compatibility capture

Deployment: `results/two-cluster/2026-12-06T23-03-55-704093Z`, image `eirvah-local-link:099da6de2884c3e8`.
Full capture: `rehearsal-2026-12-06T23-19-13-603632Z/report.md`.

- All 39 functional checks pass; no automatic process checks are omitted.
- All six compatibility/evidence checks pass under profile `two-cluster-contracts-v2`.
- The installed parser matrix contains 102 cases. Ten component observation cases, ten live MQTT cases and twelve live command-version refusals are retained separately.
- The positive command changes the native setpoint from 22 C to 23 C. Final feedback remains 23 C; the simulator observes one setpoint change. The complete writer window contains only the positive command's write initiation, and no negative-case command enters the ledger.
- All three source adapters return to their original replica counts, and restored observation freshness passes.

The independent assessment is `results/conformance/2026-12-06T23-33-42-630462Z/report.md`. All new compatibility checks pass. Across the wider selected deployment checks, 27 pass and one remains unknown: the clock probe stopped (`Empty`) before the final positive command, leaving its deadline timing without bracketing probes. This capture does not establish that deadline check. Wider E0/study obligations also remain incomplete; no timing bounds were relaxed to obtain a pass.

Validation: 72 focused script/evaluator regressions pass after the counter correction; the broader relevant suites passed 679 tests with eight skips before that capture-only correction. Ruff and configured mypy pass. The original plant and its history were not modified.


## Clock transport recovery � 7 December 2026

A delayed response previously stopped the private clock collector permanently. It now reconnects after a reply timeout, EOF or broken pipe. Each connection has its own response queue, so a delayed response from an old connection cannot be reused on the new one. Reports retain the accepted sample sequence, transport attempt, connection number and interruption diagnostics.

This changes collection reliability, not the timing model. The same writer pod identity and clock domain are required across connections. Every writer record still needs actual bracketing samples within the existing five-second limit. A missing or wide bracket remains unknown; an interruption is never filled with an invented timestamp. Fatal errors and capacity exhaustion remain explicit. Old captures are unchanged.

To exercise recovery against the owned local fixture:

```powershell
.venv/Scripts/python.exe scripts/two_cluster_rehearsal.py --deployment results/two-cluster/2026-12-06T23-03-55-704093Z --command-timing-only --interrupt-clock-probe
.venv/Scripts/python.exe scripts/conformance.py --deployment-evidence results/two-cluster/2026-12-06T23-03-55-704093Z/<new-rehearsal-folder>
```

The interruption flag terminates only this run's private kubectl clock connection. It waits for fresh samples from a replacement connection, then submits a fresh command. It does not restart the writer, alter host/device clocks or weaken deadlines. This is the selected command/timing profile: automatic warmer and bottle-rejection checks are reported as not run, and the capture must not be presented as a new full-functional rehearsal.


### Verified recovery and timing rerun

Capture: `results/two-cluster/2026-12-06T23-03-55-704093Z/rehearsal-2026-12-07T08-12-20-267227Z/report.md`.
Independent assessment: `results/conformance/2026-12-07T08-16-12-362080Z/report.md`.

- All 33 selected rehearsal checks pass, including the deliberate clock-connection interruption and a fresh command after recovery.
- The collector retains 730 samples across two transport sessions, one interruption and no terminal collection errors. The replaced connection's queued replies are not used in the replacement session.
- All 64 writer records have valid clock brackets. No writer records remain uncalibrated; the timing assessment has no issues. Derived uncertainty ranges from approximately 49 to 63 milliseconds under the existing causal-clock assumptions.
- All 22 selected deployment checks pass, including C08 command deadlines. The five-second maximum clock bracket and command deadlines are unchanged.
- The wider E0 study remains unknown for its other obligations. This selected timing profile explicitly omits automatic warmer/rejection checks; it does not replace the earlier full-functional and compatibility capture or repair missing timestamps in old evidence.

Validation: the script suite passes 605 tests with eight skips, including recovery regressions for timeout, EOF, broken pipe, stale replies and invalid/missing calibration evidence. Ruff, configured mypy and diff checks pass. No application rebuild or cluster recreation was required.


## Two-cluster C03/C09 assurance

Run the full profile with the current owned fixture:

```powershell
.venv/Scripts/python.exe scripts/two_cluster_rehearsal.py --deployment results/two-cluster/2026-12-06T23-03-55-704093Z --assurance --interrupt-clock-probe
.venv/Scripts/python.exe scripts/conformance.py --deployment-evidence results/two-cluster/2026-12-06T23-03-55-704093Z/<new-rehearsal-folder>
```

`--assurance` includes the existing compatibility phase and requires the full functional profile. Its prospective scope is pinned in `config/architecture/two-cluster-assurance.json`. It does not import an old single-cluster pass summary or remove the guard against mixing unrelated realizations.

C03 reuses the standalone assurance meaning checker. Every selected ontology binding is exercised against the parser installed in the edge receiver, with complete topic coverage and independent checks of signal identity, feature/property, units, type, version and timestamp format. Four actual MQTT topics are captured during production: conveyor speed, reject count, last rejected bottle and inspection events. Their correlation IDs must have matching successful validation receipts from that same deployed receiver. The ontology, parser code, pod UID and image remain bound to the paired compatibility capture. These are selected namespace/contract semantics; protocol-equivalence claims still belong to C04/E2.

C09 reuses the production-ledger retention capture and its independent oracle: immediately before, at and after retention expiry, plus recovery from preparing, started and completed states. This uses an explicitly injected clock and a separate database under the rehearsal output. It never opens or changes the live ledger. The captured ledger source hash must match the host implementation and deployed writer, and the deployed retention setting, path, pod/image and ledger volume must agree with the paired command journals. The bounded live history must include an immutable exact replay without a second application initiation. This is not a 24-hour live soak or a universal execution-history proof.

Both the rehearsal and offline evaluator report `C03.full_semantics` and `C09.complete_history` separately. Missing bindings, receiver receipts, source identity or component evidence remain unknown; observed contradictions fail. The other E0 obligations remain separate. Existing captures without this assurance evidence retain their previous scope.


The first assurance rehearsal, `results/two-cluster/2026-12-06T23-03-55-704093Z/rehearsal-2026-12-07T08-45-39-895572Z`, passed C09 but retained C03 as unknown because its first four broker samples preceded the decision receiver's active subscriptions; their validation receipts were absent. That capture remains unchanged. Collection now waits for actual receiver activity on all four selected topics before selecting new broker samples. Each selected sample still requires its own matching validation receipt; pod Ready status is not substituted for receiver evidence.


### Verified C03/C09 two-cluster assurance � 7 December 2026

Successful capture: `results/two-cluster/2026-12-06T23-03-55-704093Z/rehearsal-2026-12-07T08-56-36-879054Z/report.md`.
Independent assessment: `results/conformance/2026-12-07T09-04-30-681815Z/report.md`.

- All 41 functional checks pass, including both automatic warmer transitions, bottle rejection, broker/gateway recovery, clock reconnection and adapter restoration. No automatic checks were omitted.
- All 30 selected deployment checks pass. C03 and C09 now pass for the pinned selected assurance profile; eight rule families pass and five remain unknown (C04, C05, C06, C10, C11).
- C03 retains 30 all-binding installed-parser probes and four actual topic samples with four matching receiver-validation receipts. Existing supported/unsupported/legacy version and live refusal checks also pass.
- C09 retains the reused before/boundary/after retention tests and preparing/started/completed recovery tests on an isolated production-ledger database. Source hashes, writer settings, pod/image and ledger volume match the paired live command history, including exact replay without a second initiation.
- All 112 writer records calibrate successfully with no timing issues or uncalibrated records. Timing bounds and command deadlines were not relaxed.
- The first incomplete semantic capture remains retained. Fresh receiver-qualified samples establish the successful result; missing old receipts were not reconstructed or relabelled.

Validation: 629 script tests pass with eight skips, including the new assurance and receiver-readiness regressions. The assurance CLI test isolates process-injected Git config overrides after an earlier suite run exposed an incomplete inherited configuration. Ruff, configured mypy and diff checks pass. No application-image rebuild, cluster recreation or live-ledger modification was required.


### C05/C06 recovery on the two-cluster fixture

Run the retained recovery cases against an existing owned paired deployment:

```powershell
.venv/Scripts/python.exe scripts/recovery_case.py --deployment results/two-cluster/2026-12-06T23-03-55-704093Z
```

The runner uses the edge MQTT broker, source simulator, adapters, decision consumer and native writer. It pauses `broker-link` in the cloud as the actual command ingress. It does not pause the obsolete single-cluster ingress and assume commands have stopped. The paired configuration and owned security bindings are checked before mutations; credentials remain in memory.

The same recovery oracle checks adapter epochs, pod restarts, durable inspection ownership, delivery coverage and simulated rejection effects. The additional profile is `config/architecture/two-cluster-recovery.json`. Fifteen live negative cases cover the three state streams consumed by the controller (speed, rejection count and last rejected bottle): out-of-order, missing-position, stale, future-dated and bad-quality observations. Their correlation IDs must appear in the deployed consumer audit with the expected refusal. This does not reuse timestamp-only replay results as evidence for the positioned consumer.

The capture retains source events and effects, consumer inbox rows and audits, selected writer ledger rows, pod/image/PVC identities and deployed source hashes. Source/consumer/writer timestamps require their captured shared local clock domain; cloud timestamps are not assumed synchronized. Volumes and historical records are preserved. Cleanup restores the original replicas, jam setting and conveyor controls. Incomplete capture or unconfirmed restoration cannot pass.

Evaluate a saved recovery folder independently:

```powershell
.venv/Scripts/python.exe scripts/conformance.py --deployment-evidence <paired-deployment-folder>/recovery-<timestamp>
```

The evaluator selects recovery checks for this package rather than demanding unrelated command-journal cases. Its C05/C06 verdicts concern this bounded local recovery cohort. Earlier C03/C09 assurance packages retain their own scope; they are not silently merged across pod restarts. Missing timing, interoperability, command-fault or congestion experiments remain separate obligations. These are two one-node clusters sharing one Docker host, not the proposed university or public/private/hybrid performance environments.


#### Verified local recovery - 7 December 2026

- Capture: `results/two-cluster/2026-12-06T23-03-55-704093Z/recovery-2026-12-07T22-09-50-258921Z/report.md`.
- Independent evaluation: `results/conformance/2026-12-07T22-17-54-485491Z/report.md`. All nine selected entries pass, including the scoped C05/C06 aggregates. The whole-study verdict remains unknown because this package does not include the other experiment families.
- All 126 source-created inspection events have durable consumer dispositions: 56 passed inspection, 11 completed rejection, five refused and 54 expired. All 11 completed rejection commands reconcile with the writer ledger and one successful simulated native rejection per bottle. Expired/refused work remains visible; it is not counted as successful completion.
- The edge MQTT outage retained 32 pending source events; the final pending count is zero. Forged receipt handling, completed-inspection replay and source/consumer database retention checks pass. Pending work retained its original command ID, payload and deadline after restart and was refused after expiry.
- All 15 deployed invalid-state cases pass across the three selected state streams. The cloud ingress hold, pod/image/PVC bindings, source hashes and restoration checks pass.
- Two earlier incomplete attempts remain retained. A long host execution interruption caused timeouts; those attempts were not used to establish recovery success. Policy deadlines and age limits were not relaxed.

This package is evaluated separately from the earlier C03/C09 command assurance package, whose pod history precedes these recovery restarts. Combining those captures into a single broader assurance claim requires an explicit coverage assessment.


### C10 command faults on the two-cluster fixture

```powershell
.venv/Scripts/python.exe scripts/fault_case.py --deployment results/two-cluster/2026-12-06T23-03-55-704093Z
```

This reuses the six checks in `command-fault-case.json`: caller reply lost, disconnect before writing, native commit withheld, native acknowledgement lost, writer restart after a committed effect, and a command delayed beyond expiry. Requests enter the edge RabbitMQ broker, pass through the authenticated cloud gateway and cloud command services, and return to the edge writer. The expiry case pauses cloud `broker-link`, rather than the legacy single-cluster ingress.

A temporary loopback-only sidecar proxies the selected simulated Modbus rejection mailbox. It withholds specific traffic and records which commit or acknowledgement crossed that boundary. The writer uses its existing image, code, security bindings and retained ledger volume. Its original deployment template is restored after capture. Automatic decisions are paused during injection, distinct available simulated bottles are selected, and original conveyor controls and replica counts are restored. Source history and persistent volumes are retained.

The separate profile `config/architecture/two-cluster-faults.json` binds this deployment. Each case retains a cloud gateway request receipt, source snapshots and native-effect records, proxy events, writer journal records, immutable retry payloads and ledger outcomes. Pod/image/PVC identities and current source hashes are checked. Deadline assertions use the captured shared source/writer clock domain on the edge; cloud clock synchronization is not assumed. The existing 120-second injected-fault command window and ten-second delayed-expiry command are test inputs, not industrial latency requirements.

Lost native acknowledgements and a writer restart after initiation can correctly leave the application outcome unknown. A passing check means the observed native effect and retained uncertainty match policy, and replay does not introduce another native initiation. It does not turn an uncertain command into a confirmed success.

Evaluate the saved folder independently:

```powershell
.venv/Scripts/python.exe scripts/conformance.py --deployment-evidence <paired-deployment-folder>/faults-<timestamp>
```

The evaluator recomputes the six fault verdicts and paired attribution from the captured records. It selects these checks without treating absent unrelated command traces as evidence. Other E0 packages and the E1/E2/E3 experiments retain their separate scope. This is a finite local simulated-Modbus fault test, not a WAN, other-protocol or real-plant guarantee.


#### Verified local C10 command faults - 7 December 2026

- Final capture: `results/two-cluster/2026-12-06T23-03-55-704093Z/faults-2026-12-07T22-40-33-220908Z/report.md`.
- Independent assessment: `results/conformance/2026-12-07T22-49-17-829356Z/report.md`. All nine selected entries pass: six fault cases, reply-meaning validation, paired attribution and the scoped C10 aggregate. C10 passes for this bounded cohort; the whole-study verdict remains unknown.
- Native simulated rejection effects across the six cases are 1, 1, 0, 1, 1 and 0. Immutable retries introduce no duplicate writer initiation or simulated rejection effect. The pre-write retry completes; withheld commits, lost native acknowledgements and interrupted writers retain explicit uncertainty. The command held past expiry is refused without a native effect or a fresh writer ledger entry.
- Every case retains a matching cloud ingress receipt and edge writer/source evidence. Writer restarts retain the ledger volume. The original writer template, command ingress, decision consumer and desired conveyor controls are restored; no capture or restoration errors are recorded.
- An earlier successful capture remains at `faults-2026-12-07T22-24-57-607052Z`. Its initial independent assessment exposed a missing standalone reply-meaning check. That check now uses the retained replies and distinguishes caller timeouts from application outcomes. The final full rehearsal includes it directly, rather than merely dropping the old unknown placeholder.
- Focused software regression checks pass (115 tests), alongside formatting, lint and type checks. These local results do not establish C11 mixed-traffic behavior, E2 protocol equivalence or controlled-infrastructure performance.


### C11 bounded mixed traffic and broker recovery

```powershell
.venv/Scripts/python.exe scripts/traffic_case.py --deployment results/two-cluster/2026-12-06T23-03-55-704093Z
```

The selected profile is `config/architecture/two-cluster-traffic.json`. It keeps the fixture's existing replica counts, including two stateless orchestrators and two contextualizers. It does not enable HPA or change application queue policies. Automatic decisions are paused while the runner controls the conveyor; source inspection history, writer history and persistent volumes are preserved. Original controls, the cloud broker and the decision consumer are restored.

The three cases are:

1. **Mixed traffic.** Inject 300 uniquely correlated synthetic palletizer observations into `uns.ingress.raw` at 20/s. These traverse the deployed convert/contextualize/publish pipeline and the MQTT bridge. Match every ID, value, type, quality and source timestamp at both MQTT brokers. The injection bypasses native adapters and is not protocol-equivalence evidence. Real simulated inspection events must also be observed at both brokers during the load window. Five authenticated conveyor commands overlap the workload and require native readback, a completed ledger entry and one writer initiation each. Retain all client durations; the ten-second reply guard is a local engineering check, not an agreed scientific SLA or a tail-latency claim.
2. **Cloud command-broker outage.** Stop cloud RabbitMQ, publish three immutable requests through edge RabbitMQ, and record the edge backlog. Hold beyond the ten-second command deadlines, restore the cloud broker and wait up to the declared 90-second drain window. All selected requests must receive bound refusal outcomes without writer history or native initiation; the source effect counter must stay unchanged. Both command-broker queues must drain. This interrupts a broker service; it does not reproduce a WAN partition, isolate a network link, or establish availability under arbitrary failures.
3. **Queue-capacity component probe.** Read the actual cloud link-queue arguments (256 messages, reject-publish, 60-second TTL). A uniquely named temporary queue/exchange copies those arguments. Publish 272 opaque, non-actuating messages with confirmations, require 256 accepted and 16 negatively acknowledged, then consume and reconcile exactly the accepted IDs. Fresh broker round trips record occupancy before and after drain. Delete only the temporary probe resources. This is a test of the selected broker capacity policy, not saturation of the whole application or the command queue. Queue TTL expiry is not exercised by this short probe.

The edge `eirvah.actuation.requests` queue currently has no declared length or TTL limit. The four cloud link queues are bounded. The profile records this distinction rather than claiming that every application queue is bounded or that the architecture is protected from sustained end-to-end overload. That limit requires a separate deployment-policy choice and further experiments if claimed in the paper.

The saved package includes inputs, edge/cloud MQTT observations, command replies and durations, independent source readback, writer ledger/journal data, queue declarations/backlogs, publication confirmations, drained IDs and pod/image/PVC/source bindings. The source and writer clock domains must match for the local expiry check. Cloud clock synchronization is not assumed. Incomplete capture or unconfirmed restoration stays unknown. No loss is concealed by aggregate counters.

```powershell
.venv/Scripts/python.exe scripts/conformance.py --deployment-evidence <paired-deployment-folder>/traffic-<timestamp>
```

The evaluator recomputes the scoped C11 checks from these records. Passing them does not establish an E1 capacity limit, improved isolation, universal delivery guarantees, other MQTT outage policies or full E0 conformance. Earlier C03/C09, C05/C06 and C10 packages retain their own scope.


#### Verified local C11 profile - 7 December 2026

- Capture: `results/two-cluster/2026-12-06T23-03-55-704093Z/traffic-2026-12-07T23-07-03-237625Z/report.md`.
- Independent assessment: `results/conformance/2026-12-07T23-10-42-830260Z/report.md`. All five selected entries pass, including scoped C11 conformance and paired attribution. Other rule families remain separate; the whole-study verdict is unknown.
- All 300 injected observation IDs match at both MQTT brokers. Real simulated inspection events overlap the workload at both brokers. All five overlapping signed commands have approved outcomes, independent native setpoint readback, completed ledger entries and one writer initiation each.
- The cloud command-broker outage retained three requests at the edge. After restoration, all three were refused with their original identities/deadlines, no writer ledger entry and no native effect. Selected command queues drained completely.
- The isolated capacity queue accepted 256 distinct IDs, negatively acknowledged 16, reported 256 queued before draining and zero afterward, and yielded exactly the accepted IDs. The temporary queue and exchange were deleted. This is a link-queue policy result, not evidence that the unbounded edge ingress is overload-safe.
- Broker/consumer replicas and original conveyor controls were restored without capture or restoration errors. Existing stateless pipeline replicas were retained. Persistent application history was not cleared.
- Earlier incomplete setup captures remain retained. The first full capture, `traffic-2026-12-07T23-04-06-749678Z`, passed mixed traffic and reconnect but failed capacity evidence: aio-pika's passive declaration returned a cached queue object/count. Collection now uses an actual queue-declaration round trip with unchanged arguments. The old failure was not relabelled or overwritten.
- Focused regression validation: 139 tests pass, alongside Ruff, formatting, strict mypy for the changed scripts, and `git diff --check`.


### C04/E2 on the two-cluster deployment

`two_cluster_e2.py --deployment <paired-deployment-folder> --native-run <passing-native-run>` extends the existing native E2 preparation with deployed edge/cloud information delivery and paired operator command/process response. The native run must independently pass with the gateway-alias task included. The source-addition and quality cases retain their isolated/in-process scopes; the deployed portion does not impersonate an automatic consumer.

The six selected checks cover native acquisition/addition, golden and quality matrices, deployed meaning, paired response, realization attribution and the scoped C04 aggregate. `conformance.py --deployment-evidence <paired-deployment-folder>/e2-<timestamp>` recomputes them from retained inputs, observations, DLQ records, command/ledger/process evidence and source metadata. See [the staged E2 protocol](interoperability.md#staged-e2-extension-for-the-current-two-cluster-fixture) for commands and exact limits. Passing this finite profile does not establish an uninterrupted automatic feedback trace or complete the controlled E2 study.


#### Verified staged C04/E2 - 7 December 2026

Capture: `results/two-cluster/2026-12-06T23-03-55-704093Z/e2-2026-12-07T23-28-35-043378Z/report.md`.
Independent assessment: `results/conformance/2026-12-07T23-34-43-637714Z/report.md`.

All six selected entries pass. The package independently verifies fresh native/addition evidence, golden/quality cases, 33 valid deliveries at both brokers, three conversion refusals, six source-linked operator commands and their simulated responses, cloud receipts, exact shared realization identity and restoration. C04 passes for this staged profile; the overall study remains unknown. See the interoperability document for the isolated-native, in-process and operator-replay boundaries and the retained first checker failure.


### Two-cluster command-negative assurance

Run against the existing owned fixture; no application rebuild is needed:

```powershell
.venv/Scripts/python.exe scripts/two_cluster_command_negatives.py --deployment results/two-cluster/2026-12-06T23-03-55-704093Z
.venv/Scripts/python.exe scripts/conformance.py --deployment-evidence <paired-deployment-folder>/command-negatives-<timestamp>
```

The selected profile is `config/architecture/two-cluster-command-negatives.json`.
The runner obtains genuine approvals from the deployed cloud validator. It changes
one command field at a time: ID, target, payload, deadline or requester. Separate
cases remove approval at the cloud gateway and directly at the edge writer,
change its writer audience, or use a deliberately invalid signing key. Invalid
ingress evidence and a requester changed after ingress signing are submitted to
the deployed validator.

The fault-injection entry points are administrative loopback NATS port-forwards.
They do not represent ordinary user access. Well-formed approved-write probes
enter cloud NATS and cross the actual RabbitMQ broker link to the edge writer;
missing approval at the cloud gateway is refused before that hop. Each selected
cross-cluster attempt requires an edge gateway receipt. The capture records these
boundaries explicitly rather than calling every probe a complete business route.

The expiry case keeps a genuinely approved command unchanged and waits beyond its
original deadline before forwarding it. The existing clock collector brackets the
writer's refusal. Missing clock coverage remains unknown; the deadline and maximum
clock bracket are unchanged. This tests delay after cloud approval, not every
possible delay inside native I/O.

For C09, the normal authenticated edge AMQP path first executes a valid command,
then receives the same ID with a different value and finally an exact original
replay. Both different payloads must have actual cloud-validation receipts. The
writer ledger must retain the original digest and result, with one initiation and
one simulator write. A returned unknown remains unknown; the independent checks
must establish that no additional initiation or effect occurred.

Each negative case retains its submitted command and redacted envelope, actual
reply, writer journal boundaries, selected ledger queries, simulator setpoint and
write counter. Keys and operative signatures are excluded. The independent
checker also verifies pod/image/PVC/configuration identity, deployed source
hashes, gateway receipts and restoration. The controller is paused during the
capture, then restored with the original warmer setpoint. Persistent histories
are retained.

The new evidence is selected C07/C08/C09 assurance with C12 attribution. It does
not replace the other E0 packages or establish whole-study or universal conformance.


#### Verified command-negative capture - 8 December 2026

- Capture: `results/two-cluster/2026-12-06T23-03-55-704093Z/command-negatives-2026-12-08T08-48-49-952590Z/report.md`.
- Independent evaluation: `results/conformance/2026-12-08T08-52-00-388872Z/report.md`. All 14 selected checks pass for 13 live cases plus realization/evidence attribution. The whole-study verdict remains unknown because this selected package does not contain the other E0 families.
- All 12 approval/ingress negative cases have zero additional simulator writes and no selected writer ledger entry or admitted initiation. The altered-ID case also checks the unused original identity.
- The C09 case has one valid original write. A different payload with the same ID is rejected as `command_id_reused`; the original completed ledger row and digest are unchanged. Exact original replay returns the original completion without a second initiation or simulator write.
- All 18 writer records have measured clock brackets, with no timing issues or uncalibrated records. The unchanged genuine approval was issued before its original deadline; the measured writer refusal occurs after expiry.
- Both earlier captures remain unchanged. The first exposed missing source annotations in the timing adapter and a null error-payload assumption. The second exposed an evaluator lookup for a top-level journal host that the metadata does not contain. The corrected evaluator uses the retained writer source and per-record host identities. Fresh capture-time fingerprints establish the passing result; earlier reports were not relabelled.
- Controller replicas and the original warmer setpoint were restored; writer and command services remain Ready. The application images, policy deadlines, broker routes and persistent histories were retained.

Validation: 179 focused tests pass across command negatives, conformance, deployment evidence, contract checks and the existing assurance adapter. Ruff, configured mypy and diff checks pass. The five earlier saved packages independently re-evaluate to the same 67 passing selected entries.


### Remaining C05 state checks on the two-cluster fixture

```powershell
.venv/Scripts/python.exe scripts/two_cluster_state.py --deployment results/two-cluster/2026-12-06T23-03-55-704093Z
.venv/Scripts/python.exe scripts/conformance.py --deployment-evidence <paired-deployment-folder>/state-<timestamp>
```

The selected durable-state profile is `config/architecture/two-cluster-state.json`.
It complements the earlier C05/C06 recovery capture; the older timestamp-only
consumer replay is not used as proof of the current positioned consumer.

The live phase pauses the owned Modbus adapter, lets previous samples age out,
and restarts the consumer with its existing inbox and position database. It
requires the actual subscription-ready log, not just Kubernetes readiness.
For conveyor speed, rejection count and last rejected bottle, MQTT inputs test:

- Unknown current state before any new valid sample.
- Acceptance of a fresh next-position sample.
- An exact duplicate, plus conflicting value and time at the same position.
- Bad-quality input without replacement of valid state.
- State ageing out while no valid source observations arrive.
- Recovery after a fresh next-position sample.

Each duplicate, conflict and bad-quality case is preceded by its own fresh,
accepted next-position sample. These 12 setup samples and their acceptance audits
are retained separately; their delivery is checked at the cloud broker too. This
keeps the intended guard under test within the unchanged five-second age limit.
Audit reads are fenced by the pre-publication serial instead of scanning older
history on every poll.

Each input is matched to the running consumer's durable audit and before/after
positions. Refused observations must preserve the accepted value, timestamp and
position; they cannot renew freshness. The same canonical inputs must appear
unchanged at the cloud MQTT broker. Speed inputs use the controller's existing
deadband rather than requesting recipe changes. This is administrative canonical
message injection, not an experiment on native acquisition or network capacity.

Exact timing boundaries run separately inside the deployed consumer container.
They import the production StateTracker and ConsumerStore, use private temporary
databases and explicitly injected UTC times, and never write directly to the live
inbox. Each selected stream tests ages just below, exactly on and just above five
seconds, a future timestamp, snapshot ageing, and a reopened position guard.
The declared state limit is inclusive: age <= 5 seconds is fresh. Reopening retains
the position guard but leaves the current-value cache unknown until a new position
is accepted; duplicate/conflicting deliveries must not repopulate it.

The runner restores the adapter and consumer replicas, retaining both volumes.
It requires an actual later source epoch with fresh accepted observations on all
three streams. Probe metadata binds policy, deployed source hashes, pod identities,
clock domains and database identity to the evidence. No public debugging endpoint,
application clock change, policy relaxation or application rebuild is required.
Missing observations or unconfirmed restoration cannot produce a selected pass.


#### Verified remaining C05 cases - 8 December 2026

- Capture: `results/two-cluster/2026-12-06T23-03-55-704093Z/state-2026-12-08T12-07-25-503821Z/report.md`.
- Independent evaluation: `results/conformance/2026-12-08T12-11-16-222297Z/report.md`. All 75 selected checks pass: 24 live cases, 12 fresh preconditions, 36 exact boundary/reopen cases, and three attribution/delivery/restoration checks.
- All 36 live MQTT inputs, including the setup samples, reach the cloud broker unchanged. Duplicate and conflicting inputs are refused without advancing stored positions or replacing the latest valid value/time. Missing current state is unknown; ageing state becomes stale and rejected inputs do not refresh it.
- Exact age tests run in private databases inside the deployed container. Five seconds is accepted/fresh, just over five seconds is stale, and future observations are refused. Reopening retains the position binding while keeping the current-value cache unknown until a fresh next position is accepted.
- The consumer and adapter have new pod identities with the same application images and retained volumes. The inbox database identity is unchanged. Actual source observations restore all three streams using later producer epochs; both deployments are Ready with one replica.
- The earlier retained capture `state-2026-12-08T11-58-21-952535Z` did not exercise the duplicate/conflict guards: its probes arrived outside the freshness window and were correctly refused as stale. Profile v2 adds separately retained accepted preconditions and serial-fenced audit polling. The five-second policy and application clocks were not relaxed, and the earlier report remains unchanged. One earlier setup attempt ended before any cluster mutation.

Validation: 169 focused tests pass across C05 state, existing two-cluster recovery, recovery storage, command negatives and conformance/deployment evaluation. Ruff, configured mypy and diff checks pass. The six earlier evidence packages re-evaluate to the same 81 passing selected entries. The whole-study verdict remains unknown: this selected C05 package does not combine the other E0 families or replace the planned controlled experiments.


### Remaining C06 inspection checks on the two-cluster fixture

```powershell
.venv/Scripts/python.exe scripts/two_cluster_inspection.py --deployment results/two-cluster/2026-12-06T23-03-55-704093Z
.venv/Scripts/python.exe scripts/conformance.py --deployment-evidence <paired-deployment-folder>/inspection-<timestamp>
```

The selected profile is `config/architecture/two-cluster-inspection.json`. The live
phase uses the deployed durable consumer and real edge/cloud brokers. Passed lab
inspections, exact replays, changed results/bottle IDs/timestamps, future and expired
inspections, a sequence gap and a new session are published as canonical messages.
These synthetic inputs do not request physical rejection. A verified ownership
receipt and read-only inbox records establish the positive cases. Conflicting
payloads require the actual validation/error log sequence, unchanged ownership,
no receipt for the altered digest, and a subsequent owned barrier message. Absence
of a receipt alone is not treated as proof of refusal. Receipt signatures and keys
are not exported.

Exact boundaries use a temporary pod with the same application image and pinned
source hashes, no persistent volume or service-account token, and private SQLite
databases. This keeps full-capacity tests out of the running consumer's memory and
live queues. The temporary pod is deleted after its UID and ownership label are
checked. Application images and policies are unchanged.

The selected policies differ deliberately from the older volatile consumer replay:

- New inspections require age < 2 seconds; exactly two seconds is expired. C05's
  separate state freshness limit remains inclusive at five seconds.
- The consumer limits pending commands to 128, not all retained inbox rows. At
  capacity it refuses new pending ownership without replacing existing rows; a
  settled command releases a slot.
- The source limits unreceived events to 4,096. Acknowledged retained records do
  not consume that pending limit. Overflow preserves existing events and source
  state; acknowledging an event permits another event to be retained.
- Immutable identity is a session/sequence pair. Unique fresh identities may have
  numeric gaps; the number of lost deliveries is not inferred from that gap.
  The source stream changes session when its 16-bit sequence wraps.
- Completed/nonpending inbox rows and acknowledged source events become eligible
  for cleanup only after 24 hours, when the relevant API performs cleanup. Exact
  boundary checks use injected time, not a 24-hour live soak. Unreceived source
  events are not discarded by that cleanup. Pending consumer work is preserved,
  then explicitly becomes unknown after its recovery window, retaining its original
  command and deadline. Duplicate lookup never renews the original command.

A native-source cohort is separately generated while the adapter is paused. The
checker must name those IDs as missing and report incomplete/unknown coverage.
The adapter is then restored, the held cohort drains, and fresh native inspections
continue until an actual rejection completes through cloud validation/coordination
and edge native writing. Source serials/counters, inbox identities, command/ledger
bindings and simulated native rejection effects must reconcile. Passed, expired,
refused and unresolved work are not counted as completed rejection effects.

Finally, four copies of the saved complete cohort deliberately omit an inbox,
source, effect or writer record. The evaluator must detect the expected fail or
unknown; those detection cases passing does not make the corrupted evidence
conformant. The original evidence is retained. The runner restores conveyor
controls and adapter replicas and preserves all persistent history.

### Verified C06 two-cluster capture — 8 December 2026

The capture at
`results/two-cluster/2026-12-06T23-03-55-704093Z/inspection-2026-12-08T20-05-37-273562Z`
passed all 45 selected checks. Independent reevaluation at
`results/conformance/2026-12-08T20-12-53-795210Z` also reports
`deployment_overall: pass`. Its whole-study result remains unknown: this selected
package does not supply every E0 or experimental obligation.

The capture contains 10 live inspection cases, three ordered barrier messages,
26 isolated component boundary cases, withheld/recovered delivery and command-route
checks, attribution, and four deliberate saved-evidence omissions. The withheld
cohort correctly reported six missing IDs as unknown. After adapter restoration,
all 12 generated source inspections had terminal owned dispositions; one completed
rejection reconciled with its writer record and simulated native rejection effect.
The six native effect records in that window also include conveyor controls and
must not be reported as six rejected bottles.

The temporary same-image component pod was removed. Original conveyor controls
were restored exactly (stopped, not faulted, speed register 40), the adapter returned
to one ready replica, and persistent source, consumer and writer histories were
preserved. The live negative cases produced no additional native effect.

Focused regression validation passed 149 tests. Ruff lint/format checks and mypy
for the three new scripts passed. Independent reevaluation of the seven earlier
packages retained all 156 selected passes. These are engineering checks on two
single-node kind clusters sharing one local host. The 24-hour boundaries use
injected time in private stores; they are not a live 24-hour soak or a universal
proof of delivery, recovery or physical effect.


## Remaining motor operations on two clusters

Run the selected operation coverage package against the already owned deployment:

```powershell
.venv/Scripts/python.exe scripts/two_cluster_operations.py --deployment results/two-cluster/2026-12-06T23-03-55-704093Z
```

The profile is `config/architecture/two-cluster-operations.json`. It covers conveyor
fault reset over Modbus, capper stop over S7 and capper fault reset over S7. The
runner first establishes the required native state: a running capper for stop,
and an acknowledged injected fault for each reset. Operation 4 is simulator-only
administrative fault setup through a loopback port-forward; it is not an allowed
production command or an example of bypassing normal approval.

Each evaluated command uses the standard edge RabbitMQ ingress, cloud gateway,
validator and coordinator, followed by edge writing. The saved evidence includes
cloud receipt and validation records, ordered writer admission/initiation/native
acknowledgement records, a completed command ledger binding, and native feedback.
Reset must clear the fault, preserve the speed setpoint and leave the motor
stopped. Capper stop must change a running motor to stopped with zero actual speed.

The exact same ID and payload are replayed. A replay must return the retained
completion time without a second write initiation or changed native mailbox.
The conveyor check also reconciles its durable simulated native effect journal.
S7 uses mailbox/acknowledgement and feedback evidence; this is not a claim that the
S7 simulator supplies a durable physical-effect journal. Feedback here is simulated
motor state, not measured real-machine dynamics or safety certification.

The consumer remains running, application images/configurations are unchanged,
and all persistent histories are retained. The runner restores both motors' initial
running/fault/setpoint states and records pod/image/configuration/PVC identity before
and after. An interrupted or incomplete capture stays unknown. Reevaluate the saved
package using `scripts/conformance.py --deployment-evidence <operations-folder>`;
the independent evaluator recomputes the selected checks from the retained data.

### Verified motor operation capture — 8 December 2026

The clean capture at
`results/two-cluster/2026-12-06T23-03-55-704093Z/operations-2026-12-08T20-25-37-037567Z`
passed all five selected checks: deployment attribution, the cloud/edge command
route, conveyor reset, capper stop and capper reset. Each operation includes an
exact replay with one native write initiation and one acknowledgement. Independent
reevaluation at `results/conformance/2026-12-08T20-27-14-158959Z` confirms
`deployment_overall: pass`. Its whole-study result remains unknown.

The initial capture `operations-2026-12-08T20-22-24-749565Z` is retained unchanged.
Its operation verdicts were unknown because the initial checker incorrectly
expected a command digest in the device-acknowledgement record. The corrected
checker requires the digest on admission and initiation, matching command fields
on all three records, their shared attempt ID and ordered sequence, plus the
matching acknowledgement protocol. The subsequent clean capture used the
corrected checker throughout.

Both resets cleared acknowledged simulator faults while preserving the speed
setpoint and leaving the motor stopped. Capper stop changed running/1200 rpm to
stopped/zero rpm. Exact replays retained the original completion timestamp and
native mailbox. The conveyor native effect journal also confirms one reset effect.
This supports the selected command contracts and execution/conformance rules in
Definitions 5–7; it does not establish all possible motor behaviours or a timing SLA.

The conveyor was restored stopped, not faulted, with setpoint 0.4 m/s; the capper was
restored running, not faulted, at 1200 rpm. The owned edge/cloud actor inventories
were unchanged, services remained ready, and persistent histories were preserved.
Validation passed 173 focused tests, including 24 new operation-oracle tests;
Ruff lint/format and mypy checks passed. Independent reevaluation retained all
201 selected passes from the eight earlier evidence packages.
