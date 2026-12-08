# Combined E0 coverage audit — 8 December 2026

The nine selected two-cluster evidence packages independently recompute to **206 passing check entries, zero failing entries and zero unknown entries within those selected packages**. This count includes per-case, repeated per-command and aggregate entries; it is not 206 independent experiments, a statistical success rate or proof of the complete reference architecture.

There is evidence for every C01–C13 family when the packages are considered together. However, **the exact written specification and the implemented profile are not yet fully aligned**. In particular, the receipt-return interactions permitted by the pinned JSON reference are missing from the study plan's Definition 4 table. Broader claims about all contracts, failures, queues, hosts or traces also exceed the selected evidence.

No new normal motor-operation gap remains: the warmer, conveyor start/stop/speed/reset, filler open/close, capper start/stop/speed/reset and bottle rejection have local evidence. This audit does not recommend restarting the implementation or adding more mathematical definitions.

## Sources and method

Research checkout: commit `9424446` on `main`. Audit performed offline; no cluster changes, new commands, image rebuilds or edits to original captures or research documents.

The original documents were read, including the equations in Word's mathematical text:

- Study Plan v2.1: Definitions 1–8 and requirements CR1–CR8. SHA-256 `7a39410f019ec2892172b15435827dad4127a79c24096156aee2146b7841c8ba` matches the pinned reference.
- Conformance Matrix v1.0: C01–C13. SHA-256 `65cb9e97e586ec88267b9643564878562bfcb7760545d4ca2d16a1039815afe8` matches the pinned reference. Its November implementation-status comments are historical, not current findings.
- Experimental Protocol v1.8: E0 coverage and bounded E3 requirements. SHA-256 `3ae083865e12591e4a40bd81dedc84441fdc5a82070c31b8dde83e7594482115`.
- Current [pinned reference](../../config/architecture/conformance-reference.json), [contract catalogue](../../config/architecture/contract-catalogue.json), policy/mapping files, original two-cluster architecture and raw saved evidence.

The [machine-readable audit](../../results/e0-coverage/2026-12-08T20-43-04-920337Z/report.json) records every selected check, package identity, input-file hashes, evaluator-source hashes, document hashes and eight offline mutation controls. Its retained `audit.py` recomputes package verdicts from evidence rather than accepting stored `pass` summaries. Original evidence remains unchanged. It refuses to overwrite an existing audit report.

Packages share the same declared two-cluster architecture/configuration, but span different times, pod/process histories and case scopes. They are an evidence portfolio: their records are **not concatenated into one execution trace**, and one package's clock bounds are not transferred to another.

## Recomputed evidence portfolio

All paths below are under `results/two-cluster/2026-12-06T23-03-55-704093Z/`.

| Package | Capture directory | Passing entries | Actual scope |
| --- | --- | ---: | --- |
| P1 | `rehearsal-2026-12-07T08-56-36-879054Z` | 38 | Full rehearsal, clock recovery, contracts and C03/C09 assurance |
| P2 | `recovery-2026-12-07T22-09-50-258921Z` | 9 | Deployed C05/C06 source/consumer/broker/adapter recovery |
| P3 | `faults-2026-12-07T22-40-33-220908Z` | 9 | Six C10 Modbus command-fault scenarios |
| P4 | `traffic-2026-12-07T23-07-03-237625Z` | 5 | C11 mixed traffic, cloud RabbitMQ outage and isolated capacity queue |
| P5 | `e2-2026-12-07T23-28-35-043378Z` | 6 | Staged OPC UA/Modbus/S7 E2 semantics and paired operator actuation |
| P6 | `command-negatives-2026-12-08T08-48-49-952590Z` | 14 | Command-negative approval/identity/expiry and immutable replay checks |
| P7 | `state-2026-12-08T12-07-25-503821Z` | 75 | Remaining C05 live guards and isolated exact boundaries |
| P8 | `inspection-2026-12-08T20-05-37-273562Z` | 45 | Remaining C06 ownership/delivery/effect and isolated boundaries |
| P9 | `operations-2026-12-08T20-25-37-037567Z` | 5 | Conveyor reset and capper stop/reset, with exact replays |

The audit also recomputed the full P1 evaluator: C01, C02, C03, C07, C08, C09, C12 and C13 pass within P1's scope. Its C04/C05/C06/C10/C11 placeholders remain unknown because P1 does not consume those other packages. P2–P8 supply the separately scoped evidence for those families; their existence is not a reason to rewrite P1's historical result. See [the retained P1 evaluation](../../results/e0-coverage/2026-12-08T20-43-04-920337Z/baseline-evaluation.json).

P1's execution evaluation includes 30 passing `C08.deadline` entries and calibrates 112 writer records with no uncalibrated writer records under its declared causal-clock model. These are check entries, not 30 independent workload repetitions. P9 proves the motor transitions, admission/acknowledgement ordering, ledger binding and replay behaviour; it does not add a separately calibrated C08 timing study for those operations.

## Mapping to the mathematical definitions

| Definition and requirement | Supporting evidence | Exact remaining qualification or gap |
| --- | --- | --- |
| **1 — Reference specification** `R = (U,Q,F,L,layers,J,K,S,B)` | Roles, flows, CPS layers, permitted triples, catalogue and required routes are independently pinned. The submitted realization cannot authorize its own interactions by editing its graph. | Align the written `J` table with the receipt refinement (G1). Finalize which catalogue handling rules and behavioural subchecks form the evaluated profile (G2/G3). The tests do not establish every technology/configuration supported by the framework. |
| **2 — Logical realization** `A = (V,E,source,target,roles,flow,K_A,contract)` | The selected graph has 15 logical vertices, 39 edges and 28 component entries. C01 checks signatures, endpoints, role assignments, contracts and channel/component references. Runtime inventories connect selected implementation actors to the declared realization. | This is a declared abstraction/refinement of the deployed services, not discovery of every possible runtime network connection. Administrative fault injection and native diagnostic access are explicitly excluded from the business graph. Some manifest status notes are stale (G2). |
| **3 — Shared UNS** `U = (P,N,bind,describe,K_U)` | C02 validates nonempty UNS-mediated required routes; C03 validates selected catalogue/receiver bindings. All 30 configured ontology bindings are probed, with four actual live receiver topics. P5 checks meaning for speed, temperature and count over three protocols; relayed identities and meanings are checked. | Meaning preservation is established for selected inputs/tolerances, not every native data type or signal. P5's native acquisition and deployed replay are distinct stages; replay timestamps are rebased, not evidence of continuous native-to-actuation timing (G4). No requirement to run every broker configuration follows from this definition. |
| **4 — Permitted interactions** `J ⊆ Q × F × Q` | C01 checks each edge against the pinned role/flow/role triples and checks contract kind against edge flow. Offline invalid endpoints, contract kinds and bypasses are detected. | **A concrete document/reference mismatch remains:** the JSON permits `namespace → adapter` and `adapter → physical` for receipt events; the written table omits them (G1). Passing against the expanded JSON is not passing against an unchanged narrower table. |
| **5 — Versioned contracts and message checks** | Catalogue/installed-parser matrices, public observation semantic mutations, unsupported live command versions, bound signed handoffs, native target policies and all five control targets are covered by P1/P5/P6/P9. Policies distinguish state, event, command, outcome and operational telemetry. | The study's proposed common-envelope field list needs an explicit mapping to the actual formats (G2). Native/observability contracts can be versioned catalogue bindings; the native register or Prometheus payload need not invent an application schema field. Per-contract handling assumptions and exclusions must be stated, especially unbounded edge ingress and non-durable flows (G3). |
| **6 — Timed execution, valid admission, write-time policy, conditional at-most-one initiation** | P1 supplies correlated records and bounded writer timing; P6 covers bound-field tampering, missing/wrong authority, post-approval expiry and conflicting ID reuse. P2/P7/P8 cover selected state/event restart and boundary policies. P3 covers uncertain outcomes and writer restart. P9 adds remaining motor operations and replay. | The finite claims depend on one authoritative writer, surviving storage, trusted service/admin boundaries and the stated time model. Exact retention/capacity boundaries use private stores with injected time; they are not 24-hour deployment soaks. Detailed fault/effect recovery is Modbus-scoped (G4); distinct-host timing remains to be captured (G5). |
| **7 — Structural and behavioural conformance** `structuralOK(A,R)` and `traces(I) ⊆ admissible(R,A)` | Structural checks plus attributable live cohorts, separate component checks, expected invalid-input refusals and missing-evidence controls provide scoped evidence for selected rules. This report links the packages without mixing cohorts. | Universal trace inclusion is **not established and is not a finite-test completion target**. G1 must be resolved before claiming alignment with the exact written structural specification. Freeze the mandatory finite profile and report its omissions rather than turning a portfolio into a universal verdict (G2/G3). |
| **8 — Deployment mapping** `hosts : V → P⁺(H)` | Nonempty declared placement and start/end runtime inventories pass for two independent Kubernetes clusters, with separate service networks and storage on one Docker host. Concrete validator/coordinator and writer placements are distinct responsibilities under v5. | The three-VM edge/private/public cluster layouts and D1/D2/D3 have not been executed. Actual host/VM mappings, protected routes, function/contract checks and applicable clock evidence are still required (G5). Local cluster names do not establish physically separate hosts. |

## C01–C13 coverage and evidence boundaries

| Rule | Coverage now present | What is not established by that coverage |
| --- | --- | --- |
| C01 | Current-reference typed graph plus offline malformed-graph controls. | Exact unchanged Study Plan table: receipt-return refinement differs. |
| C02 | Required routes, no declared UNS/executor bypass, invalid/missing approval refused at actual gateways/writer. | OS/network isolation from trusted administrators or direct native diagnostic access. Those are excluded by the current threat model, not failed tests. |
| C03 | Fourteen catalogue contracts; installed supported/unsupported/legacy parser cases; 30 ontology bindings; four live consumer topics; command/version mutations. | Complete monitoring of every observation edge, every future receiver/version, or literal conformance to every proposed common-envelope field. |
| C04 | Three protocols, three selected signals, native/addition stage, golden/quality checks, 33 valid deployed deliveries and six source-linked operator responses. | Continuous automatic native-to-actuation lineage, live alias installation in the two-cluster plant, measured integration-effort savings or controlled comparative performance. |
| C05 | Three state streams actually consumed by the controller; old/missing/duplicate/conflicting/future/bad samples, source epochs, deployed restarts and exact private age/reopen boundaries. | Ordering correctness for every published signal or source-native physical sequence. Adapter positions identify the acquisition boundary. |
| C06 | Durable ownership, immutable inspection identity, receipt/replay, deployed recovery, source and consumer limits, session wrap, retained-window boundaries and native rejection reconciliation. | Universal losslessness, indefinite idempotency, durable S7 physical-effect history or real-bottle effects. |
| C07 | Genuine approvals, bound ID/target/payload/deadline/requester/writer, tamper/refusal cases, all normal operations including the added resets/stop. | Compromised trusted brokers/services/keys/admins, or every possible simultaneous policy-revocation race. |
| C08 | Bounded initiation-time checks, short-deadline controls and actual post-approval expiry refusal under the recorded time model. | External UTC accuracy, unobserved clock excursions, actual independent-machine skew or every protocol/operation/fault combination. |
| C09 | Immutable ledger digests, exact replay, conflicting payload, writer restart and production-ledger retention/recovery boundaries. | Exactly-once physical effect, storage loss/replacement, a live 24-hour soak or a multi-authoritative-writer topology. |
| C10 | Six Modbus fault cases distinguish known refusal, acknowledged execution, lost replies and unknown outcomes; native evidence remains separate. | Equivalent protocol-specific fault/restart behaviour for OPC UA and S7; success-path checks do not substitute for it. |
| C11 | 300 observations at 20/s, five overlapping commands, real inspection overlap, cloud RabbitMQ interruption, expired buffered requests and isolated 256-entry capacity policy. | Whole-system saturation, sustained/WAN partition, MQTT outage guarantees, all queues bounded, scaling gains or measured priority/isolation benefit. |
| C12 | Process/pod/build/PVC attribution, sequence fences, clock model, bounded command reconciliation, missing/corrupt evidence controls and explicit partial verdicts. | One continuous complete trace spanning all nine packages or every observability emitter. Aggregate Prometheus data alone does not close identity/trace gaps. |
| C13 | Declared/local runtime placement, functional cross-cluster paths, TLS checks and offline bad/missing-placement detection. | A live broken-address/missing-service validation case and the actual D1–D3 distinct-host demonstrations. |

## Remaining actions, classified

### G1 — Align the receipt interactions in the formal specification

**Required documentation/specification correction; local and small.** Study Plan v2.1 Definition 4 permits event publication from a decision to the namespace, but does not permit the receipt return from namespace to adapter or adapter to physical source. The JSON reference includes both triples and the current graph uses them on `inspection-receipt-consume` and `inspection-receipt-native`.

The acknowledgement releases an already-owned source event; it cannot start a motor, change a setpoint or reject a bottle. Keep that distinction explicit. Either document this receipt-event refinement and its constraints in the selected specification, or revise its modelling consistently across the reference/graph. Do not remove the receipt mechanism merely to fit an old table. The audit repeated C01 against the narrower table profile and obtained fail. No reference or study document was silently changed.

**Closure evidence:** a versioned, consistent study/reference/graph mapping; C01/C02 rerun against that revision; a negative check showing a receipt cannot be used as an actuation command. Existing application receipt tests can be reused where applicable.

### G2 — Close the contract/refinement and status declarations

**Required before claiming the implemented profile satisfies the whole written contract description.** The study proposes a common envelope with `message_id`, `flow_type`, `asset_id`, `source_id` and `mapping_version` for translations. The actual formats use, for example, correlation IDs, SOSA sensor/feature/property identities, optional source positions, topic bindings and pinned mapping/configuration hashes. They do not all literally carry that complete field list. This does not invalidate the already-passing selected parser/semantic checks.

Write an explicit abstract-field-to-wire-or-configuration mapping and mark any requirement intentionally excluded from the evaluated profile. If an abstract property really is mandatory and has no representation/evidence, implement that specific property; do not add fields mechanically. State the actual receiver version policy, including accepted legacy internal defaults and catalogue-bound native versions.

The captured manifest still marks all fourteen contracts `binding_status: partial` and lists implemented approval/deadline/recovery/event/trace work as pending/open. Some descriptions say versions/traces are absent although later evidence establishes them. Preserve the captures; issue a new current manifest/document revision with links to this audit rather than rewriting the old files.

**Closure evidence:** one current contract/refinement table, selected delivery/policy obligations, corrected current status annotations and passing checks against that revision. Complete operational-telemetry coverage is only needed if declared mandatory; the present catalogue describes observation responsibility without certifying every metric/log/trace emitter.

### G3 — Freeze the finite behavioural and delivery profile

**Required scope/policy decision, not an instruction to test every failure.** The edge `eirvah.actuation.requests` queue has no declared length/TTL bound, while selected cloud link queues have length/TTL policies. C11's capacity probe copies a link queue into an isolated fixture; it does not establish that the full command ingress path is bounded. NATS/MQTT availability and retention assumptions are also narrower than universal durable delivery.

Record the permitted loss, retry, ordering, retention, expiry and congestion behaviour for the flows the paper evaluates. State whether unbounded edge ingress is acceptable within the bounded experiment or whether a queue bound/backpressure mechanism is a claimed architectural mechanism. Implement and measure a bound only if the latter is selected. Retain the single-writer/surviving-volume and trusted-network assumptions.

**Closure evidence:** a mandatory subcheck list linked to C01–C13, each named contract policy and its evidence package, plus explicit exclusions. This report supplies the present coverage mapping, but does not retrospectively declare every broader contract property tested. Keep adverse/unknown application outcomes when they satisfy the chosen policy.

### G4 — Keep staged and protocol-specific claims within their evidence

**No blanket implementation requirement; extra work only if those stronger claims are retained.** Existing E2 native/addition tests and deployed replay correctly demonstrate selected meaning preservation. They do not show automatic continuous lineage or human integration effort. Existing C10 recovery tests exercise Modbus rejection; OPC UA and S7 currently have success/replay evidence, not equivalent protocol-specific disconnect/lost-ack/restart cases.

For the current bounded profile, state these limitations. If the paper claims automatic end-to-end equivalence across all three protocols or equivalent failure recovery across them, add those specific traces/cases. A full cross-product of all protocols, all operations and every fault is not implied by Definitions 1–8.

### G5 — Complete placement and timing evidence on the intended hosts

**A local negative rehearsal can be done now; actual environment evidence awaits infrastructure.** Offline copied-data mutations now demonstrate that wrong placement fails and missing component evidence remains unknown. The protocol also asks for missing-service/broken-cross-boundary-address detection in a deployed scenario; no such dedicated live configuration-error capture was identified in the nine selected packages. Broker outages already tested are a different case.

Rehearse one deliberately broken owned route/service, retain the detected failure and restoration, then execute the agreed actual edge plus D1 private, D2 hybrid and D3 public configurations when available. Record three-VM cluster layouts, VM/node identities, protected connections, storage/authority policy and applicable functional/conformance evidence. Obtain clock bounds for distinct hosts; do not reuse this local shared-host calibration. The mapping equation alone cannot supply that evidence.

This completes bounded deployment support for Paper 1, not a systematic portability ranking. E1/E2 controlled comparisons and their statistical/latency/delivery budgets remain experimental work beyond this E0 audit.

## What does not need to be done again

- Do not repeat the successful normal actuator implementation: the remaining motor operations are now covered.
- Do not call the old November source-status comments fresh evidence gaps; current packages supersede their implementation findings within their stated scopes.
- Do not require a live 24-hour soak to describe the already-completed injected-time boundary tests accurately. Add a soak only for a separate continuous-operation claim.
- Do not install every broker topology or every framework option. Evaluate the selected profile and declare alternatives.
- Do not try to turn finite tests into proof of Definition 7's universal trace inclusion, or treat a correctly retained unknown command outcome as automatically failing conformance.

## Audit validation and recommended next task

All nine package evaluators recomputed successfully with no input errors and the same declared architecture. Eight offline counterexamples were checked: missing endpoint, wrong contract kind, deleted route requirements, removed final command routes, direct bypass, empty placement, wrong runtime writer location and missing runtime component evidence. All produced the expected fail/unknown. These are copied-input controls, not new live cluster faults.

The focused evaluator regression suite passed **79 tests**. The report's audit outputs retain source/document/input hashes and the exact code used. No application, deployment, mathematical reference or original capture was modified.

**Recommended next task:** resolve G1 and G2 as a small specification/profile alignment revision, then freeze G3's mandatory local scope. After that, the specific additional local capture is G5's deliberately broken deployment-route/service check. G4 only expands if stronger claims are selected; actual D1–D3 and controlled E1/E2 results remain infrastructure-dependent.


## Follow-up specification alignment — Study Plan v2.2

The subsequent v2.2 revision resolves the written receipt-table mismatch (G1) and
adds the abstract-to-message/configuration contract refinement and current status
mapping (the representation/status part of G2). See [the implemented specification
and contract mapping](specification-and-contract-mapping.md) and
`config/architecture/conformance-reference-v2.2.json`. The mathematical tuples,
original equations/figures, machine-profile role/flow relation, required routes,
contract versions and application code are unchanged. The new reference pins the
new document; the original reference and all original evidence remain available.

This is a documentation alignment, not an additional live experiment or a change
to the original audit's recorded verdicts. Mandatory delivery-policy/budget freeze,
the selected live configuration-error capture, distinct-host demonstrations and
controlled experiments remain as described above. Stronger G4 claims still need
additional evidence only if selected.
