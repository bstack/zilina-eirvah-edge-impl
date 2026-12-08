# Implemented specification and contract mapping

Current alignment revision: **Study Plan v2.2, 8 December 2026**. Implementation/evidence baseline: `9424446`. This document refines Definitions 1–8 into the selected two-cluster realization; it does not change application behaviour, message versions or the paper's scope. The [combined E0 audit](e0-combined-coverage-2026-12-08.md) retains the separate evidence packages and their limitations.

## Reference architecture and selected realization

The reference specification remains `R = (U, Q, F, L, layers, J, K, S, B)`. A selected realization remains `A = (V, E, source, target, roles, flow, K_A, contract)`. The shared UNS remains `U = (P, N, bind, describe, K_U)`. Neither the tuples nor the original mathematical formulae are replaced by implementation-specific software names.

The six nodes group responsibilities; the selected graph refines them into concrete vertices/components. For example, cloud admission/coordination and the edge writer are distinct components under v5. They are not replicas of one vertex. Component-to-group membership and placement are recorded separately.

The implemented profile uses edge and cloud MQTT/RabbitMQ services, local NATS in each cluster, cloud validation/coordination and edge OPC UA/Modbus/S7 writing. These products and counts are selected implementation choices, not requirements that every supported framework realization use both broker types or this topology.

## Definition 4: inspection-receipt return paths

The event relation includes the following two triples in addition to the earlier table:

```text
(namespace, event, adapter)
(adapter, event, physical)
```

In this selected realization they refine delivery acknowledgement only:

```text
consumer commits durable inspection ownership
    → UNS inspection_receipt topic (InspectionReceipt)
    → Modbus adapter verifies receipt
    → native inspection session/sequence acknowledgement
    → source releases that retained FIFO event
```

The first return edge uses `inspection-receipt`; the second uses `native-inspection-receipt`. The adapter verifies the HMAC, immutable event digest, inspection identity and declared consumer. A receipt acknowledges retained ownership, not completion of a rejection command. It cannot authorize starting a motor, changing a setpoint or rejecting a bottle. Those actions still use the UNS command route, cloud admission and edge pre-write verification.

`J` permits role/flow pairs; the selected graph binds these return pairs to the named receipt contracts. The generic typed-graph test is not claimed to infer every receipt semantic from the word `event`: actual receiver/digest checks and scoped recovery evidence establish those properties. Native diagnostic and administrative fault injection remain explicitly excluded test access paths.

## Definitions 3 and 5: abstract properties do not prescribe one JSON envelope

A contract property must have a declared interpretation in the message or its bound topic, contract, native mapping or captured configuration. Literal field names need not be identical across protocols and representations. A transport delivery, logical work item, inspection occurrence and execution record have different identity scopes.

| Abstract property | Implemented representation | Meaning and boundary |
| --- | --- | --- |
| Schema and contract version | schema_version on internal/application models; eirvah:schemaVersion on public SOSA. Native registers and monitoring use a versioned catalogue/configuration binding. | Each contract retains its own version. No version field is invented in a native protocol. |
| Logical identity and correlation | NATSEnvelope.correlation_id; SOSA eirvah:correlationId; ActuationRequest.correlation_id; BottleInspection.inspection_id. Receipts bind inspection_id and event_digest. | These identify work or occurrences, not every transport delivery. Replays retain the logical identity; trace record_id identifies an execution record. |
| Flow kind | The declared edge, selected contract and topic/route binding identify industrial_state, event, command or operational_telemetry. | No universal flow_type JSON field is required. Inspection payloads remain events although wrapped as a SOSA string value. |
| Asset, signal and operation | SOSA sensor/feature/property plus UNS topic and ontology; command target_uns_topic plus native operation map; inspection bottle_id. | Payload identity must agree with the selected path and description. A topic alone does not establish correct meaning. |
| Source and authority | Raw source_endpoint/node_id; SOSA madeBySensor and optional SourcePosition.producer; command requester from broker-validated user_id and signed ingress; receipt consumer. | Measurement identity is not proof of publisher authenticity. Trusted services, provisioning and administrative access remain assumptions. |
| Translation provenance | Captured hashes of eirvah-line-a.jsonld, native/OPC UA mappings, pipeline/configuration and relevant source files. | mapping_version is represented by pinned experiment provenance, not carried on every message. No claim of per-message mapping-version negotiation is made. |
| Value and meaning | Typed signal value, unit and quality; SOSA valueType; command requested_value/value_type; inspection passed/bottle_id and immutable digest. | Use declared conversion tolerances and native operation semantics. Source/adapter quality provenance must be stated. |
| Time and observation | Raw source_timestamp/server_timestamp/received_at; SOSA resultTime; inspection inspected_at; command requested_at/deadline; outcome written_at; separate trace clocks. | Do not equate adapter observation time with a native device clock or acknowledged completion with initiation/physical response. |
| Ordering and restart | SourcePosition(producer,epoch,sequence,boundary=adapter); inspection session/sequence identity; durable consumer positions and source/inbox journals. | Positions describe adapter acquisition order. Unavailable native sequence/time is not invented. |
| Handling policy and evidence | Contract/profile configuration, bounded ledgers/outboxes, expected dispositions, execution records and package boundaries. | Policy is not established by one valid payload. Scope, assumptions and missing evidence remain explicit. |

For example, the canonical conveyor-speed-setpoint topic identifies `Conveyor.Belt01.SpeedSetpoint`. The selected ontology binds it to the conveyor feature, its sensor/property, unit `m/s`, value type `double`, version `1.0` and `industrial_state` flow. The SOSA payload must agree with that binding. A Modbus address is not required in the public payload, and a valid seven-level path alone does not establish correct meaning.

The inspection topic instead binds to `Inspector01.BottleInspection`, flow `event`, unit `json` and value type `string`. Its string contains the versioned immutable `BottleInspection` payload. Wrapping it in a SOSA observation does not turn the occurrence into latest-state data.

The selected implementation does **not** claim per-message `mapping_version` negotiation, cryptographic authenticity of all measurements, a native device sequence/time when unavailable, or universal `message_id` uniqueness for every delivery. Pinned provenance supports the tested mapping revision; it is not evidence that these stronger properties exist on the wire.

## Selected contract catalogue and version interpretation

These entries refine the existing [catalogue](../../config/architecture/contract-catalogue.json). Their individual versions remain unchanged. The older catalogue uses the broad label `catalogue/native mapping` on some rows; the table below distinguishes actual emitted fields from native/configuration-only versions. This explanatory revision does not silently reinterpret old captures as carrying missing fields.

| Contract | Implemented representation/version | Receiver responsibility |
| --- | --- | --- |
| native-state | Protocol-specific reads; catalogue mapping v1.0 | Adapters; native node/register types and acquisition boundary. No common wire schema. |
| raw-state | RawSignalEnvelope; explicit schema_version 1.0 | Integration; source endpoint/node, typed value, quality, timestamps and optional position. |
| canonical-state | SOSAObservation; explicit schemaVersion/valueType 1.0 | Selected public consumer; topic/sensor/feature/property/unit/type/version/time bindings. |
| native-inspection | Retained ten-register FIFO head; catalogue mapping v1.0 | Modbus adapter; session, sequence, bottle, result and original millisecond time. |
| raw-inspection | BottleInspection JSON string in RawSignalEnvelope 1.0 | Integration; event identity/value preserved through conversion and contextualization. |
| inspection | BottleInspection 1.0 in SOSA string value | Decision consumer; immutable inspection ID/body, original time and durable ownership. Logical flow is event. |
| inspection-receipt | InspectionReceipt 1.0 | Adapter; HMAC binds event digest, inspection identity and consumer. Releases only the matching retained source event. |
| native-inspection-receipt | Session/sequence acknowledgement registers; catalogue mapping v1.0 | Source FIFO; delivery acknowledgement only, not a process-actuation operation. |
| actuation-request | ActuationRequest 1.0 | Command namespace; correlation ID, requester, target, typed value, reason, request time and deadline for protected execution. |
| authenticated-command | AuthenticatedRequest plus SignedEvidence 1.0 | Cloud admission; immutable command digest and broker-derived requester identity. |
| approved-command | ApprovedWriteRequest plus SignedEvidence 1.0 | Edge writer; bound command, deadline, purpose, permitted writer and genuine signature, rechecked before native writing. |
| native-write | Allowlisted OPC UA/Modbus/S7 operation; catalogue mapping v1.0 | Simulator; native acknowledgement/state is separate from application approval and process response. |
| actuation-outcome | Approve/reject/pending/unknown result models 1.0 | Decision/operator; original command identity, retained written_at or explicit uncertainty/refusal reason. |
| observations | Prometheus/structured logs and execution journal; catalogue binding v1.0 | Observer; metric labels, execution_schema/record_id, actor/clock identity where provided. No universal log schema or complete emitter coverage. |

Raw/internal models emit v1 explicitly. Selected legacy internal parsers default an omitted schema version to v1; unsupported versions are refused. The public decision receiver requires explicit `eirvah:schemaVersion` and `eirvah:valueType` and checks the ontology. Inner inspection/receipt definitions and signed command handoffs retain their own v1.0 schemas. Individual contract versions do not change together merely because the catalogue/document revision changes.

## Implemented handling policies and tested boundaries

These are implementation choices under the current experimental profile, not validated industrial SLAs or a newly expanded guarantee. They describe the policies already exercised by the saved evidence. Freezing the mandatory main-study profile and budgets remains separate.

| Responsibility | Implemented policy | Evidence boundary |
| --- | --- | --- |
| State consumption | The durable consumer uses positions and timestamp/quality guards for three selected streams. Freshness is inclusive at age ≤ 5 s; missing/reopened latest state is unknown until a valid new sample. | C05 live/restart cases and isolated exact boundaries; not all published measurements. |
| Inspection admission | A new inspection must be fresh with 0 ≤ age < 2 s. Immutable duplicates reuse retained ownership; changed bodies are refused. Passed/future/expired events do not create a rejection command. | C06 actual ownership/receipt cases; event age equals 2 s is expired. |
| Inspection capacity and recovery | Source limit 4096 unreceived events; consumer limit 128 pending commands. Durable source/inbox identity survives selected restarts. Pending work beyond its recovery window becomes explicitly unknown. | Limits are different queues, not a total-memory or throughput guarantee. |
| Inspection retention | Nonpending inbox rows and acknowledged source rows become cleanup-eligible after 24 h at their respective recorded times; unreceived source rows are retained. The same-session/bottle guard uses max_age + 10 s (12 s here), not indefinite bottle history. | Boundary tests use injected time/private stores. Event-ID retention and bottle-effect suppression have different scopes. |
| Command admission and expiry | Cloud validation authenticates and approves the immutable command; the edge verifies bound approval and deadline before native writing. Manual driver default is 10 s; inspection commands expire relative to original inspection time. | Policy values are not validated industrial SLAs. Distinct-host clock bounds remain required. |
| Command replay and uncertainty | One authoritative writer with retained SQLite PVC. Same ID/body returns retained state/result; changed body conflicts. Started ambiguous work is not blindly executed again. Retention is 24 h under the recorded ledger policy. | No exactly-once physical effect or storage-loss recovery claim. Modbus fault cases do not establish all native-protocol failures. |
| Transport and congestion | NATS remains local to each cluster; selected MQTT information and RabbitMQ command traffic cross protected links. Selected cloud link queues are bounded; edge command ingress has no length/TTL bound. | Retain explicit delivery assumptions. The isolated link-capacity probe does not establish full-path boundedness or universal durable delivery. |
| Observability and scope | Private process journals, identity/count reconciliation and documented clock bounds support finite conformance checks; Prometheus supplements them. | Metrics do not replace per-command evidence. The nine packages remain separate cohorts, not one universal execution trace. |

Inspection event-ID retention, the short same-session/bottle duplicate guard and the native rejector's recent-bottle guard are distinct. They must not be collapsed into one indefinite idempotency promise. Duplicate lookup does not refresh the original command deadline or manufacture new authority.

## Current implementation status and evidence

| Responsibility | Current status | Evidence/limit |
| --- | --- | --- |
| Typed roles, contracts and required routes | Implemented and checked against the selected reference; receipt paths are now explicit in the written specification. | Static checks plus actual selected command/observation routes; administrative access is outside the business graph. |
| Versions and meaning | Supported/unsupported/legacy parser matrix, selected live receivers and all 30 ontology bindings checked. | Four live consumer topics and staged three-protocol E2; no universal compatibility claim. |
| Admission and write-time verification | Broker-derived identity and signed cloud approval are verified before native writing. | Binding/tamper/expiry cases and all normal controls, including remaining reset/stop operations. |
| Command identity/recovery/outcomes | Single-writer persistent ledger, retained replay and explicit unknown outcomes implemented. | Production-ledger boundary tests and selected live Modbus faults; no storage-loss or exactly-once physical-effect claim. |
| State and inspection recovery | Durable acquisition positions, source FIFO, consumer inbox and signed ownership receipts implemented. | Bounded live restarts/delivery/effect cases plus private exact-boundary tests. |
| Execution evidence | Attributable journals, sequence fences, clock model and expected missing-evidence verdicts implemented. | Cohort-specific coverage; no complete trace across all times or every telemetry emitter. |
| Deployment support | Protected communication rehearsed between two independent local clusters on one host. | Actual distinct-host D1–D3, separate-host timing and controlled E1/E2 remain to collect. |

The original [architecture mapping](architecture-mapping.md) and `local-control.json` retain their source-baseline history. Their older `partial`, `open` and `implemented_pending_cluster_verification` notes are not the current gap list; this table and the combined audit supply the dated status. Historical manifests and packages are not overwritten or assigned universal conformance.

## Traceability and reference revision

Definitions 1–2 and 4 retain the typed/role/contract structure; Definition 3 binds paths to agreed identities and meanings; Definition 5 uses the field/catalogue/policy refinement above; Definition 6 retains bound admission, expiry, execution and conditional duplicate semantics; Definition 7 reports finite scoped verdicts; Definition 8 separates responsibilities from host placement.

`config/architecture/conformance-reference-v2.2.json` links the revised written specification to the same implemented role/flow profile. It does not change required routes, policies or permitted triples relative to the existing machine reference. The original reference remains available for historical evidence.

```powershell
.venv/Scripts/python.exe scripts/conformance.py --reference config/architecture/conformance-reference-v2.2.json --deployment-evidence results/two-cluster/2026-12-06T23-03-55-704093Z/rehearsal-2026-12-07T08-56-36-879054Z
```

The full-study result can remain unknown because that single package does not contain every family's experiment. No runtime guarantee is expanded by updating the written specification.

The documentation alignment resolves G1 and the representation/status portion of G2 in the 8 December audit. G3's mandatory policy/budget freeze, G5's selected live configuration-error case and actual environment experiments remain. G4 only expands if stronger automatic-lineage or other-protocol fault claims are selected.
