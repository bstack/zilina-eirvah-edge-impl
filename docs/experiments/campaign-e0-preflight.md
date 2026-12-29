# Mandatory E0 evidence in campaign preflight

Campaign preflight now consumes a retained E0 bundle and **recomputes the selected checks**. It does not run fault injections, restart services, reset devices or deploy resources. A missing or incompatible bundle blocks the first campaign reset.

The pinned inventory is [campaign-e0.json](../../config/architecture/campaign-e0.json): **204 selected obligations across C01–C13**, linked to the revised reference for Definitions 1–8. This is a finite coverage inventory, not 204 independent experiments or a universal conformance claim. It includes:

- Nine separately scoped packages: command route/contracts/assurance, state/event recovery, command faults, mixed traffic, native interoperability, command negatives, state guards, inspection guards and remaining motor operations.
- Direct core execution predicates for admission, write policy, deadlines, immutable identity, outcomes, record integrity, stage coverage and command reconciliation. Selected repeated predicates require at least 30 entries; write-policy evidence requires at least 27.
- Structural/namespace checks against the pinned reference and five offline counterexamples: invalid endpoint, invalid contract kind, deleted route, direct bypass and empty placement.

A negative structural check must return **fail** for its deliberately invalid declaration. That is a successful detection, not a failed experiment. Runtime rejection checks generally return **pass** when the expected refusal and absence of an unauthorised write are established. Missing inputs and unexecuted checks remain **unknown**.

## What the gate verifies

1. The campaign's mandatory map exactly matches the source-pinned E0 policy. Dropping an inconvenient subcheck while keeping one check from each family does not qualify.
2. Every retained input is inside the bundle, inventoried, byte-hashed and unchanged. Duplicate entries, extra files, links and path escapes are refused. The raw evidence is copied into the private preflight directory and evaluated there.
3. Original capture contexts bind each package to the selected D3 contexts/namespaces and deployment fingerprint. The fingerprint includes namespace/node identity, deployed templates, configuration contents, secret **metadata versions only**, and persistent journal-volume identity. Secret contents are never written to the snapshot.
4. Capture brackets show completion, confirmed cleanup and restored deployment identity. Scale counts and the rollout-restart timestamp are excluded from the software fingerprint; actual image, policy, environment or topology changes are not excluded.
5. Each independent trace is evaluated with its own records, process epochs and clock evidence. Records and clock bounds from different packages are never concatenated or substituted.
6. Existing raw evaluators recompute all required verdicts and minimum instance counts. Saved `pass` summaries are ignored. The core evaluation includes its original timing/calibration checks.
7. Preflight writes a machine-readable report and one checksum-protected proof per obligation, bound to the exact campaign request. Failure or unknown prevents collection.

The default evidence-age bound is **six hours from capture start to preflight**. This is an explicit engineering freshness limit, not a scientific latency SLA. Review it when freezing the protocol, including its implications for evidence reuse between sessions. A new deployment/journal volume or changed software/configuration invalidates a run-bound bundle; do not relabel an older realization to avoid recapture.

Hashes establish byte integrity, not the truth of a fabricated capture. This workflow assumes the recorded collector and experiment driver are trusted. Independent evaluations, runtime provenance, protected storage and source-pinned qualification remain necessary.

## Capture-time provenance

Collectors must record provenance **while collecting**, using the helper below. It obtains read-only Kubernetes snapshots around the collector; it does not perform the collector's mutations or confirm cleanup on the collector's behalf.

```python
from campaign_e0 import capture_context

with capture_context(request, capture_directory) as context:
    # Run the separately authorised E0 collector into this fresh directory.
    # Retain its report.json and actual raw traces.
    report = collect_selected_case(...)
    context["cleanup_confirmed"] = report["restored"] is True
```

This produces `capture-start.json`, `capture-end.json` and `capture-context.json`. The helper refuses an existing report or provenance record. Interrupted/failed collection and unconfirmed restoration cannot create a completed qualification record. The original snapshots, times and raw files must remain unchanged.

The existing local capture commands keep their local ownership guards. The read-only oracles now accept an explicit expected deployment configuration; that does not make the local fault/recovery collectors safe Azure executors. Azure E0 collection must be rehearsed with explicit bindings and these provenance brackets before it can supply the campaign. No Azure E0 capture was performed for this change, and the historical local portfolio is not an Azure qualification.

## Package and evaluate offline

A private index supplies `deployment_snapshot` (an original snapshot from collection) and the nine raw package paths. Each capture directory must contain its report and original provenance; its parent supplies the paired `deployment.json` and `architecture.json`. The E2 package also retains `native-input.json` when present.

```json
{
  "deployment_snapshot": "/private/e0/route/capture-start-snapshot.json",
  "packages": {
    "route": "/private/e0/route/capture",
    "recovery": "/private/e0/recovery/capture",
    "faults": "/private/e0/faults/capture",
    "traffic": "/private/e0/traffic/capture",
    "e2": "/private/e0/e2/capture",
    "command_negatives": "/private/e0/command-negatives/capture",
    "state": "/private/e0/state/capture",
    "inspection": "/private/e0/inspection/capture",
    "operations": "/private/e0/operations/capture"
  }
}
```

`deployment_snapshot` is the snapshot object retained in `capture-start.json["snapshot"]`, saved separately without alteration; it is not a new snapshot used to freshen old evidence.

```powershell
uv run python scripts/campaign_e0.py pack --index C:\private\e0-index.json --output C:\private\e0-bundle

uv run python scripts/campaign_e0.py evaluate `
  --bundle C:\private\e0-bundle --request C:\private\request.json `
  --snapshot C:\private\live-snapshot.json --output C:\private\e0-evaluation
```

Both commands are offline. `evaluate` uses the supplied snapshot and labels its report as selected E0 evaluation; actual campaign preflight obtains a fresh snapshot itself. `pack` refuses legacy packages without provenance and refuses an existing destination. It copies original times rather than assigning new capture times.

In the private campaign configuration, set `adapter_options.e0_bundle` to the retained bundle path. The example campaign now contains the complete mandatory map and pinned policy; its evidence path, calibration, frozen profile and deployment qualification remain intentionally unset.

Generated adapter registrations include the provider, its oracles and policies. Refresh an existing **unqualified** registration explicitly after source changes:

```powershell
uv run python scripts/azure_capture_catalogue.py --output config/experiments/azure-capture --refresh-pending
```

An approved qualification record cannot be overwritten by this command. Regeneration does not qualify a deployment or approve the profile.

## Local verification and remaining deployment work

Local tests cover a complete controlled portfolio, saved-pass/raw-failure contradictions, stale/future/interrupted evidence, mismatched deployment/reference, missing packages/brackets, changed inputs, reduced repetition coverage, expected negative failures, proof copying and the actual adapter-to-provider call. Real structural evaluators are exercised separately; reused runtime oracles retain their regression suites. No cluster is accessed in these tests.

A separate placement correction aligns the capture adapter with the current deployment: the automatic decision agent is at the **edge**, while remote command validation/coordination remain in the cloud. The cleanup regression asserts the edge lookup.

Before formal collection, supply newly captured compatible Azure E0 evidence, rehearse the provider on the selected driver, calibrate the rates and approve/freeze the campaign profile. Azure access, deployments and fault experiments require their separate execution authorisation.
