# Offline capture and evaluation memory review

The one-million measured-ID allowance fits the selected **8 GiB driver**, within a conservative **4 GiB combined process budget**. This is local software validation. No Azure resource was created and no formal experiment result or deployment qualification is claimed.

## Measurements

| Path | Measured records | Retained warmup rows | Peak process memory |
| --- | ---: | ---: | ---: |
| E1 capture and JSON writing | 1,000,000 | 200,000 | 0.99 GiB |
| E1 JSON reading and complete evaluation | 1,000,000 | Separate file | 1.19 GiB |
| E2 capture and JSON writing | 1,000,000 | 200,000 | 1.59 GiB |
| E2 JSON reading and complete evaluation | 1,000,000 | Separate file | 2.04 GiB |

Adding the largest capture and evaluation peaks gives **3.63 GiB**, leaving **4.37 GiB** of the 8 GiB driver for the OS, tools and variability. This sum is a conservative overlap bound, not a simultaneous whole-VM measurement. The campaign now releases saved raw evidence after assessment before starting the next case. E1 measured resident memory fell to about 0.32 GiB after that release.

The first million-record E2 attempt was killed by the local 4 GiB memory limit during whole-document JSON serialization. There is no reliable numeric peak for that killed attempt. Changing the shared writer from `json.dumps` to incremental `json.dump` removed the spike while preserving JSON bytes, indentation, newline and rejection of nonfinite values. Records remain fully retained; this change does not sample or discard evidence.

The [machine-readable review](../../config/experiments/azure-capture-memory-review.json) retains source and input hashes, phase measurements, container exits and memory limits. Full generated records and receipts remain under ignored `results/memory-review/`. The final E2 capture allocated native floats independently; its evidence file is byte-identical to the file that completed independent evaluation. That byte identity is recorded rather than rerunning the evaluator for identical content.

## What was exercised

Each phase ran in a local Linux/Python application container with **2 CPUs, 4 GiB RAM, no swap and networking disabled**. The already-cached application image is pinned in the review. The mounted repository supplies the current production scheduler, JSON writer/reader and evaluator. Each million-record measurement includes 600 native-command record shapes and the 120-second warmup includes 120, matching the proposed one-command/s design.

Capture uses independent lifecycle dictionaries shaped from retained E2 records, native input values, command acknowledgements, a 600-entry native journal and 121 resource slots per cluster. It also retains materialized production schedules, 200,000 warmup records and 32,768 suspended tasks/futures with an independent 4 KiB serialized-payload reserve per task. Those reserves remain alive through JSON writing, conservatively overlapping allocations that production can release earlier. E1 omits E2 native-input fields. The complete independent evaluator assessed both million-record files as structurally valid; generated outcomes are software fixtures, not scientific results.

This probe does **not** operate brokers, sockets, the plant, native devices or real-time scheduling. It does not establish achievable load, industrial latency, failure rates or Azure reliability. The guard review covers the selected fixed-shape payloads and 600-second measurement/120-second warmup design. Different payload sizes, observation windows or native-command workloads require another review.

## Enforced bounds

- At most **1,000,000 measured IDs**, including commands.
- At most **1,200,000 measurement plus warmup IDs**. The actual segmented warmup schedule is counted, including bursts.
- At most **720 command records** across both windows, because acknowledgements are heavier than data rows.
- The existing **32,768 in-flight cap**, 20-second data reply timeout, command deadlines and scientific acceptance budgets are unchanged.

Admission checks the actual schedule count without allocating it, and refuses inconsistent expected totals. Oversized requests fail before fixture or network I/O. A 600-second run at 1,600 data/s plus one command/s needs 960,600 measured IDs and fits; the largest whole steady data rate within this record bound is 1,665/s. That is a storage bound, not a capacity claim.

## Repeating the local probe

Use `scripts/azure_capture_memory.py` in the pinned Linux application container, with the repository mounted read-only and `PYTHONPATH` pointing to its `scripts` directory. Mount a retained seed case's parent directory read-only: the selected case must contain `request.json`, `capture/evidence.json`, and its parent must contain `engineering-profile.json`. Use a fresh writable output directory on disk, not a RAM filesystem.

Run `--phase capture --family e2 --count 1000000 --seed <case-directory> --output <fresh-directory>`, then the same command with `--phase evaluation`. Repeat with `--family fixed` and a different fresh directory. Set Docker `--network none --cpus 2 --memory 4g --memory-swap 4g`. A count of 1,000 provides a small smoke check. These commands create only local generated files; the script has no cluster execution switch.

The million-record evidence JSON alone is about **571 MB for E2** and **306 MB for E1**. Reserve additional disk space for warmup, production JSONL records, supporting captures and exports; the JSON sizes are not complete campaign storage estimates. Keep deployment qualification pending and obtain fresh runtime evidence and approved calibrated rates before formal collection.
