# Persona 3: benchmarking, chaos and metrics

These Python 3.10+ tools collect local experiment evidence; they do not deploy the
cluster, induce node failures, or turn historical logs into a controlled benchmark.
Run commands from the repository root. Every Run ID must be unique.

## What this repository currently supports

The current Design A worker exposes `GET /api/search` and returns `bookId`, `X-Request-Id`,
`X-Backend-Node`, and `X-Index-Version`. Its coordinator accepts `POST /internal/ingest`
and `POST /internal/index` with `{"bookIds":[...]}`; `202` means accepted, not completed.
The inventory endpoint exposes each book's asynchronous state, including `STORED` and
`PUBLISHED`.

The older Design B `DesignBSearchNode` is not wired into the current worker runtime:
`WorkerNode` rejects `SE_DESIGN=B`. It has a different result ID (`document_id`) and its
sample-data/local-bind implementation is not a comparable production deployment. Therefore
the current checkout cannot run a valid paired A/B benchmark until Design B provides a
working deployment against the same corpus and workload.

## Check functional equivalence first

Use the same query manifest for both endpoints. An entry can include expected IDs; these are
checked by `benchmark.py` but stripped before the HTTP request:

```json
[
  {"q": "distributed search", "limit": 20, "expected_ids": [1001, 1002]},
  {"q": "index replication", "expected_ids": [1003]}
]
```

```powershell
python scripts\experiments\verify_equivalence.py `
  --left-url http://design-a:8080 --right-url http://design-b:8080 `
  --queries data\experiments\shared-queries.json `
  --compare-fields title,author,language,year `
  --output experiment-results\equivalence-A-vs-B.json
```

The default path is `/api/search`. Result IDs and configured fields are compared independent
of ordering. ID detection prefers a non-null `document_id` and falls back to `bookId`, and
normalizes both to strings before comparison. Override `--left-id-field` or
`--right-id-field` only if a deployment uses a different schema. Add `--require-order` only
if ranking/order is part of the contract. The example query file is illustrative and is not
the common corpus manifest.

## Search benchmark

Run identical parameters, query manifests and repetitions against each design. The tool
records client latency, status, errors, backend, index version, result count and optional
expected-ID correctness in `requests.csv`; `summary.json` reports throughput, mean, p95,
maximum, failures and timeouts.

```powershell
python scripts\experiments\benchmark.py `
  --run-id A-baseline-r1 --design A `
  --base-url http://design-a:8080 --queries data\experiments\shared-queries.json `
  --concurrency 4 --warmup-seconds 30 --duration-seconds 120 `
  --output-dir experiment-results
```

The benchmark auto-detects `document_id` or `bookId` for expected-result checks; override
`--id-field` only for a different result schema. The benchmark does not retry failed requests.

## Ingestion and indexing

`batch_benchmark.py` sends the JSON request manifest and measures HTTP acknowledgements.
For current A, a manifest can batch book IDs:

```json
[
  {"method": "POST", "path": "/internal/ingest", "headers": {"Content-Type": "application/json"},
   "body": {"bookIds": [10001, 10002]}}
]
```

Run ingestion and indexing as separate batches against the coordinator:

```powershell
python scripts\experiments\batch_benchmark.py `
  --run-id A-ingest-r1 --design A --operation ingestion `
  --base-url http://coordinator:7000 --requests data\experiments\ingest.json `
  --concurrency 1 --output-dir experiment-results
```

For indexing, use `/internal/index` and `--operation indexing`. A `202` is only an
acknowledgement; do not report accepted requests per second as completed indexing throughput.
Use archived `task_claimed`/`task_completed` events with `analyze_archived_runs.py` for
completed-task throughput. Restore the same index baseline before a paired run and avoid
reusing IDs if that changes the operation into an idempotent no-op.

## Index freshness

For a stored document, submit its index task to `/internal/index`, then poll the public
search endpoint. Supply the pre-update index version to ensure the script does not mistake an
already-visible old result for a fresh one:

```powershell
python scripts\experiments\freshness.py `
  --run-id A-freshness-r1 --design A `
  --update-url http://coordinator:7000/internal/index `
  --update-body data\experiments\index-one-book.json `
  --content-type application/json `
  --search-url http://worker:8081/api/search --query "distinctive token" `
  --document-id 10001 --id-field bookId --after-index-version 57 `
  --output-dir experiment-results
```

The supplied JSON body must request the document ID, for example
`{"bookIds":[10001]}`. The measured interval starts when that `POST` returns a successful
HTTP acknowledgement (including `202`) and ends at the first response that contains the
document at a newer index version. `freshness.csv` preserves every poll. A timeout is a
failed observation, not zero freshness. For an update of an existing document, also provide
`--expected-field` and `--expected-value` if a changed result field is available.

## Chaos and recovery

Start `chaos_probe.py` from a machine that reaches the public search endpoint. While probing,
use only the lab-approved procedure to stop or disconnect the selected node. Enter
`fault-start`, `fault-end`, and `recovery` in the probe terminal at the operator-observed
times; `q` stops it. Optionally set `--expected-document-id ID --id-field bookId` to mark
responses missing a known result as stale.

```powershell
python scripts\experiments\chaos_probe.py `
  --run-id A-one-node-failure-r1 --design A `
  --search-url http://gateway:8080/api/search --query "distributed search" `
  --interval-seconds 0.5 --timeout-seconds 2 --output-dir experiment-results
```

The outage interval is bounded by the last successful and first recovered probes; it is not
an exact continuous outage measurement. Preserve readiness, gateway, coordinator takeover
and process logs under the same Run ID. Run single- and multi-node faults only on the lab
cluster, with the healthy baseline restored between independent scenarios.

## Per-node resource sampling

Install the optional dependency, then run one sampler per physical host during the same
measurement window. Include service PIDs to record process CPU/RSS alongside host CPU,
memory and network bytes/rates.

```powershell
python -m pip install -r scripts\experiments\requirements.txt
python scripts\experiments\collect_metrics.py `
  --run-id A-baseline-r1 --node-id worker-1 --duration-seconds 120 `
  --interval-seconds 1 --pid 1234 --output-dir experiment-results
```

## Existing evidence and traceability

`docs/evidence/runs/INDEX.md` is the run-to-artifact index; each archived run has a `RUN.md`,
raw event logs, checksums and any reconciliation files. The archive utility
`scripts/collect_run.py` captures new runs and updates that index. Do not overwrite or edit
raw evidence.

To derive task throughput, application-side search latency, replica freshness and recorded
takeover delays from existing event logs:

```powershell
python scripts\experiments\analyze_archived_runs.py
```

The tool writes derived JSON/CSV into `docs/evidence/persona3-analysis/` and labels all
results as retrospective. It does not infer client latency, physical-node availability or
CPU/RAM/network usage from application events.

No example, smoke test or archived single-host run qualifies as the required physical,
paired A/B experiment. Before reporting final comparisons, run a common corpus, tokenizer,
query set, warm-up, measurement window and resource budget; collect baseline plus at least
three node-scaling configurations and three separate process-scaling configurations per
design; then execute the required controlled failure scenarios on the physical lab.
