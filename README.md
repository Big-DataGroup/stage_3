# stage_3

## Persona 3: benchmarking and chaos evidence

Current experiment commands and the Design A API contract are documented in
[`scripts/experiments/README.md`](scripts/experiments/README.md). Historical log-derived
metrics and the remaining lab work are summarized in
[`docs/evidence/persona3-analysis/README.md`](docs/evidence/persona3-analysis/README.md).

The archived runs currently cover Design A on one physical host only. Design B is not
integrated with the current worker runtime, so the repository does not yet contain a valid
paired A/B performance comparison or multi-node physical failure evidence.

## Persona 3: benchmarking and chaos evidence

The local benchmarking, equivalence, freshness, failure-probe and host-metrics tools are
documented in [`scripts/experiments/README.md`](scripts/experiments/README.md). They produce
Run ID-scoped raw CSVs and summaries; actual physical-cluster runs must be performed on the
assigned lab machines.