# `med-agent-core`

Pure-stdlib domain core (`0` external dependencies, verified under `python -S`) for
clinical evidence selection, deterministic temporal verification, numbered chart
serialization, citation resolution, and hexagonal enricher ports.

## Modules

- `chart_serializer`: Deterministic `[N]` numbered record rendering and citation mappings.
- `context_selection`: Stable system-prefix chart splitting, turn-window management, and relevance ranking.
- `temporal`: Clinical event parsing, anchor-date resolution, and deterministic temporal verification gates.
- `table_blocks`: Structured table block normalization and `[1]..[N]` citation contracts.
- `ranked_candidates`: Snapshot-versioned hit reconciliation with stale-ledger retry.
- `ports`: Runtime-checkable `ContextEnricher`, `MedicationSafetyChecker`, and `InconsistentSnapshotError` contracts.
