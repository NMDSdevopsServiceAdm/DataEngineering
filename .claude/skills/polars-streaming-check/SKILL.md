---
name: polars-streaming-check
description: Use before relying on .collect(engine="streaming") for a large or OOM-prone Polars pipeline in this repo, or when asked "does this stream", "is this streaming-safe", "check streaming support". Refreshes the known non-streaming operation list against the upstream Polars tracking issue.
---

# Checking Polars streaming-engine coverage

The streaming engine is opt-in (`.collect(engine="streaming")` / `sink_*`), not the default, even in Polars 2.x. Operations without a native streaming node fall back to the in-memory engine, which defeats the point on large data.

## Known non-streaming operations (last checked 2026-12-29 against [pola-rs/polars#20947](https://github.com/pola-rs/polars/issues/20947), Polars 2.2.0)

Fall back to the in-memory engine:

- **Aggregates:** `implode`, median/quantile, `str.join`.
- **Expressions:** `is_last_distinct`/`is_unique`/`is_duplicated`, `reshape`, `sample`, `pct_change`, `interpolate_by`, `ewm_*_by`, `fill_null(strategy="min"/"max"/"mean")`, `search_sorted`, `random`, `rank`, `arg_sort`, `hist`.
- **Rolling / dynamic:** `rolling_*` (sum/std/var/etc.), `group_by_dynamic`, and `group_by` over a sorted key inside rolling or dynamic windows.
- **Sources/sinks:** `AnonymousScan`, anonymous sinks.

Stream natively: `.over()` (all forms), `.replace()`, `group_by`, equi-joins, `sort`, `any`/`all`.

Assume anything not listed above streams natively.

- `.over()` streams natively, so don't rewrite one to a join chasing streaming support. See the `over-vs-join` skill for the memory comparison.
- The upstream issue is mostly complete and may be closed or retired; if so, use the Polars release notes instead.

## When to refresh this list

Refresh if either is true:
- It's been more than ~3 months since the date above.
- You're about to rely on streaming mode for an OOM-prone pipeline that uses one of the operations listed above.

To refresh, list every checkbox (`[x]` streams natively, `[ ]` falls back) from the issue body:

```powershell
(Invoke-RestMethod https://api.github.com/repos/pola-rs/polars/issues/20947).body -split "`n" | Select-String '^\s*- \[[ x]\]'
```

(no auth needed — it's a public issue). Diff against the list above. If anything moved, update the list and the "last checked" date **in this file only** — CLAUDE.md just points here.

## Confirming on real code

Don't trust the list alone — run the query with `POLARS_VERBOSE=1` and `collect(engine="streaming")`. Fallback shows as `in-memory-map` (or `in-memory-join`) nodes; `in-memory-source`/`in-memory-sink` are ordinary I/O nodes, not fallbacks. `.explain()` doesn't yet reflect the streaming engine's plan.
