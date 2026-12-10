---
name: data-engineering-patterns
description: Use when designing or reviewing transformations, deduplication, joins, currency conversion, loads, data quality checks or data modelling; lists proven patterns and anti-patterns.
---

# Data engineering patterns and anti-patterns

Apply before writing SQL or load code, and again when reviewing it.

## Patterns

| Area | Pattern |
|---|---|
| Layers | raw (as received, immutable) -> staging (typed, deduped, 1:1 with source) -> intermediate (joins) -> marts (business grain). Each layer reads only the one before it. |
| Grain | Declare the grain of every table in its docstring/SQL header and enforce it with a uniqueness test. |
| Idempotency | Output is a pure function of (input snapshot, date window). Write with delete-insert per partition in one transaction, or `INSERT ... ON CONFLICT DO UPDATE` on the natural key. |
| Incremental + lookback | Reprocess a rolling window because sources restate history. Recompute whole partitions, never patch rows. |
| Latest record wins | `ROW_NUMBER() OVER (PARTITION BY natural_key ORDER BY extracted_at DESC, tie_breaker) = 1`. The tie-breaker is deterministic, documented and tested. |
| SCD2 / validity intervals | Join on `ts >= valid_from AND ts < valid_to` (half-open). Normalize time zones to UTC first. Test boundaries and DST switches. |
| Currency | Keep `amount_local`, `currency`, `fx_rate`, `amount_eur` together in the fact for auditability. State the direction (`base EUR -> eur = local / rate`). |
| Exact money | Integers (micros/cents) or DECIMAL until the final step; round only at presentation. |
| Explicit mappings | Business mappings (domain -> country) live in a versioned seed table with an `UNMAPPED` fallback that is reported. |
| Left join + check | Use LEFT JOIN and assert coverage instead of INNER JOIN that silently drops rows. |
| Reconciliation | Sum of the measure before and after each transformation must match (per account/day) unless rows were intentionally filtered and counted. |
| Write-Audit-Publish | Stage -> test -> publish atomically; failed partitions go to quarantine with a reason. |
| Severity | Checks are `block` (stop publish) or `warn` (publish + alert). |
| Run metadata | Persist run_id, window, rows in/out, totals, check results, duration. |
| Replayability | Raw data kept so any transform can be rebuilt without re-extracting. |
| Config over code | Sources, accounts, thresholds in config; adding a source should not change core logic. |
| Right-sized tools | Smallest tool that does the job; state when a heavier one (Spark, warehouse) becomes necessary. |

## Anti-patterns

| Anti-pattern | Why it hurts | Instead |
|---|---|---|
| Blind `INSERT`/append on rerun | duplicates spend on every retry/backfill | partition overwrite / upsert |
| `SELECT DISTINCT` to "fix" duplicates | hides the real dedup rule, keeps conflicting versions | explicit latest-record logic |
| Dedup without tie-breaker | non-deterministic results between runs | deterministic secondary order |
| INNER JOIN to lookup tables | silently loses rows (missing FX rate, unknown account) | LEFT JOIN + coverage test |
| Float money | rounding drift, failed equality checks | integer micros / DECIMAL |
| `datetime.now()` / "last N days" from wall clock | non-reproducible numbers | window from parameters |
| Naive timestamps across DST | off-by-one-day joins | TZ-aware, normalize to UTC |
| Business logic in the orchestrator | untestable, coupled to Airflow | library functions + SQL files |
| Giant monolithic task / script | no partial retry, no observability | atomic steps |
| Swallowing exceptions / `except: pass` | silent data loss | fail loudly, quarantine with reason |
| Checks after publishing | consumers see bad data first | audit before publish |
| Hard-coded paths, credentials | breaks on reviewer's machine, leaks secrets | settings via env |
| Overwriting raw data | cannot replay or audit | immutable raw layer |
| Magic numbers / undocumented rules | reviewer cannot judge correctness | DECISIONS.md + tests |
| Over-engineering a 5h task | setup pain, shallow core | solid core, production ideas in docs |

## Review checklist

1. What is the grain, and is it tested?
2. Does a second run with the same inputs produce identical output?
3. Which rows can be dropped by each join or filter, and is that counted?
4. Is every business rule written down and tested?
5. Can the numbers be reconciled back to the source?
6. What happens on late, duplicated, missing or malformed input?
