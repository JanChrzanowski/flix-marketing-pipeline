# Decisions

Business and technical rules of the pipeline. Numbers refer to the case-study files in `landing-data/` (January 2025).

## D-001 Latest extraction wins, ties go to the highest cost

Context: 3,858 cost rows cover 2,358 campaign-days (date x account x campaign); 1,500 campaign-days were extracted twice and 1,400 of those have different costs. In 108 campaign-days the two extractions share the same `LAST_EXTRACTED_AT` but report different costs. 5 rows are exact duplicates.
Decision: per campaign-day keep the row with the latest `LAST_EXTRACTED_AT`; on a tie take the highest cost, then the lowest `CAMPAIGN_NAME` (`sql/silver/010_costs.sql`). Ties are reported by the `extraction_tie` warning.
Alternatives: file order (not stable, not stored in a warehouse), average of the tied values (an amount Google never reported), failing the run (blocks every day that has a tie).
Consequence: deterministic output; in a tie, spend is over- rather than under-stated. To confirm with the source owner. Tests: `test_latest_extraction_wins`, `test_extraction_tie_takes_highest_cost_and_warns`.

## D-002 Country comes from the account domain, via a versioned seed

Context: no country column exists. `account_info.DOMAIN` holds `br`, `de`, `hu`, `us_es`, `gh`, `com`, `app`.
Decision: `seeds/domain_country.csv` maps domain to country (`us_es` and `gh` to `US`; `com` and `app` to `GLOBAL`). An unknown domain is published as `UNMAPPED` and raises the `country_unmapped` warning.
Alternatives: parsing the domain in SQL (hides the business rule), blocking on unmapped (one new account would stop all reporting).
Consequence: adding a market is a one-line change in git. Test: `test_unmapped_domain_is_published_as_unmapped_with_warning`.

## D-003 EUR = local / rate, using the rate interval that contains 12:00 UTC of the spend date

Context: `BASE` is always `EUR` and `RATE` is units of the currency per 1 EUR (BRL ~6.2, USD ~1.05). Intervals run from 00:00:01 to 00:00:01 the next day, Central European time, with offsets that change at DST (`+0100` -> `+0200` on 2025-03-30). EUR has no row. Costs are in the account currency.
Decision: bounds are converted to UTC; a spend date uses the interval with `valid_from <= date 12:00 UTC < valid_to` (half-open). EUR uses rate 1.
Alternatives: matching on the date part of `VALID_FROM` (breaks if interval boundaries move), midnight lookup (falls on the 1-second boundary).
Consequence: each date matches exactly one interval, also across DST. Tests: `test_foreign_currency_divides_by_rate_valid_on_spend_date`, `test_fx_interval_lookup_across_dst_switch`.

## D-004 LEFT JOINs plus blocking checks instead of INNER JOINs

Context: an INNER JOIN to accounts or rates silently drops spend when a lookup is missing.
Decision: silver uses LEFT JOINs. Blocking checks (`fx_rate_missing`, `account_unknown`, `campaign_grain_unique`, `spend_reconciles`, `negative_spend`) quarantine the whole window instead of publishing a partial total.
Consequence: gold totals always reconcile to the deduplicated source; consumers see the previous good numbers until the issue is fixed. Tests: `test_missing_fx_rate_quarantines_and_keeps_previous_gold`, `test_unknown_account_blocks_publish`.

## D-005 Each run recomputes a 10-day lookback window and overwrites it

Context: extractions arrive up to 10 days after the spend date (most after 2 days).
Decision: a run for date D rebuilds gold for D-10..D (`FLIX_LOOKBACK_DAYS`, DAG param `lookback_days`) with delete + insert of the window in one transaction. `max_active_runs=1` because windows overlap.
Consequence: late restatements are picked up; reruns and backfills are idempotent. Tests: `test_restated_cost_overwrites_window_and_keeps_older_partitions`, `test_rerun_with_same_inputs_is_idempotent`.

## D-006 Extraction before the spend date is a warning

Context: 334 cost rows have `LAST_EXTRACTED_AT` 1-3 days before `SEGMENTS_DATE`; none of them is the latest extraction of its campaign-day.
Decision: reported by the `extracted_before_spend_date` warning, not blocked. The source timezone of `LAST_EXTRACTED_AT` is unknown (assumed UTC).
Consequence: visible in `meta_audit_check_results` without stopping delivery.

## D-007 Money stays in integer micros until gold

Context: costs arrive as integer micros.
Decision: conversion yields integer EUR micros per campaign-day; gold stores `spend_eur_micros` (exact sum) and `spend_eur` rounded to 2 decimals for reporting.
Consequence: no float drift in sums. Total January spend 345,949.995928 EUR matches an independent Decimal recomputation within 2.4 micros per group (per-campaign rounding).

## D-008 Medallion layers in one SQLite file per environment

Decision: bronze = source files as text, append-only, one batch per file hash (reloading the same file is a no-op). Silver = views (typed, deduplicated, joined, converted). Gold = Write-Audit-Publish tables. `dev.db`, `test.db`, `prod.db` stand in for separate warehouses: the CLI writes `dev`, tests `test`, Airflow `prod`.
Alternatives: materialised silver tables (needed at warehouse scale, unnecessary for 4k rows).
Consequence: silver is always consistent with bronze and needs no backfill logic.

## D-009 Standard library only

Context: the repo conventions suggest `pydantic-settings`.
Decision: settings use a frozen dataclass reading `FLIX_*` variables; the package has no runtime dependencies.
Consequence: runs on any Python 3.12 and inside the stock Airflow image without installing anything.
