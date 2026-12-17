# Analysis: Add season-to-date snowfall column

## Context

Each daily row in `obs_sukayu_daily` should carry the season's accumulated snowfall "so far": the running total of `snowfall` from the start of its winter season up to and including that day. The new column is `snowfall_season_acc_sofar`.

## Current State

- **Pipeline** (`scripts/RunPipeline.py`): `ExpandDatabase` → `ScrapeENSO` → `ProcessData`.
- **`scripts/Expand_Database/ExpandDatabase.py`**:
  - copies `database/src/sukayu_historical_obs_daily.sqlite` to `…_expanded.sqlite`
  - builds `obs_sukayu_daily_new` with a fixed column order
  - fills the derived columns
  - drops the old table and renames the new one
- **`scripts/utilities/database_ops.py`** holds the steps:
  - `create_new_table` holds the explicit column list. `snowfall` sits between `sunshine` and `snowdepth`.
  - `copy_data_to_new_table` copies the raw columns and puts `NULL` in the derived columns.
  - `update_rows` fills `temp_amp` and `wind_speed_amp`.
  - `calculate_and_update_rolling_averages` is pandas-based. It reads `rowid` + columns, computes the values, then writes them back row by row with `UPDATE … WHERE rowid = ?`.
- **`scripts/Process_Data/ProcessData.py`**:
  - copies `…_expanded.sqlite` to `database/dist/…_everything.sqlite`
  - writes `sukayu_winters_data`
  - computes the season total `snowfalls_total` as `df_full_season['snowfall'].sum()`, over `df_get_timespan_data(start_month=10, end_month=7)`
- **Date format**: `update_date` is TEXT, e.g. `1976-06-03T23:59:59+09:00`. Data runs from 1976-06-03 to 2026-12-16, 18,360 rows.

## Problem Statement

No per-day season-to-date snowfall exists. Only the season total (`sukayu_winters_data.snowfalls_total`) and the raw daily `snowfall` exist.

## Constraints

- Follow the existing `database_ops.py` pattern: the column goes in the CREATE/INSERT lists, and a pandas function computes and writes the values.
- `ExpandDatabase` rebuilds from the raw source on every run, so no migration of existing DBs is needed.
- The column order in `create_new_table` and the INSERT list must stay aligned.

## Findings

### Season window
- `df_get_timespan_data(year=Y, start_month=10, end_month=7)` keeps `>= Y-10-01 00:00 UTC` and `<= (Y+1)-07-01 00:00 UTC`. Rows are stamped 23:59:59 JST (14:59:59 UTC), so the window is **Oct 1 – Jun 30**, both inclusive.
- Verified: a SQL running total over Oct 1 – Jun 30 ends on `snowfalls_total` for **all 51 seasons** (0 mismatches).

### Snowfall outside winter
- Snowfall > 0 occurs in June: 1984-06-01, 1996-06-01 to 06-08, and 2005-06-01 to 06-04.
- It never occurs in July to September.

### NULL snowfall
- 6,028 rows have NULL `snowfall`.
- Before 2009, most May to October days are NULL.
- 1977 and 1978 are entirely NULL. 1976-77 to 1978-79 have no snowfall data at all.
- Since 2009 only a handful of days are NULL.
- pandas `.sum()` skips NULLs, so `snowfalls_total` already treats NULL as 0. For all-NULL seasons, `snowfalls_total` is 0.0.

### Partial first season
- 1976-06-03 to 06-30 falls in season 1975-76, which has no `sukayu_winters_data` row. Those days are all NULL, so they get NULL.

### Downstream readers
- `ProcessData` and `GenerateHeatmaps` select named columns, not `SELECT *`, so neither is affected.
- `obs_sukayu_daily` is not exported to CSV.

## Open Questions

None. All decisions are in PLAN.md.
