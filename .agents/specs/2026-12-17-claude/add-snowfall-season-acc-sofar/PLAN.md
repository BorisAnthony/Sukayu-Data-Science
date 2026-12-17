# Plan: Add season-to-date snowfall column

## Approach

Add `snowfall_season_acc_sofar REAL` to `obs_sukayu_daily` in the ExpandDatabase step. A new pandas function in `database_ops.py` computes it:
1. Assign each row to a season, Oct 1 – Jun 30.
2. Take a running sum of `snowfall` within each season, with NULL counted as 0.
3. Write the values back by `rowid`.

## Design Decisions (from interview, 2026-12-17)

- **Season span: Oct 1 – Jun 30.** This matches `snowfalls_total`, so the last day of each season equals the season total. The other options were Jul 1 – Jun 30 and Sep 1 – Jun 30.
- **Off-season days (Jul 1 – Sep 30): NULL.** They belong to no season.
- **Includes the day's own snowfall.** This is a standard cumulative sum, "through this day".
- **NULL snowfall counts as 0.** The total carries forward unchanged. This matches pandas `.sum()` behaviour in `snowfalls_total`.
  - **Exception:** a season with no snowfall data at all (1976-77 to 1978-79, and the 1975-76 stub) gets NULL on every day, not 0. This differs from `snowfalls_total`, which shows 0.0 for those seasons.
- **Placement:** directly after `snowfall` in the column order.
- **Rounding:** 1 decimal, like the other derived columns.

## Architecture / Structure

### `scripts/utilities/database_ops.py`
- `create_new_table`: add `snowfall_season_acc_sofar REAL,` after `snowfall REAL,`.
- `copy_data_to_new_table`: add the column name after `snowfall` in the INSERT list, and `NULL` at the same position in the SELECT list.
- New function `calculate_and_update_season_snowfall_acc(cursor)`:
  1. `pd.read_sql_query("SELECT rowid, update_date, snowfall FROM obs_sukayu_daily_new ORDER BY update_date", …)`
  2. Month = `update_date[5:7]`, year = `update_date[:4]`. Season year = year if month ≥ 10, year − 1 if month ≤ 6, else none (off-season).
  3. For in-season rows: `groupby(season)['snowfall']` → `fillna(0).cumsum()`, then set to NULL where the season's `snowfall.count() == 0`. Round to 1 decimal.
  4. `UPDATE obs_sukayu_daily_new SET snowfall_season_acc_sofar = ? WHERE rowid = ?`. NaN is written as NULL.

### `scripts/Expand_Database/ExpandDatabase.py`
- Import the new function, and call it after `calculate_and_update_rolling_averages(cursor)`.

There are no changes to `ProcessData`, `PlotGraph` or the charts.

## Risk & Mitigation

- **INSERT/SELECT misalignment** would shift raw values into the wrong columns. Mitigation: check row samples after the run, comparing `snowfall` and `snowdepth` against the source DB.
- **NaN written as a float `nan`** instead of SQL NULL. Mitigation: convert with `None if pd.isna(v) else v` before the UPDATE. Then check `typeof()` in SQL.
- **Season-boundary drift** from `ProcessData`. Mitigation: a check query asserts that the last in-season day's value equals `snowfalls_total` for every season with data.
