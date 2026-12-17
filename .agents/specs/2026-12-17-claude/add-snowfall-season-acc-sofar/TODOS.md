# TODOs: Add season-to-date snowfall column

> Generated: 2026-12-17

## Phase 1 — Schema

- [x] `database_ops.py` `create_new_table`: add `snowfall_season_acc_sofar REAL,` after `snowfall REAL,`
- [x] `database_ops.py` `copy_data_to_new_table`: add `snowfall_season_acc_sofar` after `snowfall` in the INSERT column list, and `NULL` at the same position in the SELECT list

## Phase 2 — Calculation

- [x] `database_ops.py`: add `calculate_and_update_season_snowfall_acc(cursor)`:
  - assign the season year for Oct 1 – Jun 30, and none for Jul to Sep
  - per season, `fillna(0).cumsum()`
  - NULL for seasons with no snowfall data
  - round to 1 decimal
  - write NaN as NULL
- [x] `ExpandDatabase.py`: import the function and call it after `calculate_and_update_rolling_averages(cursor)`

## Phase 3 — Verify

- [x] Run `uv run scripts/RunPipeline.py`
- [x] Check that for every season with data, the value on the last in-season day equals `sukayu_winters_data.snowfalls_total`
- [x] Check that Jul 1 – Sep 30 rows are NULL, and 1976-77 to 1978-79 are NULL throughout
- [x] Spot-check that raw columns (`snowfall`, `snowdepth`, `sunshine`) match the source DB for a few dates, to rule out column misalignment
- [x] Check that `typeof(snowfall_season_acc_sofar)` is only `real` or `null`

## Deferred / Out of Scope

- Using the column in charts, e.g. a cumulative snowfall line in PlotGraph
- Changing `snowfalls_total` to NULL for seasons with no data
