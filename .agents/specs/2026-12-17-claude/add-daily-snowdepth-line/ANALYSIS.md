# Analysis: Add Daily Snowdepth Line

## Context

The winter charts show snow depth only as stepped "milestone" blocks: the first and last date that each depth threshold is reached, every 50 cm. Daily snowfall is already drawn as bars. We want to add a daily snow depth line chart, using the same Y scale as the blocks, so readers can see the actual daily depth against the milestone blocks. The line starts out thin, solid and black. Styling will be tuned afterwards.

## Current State

All plotting lives in `scripts/Plot_Graph/PlotGraph.py`.

### Data loading: `load_winter_data()` (line 141)

- Reads the season's row from `sukayu_winters_data`.
- Queries daily data (lines 175-181):
  `SELECT update_date, snowfall, snowdepth, temp_avg_7dcra FROM obs_sukayu_daily WHERE update_date BETWEEN '{start_year}-09-01' AND '{end_year}-06-30' ORDER BY update_date`
- Converts `update_date` to datetime (line 193) and stores the frame in `data['daily_data']`.
- **`snowdepth` is already loaded.** No SQL, schema, `ProcessData.py` or database change is needed.

### Plot functions

1. `plot_snowdepth_snowfall_seasons()` (line 386) draws the "no temps" chart.
   - `ax.set_ylim(-300, RANGE_END)` (line 434).
   - Daily snowfall bars at lines 449-463: `ax.bar(...)`, `zorder=5000`, inside `if 'daily_data' in data and not data['daily_data'].empty:`.
   - Depth blocks follow (~466-560). Each block is drawn at `y = depth` (cm), with `zorder = (8-i)*100 + n` (max ≈ 803).
2. `plot_snowdepth_snowfall_seasons_temps()` (line 828) draws the "full" chart.
   - `ax.set_ylim(marker_bottom, snow_top)`, with `snow_top = RANGE_END` and `season_top = 0` (lines 889-897).
   - Daily snowfall bars at lines 911-925, with the same guard and `zorder=5000`.
   - Depth blocks follow (~928-1060), with the same Y convention.
   - The temperature line is drawn on `ax` in the season-block area (below Y=0) through `temp_to_y()`. `ax_temp` (line 1139) only provides the temperature axis labels.
3. `plot_seasons_only()` (line 257) draws season blocks only, with no depth axis. It is not affected.

### Y axis

In both depth charts, centimetres map directly to Y coordinates: blocks sit at `y = depth` and bars at `y = snowfall`. The snow area spans Y = 0 to `RANGE_END` (600). Season blocks and markers sit below 0.

### Z-order in use

| Element | zorder |
|---|---|
| Grid | 0-1 |
| Season fills / labels | 10-12 |
| Temperature reference lines | 19 |
| Black baseline at Y=0 | 100 |
| Depth blocks, borders, labels | ≈ -200 to 803 |
| Snowfall bars | 5000 |

### Conventions

- Line widths use `pxd(n)` (`PIXEL_DEPTH = 3`, line 46).
- Colours and styles are written inline.
- The two depth plot functions duplicate each other's code, and they share no helpers.

## Problem Statement

The charts show when depth thresholds were crossed, but not the day-to-day depth curve. The raw daily values are already in the loaded data, but nothing draws them.

## Constraints

- Use the same Y mapping as the blocks: `y = snowdepth` in cm, with no scaling or offset.
- Initial style: thin, solid, black.
- Follow existing conventions: inline styling, `pxd()` for widths, no new shared abstractions.
- Keep the change small. No changes to the database, `ProcessData.py`, CLI flags or translations.
- Keep the existing `daily_data` guard (`'daily_data' in data and not data['daily_data'].empty`).

## Findings

- `snowdepth` is already in `daily_data`, so this is a plot-only change in two places, one per depth chart.
- The line must sit above the depth blocks (≤ ~803). To show on top of the snowfall bars (5000), it needs a higher zorder, such as 5100. To sit under the bars, it needs a value between 803 and 5000.
- Zero-depth days (summer) fall on Y=0, so the line will lie on the black baseline outside the snow season.
- `ax.plot` breaks the line at NaN values. Calling `dropna` first would join across gaps with straight segments and hide the missing data.
- `RANGE_END` (600) caps the Y axis. A season with more than 600 cm of snow would have its line clipped.
- The daily query range (Sep 1 – Jun 30) covers the X range set by `adjust_date_range(year)`.

- CLI flags reach the plot code through module-level constants. `LANGS` (line 31) is reassigned from `args.languages` in the `if __name__ == "__main__":` block (line 1594), which runs at module level and so rebinds the global. A new flag can follow the same pattern without passing parameters through `process_all_winters()`.

## Decisions (interview, 2026-12-17)

1. **Missing days (NaN):** leave gaps. There are 996 null `snowdepth` days between November and May, so gaps will be visible.
2. **Zero depth:** hide days where depth is 0. Chosen over "season span only" because it is the simpler of the two: a single `.where(snowdepth > 0)`. Short early-season snow will show as separate fragments.
3. **Layering:** draw the line below the snowfall bars (5000) and above the depth blocks (≤ ~803). Use `zorder=4000`.
4. **Clipping:** not an issue. The maximum `snowdepth` is 566 cm (2012-13), below `RANGE_END` = 600 (checked against the database).
5. **CLI flag:** add `--no-depth-line`. The line is drawn by default.
