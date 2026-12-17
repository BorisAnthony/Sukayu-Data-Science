# Plan: Add Daily Snowdepth Line

## Approach

In both depth charts, add an `ax.plot()` call right after the existing daily snowfall bars. It draws `daily_data['snowdepth']` against `daily_data['update_date']` as a thin, solid, black line. The Y values are raw centimetres, so the line shares the Y scale of the depth blocks. Zero and missing values are left out, so the line breaks there. The line sits below the snowfall bars and above the depth blocks. A `--no-depth-line` flag turns it off. No data loading or database changes are needed.

## Design Decisions

**Plot raw `snowdepth` as Y.** Blocks are drawn at `y = depth` in cm, so no transform is needed.

**Hide zeros with `.where(> 0)`.** `daily_data['snowdepth'].where(daily_data['snowdepth'] > 0)` turns 0 into NaN, and matplotlib breaks the line at NaN. This was chosen over "first depth above 0 to `snowdepths_fin`" because it is simpler. Short early-season snow shows as separate fragments.

**Keep NaN gaps.** No `dropna`: connecting across gaps would hide missing data. The `.where()` above keeps NaN as NaN.

**Draw the line under the bars.** At `zorder=4000` the line sits between the depth blocks (≤ ~803) and the snowfall bars (5000).

**Initial styling:** `color='black'`, `linestyle='-'`, `linewidth=pxd(0.5)`. These values are written inline, as elsewhere in the file.

**Add the flag through a module constant.** This follows the existing `LANGS` pattern:
- Add the constant `DEPTH_LINE = True`.
- Add the `--no-depth-line` argument (`dest='depth_line'`, `action='store_false'`).
- Set `DEPTH_LINE = args.depth_line` in the `__main__` block.

Passing a parameter through `process_all_winters()` and both plot functions was rejected because it means more changes for the same result.

**Edit each function separately.** The two functions duplicate their drawing code by convention. This change does not refactor them.

**Not changed:** `plot_seasons_only()`, `load_winter_data()`, `process_all_winters()`, `ProcessData.py`, `i10n.py`.

## Architecture / Structure

Only `scripts/Plot_Graph/PlotGraph.py` changes.

**1. Constant** — under the snow depth constants (after `RANGE_STEP = 50`, line 40):

```python
DEPTH_LINE = True  # Draw the daily snowdepth line (--no-depth-line turns it off)
```

**2. Argument** — in `parse_arguments()`, after the visualization type options (~line 78):

```python
    parser.add_argument('--no-depth-line', dest='depth_line', action='store_false',
                        help='Do not draw the daily snowdepth line (default: drawn)')
```

**3. Main** — after `LANGS = args.languages` (line 1594):

```python
    DEPTH_LINE = args.depth_line
```

**4. Plot call** — after each snowfall `ax.bar(...)`, at the same indent, inside the existing `daily_data` guard:

```python
        # Plot daily snowdepth as a line (same Y scale as the depth blocks)
        if DEPTH_LINE:
            ax.plot(daily_data['update_date'],
                    daily_data['snowdepth'].where(daily_data['snowdepth'] > 0),
                    color='black',
                    linestyle='-',
                    linewidth=pxd(0.5),
                    zorder=4000)  # Below snowfall bars, above depth blocks
```

Locations:
1. `plot_snowdepth_snowfall_seasons()`: after the `ax.bar(...)` ending at line 463.
2. `plot_snowdepth_snowfall_seasons_temps()`: after the `ax.bar(...)` ending at line 925.

## Phases

1. Add the constant, the flag and the plot call in both functions.
2. Render a few seasons, with and without the flag, and review them visually.
3. Adjust the styling in a separate follow-up.

## Risk & Mitigation

| Risk | Mitigation |
|---|---|
| Bars hide the line on heavy snowfall days. | This is intended (decision 3). Revisit when tuning the styling. |
| Short early-season snow shows as fragments. | This is accepted (decision 2). |
| Missing days show as breaks in the line. | This is intentional (decision 1). |
| The global constant only changes when the script is run directly. | This is the same as `LANGS`. Importing the module keeps the default (`True`). |
