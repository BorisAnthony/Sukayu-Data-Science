# TODOs: Add Daily Snowdepth Line

> Generated: 2026-12-17 · Updated after interview: 2026-12-17

## Phase 1 — Implement (`scripts/Plot_Graph/PlotGraph.py`)

- [ ] Add `DEPTH_LINE = True` after `RANGE_STEP = 50` (line 40).
- [ ] In `parse_arguments()`, add `--no-depth-line` (`dest='depth_line'`, `action='store_false'`).
- [ ] In the `__main__` block, after `LANGS = args.languages` (line 1594), add `DEPTH_LINE = args.depth_line`.
- [ ] In `plot_snowdepth_snowfall_seasons()`, after the snowfall `ax.bar(...)` (ends line 463), inside the same `if` block, add the `if DEPTH_LINE: ax.plot(...)` snippet from PLAN.md (`.where(> 0)`, black, `'-'`, `pxd(0.5)`, `zorder=4000`).
- [ ] In `plot_snowdepth_snowfall_seasons_temps()`, add the same snippet after the snowfall `ax.bar(...)` (ends line 925).

## Phase 2 — Verify

- [ ] Run `uv run scripts/Plot_Graph/PlotGraph.py --full --no-temps --winters 2012-13 2024-25`. Check that the line peak meets the top depth block (566 cm in 2012-13).
- [ ] Check that the line breaks at zero and at missing days, and passes under the snowfall bars.
- [ ] Run again with `--no-depth-line` and check that the line is gone.

## Phase 3 — Styling (follow-up)

- [ ] Tune the line width, colour and alpha.

## Deferred / Out of Scope

- Drawing the line only from first snow to `snowdepths_fin` (rejected for now in favour of hiding zeros).
- A shared drawing helper for the two near-duplicate depth plot functions.
- Regenerating the videos (`--video`) until the styling is final.
