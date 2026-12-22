# TODOs: DRY refactor of PlotGraph.py

> Generated: 2026-12-22

**"Check"** means: render the test winters to a temporary folder, compare them with the baseline, and continue only if every image is pixel-identical.

Test winters: `1976-77` (oldest), `2004-05` (data gaps), `2023-24` (leap year), `2024-25` (typical), `2026-27` (in progress).

## Phase 1 — Baseline

- [x] Render the test winters with `--full --no-temps --seasons-only --output-dir <temp>/baseline`.
- [x] Render them again to a second folder and confirm both sets match.
- [x] Write a short comparison script, kept outside the project, that lists any image that differs.

## Phase 2 — Delete

- [x] Delete the commented-out `create_video_from_pngs_x`, the "DEPRECATED" depth label block and the smaller leftovers (D1, D2, D4).
- [x] Delete the local `set_language()` and import it from `i10n` (C3).
- [x] Remove the unused values from `load_winter_data()`; keep `depths['fin']` and `milestones` (C5).
- [x] Set the top-level `TEMP_MAX` / `TEMP_MIN` to 20 / -20 and delete the local copies (D3).
- [x] Check.

## Phase 3 — Shared setup

- [ ] Add the per-language `FONTS` table, `FIGURE_WIDTH_PX` and `DPI`.
- [ ] Add `new_figure(height_px, lang)` and use it in both chart functions (A1, A2).
- [ ] Use `DPI` in `savefig`, and stop passing it to `draw_snow_depth_and_snowfall()`.
- [ ] Add `parse_date()` and use it for every `strptime` call (C4).
- [ ] Check.

## Phase 4 — Seasons band

- [ ] Add `draw_date_label()`.
- [ ] Add `draw_seasons_band()`, using `draw_date_label()` for all season labels, and use it in both chart functions (A3).
- [ ] Pass in each chart's current top line width, unchanged.
- [ ] Add `draw_jan1_mark()` and use it for all three line segments (A4).
- [ ] Check.

## Phase 5 — Snow chart

- [ ] Replace the four snowfall marker blocks with one loop (B1).
- [ ] Use `draw_date_label()` for the snow depth 0, max depth and off-chart labels (B2).
- [ ] Loop over the three depth block borders (B3).
- [ ] Loop over the temperature reference lines and segment lists (B4, B5).
- [ ] Check.
- [ ] Remove the repeated month tick calls (B6), then check again. Undo if anything differs.

## Phase 6 — Saving

- [ ] Replace the three save blocks with one loop over a chart type table (C1).
- [ ] Create output folders in one place only (C2).
- [ ] Check, including that file names and printed messages are unchanged.

## Phase 7 — Final check

- [ ] Search the file for leftover repeats: `strptime`, `font.family`, `1525`, `savefig`.
- [ ] Render all winters to a temporary folder from the original and the refactored code, and compare.
- [ ] Report what changed. No commits.

## Deferred / Out of Scope

- Choosing one width for the seasons band top line (TODO at line 91). It changes how a chart looks.
- `ProcessData.py`: near-identical `df_find_in(...)` calls, and a commented-out set of four more.
- `ProcessData.py`: its own list of depths (50 to 550), which must match `RANGE_START`, `RANGE_END` and `RANGE_STEP` in `PlotGraph.py`.
- `database_ops.py`: rolling average and deviation lines repeated for three temperature columns.
- All three scripts: the same `sys.path.append(...)` line to find `utilities`.
