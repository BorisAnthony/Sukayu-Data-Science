# Plan: DRY refactor of PlotGraph.py

## Approach

Move each repeated block into one constant, one helper function or one loop, inside `PlotGraph.py`. Delete dead copies instead of tidying them. Work in small phases and compare the charts pixel by pixel after each one, so any mistake is easy to trace.

IDs such as A1 refer to the findings in `ANALYSIS.md`.

## Design Decisions

### Keep the two chart functions

`plot_seasons_only()` and `plot_snow_chart()` stay separate and call the same helpers. Merging them was rejected: they differ in axes, height and content, so one function would be full of `if` statements.

### Pass differences in as values

The seasons band helper receives its position, label heights and top line width. It does not check which chart it is drawing.

### Keep fonts per language

`FONTS` has one entry per language, even though the two are the same today, because either may change. The table is written once and read in one place, `new_figure()`.

### Keep the drifted values

The refactor keeps today's appearance, including the two top line widths. The temperature range that is actually drawn (-20 to 20) becomes the single setting.

### Don't build a general marker system

One helper draws the "date and caption" text pair. Only the four snowfall markers, which are truly the same, become a loop. The snow depth 0, max depth and off-chart markers keep their own line-drawing code.

## Architecture / Structure

### Constants

```python
FONTS = {  # Per language: very few fonts cover both Japanese and Latin text
    'en': {'family': 'SF Mono Square', 'size': 12},
    'ja': {'family': 'SF Mono Square', 'size': 12},
}
FIGURE_WIDTH_PX = 1525  # 305 days * 5px per day
DPI = 100
TEMP_MAX = 20   # Replaces the unused 15
TEMP_MIN = -20  # Replaces the unused -15
```

### Helpers

| Helper | Job | Replaces |
|---|---|---|
| `new_figure(height_px, lang)` | Apply that language's font settings and return a figure of the right size | A1, A2 |
| `parse_date(text)` | Turn `'YYYY-MM-DD'` into a `datetime` | C4 |
| `draw_date_label(ax, date_xy, caption_xy, date_text, caption, color, ha, va, zorder=3)` | Draw a bold date and a small caption; return the caption | B2 |
| `draw_seasons_band(ax, seasons, x_range, top, bottom, label_y, baseline_width, t)` | Draw season colours, labels and top line | A3 |
| `draw_jan1_mark(ax, year, top, bottom, color, alpha)` | Draw one Jan 1st line segment | A4 |

Notes:

- `zorder=3` is matplotlib's default for text. The snow depth 0 labels rely on it today.
- `draw_date_label` returns the caption because the max depth value ("509 cm") is attached to its right edge.
- The off-chart line passes its date and caption at their current positions.

### Loops

- **Snowfall markers (B1):** loop over four rows of key, colour, bottom position and alignment. The last substantial snowfall keeps its rule of switching sides after May 17.
- **Depth block borders (B3):** loop over three rows of X values, Y values and 1 px offset.
- **Temperatures (B4, B5):** loop over the three reference temperatures, and over the warm and cold segment lists.
- **Saving (C1):** loop over the chart types, using a table of chart type to drawing function and printed name.

### Seasons band rules to preserve

- Summer fills the whole width first; the other seasons are drawn over it.
- Summer gets a label whenever it has a date.
- Any other season is drawn and labelled only if a later season date exists to end it.

## Phases

1. **Baseline:** save reference charts and a comparison script.
2. **Delete:** remove dead code and unused data (C3, C5, D).
3. **Shared setup:** fonts, figure size, date parsing (A1, A2, C4).
4. **Seasons band:** labels, band and Jan 1st mark (A3, A4, part of B2).
5. **Snow chart:** markers, borders, temperatures, month ticks (B1-B6).
6. **Saving:** one loop for all chart types (C1, C2).
7. **Final check.**

## Risk & Mitigation

| Risk | Mitigation |
|---|---|
| A chart changes without anyone noticing | Pixel comparison after every phase; any difference fails the check |
| Unusual winters break | Test set includes a leap year, a winter with data gaps, the oldest winter and the one in progress |
| Real outputs are overwritten during testing | Render to a temporary folder with `--output-dir` |
| Rendering itself varies between runs | Render the baseline twice first and confirm the two sets match |
| Month labels shift when removing repeated tick calls (B6) | Do this step on its own and check it separately. If it is not pixel-identical, undo it |
