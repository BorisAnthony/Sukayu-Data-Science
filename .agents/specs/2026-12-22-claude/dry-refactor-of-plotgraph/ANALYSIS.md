# Analysis: DRY refactor of PlotGraph.py

## Context

Changing the chart font meant editing the same settings in two places. That raised the wider question: what else in `scripts/Plot_Graph/PlotGraph.py` is written more than once?

This spec covers that file. The other scripts were read too; their repeats are listed at the end but are out of scope.

Line numbers refer to the file as of 2026-12-22 (1356 lines).

## Current State

The script draws three charts for each winter and language:

| Chart | Drawn by |
|---|---|
| `full` | `plot_snow_chart(temps=True)` |
| `no_temps` | `plot_snow_chart(temps=False)` |
| `seasons_only` | `plot_seasons_only()` |

`full` and `no_temps` already share one function, with their differences held in `LAYOUTS`. `plot_seasons_only()` (line 376) is separate and carries its own copy of the setup and of the seasons band.

## Problem Statement

The font settings are repeated because `plot_seasons_only()` and `plot_snow_chart()` each do their own setup. Nothing in matplotlib requires this.

A change made in one copy and missed in another produces charts that disagree. This has already happened twice (see "Copies that have drifted apart").

## Constraints

- **Charts must not change.** Every PNG must be pixel-identical before and after.
- Command-line options, output paths and file names stay the same.
- Font family and size must stay adjustable per language: very few fonts cover both Japanese and Latin text.
- No new dependencies and no new files. Helpers go in `PlotGraph.py`, next to the existing ones.
- Follow the existing style: `UPPER_CASE` constants at the top, small `draw_*` helpers.

## Findings

### A. Repeated between the two chart functions

| # | What | Where |
|---|---|---|
| A1 | Font family and size | 389-390, 699-700 |
| A2 | Width (1525), DPI (100), pixel-to-inch conversion, figure creation | 393-405, 708-717 |
| A3 | Seasons band: date parsing, summer bar, other seasons, labels, top line | 430-485, 742-795 |
| A4 | Jan 1st mark across the band | 488 on, 1062 on |

A3 is the largest repeat. Within each copy, the summer label is also a second copy of the code that labels the other seasons.

### B. Repeated inside the snow chart

| # | What | Where |
|---|---|---|
| B1 | Four snowfall markers: same line, date and caption, with different date, colour, depth and alignment | 940-998 |
| B2 | "Bold date with a small caption" text pair: season labels, B1 markers, snow depth 0, max depth, off-chart label | 450-481, 559-590, 761-792, 940-1020 |
| B3 | Snow depth block borders: three near-identical `ax.plot` calls | 606-619 |
| B4 | Temperature reference lines: three `axhline` calls that differ only in Y | 865-867 |
| B5 | Warm and cold temperature segments: two loops that differ only in colour | just above 865 |
| B6 | Month tick positions set more than once; later calls replace earlier ones | "Set up grid" and "X Axis Spine & Ticks" sections |

### C. Repeated in loading and saving

| # | What | Where |
|---|---|---|
| C1 | Draw, save, close and print block, once per chart type | 1171-1220 |
| C2 | Output folders created in the main script and again before each save | main script, C1 |
| C3 | `set_language()` is an exact copy of the one in `utilities/i10n.py` | 235 |
| C4 | `datetime.strptime(..., '%Y-%m-%d')` | 433, 599, 600, 745, 941, 955, 969, 985, 1002 |
| C5 | `load_winter_data()` returns values no chart uses: `max_depth`, `depths['max']`, `depths['first']`, `depths['last']`, `snowfalls['days_over']`. The first/last dates also repeat `milestones` | 243 on |

### D. Dead code that duplicates live code

- D1: commented-out `create_video_from_pngs_x`, an older version of the video function.
- D2: commented-out "DEPRECATED" depth label block.
- D3: top-level `TEMP_MAX`, `TEMP_MIN`, `TEMP_RANGE` (40-42), never used because of the local values described below.
- D4: smaller leftovers: commented-out debug prints, the old `base_zorder` and `depths` lines, and `SEASON_BLOCK_HEIGHT`.

### Copies that have drifted apart

1. **Temperature range.** The constants at the top say -15 to 15 °C. The chart uses its own -20 to 20 °C (804-806). Editing the top values does nothing.
2. **Line along the top of the seasons band.** It is three times thicker in `seasons_only` than in the other charts. The existing TODO at line 91 describes this.

### Looks repeated, but should stay

- **Colours with the same hex value** (such as `#999999` for the month axis and for the attribution). They match by coincidence and may need to change separately.
- **`LAYOUTS` values.** These are real differences between charts.
- **The two `ffmpeg` commands.** They share a few flags but do different jobs.

## Open Questions

- **Seasons band top line:** which thickness is right? The refactor keeps both as they are. Unifying them would visibly change at least one chart, so it is a separate decision.
