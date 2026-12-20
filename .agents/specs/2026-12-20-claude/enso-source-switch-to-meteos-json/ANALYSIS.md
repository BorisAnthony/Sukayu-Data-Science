# Analysis: ENSO Source Switch to meteos JSON

## Context

`scripts/Scrape_ENSO/ScrapeENSO.py` scrapes the HTML table at `https://ggweather.com/enso/roni.htm` to get the El Niño / La Niña classification of each winter season. A new source, `https://enso.meteos.in/enso-seasons.json`, publishes the same data as JSON, in nearly the shape we already produce. Switching removes the HTML parsing.

## Current State

- **Scraper** (`scripts/Scrape_ENSO/ScrapeENSO.py`):
  - Fetches the HTML with a browser `User-Agent` (ggweather returns 406 for the Python default).
  - `RowParser` (an `HTMLParser` subclass) collects `<td>` text per `<tr>`.
  - Keeps rows whose 2nd cell matches `YYYY-YYYY`, shortens it to `YYYY-YY`.
  - `parse_code()` turns a code (`WE`, `VSE`, `ML`…) into `strength` + `phase`, and raises on an unknown code.
  - Writes `outputs/enso-seasons.json` atomically (`.tmp` + `os.replace`). On any failure it raises `RuntimeError` and leaves the old file unchanged.
- **Output** (`outputs/enso-seasons.json`): flat object keyed by season, 78 seasons (`1949-50` to `2026-27`):
  ```json
  { "1951-52": { "code": "WE", "strength": "Weak", "phase": "El Niño" } }
  ```
- **Consumers**:
  - `scripts/Process_Data/ProcessData.py:82` loads the file; `:338` stores `enso_seasons.get(season_label, {...})` as each season's `enso` dict.
  - `scripts/utilities/utils.py:221` `dict_flatten` flattens nested dicts into `enso_<key>` CSV columns.
  - `scripts/Plot_Graph/PlotGraph.py:334` reads `enso_strength` and `enso_phase`; `:198` `enso_label()` and `:1091` colour lookup use `phase`.
- **Pipeline**: `scripts/RunPipeline.py` calls `ScrapeENSO.scrape_enso()`.
- **Docs**: `ENSO.md` (codes, scraper pseudo code, output shape) and `README.md:101` reference ggweather.

## Problem Statement

HTML scraping is fragile (layout changes, user-agent blocking). The new JSON source gives the same classification directly, plus extra data (monthly index values, provisional/projected status).

## Constraints

- Output file path stays `outputs/enso-seasons.json`.
- The file is stored exactly as the source serves it (user decision). Consumers (`ProcessData.py`, `PlotGraph.py`) adapt to the new shape.
- Failure behaviour stays: raise `RuntimeError`, leave the existing output file unchanged.
- No new dependencies (stdlib `urllib` + `json`).

## Findings

### New source structure (fetched 2026-12-20)

```json
{
  "meta": { "generated": "2026-12-19T21:26:03-08:00" },
  "seasons": {
    "1951-52": {
      "type": "El Niño", "strength": "Weak", "code": "WE",
      "values": { "JJA": 0.79, "JAS": 0.97, ..., "MJJ": -0.45 }
    },
    "2026-27": {
      "type": "El Niño", "strength": "Strong", "code": "SE",
      "projected": { "strength": "Very Strong", "code": "VSE" },
      "provisional": true,
      "values": { "JJA": 1.36, "JAS": 1.69, "ASO": 2.01, "SON": 2.15, "OND": null, ... }
    }
  }
}
```

- Season keys already use `YYYY-YY`. Same 78 seasons, `1949-50` to `2026-27`.
- `type` = our `phase`. Values: `El Niño`, `La Niña`, `null`.
- `strength`: `Weak`, `Moderate`, `Strong`, `Very Strong`, `null`.
- `code`: `WE`, `ME`, `SE`, `VSE`, `WL`, `ML`, `SL`, `null`. All parse with the existing `parse_code()`.
- `values`: 12 overlapping 3-month index values (`JJA`…`MJJ`), `null` where not yet available.
- `provisional` / `projected`: only on `2026-27` today.
- Served as `application/json`; accepts the default Python user agent (HTTP 200).

### Classification differences vs. ggweather

9 seasons differ. User accepted the new source as the truth.

| Season  | Old (ggweather) | New (meteos) |
|---------|-----------------|--------------|
| 1949-50 | ML  | WL      |
| 1958-59 | WE  | neutral |
| 1969-70 | WE  | neutral |
| 1974-75 | WL  | neutral |
| 1975-76 | SL  | ML      |
| 1977-78 | ME  | WE      |
| 1979-80 | WE  | neutral |
| 1991-92 | VSE | SE      |
| 2014-15 | WE  | neutral |

Charts for these seasons will change label and colour.

### Side effect of keeping extra fields

`dict_flatten` will turn the extra fields into new CSV columns: `enso_values_JJA` … `enso_values_MJJ`, `enso_provisional`, `enso_projected_strength`, `enso_projected_code`. Seasons without `projected`/`provisional` get empty cells. Nothing reads these columns today.

### Attribution

Per the source site: data from [NOAA CPC RONI](https://www.cpc.ncep.noaa.gov/data/indices/RONI.ascii.txt), processed and classified into [ENSO Seasons](https://enso.meteos.in/enso-seasons.json). `ENSO.md` replaces the Golden Gate Weather Services credit with this.

## Open Questions

- None.
