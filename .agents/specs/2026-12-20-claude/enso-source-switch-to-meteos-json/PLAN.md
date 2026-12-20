# Plan: ENSO Source Switch to meteos JSON

## Approach

`ScrapeENSO.py` downloads `https://enso.meteos.in/enso-seasons.json` and stores it unchanged as `outputs/enso-seasons.json`. The consumers (`ProcessData.py`, `PlotGraph.py`) are updated to read the new shape: seasons under a `seasons` key, and `type` instead of `phase`.

## Design Decisions

- **Store the source as-is.** No renaming, no reshaping. The output file is a byte-for-byte copy of the source, so `meta`, `values`, `provisional` and `projected` are all kept.
- **Consumers adopt `type`.** `phase` is replaced by `type` in `ProcessData.py` and `PlotGraph.py`. The `ProcessData` CSV column becomes `enso_type` instead of `enso_phase`.
- **Provisional seasons show the projected class.** Done in `ProcessData.py` when it builds each season's `enso` dict: if `provisional` is true and `projected` exists, its `strength`/`code` override the top-level ones. The stored file keeps both.
- **Minimal validation in the scraper.** Check the response is JSON with a non-empty `seasons` object before writing; otherwise raise `RuntimeError` and leave the old file unchanged. Code parsing (`STRENGTHS`, `TYPES`, `parse_code()`) is removed: the source already gives `type` and `strength`. An unknown strength or type would now fail in `PlotGraph` (`i10n` key lookup) instead of in the scraper.
- **Drop the custom `User-Agent`.** The new host accepts the Python default.
- **Accept the new classifications** for the 9 seasons that differ from ggweather.

## Architecture / Structure

### `scripts/Scrape_ENSO/ScrapeENSO.py`

- `URL` → `https://enso.meteos.in/enso-seasons.json`
- Delete: `RowParser`, `HTMLParser` / `re` imports, `STRENGTHS`, `TYPES`, `parse_code()`, the custom `User-Agent` and its `ponytail:` comment.
- Keep: the network-error `RuntimeError`, the atomic `.tmp` + `os.replace` write.
- Sketch:

  ```python
  try:
      with urllib.request.urlopen(URL, timeout=30) as response:
          body = response.read()
  except (urllib.error.URLError, TimeoutError) as e:
      raise RuntimeError(f"ENSO - Site not reachable: ...") from e

  try:
      seasons = json.loads(body)["seasons"]
  except (json.JSONDecodeError, KeyError, TypeError) as e:
      raise RuntimeError(f"ENSO - Unexpected response from {URL} ...") from e
  if not seasons:
      raise RuntimeError(f"ENSO - No seasons in {URL} ...")

  # write body bytes to OUTPUT_PATH + ".tmp", then os.replace
  print(f"Wrote {len(seasons)} seasons to {OUTPUT_PATH}")
  ```

### `scripts/Process_Data/ProcessData.py`

- `:83` → `enso_seasons = json.load(file)['seasons']`
- `:338` → default becomes `{'code': None, 'strength': None, 'type': None}`; apply the projected override for provisional seasons, e.g.:

  ```python
  enso = enso_seasons.get(season_label, {'code': None, 'strength': None, 'type': None})
  if enso.get('provisional') and enso.get('projected'):
      enso = {**enso, **enso['projected']}
  ```

### `scripts/Plot_Graph/PlotGraph.py`

- `:199`, `:201` (`enso_label`), `:336`, `:1091`: `phase` → `type`, `row['enso_phase']` → `row['enso_type']`.

### Docs

- `ENSO.md`: new source, remove the HTML pseudo code and code parsing as scraper steps, show the new JSON shape.
- `README.md:101`: update the source name and link.

## Side Effects

`dict_flatten` (`scripts/utilities/utils.py:221`) turns the extra fields into new CSV columns: `enso_values_JJA` … `enso_values_MJJ`, `enso_provisional`, `enso_projected_strength`, `enso_projected_code`. Nothing reads them. Harmless.

## Risk & Mitigation

- **Source changes shape.** → Scraper raises before writing; old output stays.
- **New strength/type value appears.** → `PlotGraph` raises a `KeyError` on the `i10n` lookup. Acceptable; add the label to `i10n.py` when it happens.
- **Old-format `outputs/enso-seasons.json` read by new `ProcessData`.** → `KeyError: 'seasons'`. Run the scraper before `ProcessData` (the pipeline already does).
- **9 seasons change class.** → Accepted. Spot-check one changed chart.
