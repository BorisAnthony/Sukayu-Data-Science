# TODOs: ENSO Source Switch to meteos JSON

> Generated: 2026-12-20

## Phase 1 — Scraper

- [ ] In `ScrapeENSO.py`, set `URL = "https://enso.meteos.in/enso-seasons.json"`.
- [ ] Remove `RowParser`, `HTMLParser` / `re` imports, `STRENGTHS`, `TYPES`, `parse_code()`, the custom `User-Agent` and its `ponytail:` comment.
- [ ] Read the response bytes; raise `RuntimeError` (file left unchanged) if not JSON, no `seasons` key, or `seasons` empty.
- [ ] Write the bytes unchanged with the existing `.tmp` + `os.replace` write.

## Phase 2 — Consumers

- [ ] `ProcessData.py:83`: load `json.load(file)['seasons']`.
- [ ] `ProcessData.py:338`: default dict uses `type`; apply `projected` over top-level fields when `provisional` is true.
- [ ] `PlotGraph.py:199,201,336,1091`: `phase` → `type`, `enso_phase` → `enso_type`.

## Phase 3 — Verify

- [ ] Run `uv run scripts/Scrape_ENSO/ScrapeENSO.py`; confirm "Wrote 78 seasons" and the file matches the source.
- [ ] Run `scripts/RunPipeline.py` and PlotGraph; confirm no errors.
- [ ] Spot-check charts: 1991-92 → Strong El Niño, 2014-15 → ENSO Neutral, 2026-27 → Very Strong El Niño.

## Phase 4 — Docs

- [ ] `ENSO.md`: replace the ggweather credit with "Data source: [NOAA CPC RONI](https://www.cpc.ncep.noaa.gov/data/indices/RONI.ascii.txt), processed and classified into [ENSO Seasons](https://enso.meteos.in/enso-seasons.json)"; show the new JSON shape; drop the HTML pseudo code.
- [ ] `README.md:101`: update the source name and link.

## Deferred / Out of Scope

- Showing a "provisional" marker on chart labels.
- Using `values` (monthly index) in any chart.
- Using `meta.generated` anywhere.
