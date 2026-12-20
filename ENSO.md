# ENSO Tracker

Data source: [NOAA CPC RONI](https://www.cpc.ncep.noaa.gov/data/indices/RONI.ascii.txt), processed and classified into [ENSO Seasons](https://enso.meteos.in/enso-seasons.json).

## Codes

- WE = Weak El Niño
- ME = Moderate El Niño
- SE = Strong El Niño
- VSE= Very Strong El Niño

- WL = Weak La Niña
- ML = Moderate La Niña
- SL = Strong La Niña

## Fetcher

1. fetch `https://enso.meteos.in/enso-seasons.json`
2. check it is JSON with a non-empty `seasons` object, otherwise print why, leave the existing file unchanged and exit normally (so `just run-data` still processes the data)
3. save it unchanged

### Output

Seasons are keyed `YYYY-YY`. `type` and `strength` are `null` for neutral seasons. `values` holds the 3-month RONI values (`null` where not yet available). A season still in progress has `provisional: true` and a `projected` class; `ProcessData.py` uses the projected class for it.

```json
{
  "meta": { "generated": "2026-12-19T21:26:03-08:00" },
  "seasons": {
    "1950-51": { "type": null, "strength": null, "code": null, "values": { "JJA": -0.38, "...": "...", "MJJ": 0.69 } },
    "2026-27": {
      "type": "El Niño", "strength": "Strong", "code": "SE",
      "projected": { "strength": "Very Strong", "code": "VSE" },
      "provisional": true,
      "values": { "JJA": 1.36, "...": "...", "MJJ": null }
    }
  }
}
```

---

## Development

A simple Python script at `./scripts/Fetch_ENSO/FetchENSO.py`, saves the ENSO Seasons JSON to `./outputs/enso/enso-seasons.json`

Run it with:
```sh
just fetch-enso
```

---

# Other Sources
- https://psl.noaa.gov/data/timeseries/month/data/roni.csv
- https://www.cpc.ncep.noaa.gov/data/indices/RONI.ascii.txt

- https://psl.noaa.gov/enso/dashboard.lanina.html
- https://www.cpc.ncep.noaa.gov/products/analysis_monitoring/enso/roni/#latest-data
