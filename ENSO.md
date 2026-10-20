# ENSO Tracker

Based on https://ggweather.com/enso/roni.htm
Copyright © 2026, Golden Gate Weather Services. 

## Codes

- WE = Weak El Niño
- ME = Moderate El Niño
- SE = Strong El Niño
- VSE= Very Strong El Niño

- WL = Weak La Niña
- ML = Moderate La Niña
- SL = Strong La Niña

### Code Parsing

Last character: 
- E = El Niño
- L = La Niña

Preceeding characters:
- W = Weak
- M = Moderate
- S = Strong
- VS= Very Strong

For each CodeString, 
- extract & interpret last character
- interpret remaining character(s)

## Scraper Pseudo code

1. fetch URI (with a browser `User-Agent`, the site rejects the default Python one with a 406): 
    `https://ggweather.com/enso/roni.htm`
2. loop over every `<tr>` on the page
3. extract text value of second `<td>` (this is the "Season")
    a) if it is not `YYYY-YYYY`, skip this loop iteration (this skips header and summary rows)
    b) shorten to `YYYY-YY` (e.g. `1951-1952` → `1951-52`) and use it as the key
4. extract text value of first `<td>` (this is the "Code")
    a) if == `&nbsp;` (neutral season), set `code`, `strength` and `phase` to `null`
    b) otherwise save value to `code` key
    c) parse value according to above "Code Parsing" and store results to `strength` and `phase` keys

### Output

```json
{
  "1950-51": { "code": null, "strength": null, "phase": null },
  "1951-52": { "code": "WE", "strength": "Weak", "phase": "El Niño" }
}
```

---

## Development

A simple Python script at `./scripts/Scrape_ENSO/ScrapeENSO.py`, outputs a JSON object keyed by season to `./outputs/enso-seasons.json`

Run it with:
```sh
uv run scripts/Scrape_ENSO/ScrapeENSO.py
```

---

# Other Sources
- https://psl.noaa.gov/data/timeseries/month/data/roni.csv
- https://www.cpc.ncep.noaa.gov/data/indices/RONI.ascii.txt

- https://psl.noaa.gov/enso/dashboard.lanina.html
- https://www.cpc.ncep.noaa.gov/products/analysis_monitoring/enso/roni/#latest-data
