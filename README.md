![Sukayu Onsen](./assets/Sukayu-Photo.jpeg)

# Sukayu Seasonal Weather Observations Analysis

This project analyses various databases of historical weather observation data from the [JMA (Japan Meteorological Agency)](https://www.jma.go.jp/jma/indexe.html) station at [Sukayu Onsen, Aomori, Japan](https://www.jma.go.jp/bosai/amedas/#area_type=offices&area_code=020000&amdno=31482&format=table1h&lang=en&elems=53600).

As one of the oldest official weather stations in Japan, and also at the foot of the Hakkōda Mountains, known to be one of the *snowiest places in the country*, we hope to glean some trends in the **effects of climate change on the area's winter mountain sport seasons**.

---

# What are some of the data in<br>”[Sukayu Winters Data](./outputs/derived/Sukayu-Winters-Data.json)"

## "Scandi Seasons"

What we call "Scandi Seasons" here is inspired by a method used in Scandinavia to identify when the seasons started from a meteorological point of view (instead of astrological).

We can think of them as “meteorological seasons”, with parameters (*number of days to account for, and temperature thresholds*) adjusted for the particular setting.

We calculate 2 versions, one based on the daily mean temperature for 7 days, so:

- The First Day of Autumn is the first day that **the daily mean temperature remained below 10 °C for 7 consecutive days**.
- The First Day of Winter is the first day that **the daily mean temperature remained below  0 °C for 7 consecutive days**.
- The First Day of Spring is the first day that **the daily mean temperature remained above  0 °C for 7 consecutive days**.
- The First Day of Summer is the first day that **the daily mean temperature remained above 10 °C for 7 consecutive days**.

… and the other based on the average daily mean temperature across 7 days, so:

- The First Day of Autumn is the first day that **the average of following 7 days' daily mean temperature remained below 10 °C**.
- The First Day of Winter is the first day that **the average of following 7 days' daily mean temperature remained below  0 °C**.
- The First Day of Spring is the first day that **the average of following 7 days' daily mean temperature remained above  0 °C**.
- The First Day of Summer is the first day that **the average of following 7 days' daily mean temperature remained above 10 °C**.

## Snowfalls

- First and last snowfalls are simply the first time in the last quarter of a year, and the last day in the first quarter of the following year, when a snowfall greater than 0 cm was reported.

- “First and Last of Substance” are similar to the "Scandi Seasons", where we look for the **first and last time 3 days in a row of at least 5.0 cm snowfall** were recorded that season.

- “Season Total” is the sum of the seasons’ daily reported snowfall. (*Note that this is different from snow depth. Snow compacts and melts, after all.*)

- “Days over N” gives a count of how many days (each) had snowfall reported over increments of 10 cm thresholds.


## Snow depths

- “Maximum depth” is the maximum reported snow depth that season.

- Dates of each instance when the snow depth was first reported to surpass multiples of 100 cm depths.

- “Fin” is date of the sad day after the last reported snow depth of the season. 


## Temps

We find or calculate the seasonal minima, maxima and averages (means) of the reported daily average, low and high temperatures, as well as the daily amplitude between low and high temperature (*which we calculate ourselves*).


## Winds
We find or calculate the seasonal minima, maxima and averages (means) of the daily amplitude between the average and gusting wind speeds (*which we calculate ourselves*).


---

# Some things to notice

- In local media, the first snowfall visible on the mountains is often reported (*and we include similar “first reported snowfall” in our analysis*). However, the “**first snowfall of substance**”—which we define for our purposes as “the first time in a season when it snows at least 5 cm, at least 3 days in a row”—is much more significant and indicative of the start (*and end, in reverse*) of a snow season.


---

# How to install & run

This Python project has been set up to run using the "[uv](https://github.com/astral-sh/uv)" package and project manager.
[Install](https://docs.astral.sh/uv/getting-started/installation/) that first, if you haven't already.

Uv handles all the requirements and virtual environemnt stuff, as well as providing a "front end" to Python itself.


## Usage

Install project requirements:
```
uv sync
```

The scripts are run with [just](https://github.com/casey/just). Install it first. Run `just --list` to see all recipes.

1. To fetch the ENSO data and process the source database into the extended data set we work with:
```sh
just run-data
```
This runs two steps, which can also be run on their own:
- `just fetch-enso` fetches the El Niño / La Niña type of each season from [ENSO Seasons](https://enso.meteos.in/enso-seasons.json) into `outputs/enso/enso-seasons.json` (see [ENSO.md](./ENSO.md)). If the site can't be reached, the saved file is kept.
- `just process-data` builds the extended database and writes the derived data.

2. To generate all plots and videos:
```sh
just plot-all
```

To see all Plotting flags:
```sh
uv run scripts/Plot_Graph/PlotGraph.py --help
```

## Configuration

The scripts need `scripts/config.toml`, which sets every data folder and file name. Set it up before the first run:

1. Copy the sample: `cp scripts/config.toml.sample scripts/config.toml`
2. Set `data_root_path` to the folder that holds the database and output folders. Use an absolute path, or `"."` for the project folder.
3. Check the other keys. Every key must be set.
4. Put the source database at `<data_root_path>/<database_dir>/<database_src_file>`. The output folders are created on the first run.

`scripts/config.toml` is ignored by git, so each machine keeps its own.

## Troubleshooting

**After moving the project folder**, the `.venv` keeps the old path and `uv` warns that `VIRTUAL_ENV` does not match. A virtual environment cannot be moved. To fix:
1. Open a new terminal (or run `unset VIRTUAL_ENV`).
2. In the project folder, run `rm -rf .venv && uv sync`.