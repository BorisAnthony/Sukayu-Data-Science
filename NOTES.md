# Notes

## Summer temps are rising

In the process of findings the "scandi start of summer", it was revealed that
before 2008, it was very rare to find a series of 7 days where the temperature 
was consistently and/or averaged out, to above 10°C.

## Running on a shared VPS

Measured 2026-12-20 (pandas 3.1.2, on a Mac): `RunPipeline.py` peaks at about 133 MB
RAM, runs in about 7 seconds and uses about 0.8 of one CPU core. `PlotGraph.py` is
separate, heavier, and not yet measured.

The job is small, so no code optimization is needed. Run it at low priority:

```
nice -n 19 ionice -c 3 uv run scripts/RunPipeline.py
```

`ionice` matters because the SQLite `VACUUM` steps rewrite the whole database file.

Only if the host enforces limits (Linux with systemd):

```
systemd-run --user --scope -p CPUQuota=50% -p MemoryMax=300M uv run scripts/RunPipeline.py
```

With cron, run it at a quiet hour and put `nice`/`ionice` in the crontab line.
To measure on Linux, use `/usr/bin/time -v` (max RAM is reported in KB there; macOS `-l` reports bytes).

To do: measure `PlotGraph.py` if it will run on the server.
