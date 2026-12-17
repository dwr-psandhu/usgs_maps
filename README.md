# usgs_maps

Interactive maps and dashboards for **USGS water data**, built on the reusable
[`dvue`](https://github.com/CADWRDeltaModeling/dvue) Panel + HoloViews + GeoViews
framework.

`usgs_maps` is a sibling of
[`cdec_maps`](https://github.com/dwr-psandhu/cdec-maps): it caches a station
catalog derived from the USGS **Water Data API**
([api.waterdata.usgs.gov](https://api.waterdata.usgs.gov/), `combined-metadata`
collection) and serves time series from its **continuous** (instantaneous, IV)
and **daily** (DV) collections, with a local Parquet cache and gap-fill-on-read.
It uses the `dataretrieval.waterdata` module; the legacy NWIS `waterservices`
endpoints (`dataretrieval.nwis`) are retired and no longer used.

Set the `API_USGS_PAT` environment variable to a
[Water Data API key](https://api.waterdata.usgs.gov/signup/) to raise the
request rate limit (optional).

## Features

- Catalog builder filtered by **state code(s)** and/or a **lat/lon bounding box**
- Interactive map + filterable catalog table + time-series plots
- Instantaneous (IV, ~15-min) and Daily (DV) values
- Local Parquet cache (`usgs_db/`) with gap-fill-on-read
- Optional cosine-Lanczos tidal filtering (via `vtools3`)
- dvue plugin registration (`dvue ui usgs:<spec>`)

## Default parameters

| Code  | Name                 | Unit  |
|-------|----------------------|-------|
| 00060 | Discharge            | cfs   |
| 00065 | Gage height          | ft    |
| 00010 | Temperature, water   | deg C |
| 00095 | Specific conductance | uS/cm |
| 00400 | pH                   | std   |
| 63680 | Turbidity            | FNU   |

## Install

```bash
conda env create -f environment.yml --name usgs_maps
conda activate usgs_maps
pip install -e .
```

The `cadwr-dms` conda channel is required for `vtools3` and `dvue`.

## Build the cache

At least one of `--state` or `--bbox` is required.

```bash
# California, default parameters, with series download
usgs_maps build-cache --state ca

# Bounding box, two parameters, catalog only (no download)
usgs_maps build-cache --bbox "-122.5,37.5,-121.0,38.5" \
    --param 00060 --param 00065 --no-download

# From a YAML/JSON config
usgs_maps build-cache --config usgs_cache_config.yml
```

Example `usgs_cache_config.yml`:

```yaml
states: [ca, nv]
bbox: "-122.5,37.5,-121.0,38.5"   # optional; post-filters when states set
param_cds: ["00060", "00065"]
site_types: ST                     # optional site type code filter
start: "2020-01-01"
end: "2024-12-31"
download: true
refetch: 90D                       # optional: see "Provisional data" below
```

## Provisional data

USGS data for recent periods is *provisional* and is revised, then approved, later.
The cache stores `VALUE`, `APPROVAL` (`A` approved / `P` provisional) and
`LAST_MODIFIED` for every sample. Plots draw the provisional part of a series with
alpha 0.45 (legend entry "... (provisional)") and the approved part opaque. Untick
**Distinguish provisional data** in the Plot tab options to get one plain curve per
series instead.

Cached provisional rows are fetched again and replaced so the cache follows USGS
revisions: every `build-cache` run does it, and a read of a cache file older than 12
hours does it too. A cache written before approval was stored is back-filled over its
last 400 days the first time it is refreshed.

`--refetch` (or `refetch:` in the config) invalidates more of the cache for *all*
series, approved or not, and fetches it again:

```bash
usgs_maps build-cache --state ca --refetch 90D          # the last 90 days
usgs_maps build-cache --state ca --refetch 2024-10-01   # from a date on
usgs_maps build-cache --state ca --refetch all          # drop cached series; refetch --start/--end
```

The same is available in code as `Reader.read_station_data(..., refetch=..., refresh_provisional=...)`.

### Staying under the API rate limit

The USGS Water Data API allows 1000 requests per hour per key, fewer than a full
refresh needs, so a build is paced:

- requests are throttled to `--max-requests-per-hour` (default 800, leaving headroom
  for the web app; also `max_requests_per_hour` in the config or the
  `USGS_MAX_REQUESTS_PER_HOUR` environment variable);
- an HTTP 429 is waited out (the API's `Retry-After`, otherwise a backoff) and
  retried, and pauses every worker;
- series are refreshed least recently updated first;
- after `--max-runtime-hours` (default 7, inside the job's 8 h timeout) the remaining
  series are *deferred*: left untouched and picked up first by the next run.

If the API still cannot be reached, the cached data is kept as the best available and
the series is reported as failed (`build_status.json`, `failed_items`), so it is
retried first next time. Interactive reads do the same and do not call the API again
for 10 minutes. A full refresh of a large catalog therefore takes more than one run.

## Run the dashboard

```bash
# Local interactive window
usgs_maps show-all-stations

# Or via Panel
panel serve usgs_maps/usgs_maps_servable.py --show

# Or the server entry-point
python usgsui.py --address 0.0.0.0 --port 80 --no-show
```

## Hosting

Mirrors `cdec_maps`:

- `run_server.sh` — installs the package and starts `usgsui.py` on `0.0.0.0:80`. The web app only serves.
- `run_cache_job.sh` — entry point of the scheduled cache-build job (runs
  `build_usgs_cache.py --state ca` by default and exits non-zero on failure).
  `deploy_cache_job.ps1` creates/updates that Azure Container Apps Job (`-WhatIf` to
  preview, `-StartNow` to run once). Cache writes are atomic, a lock
  (`usgs_db/.build.lock`) prevents overlapping builds, and the last outcome is in
  `usgs_db/build_status.json`.
- `CARTO_API_KEY` — set it in the environment (an App Service application setting
  in production) to a [CARTO basemaps API key](https://carto.com/basemaps/apikey);
  without it the map tiles show CARTO's "API key required" watermark.

## dvue plugin

Once installed, the reader is auto-discovered by `dvue`:

```bash
dvue ui usgs:ca               # scan California
dvue ui usgs:ca,nv            # multiple states
dvue ui usgs:bbox=-122.5,37.5,-121,38.5
```

## CLI

| Command | Description |
|---------|-------------|
| `usgs_maps version` | Print the package version |
| `usgs_maps build-cache` | Build the catalog (+ optional series download) |
| `usgs_maps show-all-stations` | Launch the dashboard |
| `usgs_maps show-all-sensors` | Alias for `show-all-stations` |

## Tests

```bash
pytest -m "not live"   # offline suite (default)
pytest -m live         # network tests against the live Water Data API
```

## Conventions

- `site_no` is always a **string** (preserves leading zeros).
- Continuous (IV) timestamps are tz-aware UTC from the API; they are converted to
  `America/Los_Angeles` and the tz is **dropped** (tz-naive Pacific) to match
  the vtools tidal-filter expectations.
- Where a site has no computed daily values (e.g. tidal sites), the daily series
  is the daily mean of the instantaneous values.
- Catalog geometry is WGS84 (`EPSG:4326`).
- Catalog primary key: `["site_no", "param_cd", "duration_code"]`.
- Reference name format: `f"{site_no}/{param_cd}/{duration_code}"`.

## License

MIT — see [LICENSE](LICENSE).
