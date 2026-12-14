"""Cache builder for usgs_maps.

Builds the USGS NWIS station/series catalog (filtered by state code(s) and/or
a lat/lon bounding box) and optionally pre-downloads time series for every
catalog row into the local Parquet cache.

Configuration can be supplied either as keyword arguments or via a YAML/JSON
config file (see :func:`load_build_config`).  Example YAML::

    states: [ca, nv]
    bbox: "-122.5,37.5,-121.0,38.5"   # optional; post-filters when states set
    param_cds: ["00060", "00065"]
    site_types: ST                     # optional site type code filter
    start: "2020-01-01"                # optional; for series pre-download
    end: "2024-12-31"
    download: true                     # download series, not just the catalog
    refetch: 90D                       # optional; re-fetch cache newer than 90 days (or a date, or "all")                     # download series, not just the catalog
"""

from __future__ import annotations

import json
import logging
import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import pandas as pd
import tqdm

from . import build_job, usgs

logger = logging.getLogger(__name__)


def load_build_config(config_path: str) -> dict:
    """Load a YAML or JSON cache-build config file into a dict."""
    with open(config_path, "r", encoding="utf-8") as fh:
        text = fh.read()
    if config_path.lower().endswith((".yml", ".yaml")):
        import yaml

        return yaml.safe_load(text) or {}
    return json.loads(text)


CATALOG_REFRESH_INTERVAL = 7 * 24 * 60 * 60

#: The scheduled job's replica timeout is 8 hours; stop starting new work before that.
DEFAULT_MAX_RUNTIME_HOURS = 7
#: Rate-limited (HTTP 429) requests are retried this often, waiting at most this
#: many seconds each time, before the series is reported as failed.
BUILD_RATE_LIMIT_RETRIES = 6
BUILD_RATE_LIMIT_MAX_WAIT = 900


def build_catalog(
    reader,
    state_cds=None,
    bbox=None,
    param_cds=None,
    site_types=None,
    force_refresh=False,
):
    """Build the catalog, falling back to the last good saved catalog."""
    logger.info(
        "build_catalog: states=%s bbox=%s params=%s",
        state_cds, bbox, param_cds or usgs.DEFAULT_PARAM_CDS,
    )
    catalog_path = reader.catalog_csv_path()
    if (
        not force_refresh
        and os.path.exists(catalog_path)
        and time.time() - os.path.getmtime(catalog_path)
        <= CATALOG_REFRESH_INTERVAL
    ):
        catalog = reader.read_saved_stations_info()
        if len(catalog):
            logger.info(
                "Catalog is current; using %d saved rows from %s",
                len(catalog),
                catalog_path,
            )
            return catalog
    try:
        return reader.save_all_stations_info(
            state_cds=state_cds,
            bbox=bbox,
            param_cds=param_cds,
            site_types=site_types,
        )
    except RuntimeError as exc:
        try:
            catalog = reader.read_saved_stations_info()
        except Exception:
            raise exc
        if len(catalog) == 0:
            raise exc
        logger.warning(
            "Catalog refresh failed; using %d rows from %s: %s",
            len(catalog),
            reader.catalog_csv_path(),
            exc,
        )
        return catalog


def _cache_mtime(reader, row):
    """Modification time of the series' cache file (0 when absent or unknown)."""
    try:
        return os.path.getmtime(
            reader.build_db_path(
                str(row["site_no"]), str(row["param_cd"]), str(row["duration_code"])
            )
        )
    except (AttributeError, OSError):
        return 0.0


def _make_budget(max_requests_per_hour, max_runtime_hours):
    """A request budget whose deadline is ``max_runtime_hours`` from now (``None``: no limit)."""
    return usgs.RequestBudget(
        max_requests_per_hour or usgs.DEFAULT_MAX_REQUESTS_PER_HOUR,
        deadline=(
            None if not max_runtime_hours
            else time.monotonic() + max_runtime_hours * 3600
        ),
    )


def download_all_series(
    reader,
    catalog,
    start=None,
    end=None,
    heartbeat=None,
    refetch=None,
    max_requests_per_hour=None,
    max_runtime_hours=DEFAULT_MAX_RUNTIME_HOURS,
    request_budget=None,
):
    """Download every catalog series into the Parquet cache (gap-filling).

    Cached provisional data is always re-fetched so USGS revisions and approvals
    reach the cache.  *refetch* (see :func:`usgs.resolve_refetch`) additionally
    invalidates part of every cached series: a duration (``"90D"``), a start date,
    or ``"all"``.

    The work is spread to stay under the API rate limit: every HTTP request is
    counted, new work waits while the last hour holds *max_requests_per_hour*
    (default :data:`usgs.DEFAULT_MAX_REQUESTS_PER_HOUR`), 429 responses are waited
    out and retried, and series are processed least recently updated first.  After
    *max_runtime_hours* the remaining series are *deferred* -- left as they are, to
    be picked up first by the next run.  A series whose API requests fail keeps its
    cached data and counts as failed.  Pass *request_budget* to share a budget
    (and its deadline) with earlier steps of the same build.

    Returns ``{"ok", "failed", "failed_items", "deferred"}``; *heartbeat* (if given)
    is called after each series so a build lock stays fresh.
    """
    usgs.resolve_refetch(refetch)  # fail on a bad value before touching any series
    if end is None:
        end = pd.Timestamp.now().strftime("%Y-%m-%d")
    if start is None:
        # Default to two years of history when not specified.
        start = (pd.Timestamp(end) - pd.DateOffset(years=2)).strftime("%Y-%m-%d")

    budget = request_budget or _make_budget(max_requests_per_hour, max_runtime_hours)
    reader.request_budget = budget
    reader.rate_limit_retries = BUILD_RATE_LIMIT_RETRIES
    reader.rate_limit_max_wait = BUILD_RATE_LIMIT_MAX_WAIT

    def _download(row):
        name = f"{row.get('site_no')}/{row.get('param_cd')}/{row.get('duration_code')}"
        try:
            reader.read_station_data(
                str(row["site_no"]),
                str(row["param_cd"]),
                str(row["duration_code"]),
                start,
                end,
                refetch=refetch,
                refresh_provisional=True,
                raise_on_error=True,
            )
            return "ok", name
        except usgs.BudgetExhausted:
            return "deferred", name
        except Exception as exc:
            logger.warning("download failed for %s: %s", name, exc)
            return "failed", name

    n_ok = n_fail = n_deferred = 0
    failed_items = []
    max_workers = 4
    rows = [row for _, row in catalog.iterrows()]
    rows.sort(key=lambda row: _cache_mtime(reader, row))  # stalest first (stable)
    with usgs.count_http_requests(budget), ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = [executor.submit(_download, row) for row in rows]
        progress = tqdm.tqdm(
            as_completed(futures),
            total=len(futures),
            desc="usgs",
            mininterval=30,
        )
        for future in progress:
            try:
                outcome, name = future.result()
            except Exception as exc:
                outcome, name = "failed", None
                logger.warning("download worker failed unexpectedly: %s", exc)
            if outcome == "ok":
                n_ok += 1
            elif outcome == "deferred":
                n_deferred += 1
            else:
                n_fail += 1
                if name:
                    failed_items.append(name)
            if heartbeat:
                heartbeat()
    logger.info(
        "download_all_series: %d ok, %d failed, %d deferred to the next run",
        n_ok, n_fail, n_deferred,
    )
    return {
        "ok": n_ok,
        "failed": n_fail,
        "failed_items": failed_items,
        "deferred": n_deferred,
    }


def run_build(
    dbase_dir="usgs_db",
    state_cds=None,
    bbox=None,
    param_cds=None,
    site_types=None,
    start=None,
    end=None,
    download=True,
    config=None,
    refetch=None,
    max_requests_per_hour=None,
    max_runtime_hours=None,
):
    """Top-level cache build: catalog (+ optional series download).

    Parameters mirror the CLI flags; ``config`` (a path) overrides defaults and
    is itself overridden by any explicitly-passed keyword arguments.
    ``refetch`` invalidates cached series data newer than a duration/date, or
    all of it; ``max_requests_per_hour`` and ``max_runtime_hours`` pace the download
    (see :func:`download_all_series`).
    """
    cfg = {}
    if config:
        cfg = load_build_config(config)

    state_cds = state_cds if state_cds else cfg.get("states") or cfg.get("state_cds")
    bbox = bbox if bbox else cfg.get("bbox")
    param_cds = param_cds if param_cds else cfg.get("param_cds")
    site_types = site_types if site_types else cfg.get("site_types")
    start = start if start else cfg.get("start")
    end = end if end else cfg.get("end")
    refetch = refetch if refetch else cfg.get("refetch")
    max_requests_per_hour = max_requests_per_hour or cfg.get("max_requests_per_hour")
    max_runtime_hours = (
        max_runtime_hours or cfg.get("max_runtime_hours") or DEFAULT_MAX_RUNTIME_HOURS
    )
    if config and "download" in cfg and download is True:
        download = bool(cfg.get("download"))

    if not state_cds and not bbox:
        raise ValueError("Cache build requires at least one of --state or --bbox")

    reader = usgs.Reader(dbase_dir=dbase_dir)
    built = {}

    def build(heartbeat):
        # One budget for the whole build, so the catalog refresh's requests (hundreds
        # for a state) count against the hourly limit before the series download starts.
        budget = _make_budget(max_requests_per_hour, max_runtime_hours)
        with usgs.count_http_requests(budget):
            built["catalog"] = build_catalog(reader, state_cds, bbox, param_cds, site_types)
        heartbeat()
        if not download:
            return {}
        return download_all_series(
            reader,
            built["catalog"],
            start,
            end,
            heartbeat,
            refetch=refetch,
            request_budget=budget,
        )

    build_job.run_locked_build(dbase_dir, build, name="usgs")
    return built["catalog"]
