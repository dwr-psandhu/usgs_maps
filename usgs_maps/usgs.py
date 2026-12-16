"""USGS Water Data API access layer for usgs_maps.

This module wraps the official `dataretrieval <https://github.com/DOI-USGS/dataretrieval-python>`_
library's ``waterdata`` module (the USGS Water Data APIs,
https://api.waterdata.usgs.gov/, which replace the retired legacy NWIS
``waterservices`` endpoints) to:

* build a **station/series catalog** from the ``combined-metadata`` collection
  (:func:`dataretrieval.waterdata.get_combined_metadata`), optionally filtered
  by one or more state codes and/or a lat/lon bounding box;
* retrieve **Instantaneous Values** (IV, ~15-min, ``get_continuous``) and
  **Daily Values** (DV, ``get_daily``) time series for a single
  site/parameter, with a local Parquet cache and gap-fill-on-read (mirroring
  the ``cdec_maps`` design).

Set the ``API_USGS_PAT`` environment variable to a Water Data API key
(https://api.waterdata.usgs.gov/signup/) to raise the request rate limit.

Conventions
-----------
* ``site_no`` is always kept as a *string* to preserve leading zeros.
* Output time series use a tz-naive ``DatetimeIndex`` in Pacific local time
  (UTC is converted to ``America/Los_Angeles`` then the tz is dropped), to
  match the vtools tidal-filter expectations used downstream.
* Catalog geometry is WGS84 (``EPSG:4326``).
"""

from __future__ import annotations

import collections
import logging
import os
import threading
import time
import warnings
from contextlib import contextmanager
from datetime import timedelta

import param
import pandas as pd

from . import build_job

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)


# ---------------------------------------------------------------------------
# Parameter metadata
# ---------------------------------------------------------------------------

#: Parameter code -> (human-readable name, unit).  Covers the default display
#: set plus a few common extras.  Codes not listed fall back to the bare code.
PARAM_INFO = {
    "00060": ("Discharge", "cfs"),
    "00065": ("Gage height", "ft"),
    "00010": ("Temperature, water", "deg C"),
    "00095": ("Specific conductance", "uS/cm"),
    "00400": ("pH", "std units"),
    "63680": ("Turbidity", "FNU"),
    "00045": ("Precipitation", "in"),
    "00300": ("Dissolved oxygen", "mg/l"),
    "00480": ("Salinity", "ppt"),
    "72019": ("Depth to water level", "ft"),
}

#: Default parameter codes displayed by the dashboard / built into the cache.
DEFAULT_PARAM_CDS = ["00060", "00065", "00010", "00095", "00400", "63680"]

#: The statewide catalog query is large and the service sometimes drops the
#: response; retry before giving up (delay grows by this many seconds per attempt).
CATALOG_QUERY_ATTEMPTS = 3
CATALOG_QUERY_RETRY_DELAY = 30

# ---------------------------------------------------------------------------
# Approval (provisional vs approved) handling
# ---------------------------------------------------------------------------

#: Columns of a cached series.  ``APPROVAL`` is ``"A"`` (approved) or ``"P"``
#: (provisional); ``LAST_MODIFIED`` is the USGS revision time (tz-naive UTC).
SERIES_COLUMNS = ["VALUE", "APPROVAL", "LAST_MODIFIED"]

#: Provisional data is revised/approved by USGS over months.  A cache that holds
#: provisional rows is re-fetched from the start of its provisional run (backed up
#: by ``PROVISIONAL_MARGIN``) once the cache file is older than ``PROVISIONAL_TTL``
#: (or immediately when a build job asks for it).
PROVISIONAL_TTL = pd.Timedelta("12h")
PROVISIONAL_MARGIN = pd.Timedelta("3D")

#: Cache files written before approval was stored have no ``APPROVAL`` column.
#: They are back-filled over this much recent history; older rows stay unknown.
LEGACY_BACKFILL = pd.Timedelta("400D")


def _empty_series() -> pd.DataFrame:
    return pd.DataFrame(columns=SERIES_COLUMNS)


def _empty_cache_frame() -> pd.DataFrame:
    """A typed zero-row frame that can be stored as a "checked, no data" marker."""
    return pd.DataFrame(
        {
            "VALUE": pd.Series(dtype="float64"),
            "APPROVAL": pd.Series(dtype="object"),
            "LAST_MODIFIED": pd.Series(dtype="datetime64[ns]"),
        },
        index=pd.DatetimeIndex([], name="datetime"),
    )


def _approval_codes(status) -> list:
    """Map ``approval_status`` strings to ``"A"``/``"P"`` (``None`` when unknown)."""
    return [
        None if pd.isna(s) else ("A" if str(s).strip().lower() == "approved" else "P")
        for s in status
    ]


def provisional_start(df):
    """Start of the trailing provisional run of a series, or ``None``.

    USGS approves data in time order, so everything after the last non-provisional
    row is provisional.  Returns ``None`` when ``APPROVAL`` is missing/unknown or
    the latest data is approved.
    """
    if df is None or len(df) == 0 or "APPROVAL" not in df.columns:
        return None
    is_prov = (df["APPROVAL"] == "P").to_numpy()
    if not is_prov[-1]:
        return None
    non_prov = (~is_prov).nonzero()[0]
    first = non_prov[-1] + 1 if len(non_prov) else 0
    return df.index[first]


def resolve_refetch(refetch, now=None):
    """Interpret a user ``refetch`` request as ``(start, everything)``.

    ``refetch`` says how much of the cache to invalidate and fetch again:

    * ``None`` -- nothing beyond the normal provisional refresh;
    * a duration (``"30D"``, ``"12h"``, ``pd.Timedelta``) -- everything newer than
      ``now - duration``;
    * a date/``Timestamp`` (``"2024-10-01"``) -- everything from that date on;
    * ``"all"`` -- drop the cached series entirely and fetch it again.

    Returns ``(start, everything)``; ``start`` is ``None`` unless a duration/date
    was given.
    """
    if refetch is None or (isinstance(refetch, str) and not refetch.strip()):
        return None, False
    now = pd.Timestamp.now() if now is None else pd.Timestamp(now)
    if isinstance(refetch, str):
        text = refetch.strip()
        if text.lower() == "all":
            return None, True
        try:
            return now - pd.Timedelta(text), False
        except ValueError:
            pass
        refetch = text
    if isinstance(refetch, timedelta):
        return now - pd.Timedelta(refetch), False
    try:
        return pd.Timestamp(refetch), False
    except (ValueError, TypeError):
        raise ValueError(
            f"refetch must be a duration like '30D', a date, or 'all'; got {refetch!r}"
        ) from None

#: Legacy NWIS ``data_type_cd`` -> internal duration code.
#: ``uv`` = unit (instantaneous) values; ``dv`` = daily values.
_DATA_TYPE_TO_DURATION = {"uv": "E", "iv": "E", "dv": "D"}

#: Water Data API ``data_type`` (combined-metadata) -> legacy ``data_type_cd``.
_WATERDATA_DATA_TYPES = {"Continuous values": "uv", "Daily values": "dv"}

#: Statistic id of continuous (instantaneous) series in the Water Data API.
CONTINUOUS_STAT_CD = "00011"

#: Prefix of USGS ids in the Water Data API (``USGS-<site_no>``).
_AGENCY_PREFIX = "USGS"

#: Internal duration code -> human-readable label.
DURATION_LABEL = {"E": "instantaneous", "D": "daily"}

#: Default statistic code for Daily Values (``00003`` = mean).
DEFAULT_STAT_CD = "00003"

#: Output timezone for retrieved series (Option A: convert UTC -> Pacific, drop tz).
OUTPUT_TZ = "America/Los_Angeles"

#: Canonical catalog columns produced by :meth:`Reader.read_sites_catalog`.
CATALOG_COLUMNS = [
    "site_no",
    "station_nm",
    "param_cd",
    "param_name",
    "unit",
    "duration_code",
    "duration",
    "stat_cd",
    "data_type_cd",
    "begin_date",
    "end_date",
    "dec_lat_va",
    "dec_long_va",
    "site_tp_cd",
    "huc_cd",
    "agency_cd",
    "source",
]


def ensure_dir_exists(directory: str) -> None:
    if not os.path.exists(directory):
        os.makedirs(directory)


def param_name(param_cd: str) -> str:
    """Human-readable name for a parameter code (falls back to the code)."""
    return PARAM_INFO.get(str(param_cd), (str(param_cd), ""))[0]


def param_unit(param_cd: str) -> str:
    """Unit string for a parameter code (falls back to empty string)."""
    return PARAM_INFO.get(str(param_cd), (str(param_cd), ""))[1]


def duration_from_data_type(data_type_cd: str) -> str:
    """Map an NWIS ``data_type_cd`` to the internal duration code (E/D)."""
    return _DATA_TYPE_TO_DURATION.get(str(data_type_cd).lower(), "")


@contextmanager
def _ignore_dataretrieval_warnings():
    """Context manager that silences dataretrieval's deprecation/parse warnings."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        warnings.simplefilter("ignore", UserWarning)
        yield



# ---------------------------------------------------------------------------
# API request budget (rate limiting)
# ---------------------------------------------------------------------------

#: The Water Data API allows 1000 requests per hour per key.  A cache build keeps
#: below that, leaving headroom for the web app, which may share the key.
DEFAULT_MAX_REQUESTS_PER_HOUR = int(os.environ.get("USGS_MAX_REQUESTS_PER_HOUR", 800))

#: HTTP requests one call is expected to make, used to decide whether it fits in the
#: budget (``get_daily`` also fetches a schema; measured against dataretrieval 1.5).
#: The requests actually made are counted, see :func:`count_http_requests`.
DAILY_CALL_REQUESTS = 2


class FetchError(RuntimeError):
    """A Water Data API request failed (after retries); the cached data is still valid."""


class BudgetExhausted(FetchError):
    """The request budget cannot be spent before its deadline; the work is deferred."""


class RequestBudget:
    """Thread-safe sliding-window cap on API requests.

    Requests are counted as they are made (:meth:`record`, fed by
    :func:`count_http_requests`), so everything counts: catalog pages, schema
    lookups, and the library's own retries.  :meth:`reserve` waits until the
    expected requests of a call fit under ``max_requests`` per ``window`` seconds
    (counting calls still in flight), and while the budget is paused after a 429.
    When a ``deadline`` (``clock()`` value) is set, waiting past it raises
    :class:`BudgetExhausted` instead, so a time-boxed build stops cleanly.
    """

    def __init__(self, max_requests, window=3600.0, deadline=None,
                 clock=time.monotonic, sleep=time.sleep):
        if max_requests < 1:
            raise ValueError("max_requests must be at least 1")
        self.max_requests = int(max_requests)
        self.window = float(window)
        self.deadline = deadline
        self._clock = clock
        self._sleep = sleep
        self._stamps = collections.deque()
        self._inflight = 0
        self._blocked_until = 0.0
        self._lock = threading.Lock()

    def _check_deadline(self, now, wait):
        if self.deadline is not None and now + wait > self.deadline:
            raise BudgetExhausted("request budget exhausted before the deadline")

    def record(self, n=1) -> None:
        """Count ``n`` requests that were just made."""
        with self._lock:
            self._stamps.extend([self._clock()] * n)

    def used(self) -> int:
        """Requests counted within the current window."""
        with self._lock:
            self._expire(self._clock())
            return len(self._stamps)

    def _expire(self, now):
        while self._stamps and now - self._stamps[0] >= self.window:
            self._stamps.popleft()

    def reserve(self, expected=1) -> None:
        """Wait until ``expected`` more requests fit, then count them as in flight.

        Pair with :meth:`release` once the call is done.
        """
        expected = min(int(expected), self.max_requests)
        while True:
            with self._lock:
                now = self._clock()
                self._expire(now)
                wait = max(0.0, self._blocked_until - now)
                if wait == 0.0:
                    over = len(self._stamps) + self._inflight + expected - self.max_requests
                    if over <= 0:
                        self._inflight += expected
                        return
                    # wait for enough counted requests to leave the window; when only
                    # in-flight calls are in the way, look again shortly
                    wait = (
                        self._stamps[over - 1] + self.window - now
                        if over <= len(self._stamps) else 1.0
                    )
                self._check_deadline(now, wait)
            self._sleep(wait)

    def release(self, expected=1) -> None:
        with self._lock:
            self._inflight = max(0, self._inflight - min(int(expected), self.max_requests))

    def pause(self, seconds) -> None:
        """Hold every :meth:`reserve` for ``seconds`` (after the server said 429)."""
        with self._lock:
            now = self._clock()
            self._check_deadline(now, seconds)
            self._blocked_until = max(self._blocked_until, now + seconds)


@contextmanager
def count_http_requests(budget):
    """Count every HTTP request the API client makes into ``budget``.

    ``dataretrieval`` logs each request through the ``httpx`` logger, so this sees
    all of them, whichever call (or thread) makes them.
    """
    class _Counter(logging.Handler):
        def emit(self, record):
            if record.getMessage().startswith("HTTP Request:"):
                budget.record()

    httpx_logger = logging.getLogger("httpx")
    previous_level = httpx_logger.level
    handler = _Counter()
    httpx_logger.addHandler(handler)
    if httpx_logger.getEffectiveLevel() > logging.INFO:
        httpx_logger.setLevel(logging.INFO)
    try:
        yield budget
    finally:
        httpx_logger.removeHandler(handler)
        httpx_logger.setLevel(previous_level)



def _rate_limited(exc):
    """``(is_429, retry_after_seconds)`` for an exception raised by dataretrieval."""
    seen = exc
    for _ in range(5):
        if seen is None:
            break
        if getattr(seen, "status_code", None) == 429 or type(seen).__name__ in (
            "RateLimited", "QuotaExhausted"
        ):
            retry_after = getattr(exc, "retry_after", None) or getattr(seen, "retry_after", None)
            return True, retry_after
        seen = seen.__cause__ or seen.__context__
    return False, None


class Reader(param.Parameterized):
    """Reads the USGS site catalog and time series via the Water Data API.

    Parameters
    ----------
    dbase_dir : str
        Directory for the local Parquet cache and saved catalog CSV.
    output_tz : str
        Target timezone for retrieved series; the tz is dropped after the
        conversion so the returned index is tz-naive Pacific local time.
    stat_cd : str
        Statistic code used for Daily Values (default ``"00003"`` = mean).
    request_budget : RequestBudget or None
        When set, every series request waits for the budget first (cache builds).
    rate_limit_retries, rate_limit_max_wait : int, float
        How often, and for how long at most (seconds), a request that got HTTP 429 is
        retried.  The defaults keep an interactive read short; cache builds raise them.
    """

    dbase_dir = param.String(default="usgs_db", allow_None=False)
    output_tz = param.String(default=OUTPUT_TZ, allow_None=False)
    stat_cd = param.String(default=DEFAULT_STAT_CD, allow_None=False)
    request_budget = param.Parameter(default=None)
    rate_limit_retries = param.Integer(default=1, bounds=(0, None))
    rate_limit_max_wait = param.Number(default=15.0, bounds=(0, None))

    #: After a failed interactive refresh, serve the cache without calling the API
    #: again for this long.
    FAILURE_BACKOFF = pd.Timedelta("10min")

    def __init__(self, dbase_dir="usgs_db", output_tz=OUTPUT_TZ, stat_cd=DEFAULT_STAT_CD):
        super().__init__(dbase_dir=dbase_dir, output_tz=output_tz, stat_cd=stat_cd)
        self._failed_until = {}
        ensure_dir_exists(self.dbase_dir)

    # ------------------------------------------------------------------
    # Catalog
    # ------------------------------------------------------------------

    def read_sites_catalog(
        self,
        state_cds=None,
        bbox=None,
        param_cds=None,
        site_types=None,
    ):
        """Build a station/series catalog from the Water Data API.

        At least one of ``state_cds`` or ``bbox`` must be supplied.

        Parameters
        ----------
        state_cds : str or list of str, optional
            One or more 2-letter US state codes (e.g. ``"ca"`` or
            ``["ca", "nv"]``).  Each state is queried separately and the
            results concatenated.
        bbox : str or sequence of float, optional
            Lat/lon bounding box ``"west,south,east,north"`` (decimal
            degrees).  When both ``state_cds`` and ``bbox`` are given, the
            box is used to post-filter the state-derived catalog.
        param_cds : list of str, optional
            Parameter codes to keep (default :data:`DEFAULT_PARAM_CDS`).
        site_types : str or list of str, optional
            Site type code filter (e.g. ``"ST"`` for streams).  Defaults
            to no site-type restriction.

        Returns
        -------
        geopandas.GeoDataFrame
            One row per (site, parameter, duration) series, with the columns
            in :data:`CATALOG_COLUMNS` plus a WGS84 ``geometry`` column.
        """
        if not state_cds and not bbox:
            raise ValueError(
                "read_sites_catalog requires at least one of state_cds or bbox"
            )
        if param_cds is None:
            param_cds = list(DEFAULT_PARAM_CDS)
        param_cds = [str(p) for p in param_cds]
        bbox_str = _bbox_to_str(bbox) if bbox is not None else None

        frames = []
        if state_cds:
            if isinstance(state_cds, str):
                state_cds = [state_cds]
            for state in state_cds:
                frames.append(
                    self._fetch_site_catalog(
                        param_cds, site_types, state=str(state).upper()
                    )
                )
        elif bbox_str is not None:
            frames.append(
                self._fetch_site_catalog(
                    param_cds, site_types, bbox=list(_bbox_bounds(bbox_str))
                )
            )

        frames = [f for f in frames if f is not None and len(f)]
        if not frames:
            logger.warning("read_sites_catalog: no sites returned")
            return self._empty_catalog()

        raw = pd.concat(frames, ignore_index=True)
        catalog = self._normalize_catalog(raw, param_cds)

        # When both state and bbox are supplied, post-filter to the box.
        if state_cds and bbox_str is not None:
            catalog = _filter_bbox(catalog, bbox)

        catalog = catalog.drop_duplicates(
            subset=["site_no", "param_cd", "duration_code"]
        ).reset_index(drop=True)
        logger.info("read_sites_catalog: %d series across %d sites",
                    len(catalog), catalog["site_no"].nunique())
        return catalog

    def _fetch_site_catalog(self, param_cds, site_types, **major_filter):
        """Single ``combined-metadata`` query for the series inventory.

        ``major_filter`` is either ``state=<code>`` or ``bbox=[w, s, e, n]``.
        The statewide query is large and the service sometimes drops the
        response, so a failed query is retried with a growing delay before
        giving up (``None``).
        """
        from dataretrieval import waterdata

        kwargs = dict(major_filter)
        kwargs.update(
            parameter_code=param_cds,
            data_type=list(_WATERDATA_DATA_TYPES),
            skip_geometry=False,
            limit=50000,
        )
        if site_types:
            kwargs["site_type_code"] = site_types
        for attempt in range(1, CATALOG_QUERY_ATTEMPTS + 1):
            try:
                with _ignore_dataretrieval_warnings():
                    df, _ = waterdata.get_combined_metadata(**kwargs)
                break
            except Exception as exc:
                logger.warning(
                    "catalog query failed for %s (attempt %d/%d): %s",
                    major_filter, attempt, CATALOG_QUERY_ATTEMPTS, exc,
                )
                if attempt == CATALOG_QUERY_ATTEMPTS:
                    return None
                time.sleep(CATALOG_QUERY_RETRY_DELAY * attempt)
        if df is None or len(df) == 0:
            return None
        return df

    def _normalize_catalog(self, raw: pd.DataFrame, param_cds):
        """Normalize a raw ``combined-metadata`` frame to :data:`CATALOG_COLUMNS`."""
        import geopandas as gpd

        required = {"monitoring_location_number", "parameter_code", "data_type", "geometry"}
        if not required.issubset(raw.columns):
            logger.warning(
                "_normalize_catalog: missing columns %s", sorted(required - set(raw.columns))
            )
            return self._empty_catalog()

        df = pd.DataFrame(raw).copy()
        if "agency_code" in df.columns:
            df = df[df["agency_code"] == _AGENCY_PREFIX]

        df["data_type_cd"] = df["data_type"].map(_WATERDATA_DATA_TYPES)
        df["duration_code"] = df["data_type_cd"].map(_DATA_TYPE_TO_DURATION)
        df["param_cd"] = df["parameter_code"].astype(str).str.zfill(5)
        stat = df.get("statistic_id", pd.Series("", index=df.index)).fillna("").astype(str)
        df["stat_cd"] = stat

        # Instantaneous series carry the continuous statistic; daily series are
        # limited to the configured statistic (mean by default).
        keep_stat = ((df["duration_code"] == "E") & (stat == CONTINUOUS_STAT_CD)) | (
            (df["duration_code"] == "D") & (stat == self.stat_cd)
        )
        df = df[keep_stat]
        df = df[df["param_cd"].isin([str(p).zfill(5) for p in param_cds])]
        if len(df) == 0:
            return self._empty_catalog()

        geom = gpd.GeoSeries(df["geometry"], crs="EPSG:4326")
        df["dec_long_va"] = geom.x
        df["dec_lat_va"] = geom.y
        df = df.dropna(subset=["dec_lat_va", "dec_long_va"])

        df["site_no"] = df["monitoring_location_number"].astype(str)
        df["station_nm"] = df.get("monitoring_location_name", "").astype(str)
        df["param_name"] = df["param_cd"].map(param_name)
        df["unit"] = df["param_cd"].map(param_unit)
        df["duration"] = df["duration_code"].map(DURATION_LABEL)
        df["site_tp_cd"] = df.get("site_type_code", "").astype(str)
        df["huc_cd"] = df.get("hydrologic_unit_code", "").astype(str)
        df["agency_cd"] = df.get("agency_code", _AGENCY_PREFIX).astype(str)
        df["source"] = "USGS Water Data API"
        for src, dst in (("begin", "begin_date"), ("end", "end_date")):
            ts = pd.to_datetime(df.get(src), utc=True, errors="coerce")
            df[dst] = ts.dt.tz_convert(self.output_tz).dt.tz_localize(None)

        # Several series (e.g. sublocations) can exist per site/param/duration;
        # they are retrieved together, so report the union of their periods and
        # prefer the row without a sublocation for the remaining attributes.
        key = ["site_no", "param_cd", "duration_code"]
        df["begin_date"] = df.groupby(key)["begin_date"].transform("min")
        df["end_date"] = df.groupby(key)["end_date"].transform("max")
        if "sublocation_identifier" in df.columns:
            df = df.sort_values(
                "sublocation_identifier", na_position="first", kind="stable"
            )
        df = df.drop_duplicates(subset=key)

        return gpd.GeoDataFrame(
            df[CATALOG_COLUMNS].copy(),
            geometry=gpd.points_from_xy(
                df["dec_long_va"], df["dec_lat_va"], crs="EPSG:4326"
            ),
        )

    @staticmethod
    def _empty_catalog():
        import geopandas as gpd

        return gpd.GeoDataFrame(
            {c: pd.Series(dtype="object") for c in CATALOG_COLUMNS},
            geometry=[],
            crs="EPSG:4326",
        )

    # ------------------------------------------------------------------
    # Catalog persistence
    # ------------------------------------------------------------------

    def catalog_csv_path(self) -> str:
        return f"{self.dbase_dir}/usgs_sites_catalog.csv"

    def save_all_stations_info(
        self, state_cds=None, bbox=None, param_cds=None, site_types=None
    ):
        """Build the catalog and persist it to ``usgs_sites_catalog.csv``.

        An empty result means the catalog query failed or matched nothing; it is
        never written, so the last good catalog (which the web app reads) survives.
        """
        catalog = self.read_sites_catalog(
            state_cds=state_cds, bbox=bbox, param_cds=param_cds, site_types=site_types
        )
        if len(catalog) == 0:
            raise RuntimeError(
                "Water Data API returned no catalog rows; keeping the existing "
                f"{self.catalog_csv_path()} unchanged"
            )
        out = pd.DataFrame(catalog.drop(columns="geometry"))
        build_job.atomic_to_csv(out, self.catalog_csv_path(), index=False)
        logger.info("save_all_stations_info: wrote %d rows to %s",
                    len(out), self.catalog_csv_path())
        return catalog

    def read_saved_stations_info(self):
        """Read the saved catalog CSV back as a WGS84 ``GeoDataFrame``."""
        import geopandas as gpd

        df = pd.read_csv(
            self.catalog_csv_path(),
            dtype={
                "site_no": str,
                "param_cd": str,
                "stat_cd": str,
                "huc_cd": str,
                "duration_code": str,
            },
        )
        df["begin_date"] = pd.to_datetime(df.get("begin_date"), errors="coerce")
        df["end_date"] = pd.to_datetime(df.get("end_date"), errors="coerce")
        gdf = gpd.GeoDataFrame(
            df,
            geometry=gpd.points_from_xy(
                df["dec_long_va"], df["dec_lat_va"], crs="EPSG:4326"
            ),
        )
        return gdf

    # ------------------------------------------------------------------
    # Parquet cache helpers
    # ------------------------------------------------------------------

    def build_db_path(self, site_no, param_cd, duration_code) -> str:
        return f"{self.dbase_dir}/{site_no}__{param_cd}__{duration_code}.prq"

    def remove_from_db(self, site_no, param_cd, duration_code) -> None:
        try:
            os.remove(self.build_db_path(site_no, param_cd, duration_code))
        except OSError:
            pass

    def load_from_db(self, site_no, param_cd, duration_code) -> pd.DataFrame:
        return pd.read_parquet(self.build_db_path(site_no, param_cd, duration_code))

    def save_to_db(self, df, site_no, param_cd, duration_code) -> None:
        # Atomic: the web app may be reading this file while a build job rewrites it.
        build_job.atomic_to_parquet(df, self.build_db_path(site_no, param_cd, duration_code))

    # ------------------------------------------------------------------
    # Time series retrieval
    # ------------------------------------------------------------------

    def _fetch_raw(self, site_no, param_cd, duration_code, start, end) -> pd.DataFrame:
        """Fetch a single IV/DV window and return a tz-naive ``VALUE`` frame.

        Daily values (``duration_code == "D"``) come from
        :func:`dataretrieval.waterdata.get_daily` (statistic :attr:`stat_cd`).
        Many sites (e.g. tidal ones) stopped publishing computed daily values
        but still have instantaneous data, so an empty daily response falls back
        to the daily mean of the instantaneous values
        (:func:`dataretrieval.waterdata.get_continuous`).
        ``start``/``end`` are tz-naive Pacific times (or dates).
        """
        if duration_code == "D":
            out = self._fetch_window(
                site_no, param_cd, duration_code, start, end
            )
            if len(out):
                return out
            logger.debug("_fetch_raw %s/%s/D: get_daily empty, falling back to "
                         "instantaneous values resampled to daily mean", site_no, param_cd)
            inst = self._fetch_window(site_no, param_cd, "E", start, end)
            if not len(inst):
                return inst
            # A day is provisional if any of its instantaneous values is.
            inst = inst.assign(_prov=(inst["APPROVAL"] == "P"))
            daily = inst.resample("D").agg(
                {"VALUE": "mean", "_prov": "max", "LAST_MODIFIED": "max"}
            )
            daily["APPROVAL"] = daily.pop("_prov").map({True: "P", False: "A"})
            daily = daily[SERIES_COLUMNS]
            daily.index.name = "datetime"
            return daily.dropna(subset=["VALUE"])
        return self._fetch_window(site_no, param_cd, duration_code, start, end)

    def _api_call(self, label, func, *, cost=1, **kwargs):
        """Call a ``dataretrieval.waterdata`` getter within the request budget.

        ``cost`` is the number of HTTP requests the call is expected to make.  HTTP
        429 is retried up to :attr:`rate_limit_retries` times, waiting out the API's
        ``Retry-After`` (or backing off).  With a request budget every worker waits
        for the window to reset, however long, until the budget's deadline
        (:class:`BudgetExhausted`); without one a wait over :attr:`rate_limit_max_wait`
        is not worth blocking for and fails.  Any failure is a :class:`FetchError`.
        """
        budget = self.request_budget
        attempt = 0
        while True:
            if budget is not None:
                budget.reserve(cost)
            try:
                with _ignore_dataretrieval_warnings():
                    return func(**kwargs)
            except Exception as exc:
                limited, retry_after = _rate_limited(exc)
                wait = None
                if limited and attempt < self.rate_limit_retries:
                    attempt += 1
                    wait = retry_after or min(60.0 * 2 ** (attempt - 1), self.rate_limit_max_wait)
                    if budget is None and wait > self.rate_limit_max_wait:
                        wait = None
                if wait is None:
                    raise FetchError(f"{label} failed: {exc}") from exc
            finally:
                if budget is not None:
                    budget.release(cost)
            logger.warning("%s rate limited (HTTP 429); retry %d in %.0fs", label, attempt, wait)
            if budget is not None:
                budget.pause(wait)
            else:
                time.sleep(wait)

    def _fetch_window(self, site_no, param_cd, duration_code, start, end) -> pd.DataFrame:
        """One Water Data API request (daily or continuous) as a ``VALUE`` frame.

        Raises :class:`FetchError` when the request fails; an empty frame means the
        API returned no data.
        """
        from dataretrieval import waterdata

        location_id = f"{_AGENCY_PREFIX}-{site_no}"
        label = f"fetch {site_no}/{param_cd}/{duration_code} {start} - {end}"
        if duration_code == "D":
            df, _ = self._api_call(
                label,
                waterdata.get_daily,
                cost=DAILY_CALL_REQUESTS,
                monitoring_location_id=location_id,
                parameter_code=param_cd,
                statistic_id=self.stat_cd,
                time=_daily_time_window(start, end),
                skip_geometry=True,
            )
        else:
            df, _ = self._api_call(
                label,
                waterdata.get_continuous,
                monitoring_location_id=location_id,
                parameter_code=param_cd,
                time=_continuous_time_window(start, end, self.output_tz),
            )

        if df is None or len(df) == 0:
            return _empty_series()
        if "time" not in df.columns or "value" not in df.columns:
            logger.warning(
                "_fetch_window %s/%s/%s: no time/value columns found in %s",
                site_no, param_cd, duration_code, list(df.columns),
            )
            return _empty_series()

        if "approval_status" in df.columns:
            approval = _approval_codes(df["approval_status"])
        else:
            approval = [None] * len(df)
        if "last_modified" in df.columns:
            last_modified = (
                pd.to_datetime(df["last_modified"], utc=True).dt.tz_localize(None).to_numpy()
            )
        else:
            last_modified = pd.NaT
        out = pd.DataFrame(
            {
                "VALUE": pd.to_numeric(df["value"], errors="coerce").to_numpy(),
                "APPROVAL": approval,
                "LAST_MODIFIED": last_modified,
            },
            index=pd.DatetimeIndex(pd.to_datetime(df["time"])),
        )
        out.index = _to_pacific_naive(out.index, self.output_tz)
        out.index.name = "datetime"
        out = out[~out.index.duplicated(keep="last")].sort_index()
        return out

    def _fetch_data(self, site_no, param_cd, duration_code, start, end) -> pd.DataFrame:
        """Fetch a (possibly multi-year) window, returning a tz-naive VALUE frame.

        Strategy
        --------
        * **Daily (D)**: one single ``_fetch_raw`` call for the whole range —
          daily data is tiny (~365 rows/year) so there is no reason to chunk
          it.
        * **Instantaneous (E)**: yearly-chunked via ``dask.delayed`` (parallel)
          to keep each request manageable.
        """
        import dask

        stime = pd.to_datetime(start)
        etime = pd.to_datetime(end)
        if etime < stime:
            stime, etime = etime, stime

        if duration_code == "D":
            # Single request for the whole range — no chunking needed for daily data.
            df = self._fetch_raw(site_no, param_cd, duration_code, stime, etime)
            return df if df is not None else _empty_series()

        # Instantaneous: chunk by year so each request stays manageable.
        windows = []
        for year in range(stime.year, etime.year + 1):
            ws = max(stime, pd.Timestamp(f"{year}-01-01"))
            we = min(etime, pd.Timestamp(f"{year}-12-31 23:59:59"))
            windows.append((ws, we))

        if len(windows) == 1:
            frames = [
                self._fetch_raw(site_no, param_cd, duration_code, ws, we)
                for ws, we in windows
            ]
        else:
            tasks = [
                dask.delayed(self._fetch_raw)(site_no, param_cd, duration_code, ws, we)
                for ws, we in windows
            ]
            frames = list(dask.compute(*tasks))

        frames = [f for f in frames if f is not None and len(f)]
        if not frames:
            return _empty_series()
        df = pd.concat(frames)
        df = df[~df.index.duplicated(keep="last")].sort_index()
        return df

    def _cache_age(self, site_no, param_cd, duration_code) -> pd.Timedelta:
        path = self.build_db_path(site_no, param_cd, duration_code)
        return pd.Timestamp.now() - pd.Timestamp.fromtimestamp(os.path.getmtime(path))

    def _revalidation_start(
        self, df, site_no, param_cd, duration_code, refetch_from, refresh_provisional
    ):
        """Earliest time of the cache that must be fetched again, or ``None``.

        Combines the user's ``refetch_from`` with the provisional refresh: the
        trailing provisional run (or, for a cache written before approval was
        stored, the last ``LEGACY_BACKFILL``).  The provisional refresh runs when
        forced (``refresh_provisional=True``) or when the cache file is older than
        ``PROVISIONAL_TTL`` (``None``); never when ``False``.
        """
        starts = [] if refetch_from is None else [refetch_from]
        if refresh_provisional is not False and (
            refresh_provisional
            or self._cache_age(site_no, param_cd, duration_code) > PROVISIONAL_TTL
        ):
            if "APPROVAL" not in df.columns:
                starts.append(max(df.index.min(), pd.Timestamp.now() - LEGACY_BACKFILL))
            else:
                recent = df.index >= pd.Timestamp.now() - LEGACY_BACKFILL
                unknown = df.index[recent & df["APPROVAL"].isna().to_numpy()]
                if len(unknown):  # rows cached before approval was stored
                    starts.append(unknown.min())
                prov = provisional_start(df)
                if prov is not None:
                    starts.append(min(prov, df.index.max() - PROVISIONAL_MARGIN))
        return min(starts) if starts else None

    def read_station_data(
        self,
        site_no,
        param_cd,
        duration_code,
        start,
        end,
        refetch=None,
        refresh_provisional=None,
        raise_on_error=False,
    ) -> pd.DataFrame:
        """Return cached series for a site/param/duration, gap-filling from the API.

        Mirrors the ``cdec_maps`` caching strategy: load whatever is cached,
        fetch only the missing head/tail windows, persist, and return the
        requested slice with ``VALUE``, ``APPROVAL`` (``"A"``/``"P"``) and
        ``LAST_MODIFIED`` columns.

        Provisional data is later revised by USGS, so cached provisional rows are
        fetched again and replaced (see ``refresh_provisional``).

        Parameters
        ----------
        refetch : str, timedelta, Timestamp or None
            How much of the cache to invalidate and fetch again, regardless of
            approval: a duration (``"30D"`` = the last 30 days), a start date
            (``"2024-10-01"``), or ``"all"`` to drop the cached series.  See
            :func:`resolve_refetch`.  ``"all"`` re-fetches only the requested
            ``start``/``end`` window; earlier history is re-filled on demand.
        refresh_provisional : bool or None
            ``True`` always re-fetches from the start of the cached provisional
            run (what a scheduled build wants); ``None`` does so only when the
            cache file is older than ``PROVISIONAL_TTL``; ``False`` never does.
        raise_on_error : bool
            When the API cannot be reached (rate limit, outage) the cached data is
            returned as the best available and nothing is overwritten.  With
            ``raise_on_error`` the :class:`FetchError` is raised instead, after
            saving whatever part of the update did succeed (cache builds use this
            to count failures).  Interactive reads (``False``) do not call the API
            again for :attr:`FAILURE_BACKOFF` after a failure.
        """
        stime = pd.to_datetime(start)
        etime = pd.to_datetime(end)
        refetch_from, refetch_all = resolve_refetch(refetch)
        key = (site_no, param_cd, duration_code)
        try:
            df = self.load_from_db(site_no, param_cd, duration_code)
        except Exception:
            df = None
        if (
            not raise_on_error
            and df is not None
            and len(df)
            and pd.Timestamp.now() < self._failed_until.get(key, pd.Timestamp.min)
        ):
            return df.loc[stime:etime]
        previous = df if refetch_all else None
        if refetch_all:
            df = None

        needs_saving = False
        error = None
        try:
            if df is not None and len(df):
                rv_start = self._revalidation_start(
                    df, site_no, param_cd, duration_code, refetch_from, refresh_provisional
                )
                if rv_start is not None:
                    fresh = self._fetch_data(
                        site_no, param_cd, duration_code, rv_start, max(etime, df.index.max())
                    )
                    if len(fresh):
                        # Replace (not merge) so values USGS deleted or revised disappear;
                        # rows before the first fresh row are kept in case the request partly failed.
                        cut = max(rv_start, fresh.index.min())
                        df = pd.concat([df[df.index < cut], fresh]).sort_index()
                        needs_saving = True
                    else:
                        # Checked and nothing new: don't check again on every read.
                        os.utime(self.build_db_path(site_no, param_cd, duration_code))
                if stime < df.index.min():
                    head = self._fetch_data(
                        site_no, param_cd, duration_code, start, df.index.min()
                    )
                    if len(head):
                        df = head.combine_first(df)
                        needs_saving = True
                if etime > df.index.max():
                    tail = self._fetch_data(
                        site_no, param_cd, duration_code, df.index.max(), end
                    )
                    if len(tail):
                        df = tail.combine_first(df)
                        needs_saving = True
            else:
                df = self._fetch_data(site_no, param_cd, duration_code, start, end)
                needs_saving = len(df) > 0
                if not needs_saving and previous is None:
                    # An empty marker file records that the series was checked, so
                    # builds (stalest first) don't re-check series without data ahead
                    # of everything else on every run.
                    self.save_to_db(_empty_cache_frame(), site_no, param_cd, duration_code)
        except FetchError as exc:
            error = exc
        if (df is None or len(df) == 0) and previous is not None:
            df = previous
            needs_saving = False
        if needs_saving:
            self.save_to_db(df, site_no, param_cd, duration_code)
        if error is not None:
            if raise_on_error:
                raise error
            logger.warning("%s/%s/%s: using cached data, refresh failed: %s", *key, error)
            self._failed_until[key] = pd.Timestamp.now() + self.FAILURE_BACKOFF

        if df is None or len(df) == 0:
            return _empty_series()
        return df.loc[stime:etime]


# ---------------------------------------------------------------------------
# Module-level helpers
# ---------------------------------------------------------------------------


def _daily_time_window(start, end) -> str:
    """``"YYYY-MM-DD/YYYY-MM-DD"`` interval (inclusive) for ``get_daily``."""
    return (
        f"{pd.Timestamp(start).strftime('%Y-%m-%d')}/"
        f"{pd.Timestamp(end).strftime('%Y-%m-%d')}"
    )


def _continuous_time_window(start, end, output_tz=OUTPUT_TZ) -> str:
    """UTC ISO-8601 interval for ``get_continuous`` from tz-naive Pacific times.

    A date-only ``end`` (midnight) is extended to cover that whole day.
    """
    def _to_utc(ts):
        ts = pd.Timestamp(ts)
        if ts.tzinfo is None:
            ts = ts.tz_localize(output_tz, ambiguous=True, nonexistent="shift_forward")
        return ts.tz_convert("UTC")

    end = pd.Timestamp(end)
    if end == end.normalize():
        end = end + pd.Timedelta(days=1) - pd.Timedelta(seconds=1)
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    return f"{_to_utc(start).strftime(fmt)}/{_to_utc(end).strftime(fmt)}"


def _to_pacific_naive(index, output_tz=OUTPUT_TZ):
    """Convert a (possibly tz-aware or Period) index to tz-naive Pacific time.

    Daily data can come back as a ``PeriodIndex``.  Convert it
    to a ``DatetimeIndex`` via ``to_timestamp()`` before the timezone dance,
    matching the pattern documented in the pydsm conventions.
    """
    if isinstance(index, pd.PeriodIndex):
        index = index.to_timestamp()
    idx = pd.DatetimeIndex(index)
    if idx.tz is not None:
        idx = idx.tz_convert(output_tz).tz_localize(None)
    return idx


def _bbox_to_str(bbox) -> str:
    """Normalize a bbox (str or sequence) to a ``"w,s,e,n"`` string."""
    if isinstance(bbox, str):
        parts = [p.strip() for p in bbox.split(",")]
    else:
        parts = [str(v).strip() for v in bbox]
    if len(parts) != 4:
        raise ValueError(
            f"bbox must have 4 values (west,south,east,north); got {bbox!r}"
        )
    return ",".join(parts)


def _bbox_bounds(bbox):
    """Return ``(west, south, east, north)`` floats from a bbox str/sequence."""
    s = _bbox_to_str(bbox)
    west, south, east, north = (float(v) for v in s.split(","))
    return west, south, east, north


def _filter_bbox(catalog, bbox):
    """Filter a catalog GeoDataFrame to rows inside ``bbox``."""
    west, south, east, north = _bbox_bounds(bbox)
    lat = catalog["dec_lat_va"]
    lon = catalog["dec_long_va"]
    mask = (lon >= west) & (lon <= east) & (lat >= south) & (lat <= north)
    return catalog[mask].copy()
