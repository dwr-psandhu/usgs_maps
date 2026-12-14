"""Tests for station 11447650 (Sacramento R. at Freeport) — offline and live.

The live tests require ``--run-live`` and a working Water Data API connection::

    pytest tests/test_live_station.py --run-live -v

They are designed to catch regressions in:
- ``_to_pacific_naive`` handling of PeriodIndex (daily data)
- The ``get_daily`` / ``get_continuous`` column contract (``time``/``value``)
- The Parquet cache round-trip for daily and instantaneous series
- ``read_station_data`` returning non-empty data in a recent window
"""

from __future__ import annotations

import pandas as pd
import numpy as np
import pytest

from usgs_maps import usgs

# ---------------------------------------------------------------------------
# Station under test
# ---------------------------------------------------------------------------
SITE = "11447650"          # Sacramento R. at Freeport, CA
PARAM_CD = "00060"         # Discharge (cfs)
DV_DURATION = "D"          # daily values
IV_DURATION = "E"          # instantaneous (15-min) values

LIVE_START = "2024-01-01"
LIVE_END = "2024-12-31"


# ===========================================================================
# Offline tests — no network access required
# ===========================================================================

class TestToPacificNaive:
    """_to_pacific_naive handles UTC DatetimeIndex, tz-naive index, and PeriodIndex."""

    def test_utc_converted_to_pacific(self):
        idx = pd.date_range("2024-01-01 08:00", periods=4, freq="h", tz="UTC")
        out = usgs._to_pacific_naive(idx)
        assert out.tz is None
        # UTC 08:00 = PST 00:00 (UTC-8)
        assert out[0] == pd.Timestamp("2024-01-01 00:00")

    def test_tz_naive_unchanged(self):
        idx = pd.date_range("2024-01-01", periods=5, freq="D")
        out = usgs._to_pacific_naive(idx)
        assert out.tz is None
        assert list(out) == list(idx)

    def test_period_index_daily(self):
        """DV data from get_daily may carry a PeriodIndex ('D' frequency).

        The old implementation did ``pd.DatetimeIndex(period_index)`` which
        in pandas ≥ 2.0 raises TypeError.  The fix calls ``.to_timestamp()``
        first.
        """
        pidx = pd.period_range("2024-01-01", periods=5, freq="D")
        # Must not raise
        out = usgs._to_pacific_naive(pidx)
        assert isinstance(out, pd.DatetimeIndex)
        assert out.tz is None
        assert len(out) == 5
        assert out[0] == pd.Timestamp("2024-01-01")

    def test_period_index_utc_equivalent(self):
        """PeriodIndex does not carry timezone; result is midnight-aligned."""
        pidx = pd.period_range("2024-06-01", periods=3, freq="D")
        out = usgs._to_pacific_naive(pidx)
        assert out[0] == pd.Timestamp("2024-06-01 00:00")


class TestFetchRawOffline:
    """_fetch_raw offline — monkeypatched waterdata returns synthetic frames."""

    @staticmethod
    def _daily_frame(start, end):
        idx = pd.date_range(start, end, freq="D")  # tz-naive dates, as get_daily returns
        return pd.DataFrame(
            {"time": idx, "value": np.random.uniform(1000, 5000, len(idx))}
        )

    @staticmethod
    def _continuous_frame(start, end):
        idx = pd.date_range(start, end, freq="15min", tz="UTC")
        return pd.DataFrame(
            {"time": idx, "value": np.random.uniform(1000, 5000, len(idx))}
        )

    def test_daily_uses_get_daily(self, reader, monkeypatch):
        import dataretrieval.waterdata as waterdata

        frame = self._daily_frame("2024-01-01", "2024-01-10")
        seen = {}

        def fake_get_daily(**kw):
            seen.update(kw)
            return frame, None

        monkeypatch.setattr(waterdata, "get_daily", fake_get_daily)

        out = reader._fetch_raw(SITE, PARAM_CD, DV_DURATION, "2024-01-01", "2024-01-10")

        assert seen["monitoring_location_id"] == f"USGS-{SITE}"
        assert seen["parameter_code"] == PARAM_CD
        assert seen["statistic_id"] == "00003"
        assert seen["time"] == "2024-01-01/2024-01-10"
        assert isinstance(out.index, pd.DatetimeIndex)
        assert out.index.tz is None
        assert out.index[0] == pd.Timestamp("2024-01-01")
        assert list(out.columns) == usgs.SERIES_COLUMNS
        assert len(out) == len(frame)

    def test_continuous_uses_get_continuous_and_converts_to_pacific(self, reader, monkeypatch):
        import dataretrieval.waterdata as waterdata

        frame = self._continuous_frame("2024-01-01 08:00", "2024-01-01 09:00")
        seen = {}

        def fake_get_continuous(**kw):
            seen.update(kw)
            return frame, None

        monkeypatch.setattr(waterdata, "get_continuous", fake_get_continuous)

        out = reader._fetch_raw(SITE, PARAM_CD, IV_DURATION, "2024-01-01", "2024-01-01")

        assert seen["monitoring_location_id"] == f"USGS-{SITE}"
        assert seen["parameter_code"] == PARAM_CD
        assert seen["time"] == "2024-01-01T08:00:00Z/2024-01-02T07:59:59Z"
        assert out.index.tz is None
        assert out.index[0] == pd.Timestamp("2024-01-01 00:00")  # 08:00Z = 00:00 PST
        assert len(out) == len(frame)

    def test_duplicate_timestamps_deduplicated(self, reader, monkeypatch):
        import dataretrieval.waterdata as waterdata

        frame = self._continuous_frame("2024-01-01", "2024-01-01 01:00")
        frame = pd.concat([frame, frame], ignore_index=True)
        monkeypatch.setattr(waterdata, "get_continuous", lambda **kw: (frame, None))

        out = reader._fetch_raw(SITE, PARAM_CD, IV_DURATION, "2024-01-01", "2024-01-01")

        assert out.index.is_unique
        assert out.index.is_monotonic_increasing

    def test_missing_columns_returns_empty(self, reader, monkeypatch):
        import dataretrieval.waterdata as waterdata

        frame = pd.DataFrame({"some_other_col": [1.0]})
        monkeypatch.setattr(waterdata, "get_daily", lambda **kw: (frame, None))
        monkeypatch.setattr(waterdata, "get_continuous", lambda **kw: (frame, None))

        out = reader._fetch_raw(SITE, PARAM_CD, DV_DURATION, "2024-01-01", "2024-01-02")
        assert len(out) == 0
        assert "VALUE" in out.columns

    def test_daily_falls_back_to_instantaneous_daily_mean(self, reader, monkeypatch):
        """Sites without computed daily values get the daily mean of the IV data."""
        import dataretrieval.waterdata as waterdata

        # 3 full Pacific days of 15-min data (PST = UTC-8): constant value per day
        idx = pd.date_range("2024-01-01 08:00", "2024-01-04 07:45", freq="15min", tz="UTC")
        values = np.repeat([10.0, 20.0, 30.0], len(idx) // 3)
        iv = pd.DataFrame({"time": idx, "value": values})
        calls = {"daily": 0, "continuous": 0}

        def fake_get_daily(**kw):
            calls["daily"] += 1
            return pd.DataFrame(), None

        def fake_get_continuous(**kw):
            calls["continuous"] += 1
            return iv, None

        monkeypatch.setattr(waterdata, "get_daily", fake_get_daily)
        monkeypatch.setattr(waterdata, "get_continuous", fake_get_continuous)

        out = reader._fetch_raw(SITE, PARAM_CD, DV_DURATION, "2024-01-01", "2024-01-03")

        assert calls == {"daily": 1, "continuous": 1}
        assert out.index.tz is None
        assert list(out.index) == list(pd.date_range("2024-01-01", periods=3))
        assert list(out["VALUE"]) == [10.0, 20.0, 30.0]

    def test_daily_does_not_fall_back_when_daily_available(self, reader, monkeypatch):
        import dataretrieval.waterdata as waterdata

        monkeypatch.setattr(
            waterdata, "get_daily",
            lambda **kw: (self._daily_frame("2014-01-01", "2014-01-05"), None),
        )

        def unexpected(**kw):
            raise AssertionError("get_continuous must not be called")

        monkeypatch.setattr(waterdata, "get_continuous", unexpected)

        out = reader._fetch_raw(SITE, PARAM_CD, DV_DURATION, "2014-01-01", "2014-01-05")
        assert len(out) == 5

    @pytest.mark.parametrize("duration", [DV_DURATION, IV_DURATION])
    def test_empty_response(self, reader, monkeypatch, duration):
        import dataretrieval.waterdata as waterdata

        monkeypatch.setattr(waterdata, "get_daily", lambda **kw: (pd.DataFrame(), None))
        monkeypatch.setattr(waterdata, "get_continuous", lambda **kw: (pd.DataFrame(), None))

        out = reader._fetch_raw(SITE, PARAM_CD, duration, "2024-01-01", "2024-01-02")
        assert len(out) == 0
        assert "VALUE" in out.columns

    @pytest.mark.parametrize("duration", [DV_DURATION, IV_DURATION])
    def test_request_error_is_raised_as_fetch_error_and_cache_survives(
        self, reader, monkeypatch, duration
    ):
        import dataretrieval.waterdata as waterdata

        def boom(**kw):
            raise RuntimeError("service unavailable")

        monkeypatch.setattr(waterdata, "get_daily", boom)
        monkeypatch.setattr(waterdata, "get_continuous", boom)

        with pytest.raises(usgs.FetchError, match="service unavailable"):
            reader._fetch_raw(SITE, PARAM_CD, duration, "2024-01-01", "2024-01-02")

        # an interactive read treats it as "no fresh data" instead of failing
        out = reader.read_station_data(SITE, PARAM_CD, duration, "2024-01-01", "2024-01-02")
        assert len(out) == 0


# ===========================================================================
# Live tests — require --run-live flag
# ===========================================================================

@pytest.mark.live
def test_live_get_daily_raw_columns():
    """get_daily for 11447650/00060 must return the time/value columns we rely on."""
    from dataretrieval import waterdata

    df, _ = waterdata.get_daily(
        monitoring_location_id=f"USGS-{SITE}", parameter_code=PARAM_CD,
        statistic_id="00003", time="2014-01-01/2014-01-31", skip_geometry=True,
    )
    assert len(df) > 0
    assert {"time", "value"}.issubset(df.columns)


@pytest.mark.live
def test_live_catalog_bbox(reader):
    """A small live bbox catalog contains Freeport discharge with expected columns."""
    catalog = reader.read_sites_catalog(
        bbox="-121.6,38.4,-121.4,38.5", param_cds=[PARAM_CD]
    )
    assert set(usgs.CATALOG_COLUMNS).issubset(catalog.columns)
    sub = catalog[(catalog["site_no"] == SITE) & (catalog["param_cd"] == PARAM_CD)]
    assert set(sub["duration_code"]) == {"E", "D"}


@pytest.mark.live
def test_live_fetch_raw_dv(reader):
    """_fetch_raw for daily discharge must return a non-empty tz-naive frame."""
    out = reader._fetch_raw(SITE, PARAM_CD, DV_DURATION, LIVE_START, LIVE_END)
    assert len(out) > 200, (
        f"Expected >200 daily rows for {SITE}/{PARAM_CD}/D, got {len(out)}"
    )
    assert isinstance(out.index, pd.DatetimeIndex), (
        f"Expected DatetimeIndex, got {type(out.index).__name__}"
    )
    assert out.index.tz is None, "Index must be tz-naive Pacific"
    assert "VALUE" in out.columns
    assert out["VALUE"].notna().sum() > 100


@pytest.mark.live
def test_live_read_station_data_dv(tmp_path):
    """End-to-end: read_station_data for 11447650/00060/D returns data."""
    r = usgs.Reader(dbase_dir=str(tmp_path / "usgs_db"))
    df = r.read_station_data(SITE, PARAM_CD, DV_DURATION, LIVE_START, LIVE_END)
    assert len(df) > 200, (
        f"Expected >200 rows for {SITE}/{PARAM_CD}/D, got {len(df)}"
    )
    assert isinstance(df.index, pd.DatetimeIndex)
    assert df.index.tz is None
    # Parquet cache file must have been written
    cache_path = r.build_db_path(SITE, PARAM_CD, DV_DURATION)
    import os
    assert os.path.exists(cache_path)
    cached = r.load_from_db(SITE, PARAM_CD, DV_DURATION)
    assert len(cached) >= len(df)


@pytest.mark.live
def test_live_read_station_data_iv(tmp_path):
    """End-to-end: read_station_data for 11447650/00060/E returns data."""
    r = usgs.Reader(dbase_dir=str(tmp_path / "usgs_db"))
    # Small window to keep the test fast
    df = r.read_station_data(SITE, PARAM_CD, IV_DURATION, "2024-01-01", "2024-01-07")
    assert len(df) > 100, (
        f"Expected >100 15-min rows for {SITE}/{PARAM_CD}/E, got {len(df)}"
    )
    assert isinstance(df.index, pd.DatetimeIndex)
    assert df.index.tz is None


@pytest.mark.live
def test_live_existing_cache_not_empty(reader):
    """If the cache file already exists for 11447650/00060/D, it must not be 0 rows.

    An empty cache file indicates the file was built during the
    _ignore_dataretrieval_warnings bug (before the contextmanager fix).
    Delete it manually and re-run build-cache if this test fails.
    """
    import os
    cache_path = reader.build_db_path(SITE, PARAM_CD, DV_DURATION)
    if not os.path.exists(cache_path):
        pytest.skip(f"Cache file not found: {cache_path}")
    df = reader.load_from_db(SITE, PARAM_CD, DV_DURATION)
    assert len(df) > 0, (
        f"Cache file {cache_path} exists but is empty. "
        "It was likely written during a bug. Delete usgs_db/ and re-run build-cache."
    )
