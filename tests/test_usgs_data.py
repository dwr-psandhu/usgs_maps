"""Time-series retrieval / caching tests for usgs_maps (offline)."""

import os
import time

import pandas as pd
import pytest

from usgs_maps import usgs


def test_to_pacific_naive():
    idx = pd.date_range("2024-01-01 00:00", periods=3, freq="h", tz="UTC")
    out = usgs._to_pacific_naive(idx)
    assert out.tz is None
    # UTC 00:00 -> PST 16:00 previous day (UTC-8)
    assert out[0] == pd.Timestamp("2023-12-31 16:00")


def test_daily_time_window():
    assert usgs._daily_time_window("2024-01-01", pd.Timestamp("2024-01-10 13:00")) == (
        "2024-01-01/2024-01-10"
    )


def test_continuous_time_window_converts_pacific_to_utc():
    # PST is UTC-8; a date-only end is extended to cover the whole day
    assert usgs._continuous_time_window("2024-01-01", "2024-01-02") == (
        "2024-01-01T08:00:00Z/2024-01-03T07:59:59Z"
    )
    # an explicit end time is kept as given
    assert usgs._continuous_time_window(
        pd.Timestamp("2024-07-01 12:00"), pd.Timestamp("2024-07-01 18:30")
    ) == "2024-07-01T19:00:00Z/2024-07-02T01:30:00Z"  # PDT is UTC-7


def test_read_station_data_caches(data_reader):
    df = data_reader.read_station_data(
        "11447650", "00060", "E", "2024-01-01", "2024-01-03"
    )
    assert len(df) > 0
    assert df.index.tz is None  # tz-naive Pacific
    assert "VALUE" in df.columns
    # parquet cache file written
    path = data_reader.build_db_path("11447650", "00060", "E")
    assert os.path.exists(path)


def test_read_station_data_returns_window(data_reader):
    df = data_reader.read_station_data(
        "11447650", "00060", "E", "2024-01-01", "2024-01-05"
    )
    sub = data_reader.read_station_data(
        "11447650", "00060", "E", "2024-01-02", "2024-01-03"
    )
    assert sub.index.min() >= pd.Timestamp("2024-01-02")
    assert sub.index.max() <= pd.Timestamp("2024-01-03 23:59:59")
    assert len(sub) <= len(df)


def test_cache_gap_fill_extends_range(data_reader):
    # First fetch a small window, then a larger one — cache should extend.
    data_reader.read_station_data("11447650", "00060", "E", "2024-01-02", "2024-01-03")
    df_big = data_reader.read_station_data(
        "11447650", "00060", "E", "2024-01-01", "2024-01-05"
    )
    cached = data_reader.load_from_db("11447650", "00060", "E")
    assert cached.index.min() <= pd.Timestamp("2024-01-01 00:00")
    assert len(df_big) > 0


def test_cache_tail_gap_is_single_exact_range(data_reader, monkeypatch):
    cached = pd.DataFrame(
        {"VALUE": [1.0, 2.0]},
        index=pd.to_datetime(["2024-01-01 00:00", "2024-11-20 00:00"]),
    )
    data_reader.save_to_db(cached, "11447650", "00060", "E")
    calls = []

    def _fetch_data(site_no, param_cd, duration_code, start, end):
        calls.append((site_no, param_cd, duration_code, start, end))
        return pd.DataFrame(
            {"VALUE": [3.0]},
            index=pd.to_datetime([end]),
        )

    monkeypatch.setattr(data_reader, "_fetch_data", _fetch_data)

    data = data_reader.read_station_data(
        "11447650", "00060", "E", "2024-11-01", "2024-11-21"
    )

    assert calls == [
        (
            "11447650",
            "00060",
            "E",
            pd.Timestamp("2024-11-20 00:00"),
            "2024-11-21",
        )
    ]
    assert data.index.max() == pd.Timestamp("2024-11-21 00:00")


def test_remove_from_db(data_reader):
    data_reader.read_station_data("11447650", "00060", "E", "2024-01-01", "2024-01-02")
    path = data_reader.build_db_path("11447650", "00060", "E")
    assert os.path.exists(path)
    data_reader.remove_from_db("11447650", "00060", "E")
    assert not os.path.exists(path)


# ---------------------------------------------------------------------------
# Provisional / approved handling
# ---------------------------------------------------------------------------

def _series(index, values, approval):
    return pd.DataFrame(
        {
            "VALUE": values,
            "APPROVAL": approval,
            "LAST_MODIFIED": pd.Timestamp("2024-06-01"),
        },
        index=pd.DatetimeIndex(index, name="datetime"),
    )


def test_fetch_window_keeps_approval_and_last_modified(reader, monkeypatch):
    import dataretrieval.waterdata as waterdata

    frame = pd.DataFrame(
        {
            "time": pd.date_range("2024-01-01 08:00", periods=3, freq="15min", tz="UTC"),
            "value": [1.0, 2.0, 3.0],
            "approval_status": ["Approved", "Provisional", None],
            "last_modified": pd.to_datetime(["2024-06-01 10:00"] * 3, utc=True),
        }
    )
    monkeypatch.setattr(waterdata, "get_continuous", lambda **kw: (frame, None))

    out = reader._fetch_window("11447650", "00060", "E", "2024-01-01", "2024-01-01")

    assert list(out.columns) == usgs.SERIES_COLUMNS
    assert out["APPROVAL"].iloc[:2].tolist() == ["A", "P"]
    assert pd.isna(out["APPROVAL"].iloc[2])  # unknown
    assert out["LAST_MODIFIED"].iloc[0] == pd.Timestamp("2024-06-01 10:00")  # tz-naive UTC


def test_daily_fallback_marks_day_provisional_if_any_value_is(reader, monkeypatch):
    idx = pd.date_range("2024-01-01", periods=96 * 2, freq="15min")
    inst = _series(idx, 1.0, "A")
    inst.loc[idx[-1], "APPROVAL"] = "P"
    monkeypatch.setattr(
        reader, "_fetch_window",
        lambda s, p, d, a, b: usgs._empty_series() if d == "D" else inst,
    )

    out = reader._fetch_raw("11447650", "00060", "D", "2024-01-01", "2024-01-02")

    assert out["APPROVAL"].tolist() == ["A", "P"]


def test_provisional_start_is_start_of_trailing_run():
    idx = pd.date_range("2024-01-01", periods=6, freq="D")
    df = _series(idx, 1.0, ["A", "P", "A", "A", "P", "P"])
    assert usgs.provisional_start(df) == idx[4]
    assert usgs.provisional_start(_series(idx, 1.0, "A")) is None
    assert usgs.provisional_start(_series(idx, 1.0, "P")) == idx[0]
    assert usgs.provisional_start(df[["VALUE"]]) is None  # cache without approval info


def test_resolve_refetch():
    now = pd.Timestamp("2024-06-30")
    assert usgs.resolve_refetch(None, now) == (None, False)
    assert usgs.resolve_refetch("all", now) == (None, True)
    assert usgs.resolve_refetch("30D", now) == (pd.Timestamp("2024-05-31"), False)
    assert usgs.resolve_refetch(pd.Timedelta("12h"), now) == (pd.Timestamp("2024-06-29 12:00"), False)
    assert usgs.resolve_refetch("2024-01-15", now) == (pd.Timestamp("2024-01-15"), False)
    with pytest.raises(ValueError):
        usgs.resolve_refetch("last tuesday", now)


@pytest.fixture
def provisional_cache(reader, monkeypatch):
    """Cache with approved Jan 1-9 and provisional Jan 10-14; records API fetches."""
    idx = pd.date_range("2024-01-01", "2024-01-14", freq="D")
    cached = _series(idx, 1.0, ["A"] * 9 + ["P"] * 5)
    reader.save_to_db(cached, "11447650", "00060", "D")
    calls = []

    def _fetch_data(site_no, param_cd, duration_code, start, end):
        calls.append((pd.Timestamp(start), pd.Timestamp(end)))
        fresh_idx = pd.date_range(start, end, freq="D")
        return _series(fresh_idx, 2.0, "A")

    monkeypatch.setattr(reader, "_fetch_data", _fetch_data)
    return reader, calls


def test_provisional_rows_are_replaced_when_refresh_forced(provisional_cache):
    reader, calls = provisional_cache

    df = reader.read_station_data(
        "11447650", "00060", "D", "2024-01-01", "2024-01-14", refresh_provisional=True
    )

    # from the first provisional day
    assert calls[0][0] == pd.Timestamp("2024-01-10")
    assert (df.loc["2024-01-10":, "VALUE"] == 2.0).all()
    assert (df.loc[:"2024-01-09", "VALUE"] == 1.0).all()
    assert usgs.provisional_start(df) is None  # now approved
    assert usgs.provisional_start(reader.load_from_db("11447650", "00060", "D")) is None


def test_cache_is_not_refreshed_while_young(provisional_cache):
    reader, calls = provisional_cache

    reader.read_station_data("11447650", "00060", "D", "2024-01-01", "2024-01-14")

    assert calls == []


def test_stale_cache_refreshes_provisional_rows(provisional_cache):
    reader, calls = provisional_cache
    path = reader.build_db_path("11447650", "00060", "D")
    old = time.time() - usgs.PROVISIONAL_TTL.total_seconds() - 60
    os.utime(path, (old, old))

    reader.read_station_data("11447650", "00060", "D", "2024-01-01", "2024-01-14")

    assert len(calls) == 1


def test_refresh_provisional_false_never_refetches(provisional_cache):
    reader, calls = provisional_cache
    path = reader.build_db_path("11447650", "00060", "D")
    old = time.time() - usgs.PROVISIONAL_TTL.total_seconds() - 60
    os.utime(path, (old, old))

    reader.read_station_data(
        "11447650", "00060", "D", "2024-01-01", "2024-01-14", refresh_provisional=False
    )

    assert calls == []


def test_refetch_date_invalidates_approved_data_too(provisional_cache):
    reader, calls = provisional_cache

    df = reader.read_station_data(
        "11447650", "00060", "D", "2024-01-01", "2024-01-14", refetch="2024-01-05"
    )

    assert calls[0][0] == pd.Timestamp("2024-01-05")
    assert (df.loc[:"2024-01-04", "VALUE"] == 1.0).all()
    assert (df.loc["2024-01-05":, "VALUE"] == 2.0).all()


def test_refetch_all_replaces_the_cached_series(provisional_cache):
    reader, calls = provisional_cache

    df = reader.read_station_data(
        "11447650", "00060", "D", "2024-01-01", "2024-01-14", refetch="all"
    )

    assert calls == [(pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-14"))]
    assert (df["VALUE"] == 2.0).all()


def test_failed_refetch_keeps_cached_data(provisional_cache, monkeypatch):
    reader, _ = provisional_cache
    monkeypatch.setattr(reader, "_fetch_data", lambda *a, **k: usgs._empty_series())

    for refetch in ("7D", "all"):
        df = reader.read_station_data(
            "11447650", "00060", "D", "2024-01-01", "2024-01-14",
            refetch=refetch, refresh_provisional=True,
        )
        assert len(df) == 14
        assert usgs.provisional_start(df) == pd.Timestamp("2024-01-10")


def test_cache_without_approval_column_is_backfilled_when_stale(reader, monkeypatch):
    legacy = pd.DataFrame(
        {"VALUE": [1.0, 2.0]},
        index=pd.to_datetime([pd.Timestamp.now().normalize() - pd.Timedelta("30D"),
                              pd.Timestamp.now().normalize() - pd.Timedelta("1D")]),
    )
    reader.save_to_db(legacy, "11447650", "00060", "D")
    path = reader.build_db_path("11447650", "00060", "D")
    old = time.time() - usgs.PROVISIONAL_TTL.total_seconds() - 60
    os.utime(path, (old, old))
    calls = []

    def _fetch_data(site_no, param_cd, duration_code, start, end):
        calls.append(pd.Timestamp(start))
        return _series(pd.date_range(start, end, freq="D"), 3.0, "P")

    monkeypatch.setattr(reader, "_fetch_data", _fetch_data)

    df = reader.read_station_data(
        "11447650", "00060", "D", legacy.index[0], legacy.index[-1]
    )

    assert calls[0] == legacy.index[0]  # history is shorter than LEGACY_BACKFILL
    assert "APPROVAL" in df.columns and (df["VALUE"] == 3.0).all()
