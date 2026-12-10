"""Time-series retrieval / caching tests for usgs_maps (offline)."""

import os

import pandas as pd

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
