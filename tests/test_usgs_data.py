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


# ---------------------------------------------------------------------------
# Rate limiting: request budget, 429 retry, keeping the cache on failure
# ---------------------------------------------------------------------------

class _FakeClock:
    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


def _budget(max_requests, clock, **kw):
    return usgs.RequestBudget(max_requests, window=100.0, clock=clock, sleep=clock.sleep, **kw)


def test_budget_waits_until_counted_requests_leave_the_window():
    clock = _FakeClock()
    budget = _budget(2, clock)

    budget.record()
    clock.now = 30.0
    budget.record()
    budget.reserve()  # full: waits for the first request to leave the window

    assert clock.sleeps == [70.0]


def test_budget_counts_calls_in_flight_until_released():
    clock = _FakeClock()
    budget = _budget(4, clock)

    budget.reserve(2)
    budget.reserve(2)
    budget.release(2)
    budget.reserve(2)  # fits once the first call is released, no waiting

    assert clock.sleeps == []


def test_budget_sees_a_burst_of_actual_requests_beyond_the_expected_cost():
    clock = _FakeClock()
    budget = _budget(4, clock)

    budget.reserve(2)
    budget.record(3)  # the call really made 3 requests (e.g. paging)
    budget.release(2)
    budget.reserve(2)

    assert clock.sleeps == [100.0]


def test_http_requests_logged_by_httpx_are_counted():
    import logging

    clock = _FakeClock()
    budget = _budget(10, clock)
    log = logging.getLogger("httpx")

    with usgs.count_http_requests(budget):
        log.info("HTTP Request: GET https://api.waterdata.usgs.gov/x \"HTTP/1.1 200 OK\"")
        log.info("something else")
        log.info("HTTP Request: GET https://api.waterdata.usgs.gov/y \"HTTP/1.1 429 Too Many Requests\"")
    log.info("HTTP Request: GET https://after.the.block \"HTTP/1.1 200 OK\"")

    assert budget.used() == 2


def test_daily_calls_expect_their_schema_request(reader, monkeypatch):
    import dataretrieval.waterdata as waterdata

    reserved = []
    budget = _budget(100, _FakeClock())
    monkeypatch.setattr(budget, "reserve", reserved.append)
    reader.request_budget = budget
    frame = pd.DataFrame(columns=["time", "value"])
    monkeypatch.setattr(waterdata, "get_daily", lambda **kw: (frame, None))
    monkeypatch.setattr(waterdata, "get_continuous", lambda **kw: (frame, None))

    reader._fetch_window("11447650", "00060", "D", "2024-01-01", "2024-01-02")
    reader._fetch_window("11447650", "00060", "E", "2024-01-01", "2024-01-02")

    assert reserved == [usgs.DAILY_CALL_REQUESTS, 1]


def test_budget_pause_holds_back_every_request():
    clock = _FakeClock()
    budget = _budget(10, clock)

    budget.pause(45.0)
    budget.reserve()

    assert clock.sleeps == [45.0]


def test_budget_raises_instead_of_waiting_past_the_deadline():
    clock = _FakeClock()
    budget = _budget(1, clock, deadline=50.0)
    budget.record()

    with pytest.raises(usgs.BudgetExhausted):
        budget.reserve()  # would have to wait 100s
    with pytest.raises(usgs.BudgetExhausted):
        budget.pause(60.0)
    assert clock.sleeps == []


class _RateLimited(Exception):
    status_code = 429

    def __init__(self, retry_after=None):
        super().__init__("HTTP 429: Too many requests")
        self.retry_after = retry_after


def _flaky(failures, error=None):
    state = {"calls": 0}

    def getter(**kwargs):
        state["calls"] += 1
        if state["calls"] <= failures:
            raise (error or _RateLimited(retry_after=5))
        return "frame", None

    return getter, state


def test_api_call_waits_out_a_429_and_retries(reader, monkeypatch):
    clock = _FakeClock()
    monkeypatch.setattr(usgs.time, "sleep", clock.sleep)
    reader.rate_limit_retries = 3
    getter, state = _flaky(2)

    assert reader._api_call("x", getter)[0] == "frame"
    assert state["calls"] == 3
    assert clock.sleeps == [5, 5]


def test_api_call_pauses_the_shared_budget_on_429(reader):
    clock = _FakeClock()
    reader.request_budget = _budget(100, clock)
    reader.rate_limit_retries = 1
    getter, _ = _flaky(1)

    reader._api_call("x", getter)

    assert clock.sleeps == [5.0]  # the budget slept once, for everyone


def test_api_call_under_a_budget_waits_out_a_long_retry_after(reader):
    clock = _FakeClock()
    reader.request_budget = _budget(100, clock)
    reader.rate_limit_retries = 1
    reader.rate_limit_max_wait = 10.0  # ignored under a budget: the window must reset
    getter, state = _flaky(1, _RateLimited(retry_after=1800))

    assert reader._api_call("x", getter)[0] == "frame"
    assert state["calls"] == 2 and clock.sleeps == [1800.0]


def test_api_call_under_a_budget_defers_when_the_reset_is_past_the_deadline(reader):
    clock = _FakeClock()
    reader.request_budget = _budget(100, clock, deadline=600.0)
    reader.rate_limit_retries = 1
    getter, _ = _flaky(1, _RateLimited(retry_after=1800))

    with pytest.raises(usgs.BudgetExhausted):
        reader._api_call("x", getter)


def test_api_call_releases_its_reservation_even_when_it_fails(reader):
    clock = _FakeClock()
    reader.request_budget = _budget(1, clock)
    getter, _ = _flaky(5, ValueError("bad request"))

    with pytest.raises(usgs.FetchError):
        reader._api_call("x", getter)
    reader.request_budget.reserve()  # would block forever if the slot leaked

    assert clock.sleeps == []


def test_api_call_gives_up_as_fetch_error(reader, monkeypatch):
    monkeypatch.setattr(usgs.time, "sleep", lambda s: None)
    reader.rate_limit_retries = 1
    getter, state = _flaky(5)

    with pytest.raises(usgs.FetchError):
        reader._api_call("x", getter)
    assert state["calls"] == 2


def test_api_call_does_not_wait_longer_than_max_wait(reader, monkeypatch):
    slept = []
    monkeypatch.setattr(usgs.time, "sleep", slept.append)
    reader.rate_limit_retries = 3
    reader.rate_limit_max_wait = 10.0
    getter, state = _flaky(1, _RateLimited(retry_after=1800))

    with pytest.raises(usgs.FetchError):
        reader._api_call("x", getter)
    assert state["calls"] == 1 and slept == []


def test_api_call_wraps_other_errors_without_retrying(reader):
    getter, state = _flaky(5, ValueError("bad request"))

    with pytest.raises(usgs.FetchError, match="bad request"):
        reader._api_call("x", getter)
    assert state["calls"] == 1


def test_failed_refresh_keeps_cached_data_and_does_not_touch_the_file(provisional_cache, monkeypatch):
    reader, _ = provisional_cache

    def _boom(*a, **k):
        raise usgs.FetchError("HTTP 429")

    monkeypatch.setattr(reader, "_fetch_data", _boom)
    path = reader.build_db_path("11447650", "00060", "D")
    old = time.time() - usgs.PROVISIONAL_TTL.total_seconds() - 60
    os.utime(path, (old, old))

    df = reader.read_station_data("11447650", "00060", "D", "2024-01-01", "2024-01-14")

    assert len(df) == 14 and usgs.provisional_start(df) == pd.Timestamp("2024-01-10")
    assert abs(os.path.getmtime(path) - old) < 1  # still stale: it will be retried


def test_interactive_reads_do_not_hammer_a_failing_api(provisional_cache, monkeypatch):
    reader, _ = provisional_cache
    calls = []

    def _boom(*a, **k):
        calls.append(1)
        raise usgs.FetchError("outage")

    monkeypatch.setattr(reader, "_fetch_data", _boom)

    for _ in range(3):
        reader.read_station_data(
            "11447650", "00060", "D", "2024-01-01", "2024-01-14", refresh_provisional=True
        )

    assert len(calls) == 1


def test_build_read_raises_after_saving_the_part_that_succeeded(provisional_cache, monkeypatch):
    reader, calls = provisional_cache
    good = reader._fetch_data

    def _fetch(site_no, param_cd, duration_code, start, end):
        if pd.Timestamp(start) < pd.Timestamp("2024-01-01"):  # the head request
            raise usgs.FetchError("HTTP 429")
        return good(site_no, param_cd, duration_code, start, end)

    monkeypatch.setattr(reader, "_fetch_data", _fetch)

    with pytest.raises(usgs.FetchError):
        reader.read_station_data(
            "11447650", "00060", "D", "2023-12-25", "2024-01-14",
            refresh_provisional=True, raise_on_error=True,
        )

    saved = reader.load_from_db("11447650", "00060", "D")
    assert usgs.provisional_start(saved) is None  # the provisional refresh was kept


def test_series_without_data_leave_a_marker_file_so_builds_rotate(reader, monkeypatch):
    monkeypatch.setattr(reader, "_fetch_data", lambda *a, **k: usgs._empty_series())

    out = reader.read_station_data("1", "00060", "D", "2024-01-01", "2024-01-05")

    assert len(out) == 0
    marker = reader.load_from_db("1", "00060", "D")
    assert len(marker) == 0 and isinstance(marker.index, pd.DatetimeIndex)
    assert os.path.exists(reader.build_db_path("1", "00060", "D"))


def test_a_failed_fetch_leaves_no_marker(reader, monkeypatch):
    def _boom(*a, **k):
        raise usgs.FetchError("HTTP 429")

    monkeypatch.setattr(reader, "_fetch_data", _boom)

    reader.read_station_data("1", "00060", "D", "2024-01-01", "2024-01-05")

    assert not os.path.exists(reader.build_db_path("1", "00060", "D"))  # retried first next time


def test_rows_cached_before_approval_was_stored_are_backfilled(reader, monkeypatch):
    now = pd.Timestamp.now().normalize()
    idx = pd.date_range(now - pd.Timedelta("20D"), now - pd.Timedelta("1D"), freq="D")
    approval = [None] * 15 + ["A"] * 5  # old rows unknown, then newer rows from a tail fill
    reader.save_to_db(_series(idx, 1.0, approval), "1", "00060", "D")
    calls = []

    def _fetch_data(site_no, param_cd, duration_code, start, end):
        calls.append(pd.Timestamp(start))
        return _series(pd.date_range(start, end, freq="D"), 2.0, "A")

    monkeypatch.setattr(reader, "_fetch_data", _fetch_data)

    df = reader.read_station_data(
        "1", "00060", "D", idx[0], idx[-1], refresh_provisional=True
    )

    assert calls[0] == idx[0]
    assert df["APPROVAL"].notna().all()
