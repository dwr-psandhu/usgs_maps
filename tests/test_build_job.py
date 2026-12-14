"""Tests for out-of-band cache build support (atomic writes, lock, status)."""

import json
import os
import time

import pandas as pd
import pytest

from usgs_maps import build_job, usgs, usgs_cache_build


@pytest.fixture()
def dbase(tmp_path):
    return str(tmp_path / "usgs_db")


class TestAtomicWrites:
    def test_parquet_roundtrip_leaves_no_temp_files(self, tmp_path):
        path = str(tmp_path / "a__00060__E.prq")
        build_job.atomic_to_parquet(pd.DataFrame({"VALUE": [1.0, 2.0]}), path)

        assert pd.read_parquet(path)["VALUE"].tolist() == [1.0, 2.0]
        assert os.listdir(tmp_path) == ["a__00060__E.prq"]

    def test_failed_write_keeps_previous_file(self, tmp_path):
        path = str(tmp_path / "a__00060__E.prq")
        build_job.atomic_to_parquet(pd.DataFrame({"VALUE": [1.0]}), path)

        def broken_write(tmp):
            with open(tmp, "w") as f:
                f.write("partial")
            raise OSError("disk full")

        with pytest.raises(OSError):
            build_job._atomic_write(path, broken_write)

        assert pd.read_parquet(path)["VALUE"].tolist() == [1.0]
        assert os.listdir(tmp_path) == ["a__00060__E.prq"]

    def test_reader_save_to_db_is_atomic(self, dbase):
        reader = usgs.Reader(dbase_dir=dbase)
        reader.save_to_db(pd.DataFrame({"VALUE": [3.0]}), "11447650", "00060", "E")

        assert reader.load_from_db("11447650", "00060", "E")["VALUE"].tolist() == [3.0]
        assert [f for f in os.listdir(dbase) if f.endswith(".tmp")] == []


class TestBuildLock:
    def test_second_build_is_refused_until_released(self, dbase):
        os.makedirs(dbase)
        with build_job.BuildLock(dbase):
            with pytest.raises(build_job.BuildLockedError):
                build_job.BuildLock(dbase).acquire()
        build_job.BuildLock(dbase).acquire().release()

    def test_stale_lock_is_taken_over(self, dbase):
        os.makedirs(dbase)
        lock_path = os.path.join(dbase, build_job.LOCK_NAME)
        open(lock_path, "w").close()
        old = time.time() - build_job.STALE_AFTER_SECONDS - 60
        os.utime(lock_path, (old, old))

        with build_job.BuildLock(dbase):
            assert os.path.exists(lock_path)

    def test_heartbeat_keeps_lock_fresh(self, dbase):
        os.makedirs(dbase)
        with build_job.BuildLock(dbase) as lock:
            old = time.time() - build_job.STALE_AFTER_SECONDS - 60
            os.utime(lock.path, (old, old))
            lock.heartbeat()
            with pytest.raises(build_job.BuildLockedError):
                build_job.BuildLock(dbase).acquire()


class TestRunLockedBuild:
    def test_success_records_status_and_releases_lock(self, dbase):
        build_job.run_locked_build(
            dbase, lambda hb: {"ok": 9, "failed": 1, "failed_items": ["x"]}, name="usgs"
        )

        status = build_job.read_status(dbase)
        assert status["state"] == "success"
        assert (status["ok"], status["failed"], status["failed_items"]) == (9, 1, ["x"])
        assert not os.path.exists(os.path.join(dbase, build_job.LOCK_NAME))

    def test_exception_is_recorded_and_reraised(self, dbase):
        def boom(heartbeat):
            raise ValueError("NWIS down")

        with pytest.raises(ValueError):
            build_job.run_locked_build(dbase, boom)

        status = build_job.read_status(dbase)
        assert status["state"] == "failed" and "NWIS down" in status["error"]
        assert not os.path.exists(os.path.join(dbase, build_job.LOCK_NAME))

    def test_mostly_failing_build_is_flagged(self, dbase):
        with pytest.raises(RuntimeError):
            build_job.run_locked_build(dbase, lambda hb: {"ok": 1, "failed": 9})

        assert build_job.read_status(dbase)["state"] == "failed"

    def test_overlapping_build_is_refused(self, dbase):
        def inner(heartbeat):
            with pytest.raises(build_job.BuildLockedError):
                build_job.run_locked_build(dbase, lambda hb: {})
            return {"ok": 1}

        build_job.run_locked_build(dbase, inner)
        # the refused build must not have overwritten the running build's status
        assert build_job.read_status(dbase)["state"] == "success"


class TestDownloadAllSeries:
    class FakeReader:
        def __init__(self):
            self.calls = []

        def read_station_data(self, site_no, param_cd, duration_code, start, end, **kwargs):
            self.calls.append(site_no)
            self.kwargs = kwargs
            if site_no == "bad":
                raise RuntimeError("no data")

    def test_counts_failures_and_heartbeats(self):
        catalog = pd.DataFrame(
            {
                "site_no": ["1", "bad", "2"],
                "param_cd": ["00060"] * 3,
                "duration_code": ["E"] * 3,
            }
        )
        beats = []

        result = usgs_cache_build.download_all_series(
            self.FakeReader(), catalog, "2024-01-01", "2024-01-02", heartbeat=lambda: beats.append(1)
        )

        assert (result["ok"], result["failed"]) == (2, 1)
        assert result["failed_items"] == ["bad/00060/E"]
        assert len(beats) == 3

    def test_refetch_is_passed_through_and_provisional_refresh_forced(self):
        catalog = pd.DataFrame(
            {"site_no": ["1"], "param_cd": ["00060"], "duration_code": ["E"]}
        )
        reader = self.FakeReader()

        usgs_cache_build.download_all_series(
            reader, catalog, "2024-01-01", "2024-01-02", refetch="90D"
        )

        assert reader.kwargs == {
            "refetch": "90D", "refresh_provisional": True, "raise_on_error": True
        }

    def test_bad_refetch_fails_before_downloading(self):
        reader = self.FakeReader()
        catalog = pd.DataFrame(
            {"site_no": ["1"], "param_cd": ["00060"], "duration_code": ["E"]}
        )

        with pytest.raises(ValueError):
            usgs_cache_build.download_all_series(reader, catalog, refetch="soon")

        assert reader.calls == []

    def test_run_build_writes_status_under_lock(self, dbase, monkeypatch):
        catalog = pd.DataFrame(
            {"site_no": ["1"], "param_cd": ["00060"], "duration_code": ["E"]}
        )
        monkeypatch.setattr(usgs_cache_build, "build_catalog", lambda *a, **k: catalog)
        monkeypatch.setattr(
            usgs.Reader, "read_station_data", lambda self, *a, **k: pd.DataFrame()
        )

        out = usgs_cache_build.run_build(dbase_dir=dbase, state_cds=["ca"])

        assert out is catalog
        status = json.loads(open(os.path.join(dbase, build_job.STATUS_NAME)).read())
        assert status["state"] == "success" and status["ok"] == 1


class TestPacedDownload:
    """Series are throttled, stalest first, and left for the next run when time is up."""

    class PacedReader:
        def __init__(self, tmp_path, outcomes):
            self.tmp_path = tmp_path
            self.outcomes = outcomes
            self.order = []
            self.request_budget = None

        def build_db_path(self, site_no, param_cd, duration_code):
            return str(self.tmp_path / f"{site_no}.prq")

        def read_station_data(self, site_no, *a, **k):
            self.order.append(site_no)
            outcome = self.outcomes.get(site_no)
            if outcome == "fail":
                raise usgs.FetchError("HTTP 429")
            if outcome == "defer":
                raise usgs.BudgetExhausted("out of time")

    def _catalog(self, sites):
        return pd.DataFrame(
            {"site_no": sites, "param_cd": "00060", "duration_code": "E"}
        )

    def test_stalest_cache_files_are_processed_first(self, tmp_path):
        for site, age in (("new", 10), ("old", 5000), ("mid", 500)):
            path = tmp_path / f"{site}.prq"
            path.write_bytes(b"")
            t = time.time() - age
            os.utime(path, (t, t))
        reader = self.PacedReader(tmp_path, {})

        usgs_cache_build.download_all_series(
            reader, self._catalog(["new", "mid", "none", "old"]), "2024-01-01", "2024-01-02"
        )

        # a missing file is the stalest of all
        assert reader.order[0] == "none"
        assert reader.order[1:] == ["old", "mid", "new"]

    def test_fetch_failures_count_as_failed_and_deferred_work_does_not(self, tmp_path):
        reader = self.PacedReader(tmp_path, {"b": "fail", "c": "defer"})

        result = usgs_cache_build.download_all_series(
            reader, self._catalog(["a", "b", "c"]), "2024-01-01", "2024-01-02"
        )

        assert (result["ok"], result["failed"], result["deferred"]) == (1, 1, 1)
        assert result["failed_items"] == ["b/00060/E"]

    def test_reader_is_given_a_request_budget(self, tmp_path):
        reader = self.PacedReader(tmp_path, {})

        usgs_cache_build.download_all_series(
            reader, self._catalog(["a"]), "2024-01-01", "2024-01-02",
            max_requests_per_hour=120, max_runtime_hours=2,
        )

        assert reader.request_budget.max_requests == 120
        assert reader.request_budget.deadline is not None
        assert reader.rate_limit_retries == usgs_cache_build.BUILD_RATE_LIMIT_RETRIES
