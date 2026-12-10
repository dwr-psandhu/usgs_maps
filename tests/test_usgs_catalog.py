"""Catalog-building tests for usgs_maps (offline)."""

import geopandas as gpd
import pandas as pd
import pytest

from usgs_maps import build_job, usgs, usgs_cache_build


def test_param_helpers():
    assert usgs.param_name("00060") == "Discharge"
    assert usgs.param_unit("00060") == "cfs"
    # Unknown codes fall back to the bare code with an empty unit.
    assert usgs.param_name("99999") == "99999"
    assert usgs.param_unit("99999") == ""


def test_duration_mapping():
    assert usgs.duration_from_data_type("uv") == "E"
    assert usgs.duration_from_data_type("iv") == "E"
    assert usgs.duration_from_data_type("dv") == "D"
    assert usgs.duration_from_data_type("xx") == ""


def test_read_sites_catalog_columns(catalog_reader):
    catalog = catalog_reader.read_sites_catalog(state_cds=["ca"])
    assert isinstance(catalog, gpd.GeoDataFrame)
    assert len(catalog) == 3
    for col in usgs.CATALOG_COLUMNS:
        assert col in catalog.columns
    # site_no must be a string to preserve leading zeros
    assert catalog["site_no"].map(type).eq(str).all()
    # duration codes only E/D
    assert set(catalog["duration_code"]).issubset({"E", "D"})
    # geometry present and WGS84
    assert str(catalog.crs) == "EPSG:4326"


def test_read_sites_catalog_requires_filter(reader):
    try:
        reader.read_sites_catalog()
    except ValueError as exc:
        assert "state_cds or bbox" in str(exc)
    else:
        raise AssertionError("expected ValueError when no filter given")


def test_save_and_read_saved_catalog(catalog_reader):
    saved = catalog_reader.save_all_stations_info(state_cds=["ca"])
    assert len(saved) == 3
    reloaded = catalog_reader.read_saved_stations_info()
    assert isinstance(reloaded, gpd.GeoDataFrame)
    assert len(reloaded) == 3
    # leading-zero preservation across CSV roundtrip
    assert reloaded["site_no"].map(type).eq(str).all()
    assert "11303500" in set(reloaded["site_no"])


class TestCatalogProtection:
    """A failed NWIS query must never replace the last good catalog."""

    @staticmethod
    def _empty_catalog_result(monkeypatch):
        # What read_sites_catalog returns when every NWIS query failed or matched nothing.
        monkeypatch.setattr(
            usgs.Reader, "read_sites_catalog", lambda self, **kw: self._empty_catalog()
        )

    def test_empty_result_keeps_existing_catalog(self, reader, monkeypatch):
        good = pd.DataFrame({"site_no": ["11447650"], "param_cd": ["00060"]})
        good.to_csv(reader.catalog_csv_path(), index=False)
        before = open(reader.catalog_csv_path()).read()
        self._empty_catalog_result(monkeypatch)

        with pytest.raises(RuntimeError, match="no catalog rows"):
            reader.save_all_stations_info(state_cds=["ca"])

        assert open(reader.catalog_csv_path()).read() == before

    def test_build_with_failed_query_fails_and_records_status(self, tmp_path, monkeypatch):
        dbase = str(tmp_path / "usgs_db")
        self._empty_catalog_result(monkeypatch)

        with pytest.raises(RuntimeError):
            usgs_cache_build.run_build(dbase_dir=dbase, state_cds=["ca"])

        assert build_job.read_status(dbase)["state"] == "failed"

    def test_build_uses_saved_catalog_after_refresh_failure(
        self, catalog_reader, monkeypatch
    ):
        expected = catalog_reader.save_all_stations_info(state_cds=["ca"])
        self._empty_catalog_result(monkeypatch)

        actual = usgs_cache_build.build_catalog(
            catalog_reader, state_cds=["ca"]
        )

        assert len(actual) == len(expected) == 3

    def test_build_reuses_current_saved_catalog_without_nwis_call(
        self, catalog_reader, monkeypatch
    ):
        catalog_reader.save_all_stations_info(state_cds=["ca"])

        def unexpected(*args, **kwargs):
            raise AssertionError("fresh saved catalog should avoid NWIS")

        monkeypatch.setattr(
            usgs.Reader, "save_all_stations_info", unexpected
        )

        actual = usgs_cache_build.build_catalog(
            catalog_reader, state_cds=["ca"]
        )

        assert len(actual) == 3

    def test_dropped_response_is_retried(self, reader, monkeypatch):
        import dataretrieval.waterdata as waterdata

        monkeypatch.setattr(usgs, "CATALOG_QUERY_RETRY_DELAY", 0)
        calls = []

        def fake_get_combined_metadata(**kwargs):
            calls.append(kwargs)
            if len(calls) < 3:
                raise ConnectionError("Response ended prematurely")
            return pd.DataFrame({"monitoring_location_number": ["1"]}), None

        monkeypatch.setattr(waterdata, "get_combined_metadata", fake_get_combined_metadata)

        out = reader._fetch_site_catalog(["00060"], None, state="CA")

        assert len(calls) == 3
        assert list(out["monitoring_location_number"]) == ["1"]

    def test_gives_up_after_all_attempts(self, reader, monkeypatch):
        import dataretrieval.waterdata as waterdata

        monkeypatch.setattr(usgs, "CATALOG_QUERY_RETRY_DELAY", 0)
        calls = []

        def fake_get_combined_metadata(**kwargs):
            calls.append(1)
            raise ConnectionError("Response ended prematurely")

        monkeypatch.setattr(waterdata, "get_combined_metadata", fake_get_combined_metadata)

        assert reader._fetch_site_catalog(["00060"], None, state="CA") is None
        assert len(calls) == usgs.CATALOG_QUERY_ATTEMPTS

    def test_query_arguments(self, reader, monkeypatch):
        import dataretrieval.waterdata as waterdata

        seen = {}

        def fake_get_combined_metadata(**kwargs):
            seen.update(kwargs)
            return pd.DataFrame({"monitoring_location_number": ["1"]}), None

        monkeypatch.setattr(waterdata, "get_combined_metadata", fake_get_combined_metadata)

        reader._fetch_site_catalog(["00060", "00095"], "ST", state="CA")

        assert seen["state"] == "CA"
        assert seen["parameter_code"] == ["00060", "00095"]
        assert seen["site_type_code"] == "ST"
        assert set(seen["data_type"]) == {"Continuous values", "Daily values"}
        assert seen["skip_geometry"] is False

    def test_state_and_bbox_arguments_from_read_sites_catalog(self, reader, monkeypatch):
        seen = []

        def fake_fetch(self, param_cds, site_types, **major_filter):
            seen.append(major_filter)

        monkeypatch.setattr(usgs.Reader, "_fetch_site_catalog", fake_fetch)

        reader.read_sites_catalog(state_cds="ca")
        reader.read_sites_catalog(bbox="-122,37,-120,39")

        # lowercase state codes are normalized; bbox is passed as a float list
        assert seen == [{"state": "CA"}, {"bbox": [-122.0, 37.0, -120.0, 39.0]}]


class TestNormalizeCatalog:
    """Mapping of Water Data API combined-metadata rows to the catalog."""

    def test_series_selection(self, reader, fake_raw_catalog):
        catalog = reader._normalize_catalog(fake_raw_catalog, ["00060", "00065"])
        keys = set(zip(catalog["site_no"], catalog["param_cd"], catalog["duration_code"]))
        # 00065 daily max (stat 00001) is excluded; only mean daily + instantaneous remain
        assert keys == {
            ("11447650", "00060", "E"),
            ("11447650", "00060", "D"),
            ("11303500", "00065", "E"),
        }
        row = catalog[(catalog["site_no"] == "11447650") & (catalog["duration_code"] == "D")].iloc[0]
        assert row["stat_cd"] == "00003"
        assert row["data_type_cd"] == "dv"
        assert row["station_nm"] == "SACRAMENTO R A FREEPORT CA"
        assert row["site_tp_cd"] == "ST"
        assert row["unit"] == "cfs"
        assert row["dec_long_va"] == pytest.approx(-121.5008)
        assert row["begin_date"] == pd.Timestamp("1948-09-30 17:00")  # tz-naive Pacific (PDT)

    def test_param_filter_and_non_usgs_agencies_dropped(self, reader, fake_raw_catalog):
        raw = fake_raw_catalog
        raw.loc[2, "agency_code"] = "CA574"
        catalog = reader._normalize_catalog(raw, ["00060"])
        assert set(catalog["param_cd"]) == {"00060"}
        assert set(catalog["site_no"]) == {"11447650"}

    def test_sublocations_collapse_to_one_series(self, reader, fake_raw_catalog):
        raw = fake_raw_catalog.iloc[[0]].copy()
        sub = raw.copy()
        sub["sublocation_identifier"] = "West Fender"
        sub["begin"] = pd.to_datetime(["2001-01-01"], utc=True)
        sub["end"] = pd.to_datetime(["2030-01-01"], utc=True)
        combined = pd.concat([sub, raw], ignore_index=True)

        catalog = reader._normalize_catalog(combined, ["00060"])

        assert len(catalog) == 1
        # union of the two periods of record
        assert catalog["begin_date"].iloc[0] < pd.Timestamp("2002-01-01")
        assert catalog["end_date"].iloc[0] >= pd.Timestamp("2029-12-31")

    def test_missing_columns_gives_empty_catalog(self, reader):
        assert len(reader._normalize_catalog(pd.DataFrame({"x": [1]}), ["00060"])) == 0



def test_bbox_filter():
    df = pd.DataFrame(
        {
            "dec_lat_va": [38.0, 30.0],
            "dec_long_va": [-121.0, -100.0],
            "site_no": ["a", "b"],
        }
    )
    filtered = usgs._filter_bbox(df, "-122,37,-120,39")
    assert list(filtered["site_no"]) == ["a"]


def test_bbox_to_str_validation():
    assert usgs._bbox_to_str([-122, 37, -120, 39]) == "-122,37,-120,39"
    try:
        usgs._bbox_to_str([1, 2, 3])
    except ValueError:
        pass
    else:
        raise AssertionError("expected ValueError for malformed bbox")


def test_ignore_dataretrieval_warnings_reentrant():
    # Regression: the old implementation manually called __enter__() inside
    # the function body, so the `with` statement called __enter__() a second
    # time → "Cannot enter catch_warnings() twice".  Both calls must succeed.
    import warnings
    with usgs._ignore_dataretrieval_warnings():
        pass  # first use
    with usgs._ignore_dataretrieval_warnings():
        pass  # second use — would have crashed before the fix


def test_fetch_site_catalog_called_twice(catalog_reader):
    # Simulate querying two states in one cache-build run.
    # _fetch_site_catalog calls _ignore_dataretrieval_warnings each time;
    # with the broken implementation the second call raised
    # "Cannot enter catch_warnings() twice".
    catalog = catalog_reader.read_sites_catalog(state_cds=["ca", "nv"])
    assert len(catalog) > 0
