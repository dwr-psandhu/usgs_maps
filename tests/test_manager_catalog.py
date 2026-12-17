"""USGSDataUIManager / catalog integration tests (offline)."""

import holoviews as hv
import numpy as np
import pandas as pd
import pytest

from usgs_maps.usgsuimgr import (
    PROVISIONAL_ALPHA,
    PROVISIONAL_ATTR,
    USGSDataReference,
    USGSDataReferenceReader,
    USGSDataUIManager,
)


def test_reference_from_catalog_row(fake_catalog):
    row = fake_catalog.iloc[0]
    ref = USGSDataReference.from_catalog_row(row)
    assert ref.site_no == row["site_no"]
    assert ref.param_cd == row["param_cd"]
    assert ref.duration_code == row["duration_code"]
    assert ref.name == f"{row['site_no']}/{row['param_cd']}/{row['duration_code']}"


def test_reference_requires_keys():
    try:
        USGSDataReference(site_no="11447650")  # missing param_cd, duration_code
    except ValueError as exc:
        assert "param_cd" in str(exc)
    else:
        raise AssertionError("expected ValueError for missing required attributes")


def test_manager_builds_catalog(fake_catalog, catalog_reader):
    mgr = USGSDataUIManager(fake_catalog, catalog_reader)
    cat = mgr.data_catalog
    assert len(cat._references) == len(fake_catalog)
    # lookup by name
    row = fake_catalog.iloc[0]
    name = f"{row['site_no']}/{row['param_cd']}/{row['duration_code']}"
    ref = cat.get(name)
    assert isinstance(ref, USGSDataReference)


def test_manager_get_data_reference_by_name(fake_catalog, catalog_reader):
    mgr = USGSDataUIManager(fake_catalog, catalog_reader)
    dfcat = mgr.data_catalog.to_dataframe().reset_index()
    row = dfcat.iloc[0]
    ref = mgr.get_data_reference(row)
    assert isinstance(ref, USGSDataReference)
    assert ref.name == row["name"]


def test_manager_can_clone_shared_catalog(fake_catalog, catalog_reader):
    original = USGSDataUIManager(fake_catalog, catalog_reader)

    cloned = USGSDataUIManager(
        fake_catalog,
        catalog_reader,
        shared_catalog=original.data_catalog,
    )

    assert cloned.data_catalog is not original.data_catalog
    assert list(cloned.data_catalog._references) == list(
        original.data_catalog._references
    )


def test_manager_loads_data_through_reference(fake_catalog, data_reader):
    # data_reader monkeypatches _fetch_raw; reuse it as the manager's reader.
    mgr = USGSDataUIManager(fake_catalog, data_reader)
    mgr.time_range = (pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-03"))
    row = fake_catalog[fake_catalog["duration_code"] == "E"].iloc[0]
    ref = mgr.data_catalog.get(
        f"{row['site_no']}/{row['param_cd']}/{row['duration_code']}"
    )
    df = ref.getData(time_range=mgr.time_range)
    assert len(df) > 0
    assert df.attrs.get("unit") == row["unit"]


def test_load_empty_data_has_datetimeindex(fake_catalog, reader, monkeypatch):
    """Regression: load() must return DatetimeIndex even when there is no data.

    When read_station_data returns an empty DataFrame (no data for the requested
    window) the old code returned pd.DataFrame(columns=[...]) which has a
    RangeIndex.  dvue's _process_curve_data then crashed with:
        TypeError: '>=' not supported between instances of 'numpy.ndarray' and 'Timestamp'
    """
    from usgs_maps import usgs

    def _no_data(self, site_no, param_cd, duration_code, start, end):
        return pd.DataFrame(columns=["VALUE"])

    monkeypatch.setattr(usgs.Reader, "read_station_data", _no_data)

    dvue_reader = USGSDataReferenceReader(reader)
    row = fake_catalog.iloc[0]
    ref = USGSDataReference.from_catalog_row(row, reader=dvue_reader)
    time_range = (pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-03"))
    df = ref.getData(time_range=time_range)

    # Must be a DatetimeIndex — never a RangeIndex
    assert isinstance(df.index, pd.DatetimeIndex), (
        f"Expected DatetimeIndex, got {type(df.index).__name__}"
    )
    assert len(df) == 0  # correctly empty
    assert df.attrs.get("unit") is not None


def test_process_curve_data_tolerates_range_index(fake_catalog, catalog_reader):
    """Regression: _process_curve_data must not crash on a non-DatetimeIndex frame.

    Even if a reader somehow returns a RangeIndex DataFrame, the dvue guard
    should log a warning and return the frame unchanged (not raise TypeError).
    """
    mgr = USGSDataUIManager(fake_catalog, catalog_reader)
    bad_df = pd.DataFrame({"value": [1.0, 2.0]})  # RangeIndex
    time_range = (pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-03"))
    row = fake_catalog.iloc[0].to_dict()
    # Must not raise
    result = mgr._process_curve_data(bad_df, row, time_range)
    assert result is not None


def _provisional_reader(reader, monkeypatch):
    """Reader whose IV fetch marks everything from 2024-01-02 12:00 as provisional."""
    def _fake_fetch_raw(site_no, param_cd, duration_code, start, end):
        idx = pd.date_range(start, end, freq="15min")
        out = pd.DataFrame(
            {
                "VALUE": np.linspace(1000, 2000, len(idx)),
                "APPROVAL": np.where(idx >= pd.Timestamp("2024-01-02 12:00"), "P", "A"),
                "LAST_MODIFIED": pd.Timestamp("2024-06-01"),
            },
            index=idx,
        )
        out.index.name = "datetime"
        return out

    monkeypatch.setattr(reader, "_fetch_raw", _fake_fetch_raw)
    return reader


def test_load_exposes_provisional_start_as_attr(fake_catalog, reader, monkeypatch):
    _provisional_reader(reader, monkeypatch)
    mgr = USGSDataUIManager(fake_catalog, reader)
    mgr.time_range = (pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-03"))
    row = mgr.data_catalog.to_dataframe().reset_index().query("duration_code == 'E'").iloc[0]

    data = mgr.get_data_reference(row).getData(time_range=mgr.time_range)

    assert list(data.columns) == [data.columns[0]]  # approval is not a data column
    assert data.attrs[PROVISIONAL_ATTR] == pd.Timestamp("2024-01-02 12:00")
    processed = mgr._process_curve_data(data, row, mgr.time_range)
    assert processed.attrs[PROVISIONAL_ATTR] == pd.Timestamp("2024-01-02 12:00")


@pytest.mark.parametrize("shared_axes", [True, False])
def test_provisional_part_is_drawn_with_reduced_alpha(
    fake_catalog, reader, monkeypatch, shared_axes
):
    from bokeh.models import GlyphRenderer, HoverTool

    _provisional_reader(reader, monkeypatch)
    mgr = USGSDataUIManager(fake_catalog, reader)
    mgr.shared_axes = shared_axes
    mgr.time_range = (pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-03"))
    sel = mgr.data_catalog.to_dataframe().reset_index().query("duration_code == 'E'").iloc[:1]
    row = sel.iloc[0]
    ref = mgr.get_data_reference(row)
    data = ref.getData(time_range=mgr.time_range)

    layout = mgr._make_plot_action().render(sel, [(row, ref, data)], mgr)

    fig = hv.render(layout)
    lines = {
        r.name: r.glyph.line_alpha
        for r in fig.select({"type": GlyphRenderer})
        if hasattr(r.glyph, "line_alpha")
    }
    alphas = {name.endswith("(provisional)"): alpha for name, alpha in lines.items()}
    assert alphas == {False: 1.0, True: PROVISIONAL_ALPHA}
    # the hover must still find the value column of the split curves
    tooltip_cols = [t[1] for hover in fig.select({"type": HoverTool}) for t in hover.tooltips]
    columns = {k for r in fig.select({"type": GlyphRenderer}) for k in r.data_source.data}
    assert any(col.split("@{")[1].split("}")[0] in columns for col in tooltip_cols if "@{" in col)


def test_provisional_toggle_off_draws_one_plain_curve(fake_catalog, reader, monkeypatch):
    from bokeh.models import GlyphRenderer

    _provisional_reader(reader, monkeypatch)
    mgr = USGSDataUIManager(fake_catalog, reader)
    mgr.show_provisional = False
    mgr.time_range = (pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-03"))
    sel = mgr.data_catalog.to_dataframe().reset_index().query("duration_code == 'E'").iloc[:1]
    row = sel.iloc[0]
    ref = mgr.get_data_reference(row)
    data = ref.getData(time_range=mgr.time_range)
    assert PROVISIONAL_ATTR in data.attrs  # the data still carries it; only the drawing changes

    layout = mgr._make_plot_action().render(sel, [(row, ref, data)], mgr)

    fig = hv.render(layout)
    lines = [r for r in fig.select({"type": GlyphRenderer}) if hasattr(r.glyph, "line_alpha")]
    assert len(lines) == 1
    assert lines[0].glyph.line_alpha == 1.0 and "provisional" not in lines[0].name
    assert len(lines[0].data_source.data["Time"]) == len(data)  # the whole series, no split


def test_provisional_toggle_is_in_the_plot_tab_and_persisted(fake_catalog, catalog_reader):
    mgr = USGSDataUIManager(fake_catalog, catalog_reader)

    plot_tab = mgr.get_widgets()["Plot"]

    def _widgets(obj):
        found = [obj] if hasattr(obj, "value") else []
        for child in getattr(obj, "objects", []):
            found += _widgets(child)
        return found

    assert any(w.name == "Distinguish provisional data" for w in _widgets(plot_tab))
    assert mgr.show_provisional is True  # on by default
    assert mgr._URL_PARAM_MAP["show_provisional"] == "sp"
    assert "show_provisional" not in USGSDataUIManager.__mro__[1]._URL_PARAM_MAP  # USGS only


def test_fully_approved_curve_is_a_single_opaque_curve(fake_catalog, data_reader):
    mgr = USGSDataUIManager(fake_catalog, data_reader)
    mgr.time_range = (pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-03"))
    sel = mgr.data_catalog.to_dataframe().reset_index().query("duration_code == 'E'").iloc[:1]
    row = sel.iloc[0]
    ref = mgr.get_data_reference(row)
    data = ref.getData(time_range=mgr.time_range)

    assert PROVISIONAL_ATTR not in data.attrs
    layout = mgr._make_plot_action().render(sel, [(row, ref, data)], mgr)
    assert not [e for e in layout.traverse(lambda e: e, [hv.Curve]) if "provisional" in e.label]


def test_default_window_uses_recent_non_future_catalog_year(
    fake_catalog, catalog_reader
):
    fake_catalog = fake_catalog.copy()
    fake_catalog["end_date"] = pd.to_datetime(fake_catalog["end_date"])
    fake_catalog.loc[0, "end_date"] = pd.Timestamp("2039-12-31")
    mgr = USGSDataUIManager(fake_catalog, catalog_reader)

    start, end = mgr.get_time_range(mgr.get_data_catalog())

    assert (pd.Timestamp(start).year, pd.Timestamp(end).year) == (2023, 2024)
