"""USGS NWIS Map Explorer — pn.serve entry-point.

Launch with::

    python usgsui.py [--address 0.0.0.0] [--port 80] [--no-show]

Reads the saved catalog (``usgs_db/usgs_sites_catalog.csv``) built by
``usgs_maps build-cache`` and serves the interactive dashboard.
"""

from __future__ import annotations

import argparse
import logging
from functools import lru_cache

logger = logging.getLogger(__name__)


@lru_cache(maxsize=1)
def _shared_usgs_catalog():
    """Read the immutable saved USGS catalog once per server process."""
    from usgs_maps import usgs

    catalog = usgs.Reader().read_saved_stations_info()
    return catalog.copy(deep=True)


def build_usgs_manager(time_range=None):
    """Build and return a fresh :class:`USGSDataUIManager` from the saved catalog."""
    from usgs_maps import usgs
    from usgs_maps.usgsuimgr import USGSDataUIManager

    reader = usgs.Reader()
    catalog, shared_catalog, reader = _shared_ui_catalog()
    catalog = catalog.copy(deep=True)
    logger.info("build_usgs_manager: catalog has %d series", len(catalog))

    return USGSDataUIManager(
        catalog,
        reader,
        time_range=time_range,
        shared_catalog=shared_catalog,
    )


@lru_cache(maxsize=1)
def _shared_ui_catalog():
    """Prebuild USGS references once and reuse them across browser sessions."""
    from usgs_maps import usgs
    from usgs_maps.usgsuimgr import USGSDataReferenceReader, USGSDataUIManager

    catalog = _shared_usgs_catalog().copy(deep=True)
    reader = usgs.Reader()
    template = USGSDataUIManager.__new__(USGSDataUIManager)
    template.dfcat = catalog
    template._dvue_reader = USGSDataReferenceReader(reader)
    crs = str(catalog.crs) if hasattr(catalog, "crs") else "EPSG:4326"
    dvue_catalog = template._build_dvue_catalog(crs)
    return catalog, dvue_catalog, reader


_SESSION_MANAGER = None


def _session_manager():
    """The per-process store of each browser's saved UI state (cookie `usgs_user_id`)."""
    global _SESSION_MANAGER
    if _SESSION_MANAGER is None:
        from pathlib import Path
        from dvue.session_persistence import SessionManager

        _SESSION_MANAGER = SessionManager(
            cookie_name="usgs_user_id",
            cache_dir=Path(__file__).parent / ".session_cache",
            persist=True,
        )
    return _SESSION_MANAGER

def make_usgs_app():
    """App factory: serve a loading shell now, build the explorer after connect.

    Nothing is stored per request, and the manager's data work runs in a worker
    thread (see :mod:`dvue.deferred`).  There is no in-memory session registry:
    reusing a page built for another Document is unsafe under Panel 1.11, and an
    entry per cookie-less Azure ping would leak a whole dashboard each.
    """
    import cartopy.crs as ccrs
    from dvue.dataui import DataUI
    from dvue.deferred import serve_shell_first

    def build_ui(manager):
        return DataUI(
            manager,
            crs=ccrs.PlateCarree(),
            station_id_column="site_no",
            initial_map_extent=(-122.65, 37.55, -121.15, 38.75),
        )

    serve_shell_first(
        "USGS NWIS Map Explorer",
        build_usgs_manager,
        build_ui,
        prepare_message="Loading saved USGS station and series metadata...",
        build_message="Building the station table, map, and plot controls...",
        session=_session_manager(),
    )


def main():
    import panel as pn
    from dvue.session_persistence import health_patterns, install_session_handler

    parser = argparse.ArgumentParser(
        description="USGS NWIS Map Explorer — Panel server",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--port", type=int, default=80, help="TCP port to serve on")
    parser.add_argument("--address", default="0.0.0.0", help="Network address to bind to")
    parser.add_argument(
        "--no-show", action="store_true",
        help="Do not open a browser window automatically",
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(name)-28s %(levelname)-8s %(message)s",
        datefmt="%H:%M:%S",
    )
    logger.info("Starting USGS NWIS Map Explorer on %s:%s", args.address, args.port)

    pn.extension(
        "tabulator", "codeeditor", notifications=True, design="material",
    )
    logger.info("Prebuilding shared USGS station catalog …")
    _shared_ui_catalog()
    install_session_handler(cookie_name="usgs_user_id")

    pn.serve(
        {"usgs-map-explorer": make_usgs_app},
        # /health is a plain Tornado route (no session); point the Azure health
        # check path at it so pings never build the app.
        extra_patterns=health_patterns("/health"),
        address=args.address,
        port=args.port,
        show=not args.no_show,
        allow_websocket_origin=["*"],
        title="USGS NWIS Map Explorer",
        # Bokeh's default (300s) expires the reconnect token after a few
        # minutes idle; the browser's automatic reconnect then fails
        # permanently with "Token is expired" until the page is reloaded.
        unused_session_lifetime_milliseconds=1_800_000,
        session_token_expiration=2_592_000,
    )


if __name__ == "__main__":
    main()
