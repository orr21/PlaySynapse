"""Renders every dashboard page against a synthetic local Delta table (no S3 needed)."""

import importlib
import os
import sys
from datetime import date
from pathlib import Path

import pytest

pytest.importorskip("streamlit")
pytest.importorskip("deltalake")

import polars as pl  # noqa: E402
from sample_data import build_sample_rows  # noqa: E402
from streamlit.testing.v1 import AppTest  # noqa: E402

VIEWS = Path(__file__).parent / "views"
PAGES = ["overview", "players", "games", "teams"]


@pytest.fixture(scope="module")
def gold_path(tmp_path_factory):
    path = str(tmp_path_factory.mktemp("gold") / "delta")
    frames = [
        build_sample_rows(n_games=12, players_per_team=5, season="2025-26", start=date(2025, 11, 1)),
        build_sample_rows(n_games=6, players_per_team=5, seed=3, season="2024-25", start=date(2024, 11, 1)),
    ]
    pl.concat(frames).write_delta(path, delta_write_options={"partition_by": ["season"]})
    previous = os.environ.get("GOLD_DELTA_PATH")
    os.environ["GOLD_DELTA_PATH"] = path
    for name in ("data", "components"):
        sys.modules.pop(name, None)
    importlib.import_module("data")
    yield path
    if previous is None:
        os.environ.pop("GOLD_DELTA_PATH", None)
    else:
        os.environ["GOLD_DELTA_PATH"] = previous
    for name in ("data", "components"):
        sys.modules.pop(name, None)


def test_storage_options_skip_cloud_settings_for_local_paths(gold_path):
    import data

    assert data.get_storage_options(gold_path) == {}
    assert "AWS_REGION" in data.get_storage_options()
    assert "AWS_REGION" in data.get_storage_options("s3://bucket/key")
    assert data.get_seasons() == ["2025-26", "2024-25"]


@pytest.mark.parametrize("page", PAGES)
def test_page_renders_without_exceptions(gold_path, page):
    at = AppTest.from_file(str(VIEWS / f"{page}.py"), default_timeout=60).run()
    assert not at.exception, [e.value for e in at.exception]
    assert not at.error, [e.value for e in at.error]


def test_season_switch_and_players_empty_state(gold_path):
    at = AppTest.from_file(str(VIEWS / "players.py"), default_timeout=60).run()
    at.selectbox(key="season").set_value("2024-25").run()
    assert not at.exception
    at.text_input(key="p_q").set_value("zzz-no-such-player").run()
    assert not at.exception
    assert any("No players match" in m.value for m in at.markdown)


def test_profile_dialog_opens_from_query_param(gold_path):
    at = AppTest.from_file(str(VIEWS / "players.py"), default_timeout=60)
    at.query_params["player"] = "1001"
    at.run()
    assert not at.exception, [e.value for e in at.exception]
