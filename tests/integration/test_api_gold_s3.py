"""REST API reading the Gold Delta table that the batch pipeline wrote to LocalStack S3."""

import polars as pl
import pytest
from _helpers import GAME_ID, SEASON
from fastapi.testclient import TestClient

from api.app.main import create_app

pytestmark = pytest.mark.integration

P = "/api/v1"


@pytest.fixture
def client(lakehouse, monkeypatch):
    monkeypatch.setenv("GOLD_DELTA_PATH", lakehouse["gold_table"])
    monkeypatch.setenv("LIVE_CONSUMER_ENABLED", "false")
    with TestClient(create_app()) as c:
        yield c


def test_ready_reaches_the_gold_table(client, lakehouse):
    resp = client.get(f"{P}/health/ready")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ready", "gold_path": lakehouse["gold_table"]}


def test_seasons(client):
    resp = client.get(f"{P}/seasons")
    assert resp.status_code == 200
    assert resp.json() == {"seasons": [SEASON]}


def test_boxscore_matches_gold(client, lakehouse):
    gold = lakehouse["gold"]
    resp = client.get(f"{P}/games/{GAME_ID}/boxscore")
    assert resp.status_code == 200
    body = resp.json()

    assert body["game_id"] == GAME_ID
    assert body["season"] == SEASON
    assert len(body["teams"]) == 2
    lines = [p for t in body["teams"] for p in t["players"]]
    assert {int(p["player_id"]) for p in lines} == set(gold["player_id"].to_list())

    expected_pts = dict(gold.group_by("team").agg(pl.col("pts").sum()).iter_rows())
    assert {t["team"]: t["pts"] for t in body["teams"]} == expected_pts


def test_unknown_game_is_404(client):
    assert client.get(f"{P}/games/NOPE/boxscore").status_code == 404


def test_plus_minus_leaders(client, lakehouse):
    gold = lakehouse["gold"]
    resp = client.get(f"{P}/leaders", params={"stat": "plus_minus", "limit": 3})
    assert resp.status_code == 200
    body = resp.json()

    assert (body["season"], body["stat"], body["mode"]) == (SEASON, "plus_minus", "season")
    values = [item["value"] for item in body["items"]]
    assert len(values) == 3
    assert values == sorted(values, reverse=True)
    assert values[0] == gold["plus_minus"].max()
