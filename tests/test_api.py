"""Tests for the PlaySynapse FastAPI service (api/), using an in-memory Gold repository."""

import asyncio
import json
import sys
from datetime import date
from pathlib import Path

import polars as pl
import pytest
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:  # `pytest` (without `python -m`) does not add the repo root
    sys.path.insert(0, str(ROOT))

from api.app import analytics  # noqa: E402
from api.app.config import Settings, load_settings  # noqa: E402
from api.app.deps import get_repository  # noqa: E402
from api.app.live import KinesisConsumer, LiveHub, format_sse, sse_stream  # noqa: E402
from api.app.main import create_app  # noqa: E402
from api.app.repository import (  # noqa: E402
    DeltaGoldRepository,
    GoldUnavailable,
    InMemoryGoldRepository,
    TTLCache,
    normalize_gold,
)
from playsynapse.schemas import DASHBOARD_GOLD_SCHEMA  # noqa: E402

P = "/api/v1"
COLS = [
    "game_id", "player_id", "player_name", "team", "game_date", "season", "opponent",
    "pts", "reb", "ast", "stl", "blk", "tov",
    "fga", "fgm", "3pa", "3pm", "fta", "ftm", "plus_minus",
]  # fmt: skip


def line(game, d, season, pid, name, team, opp, pts, reb, ast, fgm, fga, tpm, tpa, ftm, fta, pm,
         stl=0, blk=0, tov=0):  # fmt: skip
    return (game, pid, name, team, d, season, opp, pts, reb, ast, stl, blk, tov,
            fga, fgm, tpa, tpm, fta, ftm, pm)  # fmt: skip


ROWS = [
    # G1 2024-25 BOS 112 - NYK 100
    line("G1", date(2024, 10, 22), "2024-25", 1, "Jayson Tatum", "BOS", "NYK", 30, 8, 5, 10, 20, 3, 8, 7, 8, 10, stl=2),
    line("G1", date(2024, 10, 22), "2024-25", 2, "Jaylen Brown", "BOS", "NYK", 82, 5, 4, 30, 50, 1, 1, 1, 1, 12, blk=1),
    line("G1", date(2024, 10, 22), "2024-25", 3, "Jalen Brunson", "NYK", "BOS", 40, 3, 9, 14, 25, 2, 6, 10, 10, -12),
    line("G1", date(2024, 10, 22), "2024-25", 9, "Nick Traded", "NYK", "BOS", 60, 12, 2, 20, 40, 0, 0, 20, 20, -12),
    # G2 2024-25 BOS 70 - MIA 30
    line("G2", date(2024, 10, 24), "2024-25", 1, "Jayson Tatum", "BOS", "MIA", 20, 10, 7, 7, 20, 2, 6, 4, 4, -4, stl=1),
    line("G2", date(2024, 10, 24), "2024-25", 2, "Jaylen Brown", "BOS", "MIA", 50, 6, 2, 18, 30, 4, 8, 10, 12, 20),
    line("G2", date(2024, 10, 24), "2024-25", 5, "Bam Adebayo", "MIA", "BOS", 10, 15, 3, 4, 10, 0, 0, 2, 4, -20, blk=3),
    line("G2", date(2024, 10, 24), "2024-25", 9, "Nick Traded", "MIA", "BOS", 20, 9, 1, 8, 15, 0, 0, 4, 5, -20),
    # G3 2023-24 BOS 25 - NYK 10
    line("G3", date(2024, 1, 1), "2023-24", 1, "Jayson Tatum", "BOS", "NYK", 25, 7, 6, 9, 18, 2, 5, 5, 6, 15),
    line("G3", date(2024, 1, 1), "2023-24", 3, "Jalen Brunson", "NYK", "BOS", 10, 2, 8, 4, 12, 0, 2, 2, 2, -15),
]  # fmt: skip


@pytest.fixture
def gold_df():
    return pl.DataFrame(ROWS, schema=COLS, orient="row").cast(
        {k: v for k, v in DASHBOARD_GOLD_SCHEMA.items() if k in COLS}
    )


@pytest.fixture
def hub():
    return LiveHub(buffer_size=3, queue_size=2)


@pytest.fixture
def client(gold_df, hub):
    app = create_app(settings=Settings(live_consumer_enabled=False, live_heartbeat_seconds=0.05))
    app.state.hub = hub
    app.dependency_overrides[get_repository] = lambda: InMemoryGoldRepository(gold_df)
    with TestClient(app) as c:
        yield c


def err(resp, status, code):
    assert resp.status_code == status, resp.text
    body = resp.json()
    assert set(body) == {"error"}
    assert body["error"]["code"] == code
    return body["error"]


# ---------------------------------------------------------------- health / seasons
def test_health_and_ready(client):
    assert client.get(f"{P}/health").json() == {"status": "ok"}
    r = client.get(f"{P}/health/ready")
    assert r.status_code == 200 and r.json()["status"] == "ready"


def test_ready_returns_503_when_gold_unreachable():
    class Broken(InMemoryGoldRepository):
        def check(self):
            raise GoldUnavailable("down")

    app = create_app(settings=Settings(live_consumer_enabled=False))
    app.dependency_overrides[get_repository] = lambda: Broken(
        pl.DataFrame(schema=DASHBOARD_GOLD_SCHEMA)
    )
    r = TestClient(app).get(f"{P}/health/ready")
    err(r, 503, "unavailable")


def test_delta_repository_unavailable_maps_to_503(tmp_path):
    app = create_app(
        settings=Settings(gold_path=str(tmp_path / "nope"), live_consumer_enabled=False)
    )
    app.state.repository = DeltaGoldRepository(str(tmp_path / "nope"), {}, 1.0)
    c = TestClient(app)
    err(c.get(f"{P}/health/ready"), 503, "unavailable")
    err(c.get(f"{P}/seasons"), 503, "unavailable")


def test_seasons_desc(client):
    assert client.get(f"{P}/seasons").json() == {"seasons": ["2024-25", "2023-24"]}


def test_season_games_scores_and_filters(client):
    r = client.get(f"{P}/seasons/2024-25/games")
    body = r.json()
    assert body["total"] == 2 and body["limit"] == 50 and body["offset"] == 0
    # newest first
    assert [g["game_id"] for g in body["items"]] == ["G2", "G1"]
    g2 = body["items"][0]
    assert g2["game_date"] == "2024-10-24"
    assert g2["teams"] == ["BOS", "MIA"]
    assert {s["team"]: s["pts"] for s in g2["scores"]} == {"BOS": 70, "MIA": 30}
    g1 = body["items"][1]
    assert {s["team"]: s["pts"] for s in g1["scores"]} == {"BOS": 112, "NYK": 100}

    by_date = client.get(f"{P}/seasons/2024-25/games", params={"date": "2024-10-22"}).json()
    assert [g["game_id"] for g in by_date["items"]] == ["G1"]
    by_team = client.get(f"{P}/seasons/2024-25/games", params={"team": "mia"}).json()
    assert [g["game_id"] for g in by_team["items"]] == ["G2"]
    # filtering by team keeps both teams' scores of the game
    assert len(by_team["items"][0]["scores"]) == 2


def test_season_games_pagination(client):
    r = client.get(f"{P}/seasons/2024-25/games", params={"limit": 1, "offset": 1}).json()
    assert r["total"] == 2 and [g["game_id"] for g in r["items"]] == ["G1"]
    err(client.get(f"{P}/seasons/2024-25/games", params={"limit": 501}), 422, "validation_error")
    err(client.get(f"{P}/seasons/2024-25/games", params={"limit": 0}), 422, "validation_error")
    err(client.get(f"{P}/seasons/2024-25/games", params={"offset": -1}), 422, "validation_error")


def test_season_games_unknown_season_404(client):
    e = err(client.get(f"{P}/seasons/1999-00/games"), 404, "not_found")
    assert "1999-00" in e["message"]


# ---------------------------------------------------------------- boxscore
def test_boxscore_groups_by_team(client):
    r = client.get(f"{P}/games/G1/boxscore")
    assert r.status_code == 200
    body = r.json()
    assert body["game_id"] == "G1" and body["season"] == "2024-25"
    teams = {t["team"]: t for t in body["teams"]}
    assert set(teams) == {"BOS", "NYK"}
    assert teams["BOS"]["pts"] == 112 and teams["BOS"]["opponent"] == "NYK"
    assert [p["player_name"] for p in teams["BOS"]["players"]] == ["Jaylen Brown", "Jayson Tatum"]
    tatum = teams["BOS"]["players"][1]
    assert tatum["tpm"] == 3 and tatum["tpa"] == 8
    assert tatum["pct_fg"] == 0.5 and tatum["pct_3"] == 0.375 and tatum["pct_ft"] == 0.875
    assert tatum["plus_minus"] == 10


def test_boxscore_unknown_game_404(client):
    err(client.get(f"{P}/games/NOPE/boxscore"), 404, "not_found")


# ---------------------------------------------------------------- players
def test_player_stats_season_averages_math(client):
    r = client.get(f"{P}/players/stats", params={"season": "2024-25", "search": "tatum"})
    body = r.json()
    assert body["total"] == 1
    t = body["items"][0]
    assert t["gp"] == 2 and t["pts"] == 25.0 and t["reb"] == 9.0 and t["ast"] == 6.0
    assert t["stl"] == 1.5
    assert t["plus_minus"] == 3.0
    assert (t["fgm"], t["fga"]) == (17, 40)
    assert t["pct_fg"] == 0.425  # 17/40 from summed makes/attempts, not the mean of pcts
    assert t["pct_3"] == 0.357  # 5/14
    assert t["pct_ft"] == 0.917  # 11/12


def test_player_stats_defaults_to_latest_season_and_sorts(client):
    body = client.get(f"{P}/players/stats").json()
    # latest season, sorted by pts desc: Brown 66, Traded (60,20 separate teams)...
    pts = [i["pts"] for i in body["items"]]
    assert pts == sorted(pts, reverse=True)
    assert body["items"][0]["player_name"] == "Jaylen Brown" and body["items"][0]["pts"] == 66.0
    asc = client.get(f"{P}/players/stats", params={"sort": "pts", "order": "asc"}).json()
    assert [i["pts"] for i in asc["items"]] == sorted(pts)


def test_player_stats_traded_player_has_row_per_team(client):
    body = client.get(f"{P}/players/stats", params={"search": "traded"}).json()
    assert {(i["team"], i["pts"]) for i in body["items"]} == {("NYK", 60.0), ("MIA", 20.0)}


def test_player_stats_zero_attempts_yield_zero_pct(client):
    body = client.get(f"{P}/players/stats", params={"search": "traded", "team": "NYK"}).json()
    item = body["items"][0]
    assert item["tpa"] == 0 and item["pct_3"] == 0.0


def test_player_stats_game_mode_team_filter_and_pagination(client):
    params = {"season": "2024-25", "mode": "game", "team": "BOS", "sort": "pts"}
    body = client.get(f"{P}/players/stats", params=params).json()
    assert body["total"] == 4
    assert [i["pts"] for i in body["items"]] == [82, 50, 30, 20]
    assert body["items"][0]["game_id"] == "G1"
    page2 = client.get(f"{P}/players/stats", params={**params, "limit": 2, "offset": 2}).json()
    assert [i["pts"] for i in page2["items"]] == [30, 20] and page2["total"] == 4


def test_player_stats_validation_errors(client):
    err(client.get(f"{P}/players/stats", params={"sort": "bogus"}), 422, "validation_error")
    err(
        client.get(f"{P}/players/stats", params={"mode": "game", "sort": "gp"}),
        422,
        "validation_error",
    )
    err(client.get(f"{P}/players/stats", params={"sort": "game_date"}), 422, "validation_error")
    err(client.get(f"{P}/players/stats", params={"limit": 1000}), 422, "validation_error")
    err(client.get(f"{P}/players/stats", params={"season": "1999-00"}), 404, "not_found")


def test_player_detail(client):
    body = client.get(f"{P}/players/1", params={"season": "2024-25"}).json()
    assert body["player_name"] == "Jayson Tatum" and body["season"] == "2024-25"
    assert body["available_seasons"] == ["2024-25", "2023-24"]
    assert body["averages"]["pts"] == 25.0 and body["averages"]["gp"] == 2
    assert [g["game_id"] for g in body["game_log"]] == ["G2", "G1"]  # newest first
    # no season -> latest season of the player
    assert client.get(f"{P}/players/3").json()["season"] == "2024-25"
    assert (
        client.get(f"{P}/players/1", params={"season": "2023-24"}).json()["averages"]["pts"] == 25.0
    )


def test_player_detail_traded_player_combines_teams(client):
    body = client.get(f"{P}/players/9").json()
    assert body["averages"]["pts"] == 40.0 and body["averages"]["gp"] == 2
    assert body["averages"]["team"] == "MIA"  # team of the most recent game
    assert {t["team"] for t in body["by_team"]} == {"NYK", "MIA"}


def test_player_detail_404s(client):
    err(client.get(f"{P}/players/999"), 404, "not_found")
    err(client.get(f"{P}/players/1", params={"season": "1999-00"}), 404, "not_found")
    # player exists but not in that (valid) season
    err(client.get(f"{P}/players/5", params={"season": "2023-24"}), 404, "not_found")


# ---------------------------------------------------------------- teams / leaders
def test_teams_summary(client):
    body = client.get(f"{P}/teams", params={"season": "2024-25"}).json()
    assert body["season"] == "2024-25"
    teams = {t["team"]: t for t in body["teams"]}
    assert set(teams) == {"BOS", "NYK", "MIA"}
    bos = teams["BOS"]
    assert bos["players"] == 2 and bos["games"] == 2
    assert bos["avg_pts"] == 91.0  # (112 + 70) / 2
    assert bos["avg_reb"] == 14.5 and bos["avg_ast"] == 9.0
    assert bos["fg_pct"] == round((10 + 30 + 7 + 18) / (20 + 50 + 20 + 30), 3)
    assert [t["team"] for t in body["teams"]] == ["NYK", "BOS", "MIA"]  # avg_pts desc (100, 91, 30)
    assert client.get(f"{P}/teams").json()["season"] == "2024-25"
    err(client.get(f"{P}/teams", params={"season": "1999-00"}), 404, "not_found")


def test_leaders_season_and_game(client):
    body = client.get(
        f"{P}/leaders", params={"season": "2024-25", "stat": "pts", "limit": 2}
    ).json()
    assert body["mode"] == "season" and body["stat"] == "pts"
    assert [(i["rank"], i["player_name"], i["value"]) for i in body["items"]] == [
        (1, "Jaylen Brown", 66.0),
        (2, "Jalen Brunson", 40.0),  # tie with Nick Traded (40.0) -> name order
    ]
    assert body["items"][0]["gp"] == 2

    g = client.get(
        f"{P}/leaders", params={"season": "2024-25", "mode": "game", "stat": "reb", "limit": 1}
    ).json()
    top = g["items"][0]
    assert top["value"] == 15 and top["player_name"] == "Bam Adebayo" and top["game_id"] == "G2"
    assert top["opponent"] == "BOS"

    pm = client.get(f"{P}/leaders", params={"stat": "plus_minus"}).json()
    assert pm["items"][0]["player_name"] == "Jaylen Brown"  # (12 + 20) / 2

    mg = client.get(f"{P}/leaders", params={"min_games": 2, "limit": 100}).json()
    assert all(i["gp"] >= 2 for i in mg["items"])


def test_leaders_validation(client):
    err(client.get(f"{P}/leaders", params={"stat": "tov"}), 422, "validation_error")
    err(client.get(f"{P}/leaders", params={"limit": 101}), 422, "validation_error")
    err(client.get(f"{P}/leaders", params={"season": "1999-00"}), 404, "not_found")


def test_unknown_route_uses_error_envelope(client):
    err(client.get(f"{P}/nope"), 404, "not_found")


def test_cors_and_gzip(gold_df):
    app = create_app(
        settings=Settings(cors_origins=["https://a.test"], live_consumer_enabled=False)
    )
    app.dependency_overrides[get_repository] = lambda: InMemoryGoldRepository(gold_df)
    c = TestClient(app)
    r = c.get(f"{P}/seasons", headers={"Origin": "https://a.test"})
    assert r.headers["access-control-allow-origin"] == "https://a.test"
    assert (
        "access-control-allow-origin"
        not in c.get(f"{P}/seasons", headers={"Origin": "https://b.test"}).headers
    )
    big = c.get(
        f"{P}/players/stats",
        params={"mode": "game", "season": "2024-25"},
        headers={"Accept-Encoding": "gzip"},
    )
    assert big.headers.get("content-encoding") == "gzip"


def test_openapi_has_tags_and_paths(client):
    spec = client.get("/openapi.json").json()
    assert {t["name"] for t in spec["tags"]} >= {
        "health",
        "seasons",
        "games",
        "players",
        "teams",
        "live",
    }
    for path in ("/seasons", "/seasons/{season}/games", "/games/{game_id}/boxscore", "/players/stats",
                 "/players/{player_id}", "/teams", "/leaders", "/live/games", "/live/stream",
                 "/health", "/health/ready"):  # fmt: skip
        assert f"{P}{path}" in spec["paths"]


# ---------------------------------------------------------------- config / repository helpers
def test_load_settings_from_env(monkeypatch):
    monkeypatch.setenv("API_CORS_ORIGINS", "https://a.test, https://b.test")
    monkeypatch.setenv("LIVE_CONSUMER_ENABLED", "false")
    monkeypatch.setenv("S3_GOLD_BUCKET", "my-gold")
    monkeypatch.delenv("GOLD_DELTA_PATH", raising=False)
    s = load_settings()
    assert s.cors_origins == ["https://a.test", "https://b.test"]
    assert s.live_consumer_enabled is False
    assert s.gold_path == "s3://my-gold/nba/pbp/"
    monkeypatch.delenv("API_CORS_ORIGINS")
    monkeypatch.delenv("LIVE_CONSUMER_ENABLED")
    assert load_settings().cors_origins == ["*"] and load_settings().live_consumer_enabled is True


def test_normalize_gold_handles_missing_columns_and_nulls():
    raw = pl.DataFrame(
        {"game_id": [" G9 "], "player_id": [7], "season": ["2024-25"], "pts": [None]}
    )
    out = normalize_gold(raw)
    assert out["game_id"][0] == "G9" and out["player_id"][0] == "7"
    assert out["pts"][0] == 0 and out["fga"][0] == 0 and out["game_date"][0] is None


def test_analytics_empty_frames(gold_df):
    empty = normalize_gold(gold_df.head(0))
    assert analytics.season_averages(empty).is_empty()
    assert analytics.team_summary(empty).is_empty()
    assert analytics.games_table(empty).is_empty()


def test_ttl_cache_expiry_and_eviction():
    calls = []
    cache = TTLCache(ttl_seconds=0.05, max_entries=2)

    def loader(k):
        return lambda: calls.append(k) or k

    assert cache.get_or_load("a", loader("a")) == "a"
    assert cache.get_or_load("a", loader("a")) == "a"
    assert calls == ["a"]
    cache.get_or_load("b", loader("b"))
    cache.get_or_load("c", loader("c"))  # evicts "a" (LRU)
    cache.get_or_load("a", loader("a"))
    assert calls == ["a", "b", "c", "a"]
    import time

    time.sleep(0.06)
    cache.get_or_load("a", loader("a"))
    assert calls[-1] == "a" and len(calls) == 5


# ---------------------------------------------------------------- live hub
def ev(game, n, **extra):
    return {"game_id": game, "description": f"play {n}", "period": 1, "clock": "10:00", **extra}


def test_hub_ring_buffer_and_backlog(hub):
    for n in range(5):
        hub.publish(ev("A", n))
    hub.publish(ev("B", 0))
    sub = hub.subscribe("A")
    assert [e["description"] for e in sub.backlog] == ["play 2", "play 3", "play 4"]
    assert [e["description"] for e in hub.subscribe("B").backlog] == ["play 0"]
    assert hub.subscribe("ZZZ").backlog == []
    assert len(hub.subscribe(None).backlog) == 3  # global ring of the same size
    assert hub.subscribe("A", replay=1).backlog[0]["description"] == "play 4"


def test_hub_fan_out_filters_by_game():
    async def run():
        h = LiveHub(buffer_size=5, queue_size=10)
        a, b, everything = h.subscribe("A"), h.subscribe("B"), h.subscribe(None)
        h.publish(ev("A", 1))
        h.publish(ev("B", 2))
        h.publish({"description": "no game id"})  # ignored
        assert a.queue.qsize() == 1 and b.queue.qsize() == 1 and everything.queue.qsize() == 2
        assert (await a.queue.get())["game_id"] == "A"
        h.unsubscribe(a)
        h.publish(ev("A", 3))
        assert a.queue.qsize() == 0 and h.subscriber_count == 2

    asyncio.run(run())


def test_hub_slow_subscriber_drops_oldest():
    async def run():
        h = LiveHub(buffer_size=10, queue_size=2)
        sub = h.subscribe("A")
        for n in range(5):
            h.publish(ev("A", n))
        got = [sub.queue.get_nowait()["description"] for _ in range(sub.queue.qsize())]
        assert got == ["play 3", "play 4"]
        assert sub.dropped == 3

    asyncio.run(run())


def test_hub_games_meta_and_ttl_eviction():
    now = [1000.0]
    h = LiveHub(buffer_size=3, game_ttl_seconds=100, clock=lambda: now[0])
    h.publish(ev("A", 1, game_name="BOS vs NYK", score_display="BOS 2 - 0 NYK"))
    now[0] += 50
    h.publish(ev("B", 1))
    h.publish(ev("A", 2))
    games = h.games()
    assert [g.game_id for g in games] == ["A", "B"]  # most recently active first
    a = games[0]
    assert a.game_name == "BOS vs NYK" and a.events_seen == 2 and a.last_description == "play 2"
    now[0] += 70  # B last seen 70s ago, A 70s ago too -> both fresh? A updated at +50
    assert {g.game_id for g in h.games()} == {"A", "B"}
    now[0] += 60
    assert h.games() == [] and h.recent("A") == []


def test_sse_stream_backlog_live_heartbeat_and_close():
    async def run():
        h = LiveHub(buffer_size=5, queue_size=10)
        h.publish(ev("A", 1))
        frames = []
        gen = sse_stream(h, "A", heartbeat_seconds=0.02)
        frames.append(await gen.__anext__())  # ": connected"
        frames.append(await gen.__anext__())  # backlog
        frames.append(await gen.__anext__())  # heartbeat (nothing else yet)
        h.publish(ev("A", 2))
        frames.append(await gen.__anext__())
        h.close()
        rest = [f async for f in gen]
        assert rest == []
        assert frames[0].startswith(": connected")
        assert frames[1].startswith("id: 1\nevent: play\ndata: ") and "play 1" in frames[1]
        assert frames[2] == ": heartbeat\n\n"
        assert "play 2" in frames[3]
        assert h.subscriber_count == 0  # cleaned up in finally

    asyncio.run(run())


def test_format_sse_is_json_without_internal_seq():
    frame = format_sse({"_seq": 7, "game_id": "A", "description": "x"})
    assert frame.startswith("id: 7\n") and frame.endswith("\n\n")
    data = json.loads(frame.split("data: ", 1)[1])
    assert data == {"game_id": "A", "description": "x"}


def test_live_endpoints(client, hub):
    hub.publish(ev("A", 1, game_name="BOS vs NYK", score_display="BOS 2 - 0 NYK"))
    hub.publish(ev("B", 1))
    games = client.get(f"{P}/live/games").json()
    assert games["consumer_enabled"] is False
    assert {g["game_id"] for g in games["games"]} == {"A", "B"}
    a = next(g for g in games["games"] if g["game_id"] == "A")
    assert a["game_name"] == "BOS vs NYK" and a["events_seen"] == 1

    hub.close()  # ends the stream after the backlog so the test client can read it fully
    with client.stream("GET", f"{P}/live/stream", params={"game_id": "A"}) as r:
        assert r.headers["content-type"].startswith("text/event-stream")
        text = "".join(r.iter_text())
    assert "event: play" in text and "play 1" in text and '"game_id": "B"' not in text


# ---------------------------------------------------------------- kinesis consumer
class FakeKinesis:
    def __init__(self, batches, fail_expired_once=False):
        self.batches = batches
        self.expired = fail_expired_once
        self.iterators_requested = 0

    def list_shards(self, StreamName):
        return {"Shards": [{"ShardId": "s-1"}]}

    def get_shard_iterator(self, StreamName, ShardId, ShardIteratorType):
        self.iterators_requested += 1
        assert ShardIteratorType == "LATEST"
        return {"ShardIterator": f"it-{self.iterators_requested}"}

    def get_records(self, ShardIterator, Limit):
        if self.expired:
            self.expired = False
            raise ClientError({"Error": {"Code": "ExpiredIteratorException"}}, "GetRecords")
        records = self.batches.pop(0) if self.batches else []
        return {"Records": [{"Data": r} for r in records], "NextShardIterator": "next"}


def test_kinesis_consumer_poll_once_publishes_valid_events(hub, monkeypatch):
    monkeypatch.setattr(hub, "publish_threadsafe", hub.publish)
    client = FakeKinesis([[json.dumps(ev("A", 1)).encode(), b"not-json", b"[1]", b"\xff"]])
    consumer = KinesisConsumer(hub, "nba-gold-events", client_factory=lambda: client)
    iterators = {}
    assert consumer.poll_once(client, iterators) == 1
    assert iterators == {"s-1": "next"}
    assert hub.recent("A")[0]["description"] == "play 1"


def test_kinesis_consumer_recovers_from_expired_iterator(hub, monkeypatch):
    monkeypatch.setattr(hub, "publish_threadsafe", hub.publish)
    client = FakeKinesis([[json.dumps(ev("A", 1)).encode()]], fail_expired_once=True)
    consumer = KinesisConsumer(hub, "s", client_factory=lambda: client)
    iterators = {}
    assert consumer.poll_once(client, iterators) == 0  # expired -> new iterator
    assert client.iterators_requested == 2
    assert consumer.poll_once(client, iterators) == 1


def test_lifespan_starts_and_stops_consumer(monkeypatch):
    started = []

    class Stub:
        def __init__(self, hub, stream, **kw):
            started.append(stream)

        def start(self):
            started.append("start")

        def stop(self):
            started.append("stop")

    monkeypatch.setattr("api.app.main.KinesisConsumer", Stub)
    on = create_app(settings=Settings(live_consumer_enabled=True, live_stream_name="gold-s"))
    with TestClient(on):
        assert started == ["gold-s", "start"]
    assert started[-1] == "stop"

    started.clear()
    with TestClient(create_app(settings=Settings(live_consumer_enabled=False))):
        pass
    assert started == []
