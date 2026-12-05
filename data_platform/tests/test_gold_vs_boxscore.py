"""
Data-quality check: Gold (derived from play-by-play) against the NBA's own
boxscore for one real, finished game.

The fixtures are static gzipped copies of cdn.nba.com responses (see
fixtures/fetch_fixtures.py), so the test is deterministic and offline. If a
stat cannot be derived exactly from play-by-play, mark that single stat in
KNOWN_MISMATCHES (strict xfail) with the reason rather than loosening it.
"""

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from default_repo.utils.pbp import aggregate_gold, parse_pbp_game

GAME_ID = "0022300650"
FIXTURES = Path(__file__).parent / "fixtures"
PBP_FILE = FIXTURES / f"playbyplay_{GAME_ID}.json.gz"
BOX_FILE = FIXTURES / f"boxscore_{GAME_ID}.json.gz"

# Gold column -> boxscore statistic. plus_minus is deliberately absent: Gold
# does not compute it yet (hardcoded to 0).
STATS = {
    "pts": "points",
    "reb": "reboundsTotal",
    "ast": "assists",
    "stl": "steals",
    "blk": "blocks",
    "tov": "turnovers",
    "fgm": "fieldGoalsMade",
    "fga": "fieldGoalsAttempted",
    "3pm": "threePointersMade",
    "3pa": "threePointersAttempted",
    "ftm": "freeThrowsMade",
    "fta": "freeThrowsAttempted",
}
# Gold column -> reason, for stats known not to match. Strict xfail: if the
# bug gets fixed the test XPASSes and fails, forcing this entry to be removed.
KNOWN_MISMATCHES: dict = {}

if not (PBP_FILE.exists() and BOX_FILE.exists()):
    pytest.skip(
        f"fixtures for game {GAME_ID} not found in {FIXTURES} (run fixtures/fetch_fixtures.py)",
        allow_module_level=True,
    )


def _load(path: Path) -> dict:
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        return json.load(fh)


@pytest.fixture(scope="module")
def gold() -> pl.DataFrame:
    silver = parse_pbp_game(GAME_ID, "2023-24", _load(PBP_FILE))
    return aggregate_gold(silver)


@pytest.fixture(scope="module")
def boxscore() -> pl.DataFrame:
    game = _load(BOX_FILE)["game"]
    rows = [
        {"player_id": int(p["personId"]), "team": team["teamTricode"],
         **{col: int(p["statistics"].get(stat) or 0) for col, stat in STATS.items()}}
        for team in (game["homeTeam"], game["awayTeam"])
        for p in team["players"]
    ]
    return pl.DataFrame(rows)


def _param(col: str):
    marks = [pytest.mark.xfail(strict=True, reason=KNOWN_MISMATCHES[col])] if col in KNOWN_MISMATCHES else []
    return pytest.param(col, marks=marks, id=col)


def test_gold_has_one_row_per_player(gold):
    assert gold["game_id"].unique().to_list() == [GAME_ID]
    assert gold.select(pl.col("player_id").is_duplicated().any()).item() is False


def test_same_players_with_activity_as_the_boxscore(gold, boxscore):
    active = pl.sum_horizontal(list(STATS)) > 0
    expected = set(boxscore.filter(active)["player_id"])
    got = set(gold.filter(active)["player_id"])
    assert got == expected, f"missing {expected - got}, unexpected {got - expected}"


def test_team_matches_the_boxscore(gold, boxscore):
    joined = gold.select("player_id", "team").join(
        boxscore.select("player_id", pl.col("team").alias("box_team")), on="player_id"
    )
    assert joined.filter(pl.col("team") != pl.col("box_team")).height == 0


@pytest.mark.parametrize("col", [_param(c) for c in STATS])
def test_stat_matches_the_boxscore(col, gold, boxscore):
    joined = boxscore.select("player_id", pl.col(col).alias("expected")).join(
        gold.select("player_id", "player_name", pl.col(col).alias("got")),
        on="player_id", how="left",
    ).with_columns(pl.col("got").fill_null(0))
    bad = joined.filter(pl.col("got") != pl.col("expected"))
    assert bad.height == 0, f"{col} differs for {bad.height} player(s):\n{bad}"
