"""
Data-quality check: Gold (derived from play-by-play) against the NBA's own
boxscore for one real, finished game.
"""

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from playsynapse.pbp import aggregate_gold, parse_pbp_game

GAME_ID = "0022300650"
FIXTURES = Path(__file__).parent / "fixtures"
PBP_FILE = FIXTURES / f"playbyplay_{GAME_ID}.json.gz"
BOX_FILE = FIXTURES / f"boxscore_{GAME_ID}.json.gz"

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
KNOWN_MISMATCHES: dict = {}
PLUS_MINUS_STAT = "plusMinusPoints"

if not (PBP_FILE.exists() and BOX_FILE.exists()):
    pytest.skip(
        f"fixtures for game {GAME_ID} not found in {FIXTURES} (run fixtures/fetch_fixtures.py)",
        allow_module_level=True,
    )


def _load(path: Path) -> dict:
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        return json.load(fh)


@pytest.fixture(scope="module")
def silver() -> pl.DataFrame:
    return parse_pbp_game(GAME_ID, "2023-24", _load(PBP_FILE))


@pytest.fixture(scope="module")
def gold(silver) -> pl.DataFrame:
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


def test_plus_minus_matches_the_boxscore(gold):
    box = [
        (int(p["personId"]), p["statistics"][PLUS_MINUS_STAT])
        for team in (_load(BOX_FILE)["game"][t] for t in ("homeTeam", "awayTeam"))
        for p in team["players"]
        if p["statistics"].get(PLUS_MINUS_STAT) is not None
    ]
    if not box:
        pytest.skip(f"fixture has no {PLUS_MINUS_STAT} (re-run fixtures/fetch_fixtures.py with it in STAT_KEYS)")
    got = dict(gold.select("player_id", "plus_minus").iter_rows())
    bad = {pid: (got.get(pid, 0), int(pm)) for pid, pm in box if got.get(pid, 0) != int(pm)}
    assert not bad, f"plus_minus (gold, boxscore) differs: {bad}"


def test_plus_minus_is_consistent_with_the_final_score(silver, gold):
    """
    Independent of the boxscore: with five players per side on the court at
    every basket, a team's plus/minus values add up to 5 x its final margin.
    """
    final = silver.sort("period", "ordernumber").select("scorehome", "scoreaway").tail(1).row(0)
    home, away = int(final[0]), int(final[1])
    per_team = gold.group_by("team").agg(pl.col("plus_minus").sum())["plus_minus"].to_list()
    assert sorted(per_team) == sorted([5 * (home - away), 5 * (away - home)])
