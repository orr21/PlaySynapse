"""Gold layer: Silver PBP -> per-player-per-game box score."""

from datetime import date

import polars as pl
import pytest

from builders import ADEBAYO, BOS, BROWN, HERRO, MIA, TATUM, action, payload
from default_repo.utils.pbp import aggregate_gold, parse_pbp_game
from default_repo.utils.schemas import DASHBOARD_GOLD_SCHEMA


def silver(raw, game_id=None):
    return parse_pbp_game(game_id or raw["game"]["gameId"], "2024-25", raw)


@pytest.fixture
def gold_a(game_a_payload):
    return aggregate_gold(silver(game_a_payload))


def player(gold: pl.DataFrame, player_id: int) -> dict:
    rows = gold.filter(pl.col("player_id") == player_id).to_dicts()
    assert len(rows) == 1, f"expected exactly one row for {player_id}, got {len(rows)}"
    return rows[0]


def test_output_schema_is_exactly_the_gold_schema(gold_a):
    assert dict(gold_a.schema) == DASHBOARD_GOLD_SCHEMA
    assert gold_a.columns == list(DASHBOARD_GOLD_SCHEMA)


def test_empty_silver_returns_empty_gold_with_schema():
    empty_silver = silver(payload("g", [action(1, "2pt")])).clear()
    empty = aggregate_gold(empty_silver)
    assert empty.height == 0
    assert dict(empty.schema) == DASHBOARD_GOLD_SCHEMA


def test_one_row_per_real_player(gold_a):
    # Team rebound (personId 0) and the nameless coach (personId 555) are not players.
    assert sorted(gold_a["player_id"].to_list()) == sorted([TATUM, BROWN, ADEBAYO, HERRO])


# --------------------------------------------------------------------------
# Scoring and shooting
# --------------------------------------------------------------------------
def test_points_and_shooting_splits(gold_a):
    t = player(gold_a, TATUM)
    assert (t["pts"], t["fgm"], t["fga"]) == (6, 2, 3)  # 3 + 2 + 1 (free throw)
    assert (t["3pm"], t["3pa"]) == (1, 1)
    assert (t["ftm"], t["fta"]) == (1, 2)

    a = player(gold_a, ADEBAYO)
    assert (a["pts"], a["fgm"], a["fga"], a["3pm"], a["3pa"]) == (2, 1, 2, 0, 1)


def test_free_throws_are_not_field_goal_attempts(gold_a):
    t = player(gold_a, TATUM)
    assert t["fga"] == 3  # 3 field goals, the 2 free throws are excluded
    assert t["fta"] == 2


def test_percentages(gold_a):
    t = player(gold_a, TATUM)
    assert t["pct_fg"] == pytest.approx(2 / 3)
    assert t["pct_3"] == pytest.approx(1.0)
    assert t["pct_ft"] == pytest.approx(0.5)


def test_zero_attempts_give_zero_percentages_not_nan(gold_a):
    herro = player(gold_a, HERRO)
    assert (herro["fga"], herro["3pa"], herro["fta"]) == (0, 0, 0)
    for col in ("pct_fg", "pct_3", "pct_ft"):
        assert herro[col] == 0.0  # NaN would also be != 0.0, so this is a real check
    assert gold_a.select(pl.col("pct_fg", "pct_3", "pct_ft").is_nan().any()).row(0) == (False,) * 3


def test_missed_shots_score_nothing():
    raw = payload("g", [action(1, "3pt", person=TATUM, result="Missed"),
                        action(2, "freethrow", person=TATUM, result="Missed")])
    t = player(aggregate_gold(silver(raw)), TATUM)
    assert (t["pts"], t["fga"], t["fgm"], t["fta"], t["ftm"]) == (0, 1, 0, 1, 0)


def test_shot_result_and_action_type_are_case_insensitive():
    raw = payload("g", [action(1, "3PT", person=TATUM, result="MADE")])
    assert player(aggregate_gold(silver(raw)), TATUM)["pts"] == 3


# --------------------------------------------------------------------------
# Counting stats
# --------------------------------------------------------------------------
def test_rebounds_assists_steals_blocks_turnovers(gold_a):
    brown = player(gold_a, BROWN)
    assert (brown["reb"], brown["stl"], brown["blk"], brown["tov"]) == (1, 1, 1, 0)
    assert player(gold_a, TATUM)["tov"] == 1
    assert player(gold_a, HERRO)["tov"] == 1


def test_assists_are_credited_to_the_assister_not_the_scorer(gold_a):
    assert player(gold_a, BROWN)["ast"] == 1   # assisted Tatum's three
    assert player(gold_a, HERRO)["ast"] == 1   # assisted Adebayo's two
    assert player(gold_a, TATUM)["ast"] == 0
    assert player(gold_a, ADEBAYO)["ast"] == 0


def assist_only_payload():
    # Brown only ever appears as assistPersonId (substitutions between periods
    # are not logged in the PBP, so he has no row of his own as personId).
    return payload("g_assist_only", [
        action(1, "3pt", person=TATUM, result="Made", assist=BROWN),
        action(2, "2pt", person=TATUM, result="Made", assist=BROWN),
        action(3, "2pt", person=TATUM, result="Missed"),
        action(4, "2pt", person=ADEBAYO, result="Made"),
    ])


def test_assist_only_player_keeps_a_gold_row():
    gold = aggregate_gold(silver(assist_only_payload()))
    b = player(gold, BROWN)
    assert b["ast"] == 2
    for col in ("pts", "reb", "fga", "fgm", "3pa", "3pm", "fta", "ftm", "tov", "stl", "blk"):
        assert b[col] == 0, col
    assert (b["pct_fg"], b["pct_ft"], b["pct_3"]) == (0, 0, 0)
    assert (b["team"], b["opponent"]) == (BOS, MIA)
    assert b["player_name"] == "J. Brown"  # assist initial name
    # No assist is lost: sum of ast == assisted made shots.
    assert gold["ast"].sum() == 2


def test_assist_only_player_uses_full_name_from_dimension():
    names = pl.DataFrame({"player_id": [BROWN], "full_name": ["Jaylen Brown"]})
    gold = aggregate_gold(silver(assist_only_payload()), names)
    assert player(gold, BROWN)["player_name"] == "Jaylen Brown"


def test_turnover_total_counter_is_ignored_in_favour_of_row_count():
    # `turnoverTotal` is a running game counter; Gold must count turnover rows.
    raw = payload("g", [
        action(1, "turnover", person=TATUM, turnoverTotal=7),
        action(2, "turnover", person=TATUM, turnoverTotal=8),
    ])
    assert player(aggregate_gold(silver(raw)), TATUM)["tov"] == 2


# --------------------------------------------------------------------------
# Dimensions
# --------------------------------------------------------------------------
def test_team_and_opponent(gold_a):
    assert (player(gold_a, TATUM)["team"], player(gold_a, TATUM)["opponent"]) == (BOS, MIA)
    assert (player(gold_a, ADEBAYO)["team"], player(gold_a, ADEBAYO)["opponent"]) == (MIA, BOS)


def test_opponent_is_unknown_when_only_one_team_appears():
    raw = payload("g", [action(1, "2pt", person=TATUM, result="Made")])
    assert player(aggregate_gold(silver(raw)), TATUM)["opponent"] == "Unknown"


def test_game_date_is_the_eastern_calendar_day():
    raw = payload("g", [action(1, "2pt", person=TATUM, result="Made",
                               time_actual="2025-02-22T01:42:33.5Z")])
    gold = aggregate_gold(silver(raw))
    assert gold["game_date"].to_list() == [date(2025, 2, 21)]
    assert gold["season"].to_list() == ["2024-25"]


def test_player_name_coalescing(game_a_payload):
    names = pl.DataFrame({"player_id": [TATUM], "full_name": ["Jayson Tatum"]})
    gold = aggregate_gold(silver(game_a_payload), names)
    assert player(gold, TATUM)["player_name"] == "Jayson Tatum"   # full name from dimension
    assert player(gold, BROWN)["player_name"] == "J. Brown"       # playerNameI
    assert player(gold, HERRO)["player_name"] == "Herro"          # surname (playerNameI is "")


def test_player_name_without_dimension_uses_pbp_names(gold_a):
    assert player(gold_a, TATUM)["player_name"] == "J. Tatum"


def test_empty_full_name_in_dimension_falls_back(game_a_payload):
    names = pl.DataFrame({"player_id": [TATUM], "full_name": [""]})
    assert player(aggregate_gold(silver(game_a_payload), names), TATUM)["player_name"] == "J. Tatum"


def test_nameless_non_player_actors_are_dropped(gold_a):
    assert 555 not in gold_a["player_id"].to_list()
    assert gold_a["player_name"].null_count() == 0


# --------------------------------------------------------------------------
# Per-game decomposability (what makes batch/backfill processing safe)
# --------------------------------------------------------------------------
def test_aggregating_games_together_equals_concatenating_per_game_aggregates(
    game_a_payload, game_b_payload
):
    a, b = silver(game_a_payload), silver(game_b_payload)
    order = ["game_id", "player_id"]

    together = aggregate_gold(pl.concat([a, b])).sort(order)
    separately = pl.concat([aggregate_gold(a), aggregate_gold(b)]).sort(order)
    swapped = aggregate_gold(pl.concat([b, a])).sort(order)

    assert together.equals(separately)
    assert together.equals(swapped)  # input order does not matter
    assert together["game_id"].n_unique() == 2
