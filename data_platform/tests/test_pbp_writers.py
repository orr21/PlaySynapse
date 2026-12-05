"""write_silver / write_gold: replace-by-game_id semantics on a local Delta table."""

from pathlib import Path

import polars as pl
import pytest

from builders import TATUM, payload
from default_repo.utils.pbp import aggregate_gold, parse_pbp_game, write_gold, write_silver


def silver(raw):
    return parse_pbp_game(raw["game"]["gameId"], "2024-25", raw)


def game_a_changed(game_a_actions):
    """Game A as corrected by the NBA: Tatum's three is now a miss and one action was dropped."""
    actions = [dict(a) for a in game_a_actions[:-1]]
    actions[0]["shotResult"] = "Missed"
    return payload("0022400001", actions)


def read(uri):
    return pl.read_delta(uri)


# --------------------------------------------------------------------------
# Silver
# --------------------------------------------------------------------------
@pytest.fixture
def silver_uri(tmp_path):
    return str(tmp_path / "silver")


def test_write_silver_creates_a_table_partitioned_by_date_and_game(game_a_payload, silver_uri):
    df = silver(game_a_payload)
    ids = write_silver(df, storage_options=None, table_uri=silver_uri)

    assert ids == "'0022400001'"
    out = read(silver_uri)
    assert out.height == df.height
    assert sorted(p.name for p in Path(silver_uri).glob("year=*")) == ["year=2025"]


def test_write_silver_is_idempotent(game_a_payload, silver_uri):
    df = silver(game_a_payload)
    write_silver(df, None, silver_uri)
    write_silver(df, None, silver_uri)
    assert read(silver_uri).height == df.height


def test_write_silver_keeps_other_games(game_a_payload, game_b_payload, silver_uri):
    a, b = silver(game_a_payload), silver(game_b_payload)
    write_silver(a, None, silver_uri)
    write_silver(b, None, silver_uri)

    out = read(silver_uri)
    assert out.group_by("game_id").len().sort("game_id").rows() == [
        ("0022400001", a.height),
        ("0022400002", b.height),
    ]


def test_write_silver_replaces_a_rewritten_game(game_a_payload, game_b_payload, game_a_actions, silver_uri):
    write_silver(silver(game_a_payload), None, silver_uri)
    write_silver(silver(game_b_payload), None, silver_uri)

    corrected = silver(game_a_changed(game_a_actions))
    write_silver(corrected, None, silver_uri)

    out = read(silver_uri)
    game_a = out.filter(pl.col("game_id") == "0022400001")
    assert game_a.height == corrected.height == len(game_a_actions) - 1  # no stale rows left
    assert game_a.filter(pl.col("actionnumber") == 1)["shotresult"].to_list() == ["Missed"]
    assert out.filter(pl.col("game_id") == "0022400002").height == silver(game_b_payload).height


def test_write_silver_ignores_empty_frames(silver_uri, tmp_path):
    assert write_silver(pl.DataFrame(), None, silver_uri) is None
    assert not (tmp_path / "silver").exists()


# --------------------------------------------------------------------------
# Gold
# --------------------------------------------------------------------------
@pytest.fixture
def gold_uri(tmp_path):
    return str(tmp_path / "gold")


def key_stats(df):
    return df.sort("game_id", "player_id").select("game_id", "player_id", "pts")


def test_write_gold_is_idempotent(game_a_payload, gold_uri):
    gold = aggregate_gold(silver(game_a_payload))
    write_gold(gold, None, gold_uri)
    write_gold(gold, None, gold_uri)

    out = read(gold_uri)
    assert out.height == gold.height
    assert out.select(pl.struct("game_id", "player_id").is_duplicated().any()).item() is False


def test_write_gold_keeps_other_games(game_a_payload, game_b_payload, gold_uri):
    a, b = aggregate_gold(silver(game_a_payload)), aggregate_gold(silver(game_b_payload))
    write_gold(a, None, gold_uri)
    write_gold(b, None, gold_uri)

    assert key_stats(read(gold_uri)).equals(key_stats(pl.concat([a, b])))


def test_write_gold_replaces_a_rewritten_game(game_a_payload, game_b_payload, game_a_actions, gold_uri):
    write_gold(aggregate_gold(silver(game_a_payload)), None, gold_uri)
    write_gold(aggregate_gold(silver(game_b_payload)), None, gold_uri)

    corrected = aggregate_gold(silver(game_a_changed(game_a_actions)))
    write_gold(corrected, None, gold_uri)

    out = read(gold_uri)
    tatum = out.filter((pl.col("game_id") == "0022400001") & (pl.col("player_id") == TATUM))
    assert tatum["pts"].to_list() == [3]  # 6 before the correction (the made three became a miss)
    assert out.filter(pl.col("game_id") == "0022400001").height == corrected.height
    untouched = out.filter(pl.col("game_id") == "0022400002")
    assert untouched.height == aggregate_gold(silver(game_b_payload)).height


def test_write_gold_ignores_empty_frames(gold_uri):
    assert write_gold(pl.DataFrame(), None, gold_uri) is None
