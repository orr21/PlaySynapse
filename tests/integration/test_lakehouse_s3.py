"""Batch lakehouse against LocalStack S3: Bronze object, Silver/Gold Delta tables."""

import polars as pl
import pytest
from _helpers import GAME_ID, SEASON

from playsynapse.aws import bronze_bucket
from playsynapse.pbp import existing_gold_game_ids, write_gold, write_silver

pytestmark = pytest.mark.integration


def _read_gold(lakehouse) -> pl.DataFrame:
    return pl.scan_delta(lakehouse["gold_table"], storage_options=lakehouse["storage"]).collect()


def test_bronze_object_is_the_raw_payload(s3, lakehouse, pbp_raw_bytes):
    assert lakehouse["bronze_key"] == f"nba/pbp/1999/01/01/{GAME_ID}_raw.json"
    body = s3.get_object(Bucket=bronze_bucket(), Key=lakehouse["bronze_key"])["Body"].read()
    assert body == pbp_raw_bytes


def test_silver_round_trips_through_s3(lakehouse):
    silver = pl.scan_delta(lakehouse["silver_table"], storage_options=lakehouse["storage"]).collect()
    assert silver.height == lakehouse["silver"].height > 0
    assert silver["game_id"].unique().to_list() == [GAME_ID]


def test_gold_round_trips_through_s3(lakehouse):
    expected = lakehouse["gold"]
    gold = _read_gold(lakehouse)

    assert gold.height == expected.height > 0
    assert gold["game_id"].unique().to_list() == [GAME_ID]
    assert gold["season"].unique().to_list() == [SEASON]
    assert not gold["player_id"].is_duplicated().any()
    assert set(gold["player_id"].to_list()) == set(expected["player_id"].to_list())
    assert gold["pts"].sum() == expected["pts"].sum()


def test_gold_plus_minus_adds_up_to_five_times_the_margin(lakehouse):
    gold = _read_gold(lakehouse)
    by_team = {
        team: (pts, pm)
        for team, pts, pm in gold.group_by("team")
        .agg(pl.col("pts").sum(), pl.col("plus_minus").sum())
        .iter_rows()
    }
    assert len(by_team) == 2
    (team_a, (pts_a, pm_a)), (team_b, (pts_b, pm_b)) = sorted(by_team.items())
    assert pm_a == 5 * (pts_a - pts_b)
    assert pm_b == 5 * (pts_b - pts_a)
    assert pm_a == -pm_b


def test_existing_gold_game_ids_sees_the_game(lakehouse):
    ids = existing_gold_game_ids(lakehouse["storage"], lakehouse["gold_table"])
    assert ids == {GAME_ID}


def test_existing_gold_game_ids_is_empty_when_the_table_is_missing(lakehouse):
    missing = lakehouse["gold_table"].rstrip("/") + "-missing/"
    assert existing_gold_game_ids(lakehouse["storage"], missing) == set()


def test_rewriting_the_same_game_is_idempotent(lakehouse):
    before = _read_gold(lakehouse)

    write_gold(lakehouse["gold"], lakehouse["storage"], lakehouse["gold_table"])
    write_gold(lakehouse["gold"], lakehouse["storage"], lakehouse["gold_table"])
    write_silver(lakehouse["silver"], lakehouse["storage"], lakehouse["silver_table"])

    after = _read_gold(lakehouse)
    assert after.height == before.height
    assert not after.select(pl.col("player_id").is_duplicated().any()).item()
    assert after.sort("player_id").equals(before.sort("player_id"))

    silver = pl.scan_delta(lakehouse["silver_table"], storage_options=lakehouse["storage"]).collect()
    assert silver.height == lakehouse["silver"].height
