"""Silver layer: raw NBA CDN JSON -> PBP_SILVER_SCHEMA frame."""

import json
from datetime import date, datetime

import polars as pl
import pytest

from builders import action, payload
from default_repo.utils.pbp import (
    bronze_key,
    current_season_label,
    parse_pbp_game,
    parse_pbp_games,
)
from default_repo.utils.schemas import PBP_SILVER_SCHEMA


# --------------------------------------------------------------------------
# parse_pbp_game
# --------------------------------------------------------------------------
def test_output_schema_is_exactly_the_silver_schema(game_a_payload):
    df = parse_pbp_game("0022400001", "2024-25", game_a_payload)
    assert dict(df.schema) == PBP_SILVER_SCHEMA
    assert df.columns == list(PBP_SILVER_SCHEMA)  # same order too


def test_one_row_per_action_with_game_metadata(game_a_payload, game_a_actions):
    df = parse_pbp_game("0022400001", "2024-25", game_a_payload)
    assert df.height == len(game_a_actions)
    assert df["game_id"].unique().to_list() == ["0022400001"]
    assert df["season"].unique().to_list() == ["2024-25"]
    assert df["actionnumber"].to_list() == list(range(1, len(game_a_actions) + 1))


def test_keys_are_matched_case_insensitively():
    raw = payload("g", [{"ActionNumber": 7, "ACTIONTYPE": "2pt", "PersonId": 42,
                         "timeActual": "2025-02-22T12:00:00Z"}])
    df = parse_pbp_game("g", "2024-25", raw)
    assert df["actionnumber"].to_list() == [7]
    assert df["actiontype"].to_list() == ["2pt"]
    assert df["personid"].to_list() == [42]


def test_missing_and_unknown_fields_become_null_or_are_ignored():
    raw = payload("g", [{"actionNumber": 1, "someFutureField": "x"}])
    df = parse_pbp_game("g", "2024-25", raw)
    assert df["shotresult"].to_list() == [None]
    assert "somefuturefield" not in df.columns


def test_accepts_dict_str_and_bytes(game_a_payload):
    from_dict = parse_pbp_game("g", "s", game_a_payload)
    from_str = parse_pbp_game("g", "s", json.dumps(game_a_payload))
    from_bytes = parse_pbp_game("g", "s", json.dumps(game_a_payload).encode())
    assert from_dict.equals(from_str)
    assert from_dict.equals(from_bytes)


@pytest.mark.parametrize(
    "raw",
    [
        {"game": {"gameId": "g", "actions": []}},
        {"game": {"gameId": "g"}},
        {"game": None},
        {},
    ],
)
def test_returns_none_when_there_are_no_actions(raw):
    assert parse_pbp_game("g", "2024-25", raw) is None


@pytest.mark.parametrize("raw", ["not json at all", "[1, 2, 3]", 42, None])
def test_raises_on_invalid_payload(raw):
    with pytest.raises((ValueError, TypeError)):  # JSONDecodeError is a ValueError
        parse_pbp_game("g", "2024-25", raw)


# --------------------------------------------------------------------------
# Timestamps (regression: the CDN "...:33.5Z" format used to parse to null)
# --------------------------------------------------------------------------
@pytest.mark.parametrize(
    "time_actual",
    ["2025-02-22T01:42:33.5Z", "2025-02-22T01:42:33Z", "2025-02-22T01:42:33.123456Z"],
)
def test_time_actual_variants_parse_to_tz_aware_eastern(time_actual):
    df = parse_pbp_game("g", "2024-25", payload("g", [action(1, "2pt", time_actual=time_actual)]))
    ts = df["action_timestamp"]
    assert ts.null_count() == 0
    assert ts.dtype == pl.Datetime("us", "America/New_York")
    # 01:42:33 UTC in February is 20:42:33 EST (UTC-5) the previous evening.
    assert ts[0].replace(microsecond=0).isoformat() == "2025-02-21T20:42:33-05:00"


def test_calendar_columns_are_derived_in_eastern_time_not_utc():
    # 01:42 UTC on the 22nd is still the 21st in New York.
    df = parse_pbp_game("g", "s", payload("g", [action(1, "2pt", time_actual="2025-02-22T01:42:33.5Z")]))
    assert df.select("year", "month", "day").row(0) == (2025, 2, 21)


def test_dst_offset_is_applied():
    # July is EDT (UTC-4): 02:30 UTC on 1 July is 22:30 on 30 June.
    df = parse_pbp_game("g", "s", payload("g", [action(1, "2pt", time_actual="2025-07-01T02:30:00Z")]))
    assert df.select("month", "day").row(0) == (6, 30)


def test_unparseable_time_actual_yields_null_instead_of_failing():
    df = parse_pbp_game("g", "s", payload("g", [action(1, "2pt", time_actual="garbage")]))
    assert df["action_timestamp"].null_count() == 1
    assert df["year"].null_count() == 1


# --------------------------------------------------------------------------
# parse_pbp_games
# --------------------------------------------------------------------------
def test_parse_games_concatenates_and_skips_bad_games(game_a_payload, game_b_payload):
    rows = [
        {"game_id": "A", "season": "2024-25", "raw_content": game_a_payload},
        {"game_id": "EMPTY", "season": "2024-25", "raw_content": {"game": {"actions": []}}},
        {"game_id": "BROKEN", "season": "2024-25", "raw_content": "{not json"},
        {"game_id": "NULL", "season": "2024-25", "raw_content": None},
        {"game_id": "B", "season": "2024-25", "raw_content": json.dumps(game_b_payload)},
    ]
    errors: dict = {}
    df = parse_pbp_games(rows, errors)

    assert sorted(df["game_id"].unique().to_list()) == ["A", "B"]
    assert dict(df.schema) == PBP_SILVER_SCHEMA
    assert set(errors) == {"EMPTY", "BROKEN", "NULL"}
    assert errors["EMPTY"] == "no actions"
    assert errors["BROKEN"].startswith("JSONDecodeError")


def test_parse_games_without_errors_dict_still_skips():
    rows = [{"game_id": "X", "raw_content": "oops"}]
    assert parse_pbp_games(rows).height == 0


@pytest.mark.parametrize("rows", [[], iter(())])
def test_parse_games_empty_input_returns_empty_frame_with_schema(rows):
    df = parse_pbp_games(rows)
    assert df.height == 0
    assert dict(df.schema) == PBP_SILVER_SCHEMA


def test_parse_games_defaults_missing_season_to_na(game_b_payload):
    df = parse_pbp_games([{"game_id": "B", "raw_content": game_b_payload}])
    assert df["season"].unique().to_list() == ["N/A"]


# --------------------------------------------------------------------------
# Small pure helpers
# --------------------------------------------------------------------------
@pytest.mark.parametrize(
    "today, expected",
    [
        (date(2025, 6, 30), "2024-25"),   # offseason still belongs to the finished season
        (date(2025, 7, 1), "2025-26"),    # new season label starts in July
        (date(2025, 10, 22), "2025-26"),  # tip-off
        (date(2026, 1, 1), "2025-26"),    # calendar-year rollover mid-season
        (date(1999, 12, 31), "1999-00"),  # century rollover keeps two digits
    ],
)
def test_current_season_label(today, expected):
    assert current_season_label(today) == expected


def test_bronze_key_format():
    key = bronze_key("0022300650", datetime(2025, 2, 3, 4, 5, 6))
    assert key == "nba/pbp/2025/02/03/0022300650_raw.json"
