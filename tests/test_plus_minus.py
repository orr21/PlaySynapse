"""Gold plus/minus: lineups rebuilt from Silver substitutions + score changes."""

import polars as pl

from builders import ADEBAYO, BROWN, HERRO, TATUM, WHITE, action, payload
from playsynapse.pbp import aggregate_gold, compute_plus_minus, parse_pbp_game

GAME = "0022400099"


def score(n, kind, home, away, **kw):
    """A made shot / free throw that moves the cumulative score (BOS is home)."""
    return action(n, kind, result="Made", scoreHome=str(home), scoreAway=str(away), **kw)


def sub(n, direction, person, **kw):
    return action(n, "substitution", person=person, subType=direction, **kw)


def silver(actions):
    return parse_pbp_game(GAME, "2024-25", payload(GAME, actions))


def pm(actions) -> dict:
    return dict(compute_plus_minus(silver(actions)).select("personid", "plus_minus").iter_rows())


def test_everyone_on_the_court_gets_the_score_margin():
    got = pm([
        score(1, "2pt", 2, 0, person=TATUM),
        action(2, "rebound", person=BROWN),
        score(3, "3pt", 2, 3, person=ADEBAYO),
        action(4, "turnover", person=HERRO),
    ])
    assert got == {TATUM: -1, BROWN: -1, ADEBAYO: 1, HERRO: 1}


def test_output_schema_and_empty_input():
    frame = compute_plus_minus(silver([score(1, "2pt", 2, 0, person=TATUM)]))
    assert dict(frame.schema) == {"game_id": pl.Utf8, "personid": pl.Int64, "plus_minus": pl.Int64}
    assert compute_plus_minus(frame.clear().with_columns()).height == 0


def test_substitution_mid_period_moves_points_to_the_new_lineup():
    got = pm([
        action(1, "turnover", person=BROWN),
        action(2, "turnover", person=ADEBAYO),
        action(3, "turnover", person=TATUM),
        score(4, "2pt", 2, 0, person=TATUM),
        sub(5, "out", TATUM),
        sub(6, "in", WHITE),
        score(7, "2pt", 4, 0, person=BROWN),
        score(8, "3pt", 4, 3, person=ADEBAYO),
    ])
    assert got[TATUM] == 2            # only the first basket: he is off for the rest
    assert got[BROWN] == 4 - 3
    assert got[ADEBAYO] == -4 + 3
    assert got[WHITE] == 2 - 3        # enters after the first basket


def test_player_subbed_in_is_not_a_starter():
    got = pm([
        action(1, "turnover", person=BROWN),
        action(2, "turnover", person=ADEBAYO),
        score(3, "2pt", 2, 0, person=BROWN),
        sub(4, "out", BROWN),
        sub(5, "in", WHITE),
        action(6, "rebound", person=WHITE),   # seen on the court only after coming in
        score(7, "2pt", 2, 2, person=ADEBAYO),
    ])
    assert got[WHITE] == -2          # the 2-0 run before his entry is not his
    assert got[BROWN] == 2
    assert got[ADEBAYO] == -2 + 2


def test_substituted_out_player_counts_as_a_starter_even_without_actions():
    got = pm([
        action(1, "turnover", person=ADEBAYO),
        score(2, "2pt", 2, 0, person=BROWN),
        sub(3, "out", TATUM),             # never acted, but must have started
        sub(4, "in", WHITE),
        score(5, "2pt", 4, 0, person=BROWN),
    ])
    assert got[TATUM] == 2
    assert got[WHITE] == 2


def test_lineup_carries_over_to_a_period_where_a_starter_stays_quiet():
    got = pm([
        action(1, "turnover", person=TATUM),
        action(2, "turnover", person=BROWN),
        action(3, "turnover", person=ADEBAYO),
        action(4, "turnover", person=TATUM, period=2),
        score(5, "3pt", 0, 3, person=ADEBAYO, period=2),   # Brown has no Q2 action
    ])
    assert got[BROWN] == -3
    assert got[TATUM] == -3
    assert got[ADEBAYO] == 3


def test_substitution_between_free_throws_applies_to_the_second_one():
    got = pm([
        action(1, "turnover", person=ADEBAYO),
        action(2, "turnover", person=TATUM),
        action(3, "turnover", person=BROWN),
        score(4, "freethrow", 1, 0, person=TATUM, subType="1 of 2"),
        sub(5, "out", TATUM),
        sub(6, "in", WHITE),
        score(7, "freethrow", 2, 0, person=BROWN, subType="2 of 2"),
    ])
    assert got[TATUM] == 1
    assert got[WHITE] == 1


def test_two_games_are_tracked_separately():
    other = payload("0022400100", [
        score(1, "2pt", 2, 0, person=TATUM),
        action(2, "turnover", person=ADEBAYO),
    ])
    both = pl.concat([silver([score(1, "3pt", 0, 3, person=ADEBAYO), action(2, "turnover", person=TATUM)]),
                      parse_pbp_game("0022400100", "2024-25", other)])
    got = {(g, p): v for g, p, v in compute_plus_minus(both).iter_rows()}
    assert got[(GAME, TATUM)] == -3 and got[("0022400100", TATUM)] == 2


def test_gold_carries_plus_minus_and_defaults_to_zero(game_a_payload):
    # game_a has no score at all: points come from the made shots instead.
    gold = aggregate_gold(parse_pbp_game("0022400001", "2024-25", game_a_payload))
    by_player = dict(gold.select("player_id", "plus_minus").iter_rows())
    assert by_player[TATUM] == by_player[BROWN] == 6 - 2
    assert by_player[ADEBAYO] == by_player[HERRO] == 2 - 6


def test_gold_plus_minus_for_a_player_who_only_assists():
    got = aggregate_gold(silver([
        action(1, "turnover", person=BROWN),
        score(2, "2pt", 2, 0, person=TATUM, assist=WHITE),
        action(3, "turnover", person=ADEBAYO),
    ]))
    row = got.filter(pl.col("player_id") == WHITE).to_dicts()[0]
    assert (row["ast"], row["plus_minus"]) == (1, 2)
