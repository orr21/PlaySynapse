import pytest

from builders import (
    ADEBAYO,
    BOS,
    BROWN,
    HERRO,
    MIA,
    TATUM,
    action,
    payload,
)


@pytest.fixture
def game_a_actions():
    """
    BOS vs MIA. Expected box score:

    Tatum   : 3pt made (assisted by Brown), 2pt miss, 2pt made, FT made, FT miss, 1 turnover
              -> 3+2+1 = 6 pts, FG 2/3, 3P 1/1, FT 1/2
    Brown   : 1 rebound, 1 steal, 1 block, 1 assist
    Adebayo : 2pt made (assisted by Herro), 3pt miss -> 2 pts, FG 1/2, 3P 0/1
    Herro   : 1 turnover only (zero attempts), 1 assist
    Also present but not players: a team rebound (personId 0) and a coach technical.
    """
    return [
        action(1, "3pt", person=TATUM, result="Made", assist=BROWN),
        action(2, "2pt", person=TATUM, result="Missed"),
        action(3, "rebound", person=BROWN),
        action(4, "2pt", person=TATUM, result="Made"),
        action(5, "freethrow", person=TATUM, result="Made"),
        action(6, "freethrow", person=TATUM, result="Missed"),
        action(7, "turnover", person=TATUM),
        action(8, "steal", person=BROWN),
        action(9, "2pt", person=ADEBAYO, result="Made", assist=HERRO),
        action(10, "block", person=BROWN),
        action(11, "3pt", person=ADEBAYO, result="Missed"),
        action(12, "turnover", person=HERRO),
        action(13, "rebound", person=0, team=BOS),  # team rebound
        action(14, "foul", person=555, team=MIA, playerName="", playerNameI=""),  # coach technical
    ]


@pytest.fixture
def game_a_payload(game_a_actions):
    return payload("0022400001", game_a_actions)


@pytest.fixture
def game_b_payload():
    """A second, different game (different date) for multi-game tests."""
    return payload(
        "0022400002",
        [
            action(1, "2pt", person=BROWN, team=BOS, result="Made",
                   time_actual="2025-02-23T01:00:00Z"),
            action(2, "rebound", person=ADEBAYO, team=MIA,
                   time_actual="2025-02-23T01:01:00Z"),
        ],
    )
