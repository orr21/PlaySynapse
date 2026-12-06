"""Tiny builders for hand-written NBA CDN play-by-play payloads."""

from typing import Any, Dict, List, Optional

# Ids used across the tests.
TATUM, BROWN, ADEBAYO, HERRO = 1628369, 1627759, 1628389, 1629639
WHITE = 1628401  # BOS bench player
BOS, MIA = "BOS", "MIA"

_PLAYERS = {
    TATUM: ("Tatum", "J. Tatum", BOS),
    BROWN: ("Brown", "J. Brown", BOS),
    ADEBAYO: ("Adebayo", "B. Adebayo", MIA),
    HERRO: ("Herro", "", MIA),  # no initial-form name -> falls back to surname
    WHITE: ("White", "D. White", BOS),
}


def action(
    number: int,
    action_type: str,
    *,
    person: Optional[int] = None,
    team: Optional[str] = None,
    result: Optional[str] = None,
    assist: Optional[int] = None,
    time_actual: str = "2025-02-22T00:30:00.5Z",
    **extra: Any,
) -> Dict[str, Any]:
    """One CDN action (camelCase keys, as served by cdn.nba.com)."""
    surname, initial_name, player_team = _PLAYERS.get(person, ("", "", team or ""))
    row: Dict[str, Any] = {
        "actionNumber": number,
        "orderNumber": number * 10,
        "period": 1,
        "clock": "PT11M30.00S",
        "timeActual": time_actual,
        "actionType": action_type,
        "teamTricode": team or player_team,
        "personId": person or 0,
        "playerName": surname,
        "playerNameI": initial_name,
        "description": f"{action_type} #{number}",
    }
    if result is not None:
        row["shotResult"] = result
    if assist is not None:
        row["assistPersonId"] = assist
        row["assistPlayerNameInitial"] = _PLAYERS[assist][1]
    row.update(extra)
    return row


def payload(game_id: str, actions: List[Dict[str, Any]]) -> Dict[str, Any]:
    return {"meta": {"version": 1}, "game": {"gameId": game_id, "actions": actions}}
