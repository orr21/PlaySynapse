"""
Real-time event enrichment and AI commentator prompt generation.

Transforms raw NBA play-by-play action events into enriched Gold stream events
for the Gradio live commentary app.
"""

import time
from datetime import datetime
from typing import Any, Dict, Optional

import requests

from playsynapse.connectors.basketball.api_core import NBA_HEADERS

CACHED_TEAMS: Dict[str, Dict[str, str]] = {}
FAILED_FETCHES: Dict[str, float] = {}
RETRY_AFTER_SECONDS = 60


def fetch_team_names(game_id: str) -> Optional[Dict[str, str]]:
    """
    Obtains team names and tricodes using the NBA boxscore.

    Successful lookups are cached for the process lifetime. Failed lookups
    (HTTP error, timeout) are negatively cached for RETRY_AFTER_SECONDS so a
    broken boxscore does not trigger a blocking HTTP call for every event.
    """
    if not game_id:
        return None
    if game_id in CACHED_TEAMS:
        return CACHED_TEAMS[game_id]

    failed_at = FAILED_FETCHES.get(game_id)
    if failed_at is not None and time.monotonic() - failed_at < RETRY_AFTER_SECONDS:
        return None

    url = f"https://cdn.nba.com/static/json/liveData/boxscore/boxscore_{game_id}.json"
    try:
        res = requests.get(url, headers=NBA_HEADERS, timeout=5)
        if res.status_code == 200:
            game_data = res.json().get("game", {})
            h = game_data.get("homeTeam", {})
            a = game_data.get("awayTeam", {})
            info = {
                "home_full": f"{h.get('teamCity', '')} {h.get('teamName', '')}".strip()
                or "Local",
                "away_full": f"{a.get('teamCity', '')} {a.get('teamName', '')}".strip()
                or "Visitante",
                "home_tri": h.get("teamTricode", "HOME"),
                "away_tri": a.get("teamTricode", "AWAY"),
            }
            CACHED_TEAMS[game_id] = info
            FAILED_FETCHES.pop(game_id, None)
            return info
        print(f"⚠️ NBA CDN returned HTTP {res.status_code} for game {game_id}")
    except Exception as e:
        print(f"⚠️ Error accessing NBA CDN ({game_id}): {e}")
    FAILED_FETCHES[game_id] = time.monotonic()
    return None


def generar_prompt_nba(row: Dict[str, Any], clock: Optional[str] = None) -> str:
    """
    Generates a structured prompt for the AI commentator based on the event row.

    Args:
        row (Dict[str, Any]): Raw event data.
        clock (str, optional): Already formatted game clock (MM:SS). If omitted,
            the raw 'clock' value from the row is used.
    """
    h_score = row.get("scoreHome") or row.get("homeScore", 0)
    a_score = row.get("scoreAway") or row.get("awayScore", 0)
    marcador = f"{h_score}-{a_score}"

    reloj = clock if clock is not None else row.get("clock", "00:00")
    periodo = row.get("period", 1)
    jugador = row.get("playerName", "Jugador")
    equipo = row.get("teamTricode", "N/A")
    tipo = str(row.get("actionType", "")).lower()
    subtipo = str(row.get("subType", "")).lower() if row.get("subType") else "acción"

    ficha_dinamica = [
        "FICHA TÉCNICA DE ACCIÓN:",
        f"- TIPO: {tipo.upper()} ({subtipo})",
        f"- PROTAGONISTA: {jugador} ({equipo})",
        f"- CONTEXTO: Cuarto {periodo} | Reloj: {reloj} | Marcador: {marcador}",
    ]

    if tipo in ["2pt", "3pt", "shot"]:
        resultado = str(row.get("shotResult", "")).upper()
        ficha_dinamica.append(f"- RESULTADO: {resultado}")

        if resultado == "MADE":
            pts = 3 if "3pt" in tipo else 2
            ficha_dinamica.append(f"- PUNTOS EN LA ACCIÓN: +{pts}")
            ficha_dinamica.append(
                f"- PUNTOS TOTALES JUGADOR: {row.get('pointsTotal', 'N/A')}"
            )
            if row.get("shotDistance"):
                ficha_dinamica.append(f"- DISTANCIA: {row.get('shotDistance')} pies")
            if row.get("assistPlayerNameInitial"):
                ficha_dinamica.append(
                    f"- ASISTENCIA DE: {row.get('assistPlayerNameInitial')} (Total: {row.get('assistTotal', 0)})"
                )

    elif tipo == "freethrow":
        resultado = str(row.get("shotResult", "")).upper()
        ficha_dinamica.append(f"- INTENTO: {subtipo}")
        ficha_dinamica.append(f"- RESULTADO: {resultado}")
        if resultado == "MADE":
            ficha_dinamica.append(
                f"- PUNTOS TOTALES JUGADOR: {row.get('pointsTotal', 'N/A')}"
            )

    elif tipo == "rebound":
        ficha_dinamica.append(f"- CLASE: {subtipo.upper()}")
        ficha_dinamica.append(
            f"- TOTAL REBOTES JUGADOR: {row.get('reboundTotal', 'N/A')}"
        )

    elif tipo == "jumpball":
        ficha_dinamica.append(f"- GANADOR: {row.get('jumpBallWonPlayerName', 'N/A')}")
        ficha_dinamica.append(f"- PERDEDOR: {row.get('jumpBallLostPlayerName', 'N/A')}")
        ficha_dinamica.append(
            f"- RECUPERADO POR: {row.get('jumpBallRecoveredName', 'N/A')}"
        )

    elif tipo in ["block", "steal"]:
        actor = (
            row.get("blockPlayerName")
            if tipo == "block"
            else row.get("stealPlayerName")
        )
        ficha_dinamica.append(f"- DEFENSOR: {actor}")
        ficha_dinamica.append(f"- SOBRE: {jugador}")

    elif tipo == "foul":
        ficha_dinamica.append(f"- INFRACTOR: {jugador}")
        ficha_dinamica.append(
            f"- RECIBE FALTA: {row.get('foulDrawnPlayerName', 'N/A')}"
        )
        ficha_dinamica.append(
            f"- FALTAS TOTALES: {row.get('foulPersonalTotal', 'N/A')}"
        )

    elif tipo == "turnover":
        ficha_dinamica.append(f"- CAUSA: {subtipo.upper()}")
        ficha_dinamica.append(
            f"- PÉRDIDAS TOTALES JUGADOR: {row.get('turnoverTotal', 'N/A')}"
        )

    return "\n".join(ficha_dinamica)


def format_clock(clock_raw: Any) -> str:
    """Formats NBA ISO duration clock (e.g. 'PT11M30.00S') into 'MM:SS'."""
    clock = str(clock_raw or "00:00")
    if "PT" in clock:
        try:
            clean = clock.replace("PT", "").replace("M", ":").replace("S", "")
            parts = clean.split(":")
            return f"{parts[0].zfill(2)}:{parts[1][:2]}"
        except Exception:
            return clock
    return clock


def _lower_or_none(value: Any) -> Optional[str]:
    """Lowercased string of a raw value, or None when empty."""
    text = str(value).strip().lower() if value is not None else ""
    return text or None


def _int_or_none(value: Any) -> Optional[int]:
    """Int of a raw value when parseable, else None."""
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def enrich_event(
    data: Dict[str, Any],
    game_id: Optional[str] = None,
    teams: Optional[Dict[str, str]] = None,
) -> Optional[Dict[str, Any]]:
    """
    Transforms one raw NBA play-by-play action dict into an enriched Gold stream event.
    Returns None when the action has no description.
    """
    description = data.get("description", "Acción de juego")
    if not description:
        return None

    g_id = str(game_id or data.get("gameId") or data.get("game_id") or "0022300650")

    team_info = teams if teams is not None else fetch_team_names(g_id)
    h_name = team_info["home_full"] if team_info else "Equipo Local"
    a_name = team_info["away_full"] if team_info else "Equipo Visitante"

    clock = format_clock(data.get("clock", "00:00"))
    period = data.get("period", "0")

    return {
        "game_id": g_id,
        "game_name": f"{h_name} vs {a_name}",
        "score_display": f"{h_name} {data.get('scoreHome', 0)} - {data.get('scoreAway', 0)} {a_name}",
        "clock": clock,
        "period": period,
        "description": description,
        "ai_input": generar_prompt_nba(data, clock=clock),
        "ingestion_time": datetime.now().isoformat(),
        # Optional structured fields so consumers need not parse the description.
        "action_type": _lower_or_none(data.get("actionType")),
        "sub_type": _lower_or_none(data.get("subType")),
        "shot_result": _lower_or_none(data.get("shotResult")),
        "team_tricode": data.get("teamTricode") or None,
        "player_name": data.get("playerNameI") or data.get("playerName") or None,
        "person_id": _int_or_none(data.get("personId")),
        "action_number": _int_or_none(data.get("actionNumber")),
        "score_home": _int_or_none(data.get("scoreHome")),
        "score_away": _int_or_none(data.get("scoreAway")),
        "home_tricode": team_info.get("home_tri") if team_info else None,
        "away_tricode": team_info.get("away_tri") if team_info else None,
    }
