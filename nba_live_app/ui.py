"""
Pure UI rendering, formatting, and styling helpers for the NBA Live Commentary App.
Kept free of AWS/Kinesis, Groq, and Gradio runtime side effects for easy unit testing.

Design tokens follow the shared PlaySynapse design system (dashboard + AWS console).
The Gradio theme itself lives in ``theme.py``; this module only carries the small
amount of custom CSS needed by the HTML renderers.
"""

import html
import re
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Sequence, Tuple

_SCORE_RE = re.compile(r"^(.+?)\s+(\d+)\s*-\s*(\d+)\s+(.+?)$")

SIMULATOR_COMMAND = "python realtime_simulator.py --game-id 0022300650 --speed 2"

# A scoring run is only worth announcing from this many unanswered points.
MIN_RUN_POINTS = 6
MAX_FEED_CARDS = 15
MAX_TIMELINE_ROWS = 30

CUSTOM_CSS = """
:root {
    --ps-bg: #0A0D12;
    --ps-surface: #11161F;
    --ps-surface-2: #171E2A;
    --ps-border: #232C3B;
    --ps-text: #E6EDF5;
    --ps-muted: #8B97A8;
    --ps-accent: #F5B700;
    --ps-live: #EF4444;
    --ps-info: #3B82F6;
    --ps-ok: #10B981;
    --ps-radius: 12px;
    --ps-mono: var(--font-mono, 'JetBrains Mono', ui-monospace, Menlo, monospace);
}
.gradio-container { width: 100% !important; max-width: 1280px !important; margin: 0 auto; color-scheme: dark; }
footer { display: none !important; }

/* Top bar */
.ps-topbar {
    display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between;
    gap: 8px 16px; padding: 8px 16px;
    background: var(--ps-surface); border: 1px solid var(--ps-border); border-radius: var(--ps-radius);
}
.ps-brand { display: flex; align-items: center; gap: 8px; font-weight: 700; letter-spacing: -0.01em; color: var(--ps-text); }
.ps-brand-mark { width: 8px; height: 20px; border-radius: 2px; background: var(--ps-accent); }
.ps-brand-sub { color: var(--ps-muted); font-weight: 500; font-size: 0.82rem; }
.ps-pills { display: flex; flex-wrap: wrap; gap: 8px; }
.ps-status-pill {
    display: inline-flex; align-items: center; gap: 8px; padding: 4px 12px;
    background: var(--ps-bg); border: 1px solid var(--ps-border); border-radius: 999px;
    color: var(--ps-text); font-size: 0.8rem; white-space: nowrap;
}
.ps-dot { width: 8px; height: 8px; border-radius: 50%; display: inline-block; flex: none; }
.ps-dot-ok { background: var(--ps-ok); }
.ps-dot-warn { background: var(--ps-accent); }
.ps-dot-live { background: var(--ps-live); animation: ps-pulse 1.6s infinite; }
.ps-dot-muted { background: var(--ps-muted); }
@keyframes ps-pulse {
    0% { box-shadow: 0 0 0 0 rgba(239, 68, 68, 0.6); }
    70% { box-shadow: 0 0 0 7px rgba(239, 68, 68, 0); }
    100% { box-shadow: 0 0 0 0 rgba(239, 68, 68, 0); }
}

/* Scoreboard hero */
.ps-scoreboard {
    background: var(--ps-surface); border: 1px solid var(--ps-border); border-radius: var(--ps-radius);
    padding: 16px 24px;
}
.ps-sb-meta { display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 8px; margin-bottom: 16px; }
.ps-sb-chips { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; }
.ps-chip {
    display: inline-flex; align-items: center; gap: 6px; padding: 4px 12px; border-radius: 999px;
    border: 1px solid var(--ps-border); background: var(--ps-surface-2); color: var(--ps-text);
    font-size: 0.78rem; font-weight: 600; max-width: 100%;
}
.ps-chip.mono { font-family: var(--ps-mono); }
.ps-chip.live { color: #FCA5A5; border-color: rgba(239, 68, 68, 0.5); background: rgba(239, 68, 68, 0.12); letter-spacing: 0.04em; }
.ps-chip.paused { color: var(--ps-muted); }
.ps-chip.clutch { color: var(--ps-accent); border-color: var(--ps-accent); background: rgba(245, 183, 0, 0.1); }
.ps-chip.run { color: #93C5FD; border-color: rgba(59, 130, 246, 0.5); background: rgba(59, 130, 246, 0.1); }
.ps-chip .ps-run-team { max-width: 18ch; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; font-weight: 500; color: var(--ps-muted); }
.ps-sb-grid { display: grid; grid-template-columns: 1fr auto 1fr; align-items: center; gap: 16px; }
.ps-sb-side {
    display: flex; align-items: center; justify-content: space-between; gap: 16px;
    background: var(--ps-bg); border: 1px solid var(--ps-border); border-radius: var(--ps-radius); padding: 16px 24px;
}
.ps-sb-side.away { flex-direction: row-reverse; }
.ps-sb-team { font-size: 1.15rem; font-weight: 700; color: var(--ps-text); min-width: 0; overflow-wrap: anywhere; }
.ps-sb-score {
    font-family: var(--ps-mono); font-variant-numeric: tabular-nums;
    font-size: 3.25rem; line-height: 1; font-weight: 700; color: var(--ps-muted);
}
.ps-sb-score.leading { color: var(--ps-text); box-shadow: inset 0 -3px 0 var(--ps-accent); }
.ps-sb-sep { color: var(--ps-border); font-weight: 700; font-size: 1.4rem; }
.ps-sb-fallback { text-align: center; font-family: var(--ps-mono); font-size: 1.3rem; font-weight: 600; color: var(--ps-muted); padding: 16px 0; }
.ps-sb-ticker {
    margin-top: 16px; padding-top: 8px; border-top: 1px solid var(--ps-border);
    display: flex; gap: 8px; align-items: baseline; font-size: 0.9rem; color: var(--ps-text);
}
.ps-sb-ticker .lbl { color: var(--ps-muted); font-size: 0.72rem; font-weight: 700; letter-spacing: 0.08em; text-transform: uppercase; flex: none; }

/* Section titles */
.ps-section-title { display: flex; align-items: center; gap: 8px; font-weight: 700; font-size: 0.95rem; color: var(--ps-text); padding: 0 4px; }
.ps-section-title .ps-count { color: var(--ps-muted); font-weight: 500; font-family: var(--ps-mono); font-size: 0.8rem; }

/* Narration feed (chat-like cards, newest first) */
.ps-feed-list { display: flex; flex-direction: column; gap: 8px; max-height: 640px; overflow-y: auto; padding-right: 2px; }
.commentary-card {
    display: flex; gap: 12px; padding: 16px;
    background: var(--ps-surface); border: 1px solid var(--ps-border); border-radius: var(--ps-radius);
}
.commentary-card.latest { background: var(--ps-surface-2); border-color: #2E3A4E; }
.commentary-card.ps-new { animation: ps-fade-in 0.5s ease-out; }
@keyframes ps-fade-in { from { opacity: 0; transform: translateY(-8px); } to { opacity: 1; transform: none; } }
.ps-avatar {
    flex: none; width: 32px; height: 32px; border-radius: 50%; display: flex; align-items: center; justify-content: center;
    background: var(--ps-bg); border: 1px solid var(--ps-border); font-size: 1rem;
}
.ps-card-body { min-width: 0; flex: 1; }
.header-meta { display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 4px 8px; margin-bottom: 8px; font-size: 0.78rem; color: var(--ps-muted); }
.header-meta .ps-clk { font-family: var(--ps-mono); color: var(--ps-text); font-weight: 600; }
.header-meta .ps-ts { font-family: var(--ps-mono); }
.header-meta .ps-sc { font-family: var(--ps-mono); font-weight: 600; color: var(--ps-info); }
.ps-latest-tag {
    background: rgba(239, 68, 68, 0.12); color: #FCA5A5; border: 1px solid rgba(239, 68, 68, 0.45);
    border-radius: 999px; padding: 0 8px; font-size: 0.68rem; font-weight: 700; letter-spacing: 0.04em; margin-right: 4px;
}
.ps-commentary-text { color: var(--ps-text); font-size: 1rem; line-height: 1.6; }

/* Play-by-play timeline */
.ps-pbp-list { display: flex; flex-direction: column; gap: 4px; max-height: 640px; overflow-y: auto; }
.ps-pbp-row {
    display: flex; gap: 12px; align-items: flex-start; padding: 8px 12px;
    background: var(--ps-surface); border: 1px solid var(--ps-border); border-radius: 8px;
}
.ps-pbp-ico { flex: none; width: 24px; text-align: center; font-size: 1rem; line-height: 1.4; }
.ps-pbp-main { min-width: 0; flex: 1; }
.ps-pbp-desc { font-size: 0.88rem; color: var(--ps-text); line-height: 1.4; overflow-wrap: anywhere; }
.ps-pbp-meta { display: flex; justify-content: space-between; gap: 8px; margin-top: 2px; font-family: var(--ps-mono); font-size: 0.72rem; color: var(--ps-muted); }
.ps-pbp-row.k-three { border-left: 3px solid var(--ps-accent); }
.ps-pbp-row.k-score { border-left: 3px solid var(--ps-ok); }
.ps-pbp-row.k-freethrow { border-left: 3px solid var(--ps-ok); }
.ps-pbp-row.k-block, .ps-pbp-row.k-steal { border-left: 3px solid var(--ps-info); }
.ps-pbp-row.k-foul, .ps-pbp-row.k-turnover { border-left: 3px solid var(--ps-live); }
.ps-pbp-row.k-miss, .ps-pbp-row.k-other, .ps-pbp-row.k-substitution { opacity: 0.8; }

/* Empty states */
.ps-empty-card {
    background: var(--ps-surface); border: 1px dashed var(--ps-border); border-radius: var(--ps-radius);
    padding: 24px 16px; text-align: center; color: var(--ps-muted); font-size: 0.88rem;
}
.ps-empty-title { font-size: 1rem; font-weight: 700; color: var(--ps-text); margin-bottom: 8px; }
.ps-empty-card code {
    display: inline-block; margin-top: 8px; padding: 4px 12px; border-radius: 8px; max-width: 100%;
    background: var(--ps-bg); border: 1px solid var(--ps-border); color: var(--ps-accent);
    font-family: var(--ps-mono); font-size: 0.8rem; overflow-wrap: anywhere; user-select: all;
}

/* Game selector + controls */
.ps-live-shell { width: 100%; }
.ps-live-shell, .ps-live-shell > .column { gap: 12px; }
.ps-selector-row { align-items: center; gap: 8px; flex-wrap: nowrap; margin: 0 !important; width: 100% !important; padding: 0 12px; box-sizing: border-box; }
.ps-game-radio fieldset { gap: 8px; }

@media (max-width: 720px) {
    .ps-scoreboard { padding: 12px; }
    .ps-sb-grid { grid-template-columns: 1fr 1fr; gap: 8px; }
    .ps-sb-sep { display: none; }
    .ps-sb-side, .ps-sb-side.away { flex-direction: column-reverse; align-items: center; gap: 8px; padding: 12px 8px; text-align: center; }
    .ps-sb-team { font-size: 0.9rem; }
    .ps-sb-score { font-size: 2.25rem; }
    .ps-topbar { padding: 8px 12px; gap: 8px; }
    .ps-brand-sub { display: none; }
    .ps-status-pill { padding: 4px 8px; font-size: 0.74rem; }
    .ps-selector-row { flex-wrap: wrap; }
    .ps-selector-row > .form, .ps-selector-row > .ps-game-radio { flex: 1 0 100% !important; }
}

@media (max-width: 768px) {
    .ps-feed-list, .ps-pbp-list { max-height: none; overflow-y: visible; padding-right: 0; }
}
"""

# --- Action classification (icons for the play-by-play timeline) -------------------

ACTION_ICONS: Dict[str, str] = {
    "score": "🏀",
    "three": "🎯",
    "block": "🛡️",
    "rebound": "🔁",
    "foul": "⚠️",
    "turnover": "⚠️",
    "miss": "❌",
    "freethrow": "☝️",
    "steal": "🖐️",
    "substitution": "🔄",
    "jumpball": "🏁",
    "period": "🔔",
    "timeout": "⏱️",
    "other": "▫️",
}

_RE_MISS = re.compile(r"\bmiss(ed)?\b|\bfalla\b", re.I)
_RE_BLOCK = re.compile(r"\bblock\b|\btap[oó]n\b", re.I)
_RE_REBOUND = re.compile(r"\brebound\b|\brebote\b", re.I)
_RE_FOUL = re.compile(r"\bfoul\b|\bfalta\b|\bviolation\b", re.I)
_RE_TURNOVER = re.compile(r"\bturnover\b|\bp[eé]rdida\b", re.I)
_RE_TIMEOUT = re.compile(r"\btimeout\b|\btiempo muerto\b", re.I)
_RE_THREE = re.compile(r"\b3\s?pt\b|\btriple\b", re.I)
_RE_SCORE = re.compile(
    r"\bfree throw\b|\blayup\b|\bdunk\b|\bjump shot\b|\bhook\b|\bfadeaway\b|\bshot\b|\(\d+ pts?\)|\bcanasta\b",
    re.I,
)


@dataclass(frozen=True)
class PlayEntry:
    """One play-by-play row: display strings plus the optional structured Gold fields."""

    time: str
    nba_clock: str
    score: str
    desc: str
    action_type: Optional[str] = None
    sub_type: Optional[str] = None
    shot_result: Optional[str] = None
    team_tricode: Optional[str] = None
    player_name: Optional[str] = None
    score_home: Optional[int] = None
    score_away: Optional[int] = None
    home_tricode: Optional[str] = None
    away_tricode: Optional[str] = None

    @property
    def kind(self) -> str:
        return classify_action(self.desc, self.action_type, self.sub_type, self.shot_result)


def _structured_kind(
    action_type: Optional[str], sub_type: Optional[str], shot_result: Optional[str]
) -> Optional[str]:
    """Action kind from the structured CDN fields, or None when they are not conclusive."""
    at = (action_type or "").strip().lower()
    result = (shot_result or "").strip().lower()
    if at in ("2pt", "3pt", "shot"):
        if result == "missed":
            return "miss"
        if result == "made":
            return "three" if at == "3pt" else "score"
        return None
    if at == "freethrow":
        if result == "missed":
            return "miss"
        return "freethrow" if result == "made" else None
    if at in ("violation", "foul"):
        return "foul"
    if at in ("rebound", "block", "steal", "turnover", "timeout", "substitution", "jumpball"):
        return at
    if at == "period":
        return "period"
    return None


def classify_action(
    description: Optional[str],
    action_type: Optional[str] = None,
    sub_type: Optional[str] = None,
    shot_result: Optional[str] = None,
) -> str:
    """
    Classifies a play into a coarse action kind: score, three, freethrow, miss, block,
    steal, rebound, foul, turnover, timeout, substitution, jumpball, period or other.

    Structured ``action_type`` / ``sub_type`` / ``shot_result`` win when present; otherwise
    the English description is matched by keywords. Misses are detected before scoring
    because NBA misses carry the shot name too.
    """
    kind = _structured_kind(action_type, sub_type, shot_result)
    if kind:
        return kind
    text = str(description or "")
    if _RE_MISS.search(text):
        return "miss"
    if _RE_BLOCK.search(text):
        return "block"
    if _RE_REBOUND.search(text):
        return "rebound"
    if _RE_TURNOVER.search(text):
        return "turnover"
    if _RE_FOUL.search(text):
        return "foul"
    if _RE_TIMEOUT.search(text):
        return "timeout"
    if _RE_THREE.search(text):
        return "three"
    if _RE_SCORE.search(text):
        return "score"
    return "other"


def action_icon(
    description: Optional[str],
    action_type: Optional[str] = None,
    sub_type: Optional[str] = None,
    shot_result: Optional[str] = None,
) -> str:
    """Returns the timeline emoji for a play."""
    return ACTION_ICONS[classify_action(description, action_type, sub_type, shot_result)]


# --- Score parsing / derived indicators -------------------------------------------


def parse_score_display(score_display: Optional[str]) -> Optional[Dict[str, Any]]:
    """
    Parses a score string of the form '<Home Team> 102 - 98 <Away Team>'.
    Returns None if the string does not match the expected pattern.
    """
    if not score_display:
        return None
    match = _SCORE_RE.match(score_display.strip())
    if not match:
        return None
    home_team, home_score, away_score, away_team = match.groups()
    return {
        "home_team": home_team.strip(),
        "home_score": int(home_score),
        "away_score": int(away_score),
        "away_team": away_team.strip(),
    }


def compact_score(score_display: Optional[str]) -> str:
    """'Boston 102 - 100 Miami' -> '102–100'; unparseable strings are returned unchanged."""
    parsed = parse_score_display(score_display)
    if not parsed:
        return str(score_display or "")
    return f"{parsed['home_score']}–{parsed['away_score']}"


def _run_snapshot(item: Any) -> Optional[Dict[str, Any]]:
    """Score snapshot of a play: structured fields when present, else the score string."""
    if isinstance(item, PlayEntry):
        if item.score_home is not None and item.score_away is not None:
            fallback = parse_score_display(item.score) or {}
            return {
                "home_team": item.home_tricode or fallback.get("home_team") or "Local",
                "away_team": item.away_tricode or fallback.get("away_team") or "Visitante",
                "home_score": item.score_home,
                "away_score": item.score_away,
                "tricode": item.team_tricode,
            }
        info = parse_score_display(item.score)
        return {**info, "tricode": item.team_tricode} if info else None
    return parse_score_display(item)


def compute_score_run(
    plays_newest_first: Sequence[Any], min_points: int = MIN_RUN_POINTS
) -> Optional[Dict[str, Any]]:
    """
    Detects the current unanswered scoring run from plays ordered newest first.

    Items are score strings or ``PlayEntry`` objects (which use ``score_home`` /
    ``score_away`` and ``team_tricode`` when present). Walks back from the latest play
    while only one side keeps scoring. Returns
    ``{"side": "home"|"away", "team": str, "points": int}`` when the run is at
    least ``min_points`` long, otherwise None. Score corrections (a score going
    down) or unparseable entries end the walk.
    """
    parsed: List[Dict[str, Any]] = []
    for raw in plays_newest_first:
        info = _run_snapshot(raw)
        if info is None:
            break
        parsed.append(info)

    side: Optional[str] = None
    points = 0
    scorer_tricode: Optional[str] = None
    for newer, older in zip(parsed, parsed[1:], strict=False):
        d_home = newer["home_score"] - older["home_score"]
        d_away = newer["away_score"] - older["away_score"]
        if d_home < 0 or d_away < 0 or (d_home > 0 and d_away > 0):
            break
        if d_home == 0 and d_away == 0:
            continue
        current = "home" if d_home > 0 else "away"
        if side is not None and current != side:
            break
        side = current
        points += d_home or d_away
        scorer_tricode = scorer_tricode or newer.get("tricode")

    if side is None or points < min_points:
        return None
    team = parsed[0]["home_team"] if side == "home" else parsed[0]["away_team"]
    # The scoring play's own tricode is authoritative when the team names are placeholders.
    if scorer_tricode and team in ("Local", "Visitante"):
        team = scorer_tricode
    return {"side": side, "team": team, "points": points}


def format_period(period: Any) -> str:
    """
    Formats an NBA period integer into Q1..Q4, OT, 2OT, etc.
    """
    try:
        p = int(period)
    except (TypeError, ValueError):
        return "Q?"
    if p <= 0:
        return "Q?"
    if p <= 4:
        return f"Q{p}"
    if p == 5:
        return "OT"
    return f"{p - 4}OT"


def is_clutch_time(
    period: Any,
    clock: Optional[str],
    score_info: Optional[Dict[str, Any]],
) -> bool:
    """
    Returns True when the game is in the 4th quarter or overtime with <= 5:00
    remaining and a score margin of 5 points or fewer.
    """
    if not score_info or not clock:
        return False
    try:
        p = int(period)
    except (TypeError, ValueError):
        return False
    if p < 4:
        return False

    margin = abs(int(score_info["home_score"]) - int(score_info["away_score"]))
    if margin > 5:
        return False

    parts = str(clock).strip().split(":")
    if len(parts) != 2:
        return False
    try:
        minutes = int(parts[0])
        seconds = float(parts[1])
    except ValueError:
        return False

    return minutes < 5 or (minutes == 5 and seconds == 0.0)


# --- HTML renderers (all dynamic values escaped) ----------------------------------


def render_empty_state(title: str, body: str = "", command: Optional[str] = None) -> str:
    """Dashed empty-state card, optionally with a copyable shell command."""
    body_html = f"<div>{html.escape(body)}</div>" if body else ""
    cmd_html = f"<code>{html.escape(command)}</code>" if command else ""
    return (
        "<div class='ps-empty-card'>"
        f"<div class='ps-empty-title'>{html.escape(title)}</div>"
        f"{body_html}{cmd_html}"
        "</div>"
    )


def render_no_game_state() -> str:
    """Empty state shown while no game is available/selected."""
    return render_empty_state(
        "Aún no hay partidos en directo",
        "Arranca el simulador y el partido aparecerá aquí automáticamente:",
        SIMULATOR_COMMAND,
    )


def render_section_title(icon: str, title: str, count: Optional[int] = None) -> str:
    count_html = f"<span class='ps-count'>{int(count)}</span>" if count is not None else ""
    return (
        f"<div class='ps-section-title'><span>{html.escape(icon)}</span>"
        f"<span>{html.escape(title)}</span>{count_html}</div>"
    )


def render_status_bar(
    stream_connected: bool = False,
    active_games: int = 0,
    llm_enabled: Optional[bool] = None,
    paused: bool = False,
    llm_provider: str = "groq",
    kafka_connected: Optional[bool] = None,
    groq_enabled: Optional[bool] = None,
) -> str:
    """
    Renders the compact top bar: brand plus Kinesis / game count / LLM / pause pills.
    """
    connected = stream_connected if kafka_connected is None else kafka_connected
    ai_ok = groq_enabled if llm_enabled is None else llm_enabled
    provider = (llm_provider or "groq").strip().lower()

    stream_dot = "ps-dot-ok" if connected else "ps-dot-warn"
    stream_txt = "Kinesis Conectado" if connected else "Reconectando Kinesis..."

    games_word = "partido activo" if active_games == 1 else "partidos activos"

    ai_dot = "ps-dot-ok" if ai_ok else "ps-dot-warn"
    if provider == "bedrock":
        ai_txt = "Bedrock AI Activo" if ai_ok else "Bedrock sin configurar"
    else:
        ai_txt = "Groq AI Activo" if ai_ok else "Sin GROQ_API_KEY (fallback)"

    pause_html = (
        "<span class='ps-status-pill'><span class='ps-dot ps-dot-muted'></span>En Pausa</span>"
        if paused
        else ""
    )

    return (
        "<div class='ps-topbar'>"
        "<div class='ps-brand'><span class='ps-brand-mark'></span>"
        "<span>PlaySynapse</span><span class='ps-brand-sub'>NBA AI Live · El Club de los Jugones</span></div>"
        "<div class='ps-pills'>"
        f"<span class='ps-status-pill'><span class='ps-dot {stream_dot}'></span>{stream_txt}</span>"
        f"<span class='ps-status-pill'><span class='ps-dot {ai_dot}'></span>{ai_txt}</span>"
        f"<span class='ps-status-pill'>🏀 <b>{int(active_games)}</b>&nbsp;{games_word}</span>"
        f"{pause_html}"
        "</div>"
        "</div>"
    )


def render_scoreboard(
    score_display: Optional[str],
    period: Any = None,
    clock: Optional[str] = None,
    last_play: Optional[str] = None,
    is_live: bool = False,
    paused: bool = False,
    run: Optional[Dict[str, Any]] = None,
    last_play_kind: Optional[str] = None,
) -> str:
    """
    Renders the broadcast scoreboard hero. All dynamic fields are HTML-escaped.
    """
    if paused:
        badge_html = "<span class='ps-chip paused'><span class='ps-dot ps-dot-muted'></span>EN PAUSA</span>"
    elif is_live:
        badge_html = "<span class='ps-chip live'><span class='ps-dot ps-dot-live'></span>EN DIRECTO</span>"
    else:
        badge_html = "<span class='ps-chip paused'><span class='ps-dot ps-dot-muted'></span>EN ESPERA</span>"

    period_str = format_period(period) if period is not None else ""
    clock_str = html.escape(str(clock)) if clock else ""
    clock_html = ""
    if period_str and clock_str:
        clock_html = f"<span class='ps-chip mono'>{html.escape(period_str)} · {clock_str}</span>"
    elif period_str and period_str != "Q?":
        clock_html = f"<span class='ps-chip mono'>{html.escape(period_str)}</span>"

    parsed = parse_score_display(score_display)
    clutch_html = (
        "<span class='ps-chip clutch'>🔥 CLUTCH TIME</span>"
        if is_clutch_time(period, clock, parsed)
        else ""
    )
    run_html = ""
    if run:
        run_html = (
            f"<span class='ps-chip run'>⚡ Racha {int(run['points'])}-0"
            f"<span class='ps-run-team'>{html.escape(str(run.get('team', '')))}</span></span>"
        )

    if parsed:
        h_lead = " leading" if parsed["home_score"] > parsed["away_score"] else ""
        a_lead = " leading" if parsed["away_score"] > parsed["home_score"] else ""
        body_html = (
            "<div class='ps-sb-grid'>"
            "<div class='ps-sb-side home'>"
            f"<span class='ps-sb-team'>{html.escape(parsed['home_team'])}</span>"
            f"<span class='ps-sb-score{h_lead}'>{parsed['home_score']}</span>"
            "</div>"
            "<div class='ps-sb-sep'>—</div>"
            "<div class='ps-sb-side away'>"
            f"<span class='ps-sb-team'>{html.escape(parsed['away_team'])}</span>"
            f"<span class='ps-sb-score{a_lead}'>{parsed['away_score']}</span>"
            "</div>"
            "</div>"
        )
    else:
        fallback = html.escape(score_display or "ESPERANDO PARTIDO")
        body_html = f"<div class='ps-sb-fallback'>{fallback}</div>"

    ticker_html = ""
    if last_play:
        ticker_html = (
            "<div class='ps-sb-ticker'>"
            "<span class='lbl'>Última jugada</span>"
            f"<span>{html.escape(ACTION_ICONS[last_play_kind or classify_action(last_play)])} {html.escape(str(last_play))}</span>"
            "</div>"
        )

    return (
        "<div class='ps-scoreboard'>"
        "<div class='ps-sb-meta'>"
        f"{badge_html}"
        f"<div class='ps-sb-chips'>{run_html}{clutch_html}{clock_html}</div>"
        "</div>"
        f"{body_html}"
        f"{ticker_html}"
        "</div>"
    )


def render_feed(
    logs: List[Tuple[str, str, str, str]], game_name: str
) -> str:
    """
    Builds the AI commentary feed HTML, newest first (all dynamic values escaped).
    Only the newest card carries the fade-in animation class.
    """
    if not logs:
        return render_empty_state(
            f"Esperando narraciones de {game_name}...",
            "Las crónicas aparecerán aquí en cuanto lleguen jugadas desde Amazon Kinesis.",
        )

    cards: List[str] = ["<div class='ps-feed-list'>"]
    for idx, (h, n, sc, txt) in enumerate(logs[:MAX_FEED_CARDS]):
        is_latest = idx == 0
        card_cls = "commentary-card latest ps-new" if is_latest else "commentary-card"
        latest_pill = "<span class='ps-latest-tag'>ÚLTIMA</span>" if is_latest else ""
        cards.append(
            f"<div class='{card_cls}'>"
            "<div class='ps-avatar'>🎙️</div>"
            "<div class='ps-card-body'>"
            "<div class='header-meta'>"
            f"<span>{latest_pill}<b class='ps-clk'>{html.escape(n)}</b> · <span class='ps-ts'>{html.escape(h)}</span></span>"
            f"<span class='ps-sc'>{html.escape(compact_score(sc))}</span>"
            "</div>"
            f"<div class='ps-commentary-text'>{html.escape(txt)}</div>"
            "</div>"
            "</div>"
        )
    cards.append("</div>")
    return "".join(cards)


def render_play_by_play(
    plays: List[PlayEntry], game_name: str
) -> str:
    """
    Renders the scrollable play-by-play timeline with an icon per action type.
    """
    if not plays:
        return render_empty_state(f"Sin jugadas registradas para {game_name}.")

    rows: List[str] = ["<div class='ps-pbp-list'>"]
    for play in plays[:MAX_TIMELINE_ROWS]:
        h, n, sc, desc = play.time, play.nba_clock, play.score, play.desc
        kind = play.kind
        rows.append(
            f"<div class='ps-pbp-row k-{kind}'>"
            f"<div class='ps-pbp-ico'>{ACTION_ICONS[kind]}</div>"
            "<div class='ps-pbp-main'>"
            f"<div class='ps-pbp-desc'>{html.escape(desc)}</div>"
            "<div class='ps-pbp-meta'>"
            f"<span>{html.escape(n)} · {html.escape(h)}</span>"
            f"<span>{html.escape(compact_score(sc))}</span>"
            "</div>"
            "</div>"
            "</div>"
        )
    rows.append("</div>")
    return "".join(rows)
