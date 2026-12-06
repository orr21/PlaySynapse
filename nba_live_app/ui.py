"""
Pure UI rendering, formatting, and styling helpers for the NBA Live Commentary App.
Kept free of AWS/Kinesis, Groq, and Gradio runtime side effects for easy unit testing.
"""

import html
import re
from typing import Any, Dict, List, Optional, Tuple

_SCORE_RE = re.compile(r"^(.+?)\s+(\d+)\s*-\s*(\d+)\s+(.+?)$")

CUSTOM_CSS = """
body, .gradio-container {
    background-color: #0b0e14 !important;
    color: #f0f6fc !important;
}
.ps-live-shell {
    background-color: #0b0e14;
    padding: 12px 6px 24px 6px;
    max-width: 1320px;
    margin: 0 auto;
}
.ps-live-header {
    background: linear-gradient(135deg, #131924 0%, #0d1118 100%);
    border: 1px solid #243042;
    border-left: 4px solid #f5b700;
    border-radius: 10px;
    padding: 16px 20px;
    margin-bottom: 12px;
}
.ps-live-title {
    margin: 0;
    font-size: 1.55rem;
    font-weight: 800;
    color: #f8fafc;
    letter-spacing: -0.01em;
}
.ps-live-sub {
    margin: 4px 0 0 0;
    font-size: 0.9rem;
    color: #94a3b8;
}
.ps-status-bar {
    display: flex;
    flex-wrap: wrap;
    gap: 10px;
    align-items: center;
    background: #131924;
    border: 1px solid #243042;
    border-radius: 10px;
    padding: 10px 14px;
    margin-bottom: 12px;
    font-size: 0.84rem;
}
.ps-status-pill {
    display: inline-flex;
    align-items: center;
    gap: 7px;
    background: #0b0e14;
    border: 1px solid #243042;
    border-radius: 999px;
    padding: 4px 11px;
    color: #cbd5e1;
}
.ps-dot {
    width: 8px;
    height: 8px;
    border-radius: 50%;
    display: inline-block;
}
.ps-dot-ok { background: #10b981; }
.ps-dot-warn { background: #f59e0b; }
.ps-dot-live {
    background: #ef4444;
    animation: ps-pulse 1.5s infinite;
}
.ps-dot-muted { background: #64748b; }
@keyframes ps-pulse {
    0% { box-shadow: 0 0 0 0 rgba(239, 68, 68, 0.7); }
    70% { box-shadow: 0 0 0 7px rgba(239, 68, 68, 0); }
    100% { box-shadow: 0 0 0 0 rgba(239, 68, 68, 0); }
}
.ps-scoreboard {
    background: linear-gradient(135deg, #161f2e 0%, #0d121b 100%);
    border: 1px solid #2c3b52;
    border-radius: 12px;
    padding: 16px 20px;
    margin: 8px 0 14px 0;
}
.ps-sb-meta {
    display: flex;
    justify-content: space-between;
    align-items: center;
    flex-wrap: wrap;
    gap: 8px;
    margin-bottom: 12px;
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    font-size: 0.85rem;
}
.ps-live-badge {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    padding: 3px 10px;
    border-radius: 999px;
    font-weight: 700;
    font-size: 0.76rem;
    letter-spacing: 0.04em;
}
.ps-live-badge.on {
    background: rgba(239, 68, 68, 0.16);
    border: 1px solid rgba(239, 68, 68, 0.5);
    color: #fca5a5;
}
.ps-live-badge.off {
    background: rgba(100, 116, 139, 0.15);
    border: 1px solid #334155;
    color: #94a3b8;
}
.ps-clock-badge {
    background: #0b0e14;
    border: 1px solid #334155;
    color: #e2e8f0;
    padding: 3px 10px;
    border-radius: 6px;
    font-weight: 700;
}
.ps-clutch-badge {
    background: rgba(245, 183, 0, 0.18);
    border: 1px solid #f5b700;
    color: #f5b700;
    padding: 3px 10px;
    border-radius: 999px;
    font-weight: 800;
    font-size: 0.76rem;
}
.ps-sb-grid {
    display: grid;
    grid-template-columns: 1fr auto 1fr;
    align-items: center;
    gap: 16px;
    padding: 6px 0;
}
.ps-sb-side {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    background: #0b0e14;
    border: 1px solid #1e293b;
    border-radius: 10px;
    padding: 12px 16px;
}
.ps-sb-side.away {
    flex-direction: row-reverse;
}
.ps-sb-team {
    font-size: 1.08rem;
    font-weight: 700;
    color: #e2e8f0;
}
.ps-sb-score {
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    font-variant-numeric: tabular-nums;
    font-size: 2.15rem;
    font-weight: 800;
    color: #cbd5e1;
}
.ps-sb-score.leading {
    color: #f5b700;
}
.ps-sb-sep {
    color: #64748b;
    font-weight: 700;
    font-size: 1.2rem;
}
.ps-sb-fallback {
    text-align: center;
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    font-size: 1.5rem;
    font-weight: 800;
    color: #60a5fa;
    padding: 10px 0;
}
.ps-sb-ticker {
    margin-top: 12px;
    padding-top: 10px;
    border-top: 1px solid #243042;
    font-size: 0.88rem;
    color: #cbd5e1;
}
.ps-sb-ticker b {
    color: #f5b700;
}
.ps-feed-list {
    display: flex;
    flex-direction: column;
    gap: 12px;
}
.commentary-card {
    background: #131924;
    border: 1px solid #243042;
    border-left: 4px solid #3b82f6;
    padding: 15px 17px;
    border-radius: 8px;
}
.commentary-card.latest {
    background: #171f2d;
    border-color: #334155;
    border-left: 4px solid #ef4444;
    box-shadow: 0 4px 18px rgba(0, 0, 0, 0.25);
}
.header-meta {
    color: #94a3b8;
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    font-size: 0.84rem;
    border-bottom: 1px solid #243042;
    margin-bottom: 10px;
    padding-bottom: 7px;
    display: flex;
    justify-content: space-between;
    align-items: center;
    flex-wrap: wrap;
    gap: 6px;
}
.ps-latest-tag {
    background: rgba(239, 68, 68, 0.16);
    color: #fca5a5;
    border: 1px solid rgba(239, 68, 68, 0.45);
    border-radius: 999px;
    padding: 1px 8px;
    font-size: 0.72rem;
    font-weight: 700;
}
.ps-commentary-text {
    color: #f0f6fc;
    font-size: 1.06rem;
    line-height: 1.6;
}
.ps-pbp-list {
    background: #131924;
    border: 1px solid #243042;
    border-radius: 10px;
    padding: 10px 12px;
    max-height: 560px;
    overflow-y: auto;
    display: flex;
    flex-direction: column;
    gap: 8px;
}
.ps-pbp-row {
    background: #0b0e14;
    border: 1px solid #1e293b;
    border-radius: 6px;
    padding: 8px 10px;
}
.ps-pbp-meta {
    display: flex;
    justify-content: space-between;
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    font-size: 0.76rem;
    color: #94a3b8;
    margin-bottom: 3px;
}
.ps-pbp-desc {
    font-size: 0.88rem;
    color: #e2e8f0;
    line-height: 1.4;
}
.ps-empty-card {
    background: #131924;
    border: 1px dashed #334155;
    border-radius: 10px;
    padding: 24px 18px;
    text-align: center;
    color: #94a3b8;
}
@media (max-width: 768px) {
    .ps-sb-grid {
        grid-template-columns: 1fr;
    }
    .ps-sb-side.away {
        flex-direction: row;
    }
    .ps-sb-sep {
        display: none;
    }
}
"""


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
    Renders the top Kinesis stream, AI narrator, and playback status bar.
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

    play_dot = "ps-dot-muted" if paused else "ps-dot-live"
    play_txt = "En Pausa" if paused else "Auto-actualización"

    return (
        "<div class='ps-status-bar'>"
        f"<span class='ps-status-pill'><span class='ps-dot {stream_dot}'></span>{stream_txt}</span>"
        f"<span class='ps-status-pill'>🏀 <b>{int(active_games)}</b> {games_word}</span>"
        f"<span class='ps-status-pill'><span class='ps-dot {ai_dot}'></span>{ai_txt}</span>"
        f"<span class='ps-status-pill'><span class='ps-dot {play_dot}'></span>{play_txt}</span>"
        "</div>"
    )


def render_scoreboard(
    score_display: Optional[str],
    period: Any = None,
    clock: Optional[str] = None,
    last_play: Optional[str] = None,
    is_live: bool = False,
) -> str:
    """
    Renders a broadcast-style HTML scoreboard card. All dynamic fields are HTML-escaped.
    """
    badge_cls = "on" if is_live else "off"
    dot_cls = "ps-dot-live" if is_live else "ps-dot-muted"
    badge_txt = "EN DIRECTO" if is_live else "EN ESPERA"

    period_str = format_period(period) if period is not None else ""
    clock_str = html.escape(str(clock)) if clock else ""
    clock_html = ""
    if period_str and clock_str:
        clock_html = f"<span class='ps-clock-badge'>{html.escape(period_str)} · {clock_str}</span>"
    elif period_str and period_str != "Q?":
        clock_html = f"<span class='ps-clock-badge'>{html.escape(period_str)}</span>"

    parsed = parse_score_display(score_display)
    clutch_html = (
        "<span class='ps-clutch-badge'>🔥 CLUTCH TIME</span>"
        if is_clutch_time(period, clock, parsed)
        else ""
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
            f"<b>Última jugada:</b> {html.escape(str(last_play))}"
            "</div>"
        )

    return (
        "<div class='ps-scoreboard'>"
        "<div class='ps-sb-meta'>"
        f"<span class='ps-live-badge {badge_cls}'><span class='ps-dot {dot_cls}'></span>{badge_txt}</span>"
        f"<div style='display:flex; gap:8px; align-items:center;'>{clutch_html}{clock_html}</div>"
        "</div>"
        f"{body_html}"
        f"{ticker_html}"
        "</div>"
    )


def render_feed(
    logs: List[Tuple[str, str, str, str]], game_name: str
) -> str:
    """
    Builds the AI commentary feed HTML (all dynamic values are HTML-escaped).
    """
    if not logs:
        return (
            "<div class='ps-empty-card'>"
            f"<div style='font-size:1rem; font-weight:700; color:#e2e8f0; margin-bottom:6px;'>Esperando narraciones de {html.escape(game_name)}...</div>"
            "<div style='font-size:0.86rem;'>Las crónicas aparecerán aquí en cuanto lleguen jugadas desde Amazon Kinesis.</div>"
            "</div>"
        )

    cards: List[str] = ["<div class='ps-feed-list'>"]
    for idx, (h, n, sc, txt) in enumerate(logs[:15]):
        is_latest = idx == 0
        card_cls = "commentary-card latest" if is_latest else "commentary-card"
        latest_pill = "<span class='ps-latest-tag'>ÚLTIMA</span>" if is_latest else ""
        cards.append(
            f"""
            <div class="{card_cls}">
                <div class="header-meta">
                    <span>{latest_pill} <b style="color:#f87171;">{html.escape(n)}</b> · <span style="color:#64748b;">{html.escape(h)}</span></span>
                    <span style="color:#60a5fa; font-weight:700;">{html.escape(sc)}</span>
                </div>
                <div class="ps-commentary-text">{html.escape(txt)}</div>
            </div>
            """
        )
    cards.append("</div>")
    return "".join(cards)


def render_play_by_play(
    plays: List[Tuple[str, str, str, str]], game_name: str
) -> str:
    """
    Renders the compact scrollable Play-by-Play timeline for raw events.
    """
    if not plays:
        return (
            "<div class='ps-empty-card'>"
            f"<div style='font-size:0.92rem;'>Sin jugadas registradas para {html.escape(game_name)}.</div>"
            "</div>"
        )

    rows: List[str] = ["<div class='ps-pbp-list'>"]
    for h, n, sc, desc in plays[:25]:
        rows.append(
            f"""
            <div class="ps-pbp-row">
                <div class="ps-pbp-meta">
                    <span><b style="color:#f5b700;">{html.escape(n)}</b> · {html.escape(h)}</span>
                    <span style="color:#60a5fa;">{html.escape(sc)}</span>
                </div>
                <div class="ps-pbp-desc">{html.escape(desc)}</div>
            </div>
            """
        )
    rows.append("</div>")
    return "".join(rows)
