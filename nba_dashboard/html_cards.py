"""
Pure HTML renderers for the dashboard's custom cards.

Every dynamic value is passed through ``html.escape``; the styling lives in
``styles.py``. No Streamlit imports so these can be unit-tested directly.
"""

import html
from typing import Any, Dict, List, Mapping, Optional

HEADSHOT_URL = "https://cdn.nba.com/headshots/nba/latest/1040x760/{pid}.png"


def esc(value: Any) -> str:
    """HTML-escapes any value (None becomes an empty string)."""
    return html.escape("" if value is None else str(value))


def fmt_stat(val: Any, one_decimal: bool) -> str:
    """Formats a box-score number as an integer or with one decimal."""
    num = float(val or 0)
    return f"{num:.1f}" if one_decimal else f"{int(round(num))}"


def fmt_signed(val: Any, one_decimal: bool = False) -> str:
    """Formats a plus/minus value with an explicit sign."""
    num = float(val or 0)
    return f"{num:+.1f}" if one_decimal else f"{int(round(num)):+d}"


def initials(name: Any) -> str:
    """Up to two uppercase initials for an avatar fallback."""
    parts = [p for p in str(name or "").replace(".", " ").split() if p[:1].isalpha()]
    return "".join(p[0] for p in parts[:2]).upper() or "?"


def headshot_html(player_id: Any, name: Any, css_class: str = "ps-avatar") -> str:
    """
    A headshot with an initials fallback underneath.

    The photo is a CSS background layered over the initials, so a missing picture
    simply reveals the initials (no broken-image icon, no inline script).
    """
    pid = str(player_id or "").strip()
    if not pid:
        return ""
    url = HEADSHOT_URL.format(pid=esc(pid))
    return (
        f'<span class="{esc(css_class)}"><span class="ps-initials">{esc(initials(name))}</span>'
        f'<span class="ps-photo" style="background-image:url(\'{url}\')"></span></span>'
    )


def render_player_card_html(
    player: Mapping[str, Any], accent_color: str, is_aggregated: bool = False
) -> str:
    """
    Renders a clean, XSS-safe HTML summary card for a selected player.

    Args:
        player: Row with player_name, team, pts/reb/ast/... and shooting splits.
        accent_color: Color of the card's top rule and name (a palette hex).
        is_aggregated: True when values are per-game season averages.

    Returns:
        str: HTML snippet.
    """
    name = esc(player.get("player_name", "Unknown Player"))
    team = esc(player.get("team", "—"))
    safe_color = esc(accent_color)

    if is_aggregated:
        gp = int(player.get("gp", 0) or 0)
        subtitle = f"{team} · {gp} GP"
        pts_lbl, reb_lbl, ast_lbl, pm_lbl = "PPG", "RPG", "APG", "+/-"
    else:
        opponent = esc(player.get("opponent", "—"))
        subtitle = f"{team} vs {opponent}"
        pts_lbl, reb_lbl, ast_lbl, pm_lbl = "PTS", "REB", "AST", "+/-"

    one = is_aggregated
    def_val = float(player.get("stl", 0) or 0) + float(player.get("blk", 0) or 0)
    pct_fg = float(player.get("pct_fg", 0) or 0) * 100.0
    pct_3 = float(player.get("pct_3", 0) or 0) * 100.0
    pct_ft = float(player.get("pct_ft", 0) or 0) * 100.0

    return f"""
<div class="ps-card" style="--accent: {safe_color};">
  <div class="ps-card-head">
    {headshot_html(player.get("player_id"), player.get("player_name"))}
    <div class="ps-card-identity">
      <div class="ps-card-name">{name}</div>
      <div class="ps-card-sub">{subtitle}</div>
    </div>
  </div>
  <div class="ps-card-grid">
    <div class="ps-stat"><span class="ps-num ps-stat-val">{fmt_stat(player.get("pts"), one)}</span><span class="ps-stat-lbl">{pts_lbl}</span></div>
    <div class="ps-stat"><span class="ps-num ps-stat-val">{fmt_stat(player.get("reb"), one)}</span><span class="ps-stat-lbl">{reb_lbl}</span></div>
    <div class="ps-stat"><span class="ps-num ps-stat-val">{fmt_stat(player.get("ast"), one)}</span><span class="ps-stat-lbl">{ast_lbl}</span></div>
    <div class="ps-stat"><span class="ps-num ps-stat-val">{fmt_signed(player.get("plus_minus"), one)}</span><span class="ps-stat-lbl">{pm_lbl}</span></div>
  </div>
  <div class="ps-card-splits ps-num">
    <span><b>FG</b> {pct_fg:.1f}%</span>
    <span><b>3P</b> {pct_3:.1f}%</span>
    <span><b>FT</b> {pct_ft:.1f}%</span>
    <span><b>DEF</b> {fmt_stat(def_val, one)}</span>
    <span><b>TOV</b> {fmt_stat(player.get("tov"), one)}</span>
  </div>
</div>
"""


def render_leader_card_html(
    label: str,
    unit: str,
    rows: List[Dict[str, Any]],
    signed: bool = False,
) -> str:
    """
    A leaderboard card: the leader in large type plus a compact runner-up list.

    Args:
        label: Card title, e.g. "Points".
        unit: Unit caption for the headline value, e.g. "PPG".
        rows: Ranked dicts with name, team, value (see ``analytics.leaders``).
        signed: Show values with an explicit +/- sign.

    Returns:
        str: HTML snippet (an empty-state card when there are no rows).
    """

    def _val(v: float) -> str:
        return fmt_signed(v, True) if signed else f"{float(v):.1f}"

    if not rows:
        return (
            f'<div class="ps-leader"><div class="ps-leader-label">{esc(label)}</div>'
            '<div class="ps-muted">No data yet</div></div>'
        )

    top, rest = rows[0], rows[1:]
    runners = "".join(
        f'<li><span class="ps-rank ps-num">{i}</span>'
        f'<span class="ps-leader-name">{esc(r["name"])}</span>'
        f'<span class="ps-chip">{esc(r["team"])}</span>'
        f'<span class="ps-num ps-leader-val">{_val(r["value"])}</span></li>'
        for i, r in enumerate(rest, start=2)
    )
    return f"""
<div class="ps-leader">
  <div class="ps-leader-label">{esc(label)}</div>
  <div class="ps-leader-top">
    {headshot_html(top.get("player_id"), top.get("name"))}
    <div class="ps-leader-top-id">
      <div class="ps-leader-top-name">{esc(top["name"])}</div>
      <div class="ps-muted"><span class="ps-chip">{esc(top["team"])}</span> {int(top.get("gp", 0) or 0)} GP</div>
    </div>
    <div class="ps-leader-big"><span class="ps-num">{_val(top["value"])}</span><span class="ps-unit">{esc(unit)}</span></div>
  </div>
  <ol class="ps-leader-list">{runners}</ol>
</div>
"""


def render_game_card_html(game: Mapping[str, Any]) -> str:
    """
    A scoreboard card for one game (both teams, final score, top performer).

    Args:
        game: Row of ``analytics.game_summaries``.

    Returns:
        str: HTML snippet.
    """
    winner = game.get("winner")

    def _side(team: Any, pts: Any) -> str:
        won = winner is not None and team == winner
        cls = "ps-side ps-win" if won else "ps-side"
        score = "—" if pts is None else str(int(pts))
        return (
            f'<div class="{cls}"><span class="ps-team">{esc(team)}</span>'
            f'<span class="ps-num ps-score">{esc(score)}</span></div>'
        )

    when = game.get("game_date")
    when_txt = when.strftime("%b %d") if hasattr(when, "strftime") else esc(when)
    margin = game.get("margin")
    foot = f"Final · {esc(when_txt)}" + (f" · margin {int(margin)}" if margin else "")
    top = ""
    if game.get("top_name"):
        top = (
            f'<div class="ps-game-top">Top: <b>{esc(game["top_name"])}</b> '
            f'<span class="ps-chip">{esc(game.get("top_team"))}</span> '
            f'<span class="ps-num">{int(game.get("top_pts") or 0)} PTS</span></div>'
        )
    return f"""
<div class="ps-game">
  {_side(game.get("team_a"), game.get("pts_a"))}
  {_side(game.get("team_b"), game.get("pts_b"))}
  <div class="ps-game-foot ps-muted">{foot}</div>
  {top}
</div>
"""


def render_player_header_html(player: Mapping[str, Any], season: str) -> str:
    """
    Header block of the player profile (headshot, name, team and season chips).

    Args:
        player: Season line from ``analytics.player_season_line``.
        season: Season label.

    Returns:
        str: HTML snippet.
    """
    return f"""
<div class="ps-profile-head">
  {headshot_html(player.get("player_id"), player.get("player_name"), "ps-avatar ps-avatar-lg")}
  <div>
    <div class="ps-profile-name">{esc(player.get("player_name"))}</div>
    <div class="ps-muted"><span class="ps-chip">{esc(player.get("team"))}</span>
      {int(player.get("gp", 0) or 0)} GP · {esc(season)}</div>
  </div>
</div>
"""


def render_empty_state_html(title: str, body: Optional[str] = None, icon: str = "") -> str:
    """
    A centered empty-state panel with guidance.

    Args:
        title: Short headline.
        body: Optional explanatory text.
        icon: Optional emoji/symbol shown above the title.

    Returns:
        str: HTML snippet.
    """
    icon_html = f'<div class="ps-empty-icon">{esc(icon)}</div>' if icon else ""
    body_html = f'<div class="ps-muted">{esc(body)}</div>' if body else ""
    return (
        f'<div class="ps-empty">{icon_html}<div class="ps-empty-title">{esc(title)}</div>'
        f"{body_html}</div>"
    )
