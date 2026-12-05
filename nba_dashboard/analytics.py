"""
Pure analytics, aggregation, charting, and card-rendering helpers for the
NBA Gold Analytics Dashboard. Kept free of Streamlit imports so every helper
can be unit-tested cleanly.
"""

import html
from typing import Any, Dict, List, Optional

import plotly.graph_objects as go
import polars as pl

NBA_GOLD = "#F5B700"
COMPARISON_PALETTE = ["#F5B700", "#3B82F6", "#10B981", "#EF4444"]
RADAR_BENCHMARKS = {
    "pts": 40.0,
    "reb": 15.0,
    "ast": 12.0,
    "def": 6.0,
    "eff": 1.0,
}

METRIC_COLS = [
    "pts",
    "reb",
    "ast",
    "stl",
    "blk",
    "tov",
    "fga",
    "fgm",
    "3pa",
    "3pm",
    "fta",
    "ftm",
    "pct_fg",
    "pct_3",
    "pct_ft",
]

_TEAM_CHART_PALETTE = [
    "#F5B700",
    "#3B82F6",
    "#10B981",
    "#A855F7",
    "#EC4899",
    "#14B8A6",
    "#F97316",
    "#6366F1",
]


def fill_metric_nulls(df: pl.DataFrame) -> pl.DataFrame:
    """
    Replaces nulls with 0 in the numeric metric columns that are present.

    Args:
        df (pl.DataFrame): Gold play-by-play data.

    Returns:
        pl.DataFrame: The data with null metrics filled with 0.
    """
    cols = [c for c in METRIC_COLS if c in df.columns]
    if not cols:
        return df
    return df.with_columns([pl.col(c).fill_null(0) for c in cols])


def filter_players(df: pl.DataFrame, search: str) -> pl.DataFrame:
    """
    Filters rows by a literal (non-regex), case-insensitive player name match.

    Args:
        df (pl.DataFrame): Data with a 'player_name' column.
        search (str): Text typed by the user.

    Returns:
        pl.DataFrame: The matching rows (all rows if the search is empty).
    """
    query = (search or "").strip().lower()
    if not query or "player_name" not in df.columns:
        return df
    return df.filter(
        pl.col("player_name")
        .cast(pl.Utf8)
        .fill_null("")
        .str.to_lowercase()
        .str.contains(query, literal=True)
    )


def filter_by_teams(df: pl.DataFrame, teams: List[str]) -> pl.DataFrame:
    """
    Filters rows to the selected team tricodes when any are provided.

    Args:
        df (pl.DataFrame): Data with a 'team' column.
        teams (List[str]): Selected team tricodes.

    Returns:
        pl.DataFrame: Filtered DataFrame.
    """
    if not teams or "team" not in df.columns:
        return df
    return df.filter(pl.col("team").is_in(teams))


def aggregate_season_averages(df: pl.DataFrame) -> pl.DataFrame:
    """
    Aggregates game-level Gold rows into per-player per-team season averages.

    Shooting percentages (pct_fg, pct_3, pct_ft) are computed from summed makes
    and attempts so high-volume games are weighted accurately and zero-attempt
    cases safely yield 0.0.
    """
    empty_schema = {
        "player_id": pl.Utf8,
        "player_name": pl.Utf8,
        "team": pl.Utf8,
        "gp": pl.Int64,
        "pts": pl.Float64,
        "reb": pl.Float64,
        "ast": pl.Float64,
        "stl": pl.Float64,
        "blk": pl.Float64,
        "tov": pl.Float64,
        "fgm": pl.Int64,
        "fga": pl.Int64,
        "3pm": pl.Int64,
        "3pa": pl.Int64,
        "ftm": pl.Int64,
        "fta": pl.Int64,
        "pct_fg": pl.Float64,
        "pct_3": pl.Float64,
        "pct_ft": pl.Float64,
    }
    if df.is_empty():
        return pl.DataFrame(schema=empty_schema)

    work = fill_metric_nulls(df)
    for col in ["tov", "fgm", "fga", "3pm", "3pa", "ftm", "fta"]:
        if col not in work.columns:
            work = work.with_columns(pl.lit(0).cast(pl.Int64).alias(col))

    agg = (
        work.group_by(["player_id", "player_name", "team"])
        .agg(
            [
                pl.col("game_id").n_unique().cast(pl.Int64).alias("gp"),
                pl.col("pts").mean().round(1).cast(pl.Float64).alias("pts"),
                pl.col("reb").mean().round(1).cast(pl.Float64).alias("reb"),
                pl.col("ast").mean().round(1).cast(pl.Float64).alias("ast"),
                pl.col("stl").mean().round(1).cast(pl.Float64).alias("stl"),
                pl.col("blk").mean().round(1).cast(pl.Float64).alias("blk"),
                pl.col("tov").mean().round(1).cast(pl.Float64).alias("tov"),
                pl.col("fgm").sum().cast(pl.Int64).alias("fgm"),
                pl.col("fga").sum().cast(pl.Int64).alias("fga"),
                pl.col("3pm").sum().cast(pl.Int64).alias("3pm"),
                pl.col("3pa").sum().cast(pl.Int64).alias("3pa"),
                pl.col("ftm").sum().cast(pl.Int64).alias("ftm"),
                pl.col("fta").sum().cast(pl.Int64).alias("fta"),
            ]
        )
        .with_columns(
            [
                pl.when(pl.col("fga") > 0)
                .then((pl.col("fgm") / pl.col("fga")).cast(pl.Float64))
                .otherwise(0.0)
                .alias("pct_fg"),
                pl.when(pl.col("3pa") > 0)
                .then((pl.col("3pm") / pl.col("3pa")).cast(pl.Float64))
                .otherwise(0.0)
                .alias("pct_3"),
                pl.when(pl.col("fta") > 0)
                .then((pl.col("ftm") / pl.col("fta")).cast(pl.Float64))
                .otherwise(0.0)
                .alias("pct_ft"),
            ]
        )
        .sort(["pts", "gp"], descending=True)
    )
    return agg


def _top_leader(df: pl.DataFrame, metric: str) -> Optional[Dict[str, Any]]:
    if df.is_empty() or metric not in df.columns:
        return None
    row = df.sort(metric, descending=True).row(0, named=True)
    return {
        "name": str(row.get("player_name", "—")),
        "team": str(row.get("team", "—")),
        metric: row.get(metric, 0),
    }


def compute_kpis(
    df: pl.DataFrame,
    is_aggregated: bool = False,
    total_games: Optional[int] = None,
) -> Dict[str, Any]:
    """
    Computes empty-safe KPI summary metrics for the filtered slice.
    """
    if df.is_empty():
        return {
            "games_count": 0,
            "records_count": 0,
            "top_scorer": None,
            "top_playmaker": None,
            "top_rebounder": None,
            "avg_fg_pct": 0.0,
        }

    if total_games is not None:
        games_count = int(total_games)
    elif not is_aggregated and "game_id" in df.columns:
        games_count = int(df["game_id"].n_unique())
    elif "gp" in df.columns:
        games_count = int(df["gp"].sum())
    else:
        games_count = len(df)

    if "fga" in df.columns and "fgm" in df.columns:
        fga_sum = float(df["fga"].sum() or 0)
        fgm_sum = float(df["fgm"].sum() or 0)
        avg_fg = (fgm_sum / fga_sum) if fga_sum > 0 else 0.0
    elif "pct_fg" in df.columns:
        avg_fg = float(df["pct_fg"].mean() or 0.0)
    else:
        avg_fg = 0.0

    return {
        "games_count": games_count,
        "records_count": int(len(df)),
        "top_scorer": _top_leader(df, "pts"),
        "top_playmaker": _top_leader(df, "ast"),
        "top_rebounder": _top_leader(df, "reb"),
        "avg_fg_pct": avg_fg,
    }


def _hex_to_rgba(hex_color: str, alpha: float) -> str:
    clean = hex_color.lstrip("#")
    if len(clean) != 6:
        return f"rgba(245, 183, 0, {alpha})"
    r = int(clean[0:2], 16)
    g = int(clean[2:4], 16)
    b = int(clean[4:6], 16)
    return f"rgba({r}, {g}, {b}, {alpha})"


def build_radar_figure(
    players: List[Dict[str, Any]], is_aggregated: bool = False
) -> go.Figure:
    """
    Builds an overlaid multi-player Plotly Scatterpolar radar figure for 1-4 players.
    """
    fig = go.Figure()
    categories = ["PTS", "REB", "AST", "DEF", "EFF"]
    closed_theta = categories + [categories[0]]

    for idx, p in enumerate(players[:4]):
        color = COMPARISON_PALETTE[idx % len(COMPARISON_PALETTE)]
        pts = float(p.get("pts", 0) or 0)
        reb = float(p.get("reb", 0) or 0)
        ast = float(p.get("ast", 0) or 0)
        stl = float(p.get("stl", 0) or 0)
        blk = float(p.get("blk", 0) or 0)
        def_val = stl + blk
        pct_fg = float(p.get("pct_fg", 0) or 0)

        r_norm = [
            min(max(pts / RADAR_BENCHMARKS["pts"], 0.0), 1.0),
            min(max(reb / RADAR_BENCHMARKS["reb"], 0.0), 1.0),
            min(max(ast / RADAR_BENCHMARKS["ast"], 0.0), 1.0),
            min(max(def_val / RADAR_BENCHMARKS["def"], 0.0), 1.0),
            min(max(pct_fg / RADAR_BENCHMARKS["eff"], 0.0), 1.0),
        ]

        unit = " PPG" if is_aggregated else ""
        reb_unit = " RPG" if is_aggregated else ""
        ast_unit = " APG" if is_aggregated else ""
        def_unit = " /g" if is_aggregated else ""

        r_abs = [
            f"{pts:.1f}{unit}" if is_aggregated else f"{int(round(pts))}",
            f"{reb:.1f}{reb_unit}" if is_aggregated else f"{int(round(reb))}",
            f"{ast:.1f}{ast_unit}" if is_aggregated else f"{int(round(ast))}",
            f"{def_val:.1f}{def_unit}" if is_aggregated else f"{int(round(def_val))}",
            f"{pct_fg * 100:.1f}%",
        ]

        name_label = str(p.get("player_name", "Player"))
        team_label = str(p.get("team", ""))
        trace_name = f"{name_label} ({team_label})" if team_label else name_label

        fig.add_trace(
            go.Scatterpolar(
                r=r_norm + [r_norm[0]],
                theta=closed_theta,
                name=trace_name,
                fill="toself",
                fillcolor=_hex_to_rgba(color, 0.18),
                line=dict(color=color, width=2.5),
                marker=dict(size=6, color=color),
                customdata=r_abs + [r_abs[0]],
                hovertemplate=(
                    f"<b>{html.escape(trace_name)}</b><br>"
                    "%{theta}: %{customdata}<extra></extra>"
                ),
            )
        )

    fig.update_layout(
        polar=dict(
            bgcolor="rgba(20, 26, 36, 0.55)",
            radialaxis=dict(
                visible=True,
                range=[0, 1],
                showticklabels=False,
                gridcolor="#263244",
                linecolor="#263244",
            ),
            angularaxis=dict(
                gridcolor="#263244",
                linecolor="#334155",
                tickfont=dict(size=12, color="#E2E8F0"),
            ),
        ),
        height=390,
        margin=dict(l=45, r=45, t=55 if len(players) > 1 else 30, b=30),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color="#F0F6FC"),
        showlegend=len(players) > 1,
        legend=dict(
            orientation="h",
            yanchor="bottom",
            y=1.08,
            xanchor="center",
            x=0.5,
            font=dict(size=12, color="#F0F6FC"),
        ),
    )
    return fig


def build_scoring_efficiency_chart(
    df: pl.DataFrame, is_aggregated: bool = False, top_n: int = 40
) -> go.Figure:
    """
    Builds a Scoring (PTS/PPG) vs Shooting Efficiency (FG%) scatter plot for
    the top scorers in the current filter slice.
    """
    fig = go.Figure()
    if df.is_empty():
        fig.update_layout(
            height=420,
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(20, 26, 36, 0.55)",
            font=dict(color="#F0F6FC"),
        )
        return fig

    top_df = df.sort("pts", descending=True).head(top_n)
    teams = sorted(
        {str(t) for t in top_df["team"].drop_nulls().to_list()}
    )

    x_label = "Points Per Game (PPG)" if is_aggregated else "Points Scored (PTS)"

    for idx, team in enumerate(teams):
        sub = top_df.filter(pl.col("team") == team)
        pts_vals = [float(v or 0) for v in sub["pts"].to_list()]
        fg_vals = [float(v or 0) * 100.0 for v in sub["pct_fg"].to_list()]
        reb_vals = [float(v or 0) for v in sub["reb"].to_list()]
        ast_vals = [float(v or 0) for v in sub["ast"].to_list()]
        names = [str(v or "") for v in sub["player_name"].to_list()]
        sizes = [max(11.0, min(38.0, 10.0 + (r + a) * 1.1)) for r, a in zip(reb_vals, ast_vals)]
        custom = [
            [n, team, f"{p:.1f}" if is_aggregated else f"{int(round(p))}", f"{r:.1f}" if is_aggregated else f"{int(round(r))}", f"{a:.1f}" if is_aggregated else f"{int(round(a))}", f"{fg:.1f}%"]
            for n, p, r, a, fg in zip(names, pts_vals, reb_vals, ast_vals, fg_vals)
        ]

        color = _TEAM_CHART_PALETTE[idx % len(_TEAM_CHART_PALETTE)]
        fig.add_trace(
            go.Scatter(
                x=pts_vals,
                y=fg_vals,
                mode="markers",
                name=team,
                marker=dict(
                    size=sizes,
                    color=color,
                    opacity=0.82,
                    line=dict(width=1.2, color="#0B0E14"),
                ),
                customdata=custom,
                hovertemplate=(
                    "<b>%{customdata[0]}</b> (%{customdata[1]})<br>"
                    "PTS: %{customdata[2]} · FG%: %{customdata[5]}<br>"
                    "REB: %{customdata[3]} · AST: %{customdata[4]}<extra></extra>"
                ),
            )
        )

    fig.update_layout(
        height=440,
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(20, 26, 36, 0.55)",
        font=dict(color="#F0F6FC"),
        margin=dict(l=20, r=20, t=30, b=20),
        xaxis=dict(
            title=x_label,
            gridcolor="#222C3C",
            zerolinecolor="#334155",
        ),
        yaxis=dict(
            title="Field Goal % (FG%)",
            range=[0, 105],
            ticksuffix="%",
            gridcolor="#222C3C",
            zerolinecolor="#334155",
        ),
        legend=dict(
            orientation="h",
            yanchor="bottom",
            y=1.02,
            xanchor="left",
            x=0,
        ),
    )
    return fig


def build_team_summary_df(df: pl.DataFrame) -> pl.DataFrame:
    """
    Aggregates team-level performance metrics for the Team Breakdown tab.
    """
    if df.is_empty() or "team" not in df.columns:
        return pl.DataFrame(
            schema={
                "team": pl.Utf8,
                "players": pl.Int64,
                "games": pl.Int64,
                "avg_pts": pl.Float64,
                "avg_reb": pl.Float64,
                "avg_ast": pl.Float64,
                "fg_pct": pl.Float64,
            }
        )

    work = fill_metric_nulls(df)
    has_games = "game_id" in work.columns
    has_shooting = "fga" in work.columns and "fgm" in work.columns

    aggs = [
        pl.col("player_id").n_unique().cast(pl.Int64).alias("players"),
        (
            pl.col("game_id").n_unique().cast(pl.Int64).alias("games")
            if has_games
            else pl.col("gp").max().cast(pl.Int64).alias("games")
            if "gp" in work.columns
            else pl.len().cast(pl.Int64).alias("games")
        ),
        pl.col("pts").sum().cast(pl.Float64).alias("_pts_sum"),
        pl.col("reb").sum().cast(pl.Float64).alias("_reb_sum"),
        pl.col("ast").sum().cast(pl.Float64).alias("_ast_sum"),
    ]
    if has_shooting:
        aggs.extend(
            [
                pl.col("fgm").sum().cast(pl.Float64).alias("_fgm_sum"),
                pl.col("fga").sum().cast(pl.Float64).alias("_fga_sum"),
            ]
        )
    else:
        aggs.append(pl.col("pct_fg").mean().cast(pl.Float64).alias("_fg_mean"))

    grouped = work.group_by("team").agg(aggs)

    if has_games:
        grouped = grouped.with_columns(
            [
                (pl.col("_pts_sum") / pl.col("games").clip(1, None))
                .round(1)
                .alias("avg_pts"),
                (pl.col("_reb_sum") / pl.col("games").clip(1, None))
                .round(1)
                .alias("avg_reb"),
                (pl.col("_ast_sum") / pl.col("games").clip(1, None))
                .round(1)
                .alias("avg_ast"),
            ]
        )
    else:
        grouped = grouped.with_columns(
            [
                pl.col("_pts_sum").round(1).alias("avg_pts"),
                pl.col("_reb_sum").round(1).alias("avg_reb"),
                pl.col("_ast_sum").round(1).alias("avg_ast"),
            ]
        )

    if has_shooting:
        grouped = grouped.with_columns(
            pl.when(pl.col("_fga_sum") > 0)
            .then((pl.col("_fgm_sum") / pl.col("_fga_sum") * 100.0).round(1))
            .otherwise(0.0)
            .alias("fg_pct")
        )
    else:
        grouped = grouped.with_columns(
            (pl.col("_fg_mean") * 100.0).round(1).alias("fg_pct")
        )

    return grouped.select(
        ["team", "players", "games", "avg_pts", "avg_reb", "avg_ast", "fg_pct"]
    ).sort("avg_pts", descending=True)


def build_team_scoring_chart(df: pl.DataFrame, top_n: int = 15) -> go.Figure:
    """
    Horizontal bar chart of top teams by scoring output in the current filter slice.
    """
    summary = build_team_summary_df(df).head(top_n)
    fig = go.Figure()
    if summary.is_empty():
        fig.update_layout(
            height=400,
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(20, 26, 36, 0.55)",
            font=dict(color="#F0F6FC"),
        )
        return fig

    ordered = summary.reverse()
    teams = ordered["team"].to_list()
    pts_vals = ordered["avg_pts"].to_list()
    fg_vals = ordered["fg_pct"].to_list()
    games_vals = ordered["games"].to_list()

    fig.add_trace(
        go.Bar(
            x=pts_vals,
            y=teams,
            orientation="h",
            marker=dict(
                color=NBA_GOLD,
                line=dict(color="#0B0E14", width=1),
            ),
            text=[f"{v:.1f}" for v in pts_vals],
            textposition="outside",
            customdata=list(zip(games_vals, fg_vals)),
            hovertemplate=(
                "<b>%{y}</b><br>"
                "Scoring: %{x:.1f} PTS/G<br>"
                "FG%: %{customdata[1]:.1f}% · Games: %{customdata[0]}<extra></extra>"
            ),
        )
    )

    x_title = (
        "Team Avg Points / Game"
        if "game_id" in df.columns
        else "Combined Player PPG"
    )
    fig.update_layout(
        height=max(320, min(560, 44 * len(teams) + 80)),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(20, 26, 36, 0.55)",
        font=dict(color="#F0F6FC"),
        margin=dict(l=20, r=40, t=20, b=20),
        xaxis=dict(title=x_title, gridcolor="#222C3C"),
        yaxis=dict(title="", gridcolor="#222C3C"),
    )
    return fig


def _fmt_stat(val: Any, is_aggregated: bool) -> str:
    num = float(val or 0)
    return f"{num:.1f}" if is_aggregated else f"{int(round(num))}"


def render_player_card_html(
    player: Dict[str, Any], accent_color: str, is_aggregated: bool = False
) -> str:
    """
    Renders a clean, XSS-safe HTML summary card for a selected player.
    """
    name = html.escape(str(player.get("player_name", "Unknown Player")))
    team = html.escape(str(player.get("team", "—")))
    pid = html.escape(str(player.get("player_id", "")))
    safe_color = html.escape(str(accent_color))

    if is_aggregated:
        gp = int(player.get("gp", 0) or 0)
        subtitle = f"{team} · {gp} GP"
        pts_lbl, reb_lbl, ast_lbl, def_lbl = "PPG", "RPG", "APG", "DEF/G"
    else:
        opponent = html.escape(str(player.get("opponent", "—")))
        subtitle = f"{team} vs {opponent}"
        pts_lbl, reb_lbl, ast_lbl, def_lbl = "PTS", "REB", "AST", "DEF"

    pts_str = _fmt_stat(player.get("pts", 0), is_aggregated)
    reb_str = _fmt_stat(player.get("reb", 0), is_aggregated)
    ast_str = _fmt_stat(player.get("ast", 0), is_aggregated)
    def_val = float(player.get("stl", 0) or 0) + float(player.get("blk", 0) or 0)
    def_str = _fmt_stat(def_val, is_aggregated)

    pct_fg = float(player.get("pct_fg", 0) or 0) * 100.0
    pct_3 = float(player.get("pct_3", 0) or 0) * 100.0
    pct_ft = float(player.get("pct_ft", 0) or 0) * 100.0
    tov_str = _fmt_stat(player.get("tov", 0), is_aggregated)

    headshot_url = (
        f"https://cdn.nba.com/headshots/nba/latest/1040x760/{pid}.png"
        if pid
        else ""
    )
    img_html = (
        f'<img class="ps-card-avatar" src="{headshot_url}" alt="{name}" '
        f'onerror="this.style.display=\'none\'" />'
        if headshot_url
        else ""
    )

    return f"""
<div class="ps-player-card" style="border-top: 3px solid {safe_color};">
  <div class="ps-card-head">
    {img_html}
    <div class="ps-card-identity">
      <div class="ps-card-name" style="color: {safe_color};">{name}</div>
      <div class="ps-card-sub">{subtitle}</div>
    </div>
  </div>
  <div class="ps-card-grid">
    <div class="ps-stat-pill"><span class="ps-stat-val">{pts_str}</span><span class="ps-stat-lbl">{pts_lbl}</span></div>
    <div class="ps-stat-pill"><span class="ps-stat-val">{reb_str}</span><span class="ps-stat-lbl">{reb_lbl}</span></div>
    <div class="ps-stat-pill"><span class="ps-stat-val">{ast_str}</span><span class="ps-stat-lbl">{ast_lbl}</span></div>
    <div class="ps-stat-pill"><span class="ps-stat-val">{def_str}</span><span class="ps-stat-lbl">{def_lbl}</span></div>
  </div>
  <div class="ps-card-splits">
    <span><b>FG</b> {pct_fg:.1f}%</span>
    <span><b>3P</b> {pct_3:.1f}%</span>
    <span><b>FT</b> {pct_ft:.1f}%</span>
    <span><b>TOV</b> {tov_str}</span>
  </div>
</div>
"""
