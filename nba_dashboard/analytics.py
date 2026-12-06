"""
Pure analytics, aggregation and charting helpers for the NBA Gold Analytics
Dashboard. Kept free of Streamlit imports so every helper can be unit-tested
cleanly.

Design tokens (colors, Plotly template) follow the shared PlaySynapse design
system; HTML card renderers live in ``html_cards.py``.
"""

import math
from typing import Any, Dict, List, Optional, Sequence

import plotly.graph_objects as go
import polars as pl
from plotly.subplots import make_subplots

# --------------------------------------------------------------------------
# Design tokens
# --------------------------------------------------------------------------
NBA_GOLD = "#F5B700"
INFO = "#3B82F6"
SUCCESS = "#10B981"
DANGER = "#EF4444"
COMPARISON_PALETTE = [NBA_GOLD, INFO, SUCCESS, DANGER]

TOKENS: Dict[str, Dict[str, str]] = {
    "dark": {
        "bg": "#0A0D12",
        "surface": "#11161F",
        "surface_2": "#171E2A",
        "border": "#232C3B",
        "text": "#E6EDF5",
        "muted": "#8B97A8",
    },
    "light": {
        "bg": "#F7F8FA",
        "surface": "#FFFFFF",
        "surface_2": "#F1F3F6",
        "border": "#E3E7ED",
        "text": "#0F172A",
        "muted": "#5B6576",
    },
}
FONT_STACK = "Inter, -apple-system, 'Segoe UI', Roboto, sans-serif"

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
    "plus_minus",
]

_BOX_SUM_COLS = ["pts", "reb", "ast", "stl", "blk", "tov", "fgm", "fga", "3pm", "3pa", "ftm", "fta"]


def _hex_to_rgba(hex_color: str, alpha: float) -> str:
    clean = hex_color.lstrip("#")
    if len(clean) != 6:
        return f"rgba(245, 183, 0, {alpha})"
    r = int(clean[0:2], 16)
    g = int(clean[2:4], 16)
    b = int(clean[4:6], 16)
    return f"rgba({r}, {g}, {b}, {alpha})"


def _build_template(mode: str) -> go.layout.Template:
    t = TOKENS[mode]
    grid = _hex_to_rgba(t["muted"], 0.16)
    axis = dict(
        gridcolor=grid,
        linecolor=grid,
        zeroline=False,
        ticks="",
        tickfont=dict(family=FONT_STACK, size=11, color=t["muted"]),
        title=dict(font=dict(family=FONT_STACK, size=12, color=t["muted"])),
        automargin=True,
    )
    return go.layout.Template(
        layout=go.Layout(
            font=dict(family=FONT_STACK, size=12, color=t["text"]),
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(0,0,0,0)",
            colorway=COMPARISON_PALETTE,
            margin=dict(l=8, r=8, t=24, b=8),
            xaxis=axis,
            yaxis=axis,
            hovermode="closest",
            hoverlabel=dict(
                bgcolor=t["surface_2"],
                bordercolor=t["border"],
                font=dict(family=FONT_STACK, size=12, color=t["text"]),
            ),
            legend=dict(
                orientation="h",
                yanchor="bottom",
                y=1.02,
                xanchor="left",
                x=0,
                font=dict(family=FONT_STACK, size=12, color=t["text"]),
                bgcolor="rgba(0,0,0,0)",
            ),
            polar=dict(
                bgcolor="rgba(0,0,0,0)",
                radialaxis=dict(
                    visible=True,
                    range=[0, 1],
                    showticklabels=False,
                    gridcolor=grid,
                    linecolor=grid,
                ),
                angularaxis=dict(
                    gridcolor=grid,
                    linecolor=grid,
                    tickfont=dict(family=FONT_STACK, size=12, color=t["text"]),
                ),
            ),
            bargap=0.35,
        ),
        data=dict(
            scatter=[go.Scatter(marker=dict(line=dict(color=t["surface"], width=1.5)))],
            bar=[go.Bar(marker=dict(cornerradius=4))],
        ),
    )


PLOTLY_TEMPLATES: Dict[str, go.layout.Template] = {
    "dark": _build_template("dark"),
    "light": _build_template("light"),
}
# The single template every figure uses (dark is the default; light is the same
# template re-derived from the light tokens by ``apply_theme``).
PLOTLY_TEMPLATE = PLOTLY_TEMPLATES["dark"]


def apply_theme(fig: go.Figure, mode: str = "dark") -> go.Figure:
    """
    Applies the shared PlaySynapse Plotly template to a figure.

    Args:
        fig (go.Figure): Figure to style.
        mode (str): 'dark' or 'light'.

    Returns:
        go.Figure: The same figure, styled.
    """
    fig.update_layout(template=PLOTLY_TEMPLATES.get(mode, PLOTLY_TEMPLATE))
    return fig


def _empty_figure(message: str = "No data for the current filters", height: int = 320) -> go.Figure:
    fig = go.Figure()
    fig.add_annotation(
        text=message,
        xref="paper",
        yref="paper",
        x=0.5,
        y=0.5,
        showarrow=False,
        font=dict(size=13),
        opacity=0.7,
    )
    fig.update_xaxes(visible=False)
    fig.update_yaxes(visible=False)
    fig.update_layout(height=height)
    return apply_theme(fig)


# --------------------------------------------------------------------------
# Filtering and aggregation
# --------------------------------------------------------------------------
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


def filter_by_dates(df: pl.DataFrame, start: Any = None, end: Any = None) -> pl.DataFrame:
    """
    Keeps rows whose game_date falls in the inclusive [start, end] range.

    Args:
        df (pl.DataFrame): Data with a 'game_date' column.
        start: Inclusive lower bound (date) or None.
        end: Inclusive upper bound (date) or None.

    Returns:
        pl.DataFrame: Filtered DataFrame.
    """
    if "game_date" not in df.columns:
        return df
    if start is not None:
        df = df.filter(pl.col("game_date") >= start)
    if end is not None:
        df = df.filter(pl.col("game_date") <= end)
    return df


def aggregate_season_averages(df: pl.DataFrame) -> pl.DataFrame:
    """
    Aggregates game-level Gold rows into per-player per-team season averages.

    Shooting percentages (pct_fg, pct_3, pct_ft) are computed from summed makes
    and attempts so high-volume games are weighted accurately and zero-attempt
    cases safely yield 0.0. ``plus_minus`` is the per-game average.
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
        "plus_minus": pl.Float64,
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
    for col in ["tov", "fgm", "fga", "3pm", "3pa", "ftm", "fta", "plus_minus"]:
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
                pl.col("plus_minus").mean().round(1).cast(pl.Float64).alias("plus_minus"),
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


# --------------------------------------------------------------------------
# Leaders
# --------------------------------------------------------------------------
def min_games_threshold(agg: pl.DataFrame, ratio: float = 0.25) -> int:
    """
    Minimum games played to qualify for a season-average leaderboard.

    Args:
        agg (pl.DataFrame): Output of ``aggregate_season_averages``.
        ratio (float): Share of the most-played player's games required.

    Returns:
        int: At least 1; 1 when the frame is empty or lacks a 'gp' column.
    """
    if agg.is_empty() or "gp" not in agg.columns:
        return 1
    return max(1, math.ceil(float(agg["gp"].max() or 0) * ratio))


def leaders(
    agg: pl.DataFrame,
    metrics: Sequence[str] = ("pts", "reb", "ast", "plus_minus"),
    top_n: int = 5,
    min_gp: int = 1,
) -> Dict[str, List[Dict[str, Any]]]:
    """
    Top players per metric from a season-averages frame.

    Args:
        agg (pl.DataFrame): Output of ``aggregate_season_averages``.
        metrics (Sequence[str]): Metric columns to rank (descending).
        top_n (int): Players kept per metric.
        min_gp (int): Minimum games played to qualify (ignored if nobody qualifies).

    Returns:
        Dict[str, List[Dict[str, Any]]]: metric -> ranked rows with
        player_id, name, team, gp and value.
    """
    out: Dict[str, List[Dict[str, Any]]] = {m: [] for m in metrics}
    if agg.is_empty():
        return out
    pool = agg.filter(pl.col("gp") >= min_gp) if "gp" in agg.columns else agg
    if pool.is_empty():
        pool = agg
    for metric in metrics:
        if metric not in pool.columns:
            continue
        top = pool.sort([metric, "gp"], descending=True).head(top_n)
        out[metric] = [
            {
                "player_id": str(r.get("player_id", "")),
                "name": str(r.get("player_name", "—")),
                "team": str(r.get("team", "—")),
                "gp": int(r.get("gp", 0) or 0),
                "value": float(r.get(metric, 0) or 0),
            }
            for r in top.iter_rows(named=True)
        ]
    return out


# --------------------------------------------------------------------------
# Team totals, games and box scores
# --------------------------------------------------------------------------
def team_game_totals(df: pl.DataFrame) -> pl.DataFrame:
    """
    Sums player lines into one row per (game, team), with the opponent's points.

    Args:
        df (pl.DataFrame): Player-per-game Gold rows.

    Returns:
        pl.DataFrame: game_id, game_date, team, opponent, players, box-score sums,
        shooting percentages (0-1), opp_pts (null if the opponent's lines are absent)
        and margin.
    """
    if df.is_empty():
        return pl.DataFrame(
            schema={
                "game_id": pl.Utf8,
                "game_date": pl.Date,
                "team": pl.Utf8,
                "opponent": pl.Utf8,
                "players": pl.Int64,
                **{c: pl.Int64 for c in _BOX_SUM_COLS},
                "fg_pct": pl.Float64,
                "pct_3": pl.Float64,
                "pct_ft": pl.Float64,
                "opp_pts": pl.Int64,
                "margin": pl.Int64,
            }
        )

    work = fill_metric_nulls(df)
    for col in _BOX_SUM_COLS:
        if col not in work.columns:
            work = work.with_columns(pl.lit(0).cast(pl.Int64).alias(col))

    totals = work.group_by(["game_id", "team"]).agg(
        [
            pl.col("game_date").first(),
            pl.col("opponent").first(),
            pl.col("player_id").n_unique().cast(pl.Int64).alias("players"),
            *[pl.col(c).sum().cast(pl.Int64).alias(c) for c in _BOX_SUM_COLS],
        ]
    )
    totals = totals.with_columns(
        [
            pl.when(pl.col("fga") > 0)
            .then(pl.col("fgm") / pl.col("fga"))
            .otherwise(0.0)
            .alias("fg_pct"),
            pl.when(pl.col("3pa") > 0)
            .then(pl.col("3pm") / pl.col("3pa"))
            .otherwise(0.0)
            .alias("pct_3"),
            pl.when(pl.col("fta") > 0)
            .then(pl.col("ftm") / pl.col("fta"))
            .otherwise(0.0)
            .alias("pct_ft"),
        ]
    )
    opp = totals.select(
        [
            pl.col("game_id"),
            pl.col("team").alias("opponent"),
            pl.col("pts").alias("opp_pts"),
        ]
    )
    return (
        totals.join(opp, on=["game_id", "opponent"], how="left")
        .with_columns((pl.col("pts") - pl.col("opp_pts")).alias("margin"))
        .select(
            [
                "game_id",
                "game_date",
                "team",
                "opponent",
                "players",
                *_BOX_SUM_COLS,
                "fg_pct",
                "pct_3",
                "pct_ft",
                "opp_pts",
                "margin",
            ]
        )
        .sort(["game_date", "game_id", "team"])
    )


def game_summaries(df: pl.DataFrame) -> pl.DataFrame:
    """
    One row per game with both team totals and the top scorer.

    Teams are ordered alphabetically (the Gold data has no home/away flag).

    Args:
        df (pl.DataFrame): Player-per-game Gold rows.

    Returns:
        pl.DataFrame: game_id, game_date, team_a, pts_a, team_b, pts_b, winner,
        margin, top_name, top_team, top_pts, top_id.
    """
    schema = {
        "game_id": pl.Utf8,
        "game_date": pl.Date,
        "team_a": pl.Utf8,
        "pts_a": pl.Int64,
        "team_b": pl.Utf8,
        "pts_b": pl.Int64,
        "winner": pl.Utf8,
        "margin": pl.Int64,
        "top_name": pl.Utf8,
        "top_team": pl.Utf8,
        "top_pts": pl.Int64,
        "top_id": pl.Utf8,
    }
    if df.is_empty():
        return pl.DataFrame(schema=schema)

    totals = team_game_totals(df)
    tops = (
        fill_metric_nulls(df)
        .sort(["pts", "player_name"], descending=[True, False])
        .group_by("game_id", maintain_order=True)
        .first()
    )
    top_by_game = {
        r["game_id"]: r for r in tops.select(["game_id", "player_id", "player_name", "team", "pts"]).iter_rows(named=True)
    }

    rows = []
    for game_id, group in totals.group_by("game_id", maintain_order=True):
        gid = game_id[0] if isinstance(game_id, tuple) else game_id
        sides = sorted(group.iter_rows(named=True), key=lambda r: str(r["team"]))
        first = sides[0]
        if len(sides) >= 2:
            second_team, second_pts = sides[1]["team"], sides[1]["pts"]
        else:
            second_team, second_pts = first["opponent"], None
        pts_a, pts_b = first["pts"], second_pts
        if pts_b is None or pts_a == pts_b:
            winner, margin = None, None if pts_b is None else 0
        elif pts_a > pts_b:
            winner, margin = first["team"], pts_a - pts_b
        else:
            winner, margin = second_team, pts_b - pts_a
        top = top_by_game.get(gid, {})
        rows.append(
            {
                "game_id": gid,
                "game_date": first["game_date"],
                "team_a": first["team"],
                "pts_a": pts_a,
                "team_b": second_team,
                "pts_b": pts_b,
                "winner": winner,
                "margin": margin,
                "top_name": top.get("player_name"),
                "top_team": top.get("team"),
                "top_pts": top.get("pts"),
                "top_id": top.get("player_id"),
            }
        )
    return pl.DataFrame(rows, schema=schema).sort(["game_date", "game_id"], descending=True)


def box_score(df: pl.DataFrame, game_id: str, team: str) -> pl.DataFrame:
    """
    Player lines of one team in one game, best scorer first.

    Args:
        df (pl.DataFrame): Player-per-game Gold rows.
        game_id (str): Game identifier.
        team (str): Team tricode.

    Returns:
        pl.DataFrame: Player rows with preformatted fg/tp/ft strings ("5-11").
    """
    rows = df.filter((pl.col("game_id") == game_id) & (pl.col("team") == team))
    if rows.is_empty():
        return rows
    rows = fill_metric_nulls(rows)
    return rows.with_columns(
        [
            (pl.col("fgm").cast(pl.Utf8) + "-" + pl.col("fga").cast(pl.Utf8)).alias("fg"),
            (pl.col("3pm").cast(pl.Utf8) + "-" + pl.col("3pa").cast(pl.Utf8)).alias("tp"),
            (pl.col("ftm").cast(pl.Utf8) + "-" + pl.col("fta").cast(pl.Utf8)).alias("ft"),
        ]
    ).sort(["pts", "player_name"], descending=[True, False])


def build_team_table(df: pl.DataFrame) -> pl.DataFrame:
    """
    Season team table from game totals: record, scoring, opponent scoring,
    margin and shooting efficiency (percentages on a 0-100 scale).

    Args:
        df (pl.DataFrame): Player-per-game Gold rows.

    Returns:
        pl.DataFrame: One row per team, best scoring team first.
    """
    schema = {
        "team": pl.Utf8,
        "games": pl.Int64,
        "wins": pl.Int64,
        "losses": pl.Int64,
        "pts": pl.Float64,
        "opp_pts": pl.Float64,
        "net": pl.Float64,
        "reb": pl.Float64,
        "ast": pl.Float64,
        "tov": pl.Float64,
        "fg_pct": pl.Float64,
        "pct_3": pl.Float64,
        "pct_ft": pl.Float64,
    }
    totals = team_game_totals(df)
    if totals.is_empty():
        return pl.DataFrame(schema=schema)

    def _pct(made: str, att: str) -> pl.Expr:
        return (
            pl.when(pl.col(att).sum() > 0)
            .then(pl.col(made).sum() / pl.col(att).sum() * 100.0)
            .otherwise(0.0)
            .round(1)
        )

    table = (
        totals.group_by("team")
        .agg(
            [
                pl.col("game_id").n_unique().cast(pl.Int64).alias("games"),
                (pl.col("margin") > 0).sum().cast(pl.Int64).alias("wins"),
                (pl.col("margin") < 0).sum().cast(pl.Int64).alias("losses"),
                pl.col("pts").mean().round(1).alias("pts"),
                pl.col("opp_pts").mean().round(1).alias("opp_pts"),
                pl.col("margin").mean().round(1).alias("net"),
                pl.col("reb").mean().round(1).alias("reb"),
                pl.col("ast").mean().round(1).alias("ast"),
                pl.col("tov").mean().round(1).alias("tov"),
                _pct("fgm", "fga").alias("fg_pct"),
                _pct("3pm", "3pa").alias("pct_3"),
                _pct("ftm", "fta").alias("pct_ft"),
            ]
        )
        .select(list(schema))
        .sort("pts", descending=True)
    )
    return table


# --------------------------------------------------------------------------
# Season overview and player trends
# --------------------------------------------------------------------------
def daily_series(df: pl.DataFrame) -> pl.DataFrame:
    """
    Per game-day league series used for KPI sparklines.

    Args:
        df (pl.DataFrame): Player-per-game Gold rows.

    Returns:
        pl.DataFrame: game_date, games, avg_pts (per team-game), fg_pct, pct_3
        (percentages on a 0-100 scale), sorted by date.
    """
    totals = team_game_totals(df)
    if totals.is_empty():
        return pl.DataFrame(
            schema={
                "game_date": pl.Date,
                "games": pl.Int64,
                "avg_pts": pl.Float64,
                "fg_pct": pl.Float64,
                "pct_3": pl.Float64,
            }
        )
    return (
        totals.group_by("game_date")
        .agg(
            [
                pl.col("game_id").n_unique().cast(pl.Int64).alias("games"),
                pl.col("pts").mean().alias("avg_pts"),
                (pl.col("fgm").sum() / pl.col("fga").sum().clip(1, None) * 100.0).alias("fg_pct"),
                (pl.col("3pm").sum() / pl.col("3pa").sum().clip(1, None) * 100.0).alias("pct_3"),
            ]
        )
        .sort("game_date")
    )


def season_kpis(df: pl.DataFrame, recent_days: int = 7) -> Dict[str, Any]:
    """
    Headline season numbers with a "recent vs season" delta and a daily series.

    Args:
        df (pl.DataFrame): Player-per-game Gold rows of one season.
        recent_days (int): Number of latest game days used for the delta.

    Returns:
        Dict[str, Any]: games, players, teams, last_date, and for each of
        avg_pts / fg_pct / pct_3: value, delta (recent minus season, None when
        there is no earlier history) and series (daily values).
    """
    out: Dict[str, Any] = {
        "games": 0,
        "players": 0,
        "teams": 0,
        "last_date": None,
        "games_series": [],
        "games_last_day": 0,
    }
    for key in ("avg_pts", "fg_pct", "pct_3"):
        out[key] = {"value": 0.0, "delta": None, "series": []}
    if df.is_empty():
        return out

    daily = daily_series(df)
    totals = team_game_totals(df)
    out["games"] = int(df["game_id"].n_unique())
    out["players"] = int(df["player_id"].n_unique())
    out["teams"] = int(df["team"].n_unique())
    out["last_date"] = daily["game_date"].max()
    out["games_series"] = daily["games"].to_list()
    out["games_last_day"] = int(daily["games"][-1])

    season_vals = {
        "avg_pts": float(totals["pts"].mean() or 0.0),
        "fg_pct": float(totals["fgm"].sum() / max(int(totals["fga"].sum()), 1) * 100.0),
        "pct_3": float(totals["3pm"].sum() / max(int(totals["3pa"].sum()), 1) * 100.0),
    }
    recent_dates = daily["game_date"].tail(recent_days).to_list()
    has_history = daily.height > recent_days
    recent_totals = totals.filter(pl.col("game_date").is_in(recent_dates))
    recent_vals = {
        "avg_pts": float(recent_totals["pts"].mean() or 0.0),
        "fg_pct": float(
            recent_totals["fgm"].sum() / max(int(recent_totals["fga"].sum()), 1) * 100.0
        ),
        "pct_3": float(
            recent_totals["3pm"].sum() / max(int(recent_totals["3pa"].sum()), 1) * 100.0
        ),
    }
    for key in ("avg_pts", "fg_pct", "pct_3"):
        out[key] = {
            "value": season_vals[key],
            "delta": (recent_vals[key] - season_vals[key]) if has_history else None,
            "series": [float(v or 0.0) for v in daily[key].to_list()],
        }
    return out


def player_game_log(df: pl.DataFrame, player_id: str, descending: bool = False) -> pl.DataFrame:
    """
    A player's game-by-game lines with a result column ("W 112-104").

    Args:
        df (pl.DataFrame): Player-per-game Gold rows of a season.
        player_id (str): Player identifier.
        descending (bool): Newest game first when True.

    Returns:
        pl.DataFrame: The player's rows sorted by date plus a ``result`` string
        (empty when the opponent's totals are unavailable).
    """
    log = df.filter(pl.col("player_id").cast(pl.Utf8) == str(player_id))
    if log.is_empty():
        return log.with_columns(pl.lit("").alias("result"))
    log = fill_metric_nulls(log)
    totals = team_game_totals(df).select(["game_id", "team", "pts", "opp_pts"])
    log = (
        log.join(totals.rename({"pts": "_team_pts"}), on=["game_id", "team"], how="left")
        .with_columns(
            pl.when(pl.col("opp_pts").is_null())
            .then(pl.lit(""))
            .otherwise(
                pl.when(pl.col("_team_pts") > pl.col("opp_pts"))
                .then(pl.lit("W "))
                .when(pl.col("_team_pts") < pl.col("opp_pts"))
                .then(pl.lit("L "))
                .otherwise(pl.lit("T "))
                + pl.col("_team_pts").cast(pl.Utf8)
                + pl.lit("-")
                + pl.col("opp_pts").cast(pl.Utf8)
            )
            .alias("result")
        )
        .drop(["_team_pts", "opp_pts"])
    )
    return log.sort(["game_date", "game_id"], descending=descending)


def player_season_line(df: pl.DataFrame, player_id: str) -> Optional[Dict[str, Any]]:
    """
    Season averages for one player across every team they played for.

    Args:
        df (pl.DataFrame): Player-per-game Gold rows of a season.
        player_id (str): Player identifier.

    Returns:
        Optional[Dict[str, Any]]: Aggregated row (team = latest team) or None.
    """
    rows = df.filter(pl.col("player_id").cast(pl.Utf8) == str(player_id))
    if rows.is_empty():
        return None
    latest = rows.sort("game_date").row(-1, named=True)
    rows = rows.with_columns(
        [
            pl.lit(str(latest["team"])).alias("team"),
            pl.lit(str(latest["player_name"])).alias("player_name"),
        ]
    )
    return aggregate_season_averages(rows).row(0, named=True)


def trend_series(log: pl.DataFrame, metric: str, window: int = 5) -> pl.DataFrame:
    """
    Per-game values of a metric with a trailing rolling mean.

    Args:
        log (pl.DataFrame): Output of ``player_game_log``.
        metric (str): Column to trend.
        window (int): Rolling window in games.

    Returns:
        pl.DataFrame: game_date, value, rolling (mean over up to ``window`` games).
    """
    if log.is_empty() or metric not in log.columns:
        return pl.DataFrame(
            schema={"game_date": pl.Date, "value": pl.Float64, "rolling": pl.Float64}
        )
    ordered = log.sort("game_date")
    return ordered.select(
        [
            pl.col("game_date"),
            pl.col(metric).cast(pl.Float64).alias("value"),
            pl.col(metric)
            .cast(pl.Float64)
            .rolling_mean(window_size=max(1, window), min_samples=1)
            .round(2)
            .alias("rolling"),
        ]
    )


def has_plus_minus(df: pl.DataFrame) -> bool:
    """
    True when the plus/minus column carries real (non-zero) data.

    Args:
        df (pl.DataFrame): Any Gold slice.

    Returns:
        bool: False when the column is missing or only zeros/nulls.
    """
    if "plus_minus" not in df.columns or df.is_empty():
        return False
    return bool((df["plus_minus"].fill_null(0) != 0).any())


# --------------------------------------------------------------------------
# Figures
# --------------------------------------------------------------------------
def build_radar_figure(players: List[Dict[str, Any]], is_aggregated: bool = False) -> go.Figure:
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
                fillcolor=_hex_to_rgba(color, 0.16),
                line=dict(color=color, width=2),
                marker=dict(size=8, color=color),
                customdata=r_abs + [r_abs[0]],
                hovertemplate=(
                    "<b>%{fullData.name}</b><br>%{theta}: %{customdata}<extra></extra>"
                ),
            )
        )

    fig.update_layout(
        height=380,
        margin=dict(l=48, r=48, t=56 if len(players) > 1 else 24, b=24),
        showlegend=len(players) > 1,
        legend=dict(x=0.5, xanchor="center"),
    )
    return apply_theme(fig)


def build_scoring_efficiency_chart(
    df: pl.DataFrame,
    is_aggregated: bool = False,
    top_n: int = 40,
    highlight_ids: Optional[Sequence[str]] = None,
) -> go.Figure:
    """
    Scoring (PTS/PPG) vs shooting efficiency (FG%) scatter for the top scorers.

    One neutral series (identity is not the story); the five best scorers get
    direct labels and any ``highlight_ids`` (e.g. compared players) are drawn in
    the accent color.
    """
    if df.is_empty():
        return _empty_figure(height=420)

    top_df = df.sort("pts", descending=True).head(top_n)
    highlight = {str(h) for h in (highlight_ids or [])}
    x_label = "Points per game (PPG)" if is_aggregated else "Points scored (PTS)"

    def _fmt(v: float) -> str:
        return f"{v:.1f}" if is_aggregated else f"{int(round(v))}"

    def _trace(sub: pl.DataFrame, name: str, color: str, label_n: int) -> go.Scatter:
        pts = [float(v or 0) for v in sub["pts"].to_list()]
        fg = [float(v or 0) * 100.0 for v in sub["pct_fg"].to_list()]
        reb = [float(v or 0) for v in sub["reb"].to_list()]
        ast = [float(v or 0) for v in sub["ast"].to_list()]
        names = [str(v or "") for v in sub["player_name"].to_list()]
        teams = [str(v or "") for v in sub["team"].to_list()]
        sizes = [max(9.0, min(30.0, 8.0 + (r + a) * 0.9)) for r, a in zip(reb, ast, strict=False)]
        custom = [
            [n, t, _fmt(p), _fmt(r), _fmt(a), f"{f:.1f}%"]
            for n, t, p, r, a, f in zip(names, teams, pts, reb, ast, fg, strict=False)
        ]
        labels = [n if i < label_n else "" for i, n in enumerate(names)]
        return go.Scatter(
            x=pts,
            y=fg,
            mode="markers+text",
            name=name,
            text=labels,
            textposition="top center",
            textfont=dict(size=11),
            cliponaxis=False,
            marker=dict(size=sizes, color=color, opacity=0.85),
            customdata=custom,
            hovertemplate=(
                "<b>%{customdata[0]}</b> (%{customdata[1]})<br>"
                "PTS %{customdata[2]} · FG %{customdata[5]}<br>"
                "REB %{customdata[3]} · AST %{customdata[4]}<extra></extra>"
            ),
        )

    is_hi = pl.col("player_id").cast(pl.Utf8).is_in(list(highlight)) if highlight else pl.lit(False)
    base = top_df.filter(~is_hi)
    chosen = top_df.filter(is_hi)
    fig = go.Figure()
    fig.add_trace(_trace(base, "Players", INFO, label_n=0 if not chosen.is_empty() else 5))
    if not chosen.is_empty():
        fig.add_trace(_trace(chosen, "Compared", NBA_GOLD, label_n=len(chosen)))
    fig.update_layout(
        height=440,
        margin=dict(l=8, r=8, t=40, b=8),
        showlegend=not chosen.is_empty(),
        xaxis=dict(title=dict(text=x_label)),
        yaxis=dict(title=dict(text="Field goal %"), range=[0, 105], ticksuffix="%"),
    )
    return apply_theme(fig)


def build_team_summary_df(df: pl.DataFrame) -> pl.DataFrame:
    """
    Aggregates team-level performance metrics (players, games, per-game averages).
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
                (pl.col("_pts_sum") / pl.col("games").clip(1, None)).round(1).alias("avg_pts"),
                (pl.col("_reb_sum") / pl.col("games").clip(1, None)).round(1).alias("avg_reb"),
                (pl.col("_ast_sum") / pl.col("games").clip(1, None)).round(1).alias("avg_ast"),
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
        grouped = grouped.with_columns((pl.col("_fg_mean") * 100.0).round(1).alias("fg_pct"))

    return grouped.select(
        ["team", "players", "games", "avg_pts", "avg_reb", "avg_ast", "fg_pct"]
    ).sort("avg_pts", descending=True)


def build_team_bar_chart(
    table: pl.DataFrame,
    metric: str = "pts",
    label: str = "Points per game",
    suffix: str = "",
    signed: bool = False,
    top_n: int = 30,
) -> go.Figure:
    """
    Ranked horizontal bars of one team metric (single hue, direct value labels).

    Args:
        table (pl.DataFrame): Output of ``build_team_table``.
        metric (str): Column to plot.
        label (str): Axis/hover label.
        suffix (str): Unit appended to value labels (e.g. "%").
        signed (bool): Prefix positive values with "+" (margins).
        top_n (int): Maximum number of teams.
    """
    if table.is_empty() or metric not in table.columns:
        return _empty_figure(height=360)

    ranked = table.drop_nulls(metric).sort(metric, descending=True).head(top_n)
    ordered = ranked.reverse()
    teams = ordered["team"].to_list()
    vals = [float(v) for v in ordered[metric].to_list()]
    games = ordered["games"].to_list()
    texts = [f"{v:+.1f}{suffix}" if signed else f"{v:.1f}{suffix}" for v in vals]

    fig = go.Figure(
        go.Bar(
            x=vals,
            y=teams,
            orientation="h",
            marker=dict(color=NBA_GOLD),
            text=texts,
            textposition="outside",
            textfont=dict(size=11),
            cliponaxis=False,
            customdata=games,
            hovertemplate=(
                f"<b>%{{y}}</b><br>{label}: %{{x:.1f}}{suffix}"
                "<br>Games: %{customdata}<extra></extra>"
            ),
        )
    )
    fig.update_layout(
        height=max(280, min(900, 26 * len(teams) + 70)),
        margin=dict(l=8, r=48, t=8, b=8),
        xaxis=dict(title=dict(text=label), zeroline=True),
        yaxis=dict(
            title=dict(text=""),
            gridcolor="rgba(0,0,0,0)",
            tickfont=dict(size=12),
            ticks="outside",
            ticklen=8,
            tickcolor="rgba(0,0,0,0)",
        ),
        bargap=0.4,
    )
    return apply_theme(fig)


def build_team_scoring_chart(df: pl.DataFrame, top_n: int = 15) -> go.Figure:
    """
    Horizontal bar chart of top teams by scoring output in the current filter slice.
    """
    summary = build_team_summary_df(df).head(top_n).rename({"avg_pts": "pts"})
    if summary.is_empty():
        return _empty_figure(height=360)
    return build_team_bar_chart(summary, metric="pts", label="Points per game", top_n=top_n)


def build_player_trend_figure(log: pl.DataFrame, window: int = 5) -> go.Figure:
    """
    Season trend for one player: points per game with a rolling mean and, when the
    data carries it, a plus/minus panel (separate axis; never a dual y-axis).

    Args:
        log (pl.DataFrame): Output of ``player_game_log``.
        window (int): Rolling window in games.
    """
    if log.is_empty():
        return _empty_figure("No games played in this season", height=320)

    pts = trend_series(log, "pts", window)
    with_pm = has_plus_minus(log)
    rows = 2 if with_pm else 1
    fig = make_subplots(
        rows=rows,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.1,
        row_heights=[0.62, 0.38] if with_pm else [1.0],
    )
    dates = pts["game_date"].to_list()
    opp = log.sort("game_date")["opponent"].to_list()
    fig.add_trace(
        go.Scatter(
            x=dates,
            y=pts["value"].to_list(),
            mode="lines+markers",
            name="Points",
            line=dict(color=NBA_GOLD, width=2),
            marker=dict(size=7),
            customdata=opp,
            hovertemplate="%{x|%b %d} vs %{customdata}<br><b>%{y:.0f} PTS</b><extra></extra>",
        ),
        row=1,
        col=1,
    )
    fig.add_trace(
        go.Scatter(
            x=dates,
            y=pts["rolling"].to_list(),
            mode="lines",
            name=f"{window}-game avg",
            line=dict(color=INFO, width=2, dash="solid"),
            hovertemplate="%{y:.1f} avg<extra></extra>",
        ),
        row=1,
        col=1,
    )
    fig.update_yaxes(title_text="PTS", rangemode="tozero", row=1, col=1)

    if with_pm:
        pm = trend_series(log, "plus_minus", window)
        vals = pm["value"].to_list()
        fig.add_trace(
            go.Bar(
                x=dates,
                y=vals,
                name="+/-",
                marker=dict(color=[INFO if v >= 0 else DANGER for v in vals]),
                showlegend=False,
                customdata=opp,
                hovertemplate="%{x|%b %d} vs %{customdata}<br><b>%{y:+.0f}</b> +/-<extra></extra>",
            ),
            row=2,
            col=1,
        )
        fig.update_yaxes(title_text="+/-", zeroline=True, row=2, col=1)

    fig.update_layout(
        height=380 if with_pm else 280,
        margin=dict(l=8, r=8, t=40, b=8),
        hovermode="x unified" if not with_pm else "closest",
        showlegend=True,
    )
    return apply_theme(fig)
