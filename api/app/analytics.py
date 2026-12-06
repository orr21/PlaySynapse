"""
Pure Polars analytics over canonical Gold frames (see `repository.normalize_gold`).

Same math as the dashboard: season averages are per-game means (1 decimal) and
shooting percentages come from summed makes/attempts, so zero attempts yield 0.0.
"""

from typing import List

import polars as pl

COUNT_STATS = ["pts", "reb", "ast", "stl", "blk", "tov"]
SHOOTING = ["fgm", "fga", "3pm", "3pa", "ftm", "fta"]
PUBLIC_RENAMES = {"3pm": "tpm", "3pa": "tpa"}
LEADER_STATS = ["pts", "reb", "ast", "stl", "blk", "plus_minus"]


def _pct(made: str, att: str, alias: str) -> pl.Expr:
    return (
        pl.when(pl.col(att) > 0)
        .then((pl.col(made) / pl.col(att)).round(3))
        .otherwise(0.0)
        .cast(pl.Float64)
        .alias(alias)
    )


def _with_pcts(df: pl.DataFrame) -> pl.DataFrame:
    return df.with_columns(
        _pct("fgm", "fga", "pct_fg"),
        _pct("3pm", "3pa", "pct_3"),
        _pct("ftm", "fta", "pct_ft"),
    )


def _public(df: pl.DataFrame) -> pl.DataFrame:
    return df.rename({k: v for k, v in PUBLIC_RENAMES.items() if k in df.columns})


def game_lines(df: pl.DataFrame) -> pl.DataFrame:
    """Per-player-per-game lines with recomputed shooting percentages and public names."""
    cols = [
        "game_id", "game_date", "season", "player_id", "player_name", "team", "opponent",
        *COUNT_STATS, "plus_minus", *SHOOTING,
    ]  # fmt: skip
    return _public(_with_pcts(df.select(cols)))


def season_averages(df: pl.DataFrame, by_team: bool = True) -> pl.DataFrame:
    """
    Per-player season averages.

    With `by_team=True` a traded player yields one row per team; otherwise a single row
    whose `team` is the team of the most recent game.
    """
    keys = ["player_id", "team"] if by_team else ["player_id"]
    work = df.sort(["game_date", "game_id"], nulls_last=False)
    aggs = [
        pl.col("player_name").last().alias("player_name"),
        pl.col("game_id").n_unique().cast(pl.Int64).alias("gp"),
        *[pl.col(c).mean().round(1).cast(pl.Float64).alias(c) for c in COUNT_STATS],
        pl.col("plus_minus").mean().round(1).cast(pl.Float64).alias("plus_minus"),
        *[pl.col(c).sum().cast(pl.Int64).alias(c) for c in SHOOTING],
    ]
    if not by_team:
        aggs.insert(0, pl.col("team").last().alias("team"))
    out = work.group_by(keys, maintain_order=True).agg(aggs)
    out = _with_pcts(out)
    cols = [
        "player_id", "player_name", "team", "gp", *COUNT_STATS, "plus_minus",
        "fgm", "fga", "3pm", "3pa", "ftm", "fta", "pct_fg", "pct_3", "pct_ft",
    ]  # fmt: skip
    return _public(out.select(cols))


def games_table(df: pl.DataFrame) -> pl.DataFrame:
    """One row per game: id, date, season and a `scores` list of {team, pts}."""
    per_team = df.group_by(["game_id", "game_date", "season", "team"]).agg(
        pl.col("pts").sum().cast(pl.Int64).alias("pts")
    )
    return (
        per_team.sort("team")
        .group_by(["game_id", "game_date", "season"], maintain_order=True)
        .agg(pl.struct(["team", "pts"]).alias("scores"))
        .sort(["game_date", "game_id"], descending=[True, False], nulls_last=True)
    )


def team_summary(df: pl.DataFrame) -> pl.DataFrame:
    """Per-team summary: players used, games played, per-game team averages and FG%."""
    grouped = df.group_by("team").agg(
        pl.col("player_id").n_unique().cast(pl.Int64).alias("players"),
        pl.col("game_id").n_unique().cast(pl.Int64).alias("games"),
        pl.col("pts").sum().cast(pl.Float64).alias("_pts"),
        pl.col("reb").sum().cast(pl.Float64).alias("_reb"),
        pl.col("ast").sum().cast(pl.Float64).alias("_ast"),
        pl.col("fgm").sum().cast(pl.Float64).alias("_fgm"),
        pl.col("fga").sum().cast(pl.Float64).alias("_fga"),
    )
    games = pl.col("games").clip(1, None)
    return (
        grouped.with_columns(
            (pl.col("_pts") / games).round(1).alias("avg_pts"),
            (pl.col("_reb") / games).round(1).alias("avg_reb"),
            (pl.col("_ast") / games).round(1).alias("avg_ast"),
            pl.when(pl.col("_fga") > 0)
            .then((pl.col("_fgm") / pl.col("_fga")).round(3))
            .otherwise(0.0)
            .alias("fg_pct"),
        )
        .select("team", "players", "games", "avg_pts", "avg_reb", "avg_ast", "fg_pct")
        .sort(["avg_pts", "team"], descending=[True, False])
    )


def filter_team(df: pl.DataFrame, team: str | None) -> pl.DataFrame:
    if not team:
        return df
    return df.filter(pl.col("team").str.to_uppercase() == team.strip().upper())


def filter_search(df: pl.DataFrame, search: str | None) -> pl.DataFrame:
    query = (search or "").strip().lower()
    if not query:
        return df
    return df.filter(
        pl.col("player_name").fill_null("").str.to_lowercase().str.contains(query, literal=True)
    )


def sort_page(
    df: pl.DataFrame, sort: str, descending: bool, limit: int, offset: int
) -> pl.DataFrame:
    """Deterministic sort (ties by name, id) followed by slicing."""
    tie: List[str] = [c for c in ("player_name", "player_id", "game_id") if c in df.columns]
    by = [sort, *[c for c in tie if c != sort]]
    flags = [descending] + [False] * (len(by) - 1)
    return df.sort(by, descending=flags, nulls_last=True).slice(offset, limit)
