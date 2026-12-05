"""
PBP helpers (pure functions, no Mage imports).

Shared by the daily and the historical-backfill pipelines:

* ``parse_pbp_game`` / ``parse_pbp_games``: raw NBA CDN JSON -> Silver frame
  that conforms exactly to ``PBP_SILVER_SCHEMA``. Games are parsed one at a
  time, so the transient Python-object footprint is that of a single game
  (~1 MB of JSON), never the whole input.
* ``aggregate_gold``: Silver PBP -> Gold per-player-per-game stats.
* ``write_silver`` / ``write_gold`` / ``put_bronze``: write helpers with the
  same semantics the Mage exporters have always had.
"""

import json
import os
from datetime import date, datetime
from typing import Any, Dict, Iterable, Optional

import polars as pl

from default_repo.utils.schemas import DASHBOARD_GOLD_SCHEMA, PBP_SILVER_SCHEMA

SILVER_URI = "s3://silver/nba/pbp/"
GOLD_URI = "s3://gold/nba/pbp/"
BRONZE_BUCKET = "bronze"

# Columns derived after parsing, not read from the JSON.
_DERIVED_COLUMNS = {"game_id", "season", "action_timestamp", "year", "month", "day"}


# --------------------------------------------------------------------------
# Connection helpers
# --------------------------------------------------------------------------
def minio_storage_options() -> Dict[str, str]:
    """Delta Lake storage options for MinIO (from the usual env vars)."""
    return {
        "AWS_ENDPOINT_URL": os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        "AWS_ACCESS_KEY_ID": os.getenv("MINIO_ROOT_USER", "admin"),
        "AWS_SECRET_ACCESS_KEY": os.getenv("MINIO_ROOT_PASSWORD", "password123"),
        "AWS_REGION": "us-east-1",
        "AWS_ALLOW_HTTP": "true",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    }


def make_s3_client():
    """boto3 client for MinIO (imported lazily so this module stays light)."""
    import boto3

    return boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("MINIO_ROOT_USER", "admin"),
        aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "password123"),
        region_name="us-east-1",
    )


# --------------------------------------------------------------------------
# Silver parsing
# --------------------------------------------------------------------------
def _empty_silver() -> pl.DataFrame:
    return pl.DataFrame(schema=PBP_SILVER_SCHEMA)


def parse_pbp_game(
    game_id: Any, season: Any, raw_content: Any
) -> Optional[pl.DataFrame]:
    """
    Parse one game's raw PBP JSON into a Silver frame (exact PBP_SILVER_SCHEMA).

    Args:
        game_id: Game identifier.
        season: Season label (e.g. "2024-25").
        raw_content: JSON string (or already-decoded dict) from the NBA CDN.

    Returns:
        The Silver frame, or None when the game has no actions.

    Raises:
        ValueError / TypeError: when the payload is not valid PBP JSON.
    """
    content = json.loads(raw_content) if isinstance(raw_content, (str, bytes)) else raw_content
    if not isinstance(content, dict):
        raise ValueError("PBP payload is not a JSON object")
    game = content.get("game")
    actions = game.get("actions") if isinstance(game, dict) else None
    if not actions:
        return None

    # Case-insensitive access, like the legacy `columns = lower()` behaviour.
    normalised = [{str(k).lower(): v for k, v in a.items()} for a in actions]
    del content, game, actions

    n = len(normalised)
    columns = []
    for name, dtype in PBP_SILVER_SCHEMA.items():
        if name == "game_id":
            columns.append(pl.Series(name, [str(game_id)] * n, dtype=dtype))
        elif name == "season":
            columns.append(pl.Series(name, [None if season is None else str(season)] * n, dtype=dtype))
        elif name in _DERIVED_COLUMNS:
            # Placeholder, filled below.
            columns.append(pl.Series(name, [None] * n, dtype=dtype))
        else:
            values = [a.get(name) for a in normalised]
            columns.append(pl.Series(name, values, dtype=dtype, strict=False))

    df = pl.DataFrame(columns)
    return _derive_time_columns(df)


# Real CDN values look like "2025-02-22T01:42:33.5Z": a fraction of variable
# length (or none) followed by a literal "Z". Without ``time_zone`` polars
# infers a *naive* pattern, which does not allow the trailing "Z", and with
# ``strict=False`` every such value silently becomes null.
_TIME_ACTUAL_FORMAT = "%Y-%m-%dT%H:%M:%S%.fZ"


def _derive_time_columns(df: pl.DataFrame) -> pl.DataFrame:
    """action_timestamp (UTC -> America/New_York) and year/month/day."""
    ts = (
        pl.col("timeactual")
        .str.to_datetime(format=_TIME_ACTUAL_FORMAT, time_zone="UTC", strict=False)
        .dt.convert_time_zone("America/New_York")
        .cast(PBP_SILVER_SCHEMA["action_timestamp"])
    )
    df = df.with_columns(ts.alias("action_timestamp"))
    return df.with_columns(
        [
            pl.col("action_timestamp").dt.year().cast(pl.Int32).alias("year"),
            pl.col("action_timestamp").dt.month().cast(pl.Int8).alias("month"),
            pl.col("action_timestamp").dt.day().cast(pl.Int8).alias("day"),
        ]
    )


def parse_pbp_games(
    raw_rows: Iterable[Dict[str, Any]],
    errors: Optional[Dict[str, str]] = None,
) -> pl.DataFrame:
    """
    Build the Silver frame from an iterable of {game_id, season, raw_content}.

    Unparseable games / games without actions are skipped (and recorded in
    ``errors`` as {game_id: message} when a dict is given).
    """
    frames = []
    for row in raw_rows:
        gid = row.get("game_id")
        try:
            frame = parse_pbp_game(gid, row.get("season", "N/A"), row.get("raw_content"))
        except (ValueError, TypeError, AttributeError) as exc:  # includes JSONDecodeError
            if errors is not None:
                errors[str(gid)] = f"{type(exc).__name__}: {exc}"
            continue
        if frame is None:
            if errors is not None:
                errors[str(gid)] = "no actions"
            continue
        frames.append(frame)

    if not frames:
        return _empty_silver()
    return pl.concat(frames) if len(frames) > 1 else frames[0]


# --------------------------------------------------------------------------
# Player names (dimension)
# --------------------------------------------------------------------------
def current_season_label(today: Optional[date] = None) -> str:
    """NBA season label for a date (e.g. 2024-10-22 -> "2024-25")."""
    today = today or date.today()
    start = today.year if today.month >= 7 else today.year - 1
    return f"{start}-{str(start + 1)[-2:]}"


def fetch_player_names(season: Optional[str] = None) -> Optional[pl.DataFrame]:
    """
    Player-name dimension from stats.nba.com ``commonallplayers`` (one request
    returns every player ever).

    The CDN play-by-play ``playerName`` is only the family name, so Gold joins
    this dimension on ``personid`` to show full names.

    Returns:
        Frame (player_id Int64, full_name Utf8), or None on any failure: names
        are cosmetic, so callers must keep working without them.
    """
    try:
        from default_repo.utils.connectors.basketball.league.nba import NbaConnector

        response = NbaConnector().fetch_data(
            "all_players", season=season or current_season_label()
        )
        result_set = (response.get("resultSets") or [None])[0]
        headers = list(result_set["headers"])
        id_idx = headers.index("PERSON_ID")
        name_idx = headers.index("DISPLAY_FIRST_LAST")
        rows = [
            (row[id_idx], row[name_idx])
            for row in result_set["rowSet"]
            if row[id_idx] is not None and row[name_idx]
        ]
        if not rows:
            raise ValueError("commonallplayers returned no players")
        names = (
            pl.DataFrame(rows, schema={"player_id": pl.Int64, "full_name": pl.Utf8}, orient="row")
            .unique(subset="player_id", keep="first")
        )
        print(f"Player names loaded: {names.height} players.")
        return names
    except Exception as exc:  # noqa: BLE001 - names must never fail a pipeline
        print(f"WARNING: could not fetch player names ({type(exc).__name__}: {exc}); "
              "Gold will use the PBP names.")
        return None


# --------------------------------------------------------------------------
# Gold aggregation
# --------------------------------------------------------------------------
def _empty_gold() -> pl.DataFrame:
    return pl.DataFrame(schema=DASHBOARD_GOLD_SCHEMA)


def _non_empty(name: str) -> pl.Expr:
    """Column with empty strings turned into nulls (for coalesce)."""
    col = pl.col(name)
    return pl.when(col.str.len_chars() > 0).then(col)


def _game_date_expr(pbp_df: pl.DataFrame) -> pl.Expr:
    """
    Calendar date (America/New_York) of each action, as ``game_date``.

    Silver normally carries a tz-aware ``action_timestamp`` already in ET. A
    plain-string timestamp (legacy data) is parsed with the CDN format.
    """
    col = pl.col("action_timestamp")
    dtype = pbp_df.schema.get("action_timestamp")
    if dtype == pl.Utf8:
        col = col.str.to_datetime(
            format=_TIME_ACTUAL_FORMAT, time_zone="UTC", strict=False
        ).dt.convert_time_zone("America/New_York")
    return col.dt.date().alias("game_date")


def aggregate_gold(
    pbp_df: pl.DataFrame, player_names: Optional[pl.DataFrame] = None
) -> pl.DataFrame:
    """
    Aggregate Silver PBP into per-player-per-game Gold dashboard stats.

    Aggregation is per game, so it can be applied to any subset of games
    (e.g. one batch) with exactly the same result as on the whole dataset.

    Args:
        pbp_df: Silver PBP frame.
        player_names: optional (player_id, full_name) dimension. ``player_name``
            is the full name when known, else the PBP initial-form name
            (``playernamei``, e.g. "J. Tatum"), else the surname (``playername``).
    """
    if pbp_df.height == 0:
        return _empty_gold()

    game_opponents = (
        pbp_df.select(["game_id", "teamtricode"])
        .filter(pl.col("teamtricode").is_not_null() & (pl.col("teamtricode") != ""))
        .group_by("game_id")
        .agg(pl.col("teamtricode").unique().alias("teams"))
    )

    df = pbp_df.with_columns(
        [
            pl.col("personid").cast(pl.Int64),
            pl.col("assistpersonid").cast(pl.Int64).fill_null(0),
            pl.col("actiontype").str.to_lowercase().fill_null(""),
            pl.col("shotresult").str.to_lowercase().fill_null(""),
            _game_date_expr(pbp_df),
        ]
    ).with_columns(
        pl.when(
            (pl.col("shotresult") == "made")
            & (pl.col("actiontype").str.contains("3pt"))
        )
        .then(3)
        .when(
            (pl.col("shotresult") == "made")
            & (pl.col("actiontype").str.contains("2pt"))
        )
        .then(2)
        .when(
            (pl.col("shotresult") == "made")
            & (pl.col("actiontype").str.contains("free"))
        )
        .then(1)
        .otherwise(0)
        .alias("points_value")
    )

    stats_main = (
        df.filter(pl.col("personid") != 0)
        .group_by(["game_id", "personid", "playername", "teamtricode"])
        .agg(
            [
                pl.col("playernamei").drop_nulls().first().alias("playernamei"),
                pl.col("points_value").sum().cast(pl.Int64).alias("pts"),
                pl.col("actionnumber")
                .filter(pl.col("actiontype").str.contains("rebound"))
                .count()
                .cast(pl.Int64)
                .alias("reb"),
                pl.col("actionnumber")
                .filter(pl.col("actiontype").str.contains("pt"))
                .count()
                .cast(pl.Int64)
                .alias("fga"),
                pl.col("actionnumber")
                .filter(
                    (pl.col("actiontype").str.contains("pt"))
                    & (pl.col("shotresult") == "made")
                )
                .count()
                .cast(pl.Int64)
                .alias("fgm"),
                pl.col("actionnumber")
                .filter(pl.col("actiontype").str.contains("3pt"))
                .count()
                .cast(pl.Int64)
                .alias("3pa"),
                pl.col("actionnumber")
                .filter(
                    (pl.col("actiontype").str.contains("3pt"))
                    & (pl.col("shotresult") == "made")
                )
                .count()
                .cast(pl.Int64)
                .alias("3pm"),
                pl.col("actionnumber")
                .filter(pl.col("actiontype").str.contains("free"))
                .count()
                .cast(pl.Int64)
                .alias("fta"),
                pl.col("actionnumber")
                .filter(
                    (pl.col("actiontype").str.contains("free"))
                    & (pl.col("shotresult") == "made")
                )
                .count()
                .cast(pl.Int64)
                .alias("ftm"),
                # turnoverTotal is a running counter, so count turnover rows instead.
                # Steals/blocks are their own actions whose personid is the
                # stealer/blocker.
                (pl.col("actiontype") == "turnover")
                .sum()
                .cast(pl.Int64)
                .alias("tov"),
                (pl.col("actiontype") == "steal").sum().cast(pl.Int64).alias("stl"),
                (pl.col("actiontype") == "block").sum().cast(pl.Int64).alias("blk"),
            ]
        )
    )

    # The assisted shot's team is the assister's team.
    stats_ast = (
        df.filter(pl.col("assistpersonid") != 0)
        .group_by(["game_id", "assistpersonid", "teamtricode"])
        .agg(
            [
                pl.len().cast(pl.Int64).alias("ast"),
                pl.col("assistplayernameinitial")
                .drop_nulls()
                .first()
                .alias("playernamei_ast"),
            ]
        )
        .rename({"assistpersonid": "personid"})
    )

    # Full join: NBA PBP does not log substitutions between periods, so a
    # player can have assists without ever appearing as ``personid``. A left
    # join would drop him (and his assists) from Gold.
    count_cols = [
        "pts", "reb", "fga", "fgm", "3pa", "3pm", "fta", "ftm", "tov", "stl", "blk", "ast",
    ]
    stats = (
        stats_main.join(
            stats_ast,
            on=["game_id", "personid", "teamtricode"],
            how="full",
            coalesce=True,
        )
        .with_columns(
            [pl.col(c).fill_null(0) for c in count_cols]
            + [pl.coalesce("playernamei", "playernamei_ast").alias("playernamei")]
        )
        .drop("playernamei_ast")
    )

    meta = (
        df.group_by("game_id")
        .agg(
            [
                pl.col("season").first().alias("season"),
                pl.col("game_date").min().alias("game_date"),
            ]
        )
        .join(game_opponents, on="game_id")
    )

    final_df = stats.join(meta, on="game_id")

    final_df = final_df.with_columns(
        [
            (pl.col("fgm") / pl.col("fga")).fill_nan(0).alias("pct_fg"),
            (pl.col("ftm") / pl.col("fta")).fill_nan(0).alias("pct_ft"),
            (pl.col("3pm") / pl.col("3pa")).fill_nan(0).alias("pct_3"),
            pl.lit(0).alias("plus_minus"),
            pl.col("teams")
            .list.set_difference(pl.concat_list("teamtricode"))
            .list.first()
            .fill_null("Unknown")
            .alias("opponent"),
        ]
    )

    if player_names is not None and player_names.height > 0:
        final_df = final_df.join(
            player_names.select(
                pl.col("player_id").cast(pl.Int64).alias("personid"),
                pl.col("full_name").cast(pl.Utf8),
            ).unique(subset="personid", keep="first"),
            on="personid",
            how="left",
        )
    else:
        final_df = final_df.with_columns(pl.lit(None, dtype=pl.Utf8).alias("full_name"))

    final_df = final_df.with_columns(
        [
            pl.col("personid").alias("player_id"),
            pl.coalesce(
                _non_empty("full_name"),
                _non_empty("playernamei"),
                _non_empty("playername"),
            ).alias("player_name"),
            pl.col("teamtricode").alias("team"),
        ]
    )

    # Non-player actors (e.g. coach technical fouls) carry a personid but no
    # name anywhere (not in the PBP, not in commonallplayers): they are not
    # players, so they do not belong in the player-stats Gold table.
    final_df = final_df.filter(pl.col("player_name").is_not_null())

    for col_name, dtype in DASHBOARD_GOLD_SCHEMA.items():
        if col_name not in final_df.columns:
            final_df = final_df.with_columns(pl.lit(None, dtype=dtype).alias(col_name))

    final_cols = []
    for col_name, dtype in DASHBOARD_GOLD_SCHEMA.items():
        final_cols.append(pl.col(col_name).cast(dtype, strict=False))

    return final_df.select(final_cols).unique().sort("pts", descending=True)


# --------------------------------------------------------------------------
# Writers (same semantics as the Mage exporters)
# --------------------------------------------------------------------------
def _sql_in_list(series: pl.Series) -> str:
    """Render distinct, non-null values of a game_id column for a Delta predicate."""
    values = series.drop_nulls().unique().to_list()
    if series.dtype.is_integer():
        return ", ".join(str(v) for v in values)
    return ", ".join(f"'{v}'" for v in values)


def write_silver(
    df: pl.DataFrame,
    storage_options: Optional[Dict[str, str]] = None,
    table_uri: str = SILVER_URI,
) -> Optional[str]:
    """
    Write Silver PBP (partitioned year/month/day/game_id) replacing, in a single
    commit, the rows of the incoming games. Returns the id list written.
    """
    if df.height == 0:
        return None

    ids_string = ", ".join(
        f"'{gid}'" for gid in df["game_id"].unique().to_list()
    )
    delta_write_options = {
        "partition_by": ["year", "month", "day", "game_id"],
        "predicate": f"game_id IN ({ids_string})",
        "schema_mode": "overwrite",
    }
    df.write_delta(
        table_uri,
        mode="overwrite",
        storage_options=storage_options,
        delta_write_options=delta_write_options,
    )
    return ids_string


def write_gold(
    df: pl.DataFrame,
    storage_options: Optional[Dict[str, str]] = None,
    table_uri: str = GOLD_URI,
) -> Optional[str]:
    """
    Write Gold stats atomically (replaceWhere on the incoming game_ids).
    Works on first run too (table does not exist yet). Returns the id list.
    """
    if df.height == 0:
        return None

    ids_list_str = _sql_in_list(df["game_id"])
    if not ids_list_str:
        print("No valid game_ids found to process.")
        return None

    delta_write_options = {
        "partition_by": ["season", "game_date"],
        "predicate": f"game_id in ({ids_list_str})",
        "schema_mode": "merge",
    }
    df.write_delta(
        table_uri,
        mode="overwrite",
        storage_options=storage_options,
        delta_write_options=delta_write_options,
    )
    return ids_list_str


def bronze_key(game_id: Any, ingested_at: datetime) -> str:
    """Bronze object key: nba/pbp/YYYY/MM/DD/<game_id>_raw.json."""
    return (
        f"nba/pbp/{ingested_at.year}/{ingested_at.month:02d}/"
        f"{ingested_at.day:02d}/{game_id}_raw.json"
    )


def put_bronze(
    s3_client: Any,
    game_id: Any,
    ingested_at: datetime,
    raw_content: Any,
    bucket: str = BRONZE_BUCKET,
) -> str:
    """Upload one raw game to Bronze and return its key."""
    key = bronze_key(game_id, ingested_at)
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=raw_content,
        ContentType="application/json",
    )
    return key


def existing_gold_game_ids(
    storage_options: Optional[Dict[str, str]] = None,
    table_uri: str = GOLD_URI,
) -> set:
    """
    game_ids already present in Gold (reads only the game_id column).
    Empty set when the table does not exist yet.
    """
    from deltalake import DeltaTable

    if not DeltaTable.is_deltatable(table_uri, storage_options=storage_options):
        return set()
    ids = (
        pl.scan_delta(table_uri, storage_options=storage_options)
        .select("game_id")
        .unique()
        .collect()["game_id"]
    )
    return {str(g) for g in ids.to_list()}
