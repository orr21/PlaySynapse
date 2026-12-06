"""
PBP helpers (pure functions, no orchestrator imports).

Shared by the daily and historical-backfill Airflow DAGs and unit tests:

* ``parse_pbp_game`` / ``parse_pbp_games``: raw NBA CDN JSON -> Silver frame
  that conforms exactly to ``PBP_SILVER_SCHEMA``. Games are parsed one at a
  time, so the transient Python-object footprint is that of a single game
  (~1 MB of JSON), never the whole input.
* ``aggregate_gold``: Silver PBP -> Gold per-player-per-game stats.
* ``write_silver`` / ``write_gold`` / ``put_bronze``: Delta Lake and S3 write helpers.
"""

import json
from datetime import date, datetime
from typing import Any, Dict, Iterable, Optional

import polars as pl

from playsynapse.aws import (
    bronze_bucket,
    gold_uri,
    make_boto3_client,
    s3_storage_options,
    silver_uri,
)
from playsynapse.schemas import DASHBOARD_GOLD_SCHEMA, PBP_SILVER_SCHEMA

SILVER_URI = silver_uri("nba/pbp/")
GOLD_URI = gold_uri("nba/pbp/")
BRONZE_BUCKET = bronze_bucket()

# Columns derived after parsing, not read from the JSON.
_DERIVED_COLUMNS = {"game_id", "season", "action_timestamp", "year", "month", "day"}


# --------------------------------------------------------------------------
# Connection helpers
# --------------------------------------------------------------------------
def minio_storage_options() -> Dict[str, str]:
    """Backwards-compatible alias for s3_storage_options()."""
    return s3_storage_options()


def make_s3_client():
    """boto3 S3 client targeting AWS S3 or LocalStack when AWS_ENDPOINT_URL is set."""
    return make_boto3_client("s3")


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
            columns.append(pl.Series(name, [None] * n, dtype=dtype))
        else:
            values = [a.get(name) for a in normalised]
            columns.append(pl.Series(name, values, dtype=dtype, strict=False))

    df = pl.DataFrame(columns)
    return _derive_time_columns(df)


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
        except (ValueError, TypeError, AttributeError) as exc:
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
    Player-name dimension from stats.nba.com ``commonallplayers``.

    Returns:
        Frame (player_id Int64, full_name Utf8), or None on any failure.
    """
    try:
        from playsynapse.connectors.basketball.league.nba import NbaConnector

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
    except Exception as exc:  # noqa: BLE001
        print(
            f"WARNING: could not fetch player names ({type(exc).__name__}: {exc}); "
            "Gold will use the PBP names."
        )
        return None


def _points_value_expr() -> pl.Expr:
    """Points of a made shot (3/2/1 by action type); needs lower-cased shotresult/actiontype."""
    made = pl.col("shotresult") == "made"
    return (
        pl.when(made & pl.col("actiontype").str.contains("3pt"))
        .then(3)
        .when(made & pl.col("actiontype").str.contains("2pt"))
        .then(2)
        .when(made & pl.col("actiontype").str.contains("free"))
        .then(1)
        .otherwise(0)
    )


# --------------------------------------------------------------------------
# Plus/minus
# --------------------------------------------------------------------------
PLUS_MINUS_SCHEMA = {"game_id": pl.Utf8, "personid": pl.Int64, "plus_minus": pl.Int64}

# Rows whose personid is not necessarily a player on the court.
_NON_COURT_ACTIONS = {
    "period", "game", "timeout", "substitution", "ejection", "stoppage", "instantreplay",
}


def _plus_minus_rows(pbp_df: pl.DataFrame) -> pl.DataFrame:
    """Silver -> slim frame in play order, with the points scored on each row."""

    def opt(name: str, dtype: Any) -> pl.Expr:
        if name in pbp_df.columns:
            return pl.col(name).cast(dtype, strict=False).alias(name)
        return pl.lit(None, dtype=dtype).alias(name)

    slim = pbp_df.select(
        opt("game_id", pl.Utf8),
        opt("period", pl.Int64).fill_null(0),
        opt("actionnumber", pl.Int64),
        opt("ordernumber", pl.Int64),
        opt("actiontype", pl.Utf8).str.to_lowercase().fill_null("").alias("actiontype"),
        opt("subtype", pl.Utf8).str.to_lowercase().fill_null("").alias("sub"),
        opt("personid", pl.Int64).fill_null(0).alias("pid"),
        opt("teamtricode", pl.Utf8).fill_null("").alias("team"),
        opt("assistpersonid", pl.Int64).fill_null(0).alias("assist"),
        opt("stealpersonid", pl.Int64).fill_null(0).alias("steal"),
        opt("blockpersonid", pl.Int64).fill_null(0).alias("block"),
        opt("fouldrawnpersonid", pl.Int64).fill_null(0).alias("drawn"),
        opt("shotresult", pl.Utf8).str.to_lowercase().fill_null("").alias("shotresult"),
        opt("scorehome", pl.Int64).alias("score_home"),
        opt("scoreaway", pl.Int64).alias("score_away"),
    )
    # Canonical order: orderNumber when the whole game has it, else actionNumber.
    slim = slim.with_columns(
        pl.when(pl.col("ordernumber").is_not_null().all().over("game_id"))
        .then(pl.col("ordernumber"))
        .otherwise(pl.col("actionnumber"))
        .alias("_order")
    ).sort(["game_id", "period", "_order", "actionnumber"], maintain_order=True)

    # Points per row: cumulative-score delta; made-shot values if the game has no score.
    total = (
        pl.col("score_home").forward_fill().over("game_id").fill_null(0)
        + pl.col("score_away").forward_fill().over("game_id").fill_null(0)
    )
    has_scores = pl.col("score_home").is_not_null().any().over("game_id")
    return (
        slim.with_columns(total.alias("_total"))
        .with_columns(
            (pl.col("_total") - pl.col("_total").shift(1).over("game_id").fill_null(0))
            .alias("_delta")
        )
        .with_columns(
            pl.when(has_scores)
            .then(pl.col("_delta"))
            .otherwise(_points_value_expr())
            .alias("points")
        )
    )


def _is_technical_foul(row: Dict[str, Any]) -> bool:
    return row["actiontype"] == "foul" and "tech" in row["sub"]


def _court_participants(row: Dict[str, Any], person_team: Dict[int, str], teams: list):
    """(personid, team) of every player this row proves to be on the court."""
    if row["actiontype"] in _NON_COURT_ACTIONS or _is_technical_foul(row):
        return
    own = row["team"]
    other = next((t for t in teams if t != own), "")
    if row["pid"]:
        yield row["pid"], own
    if row["assist"]:
        yield row["assist"], own
    for key in ("steal", "block", "drawn"):
        if row[key]:
            yield row[key], person_team.get(row[key]) or other


def _game_plus_minus(rows: list) -> Dict[int, int]:
    """Plus/minus per player of one game (rows already in play order)."""
    teams: list = []
    person_team: Dict[int, str] = {}
    for row in rows:
        team = row["team"]
        if team and team not in teams:
            teams.append(team)
        if team and row["pid"] and not _is_technical_foul(row):
            if row["actiontype"] not in ("timeout", "period", "game"):
                person_team.setdefault(row["pid"], team)
    for row in rows:  # sub rows without a team code: use the player's known team
        if not row["team"] and row["pid"]:
            row["team"] = person_team.get(row["pid"], "")

    plus_minus: Dict[int, int] = {}
    carried: Dict[str, set] = {}  # lineup in effect at the end of the previous period
    periods: Dict[int, list] = {}
    for row in rows:
        periods.setdefault(row["period"], []).append(row)

    for period_rows in periods.values():
        # NBA play-by-play never lists the starters: they are the players seen
        # (any action, or being subbed out) before their first sub-in.
        entered: set = set()
        starters: Dict[str, set] = {t: set() for t in teams}
        for row in period_rows:
            if row["actiontype"] == "substitution":
                if row["team"] in starters and row["pid"]:
                    if row["sub"] == "out" and row["pid"] not in entered:
                        starters[row["team"]].add(row["pid"])
                    elif row["sub"] == "in":
                        entered.add(row["pid"])
                continue
            for pid, team in _court_participants(row, person_team, teams):
                if team in starters and pid not in entered:
                    starters[team].add(pid)
        # Starters who never show up in the period (e.g. a quiet OT) are still
        # the previous period's players, minus anyone who had to come in.
        for team in teams:
            missing = 5 - len(starters[team])
            if missing > 0:
                pool = sorted(carried.get(team, set()) - starters[team] - entered)
                starters[team].update(pool[:missing])

        court = {t: set(starters[t]) for t in teams}
        for team in teams:
            for pid in court[team]:
                plus_minus.setdefault(pid, 0)
        for row in period_rows:
            team = row["team"]
            if team not in court:
                continue
            if row["actiontype"] == "substitution":
                if row["sub"] == "out":
                    court[team].discard(row["pid"])
                elif row["sub"] == "in" and row["pid"]:
                    court[team].add(row["pid"])
                    plus_minus.setdefault(row["pid"], 0)
                continue
            points = row["points"]
            if not points:
                continue
            for pid in court[team]:
                plus_minus[pid] += points
            for other in teams:
                if other != team:
                    for pid in court[other]:
                        plus_minus[pid] -= points
        carried = {t: set(court[t]) for t in teams}
    return plus_minus


def compute_plus_minus(pbp_df: pl.DataFrame) -> pl.DataFrame:
    """
    Per-player-per-game plus/minus from Silver PBP.

    Sums, for every point scored while a player is on the court, +points if
    his team scored and -points otherwise. Lineups are rebuilt from the
    substitution events (starters of each period are inferred, see
    ``_game_plus_minus``); events are applied strictly in play order, so a
    substitution between two free throws affects the second one.

    Returns:
        Frame ``game_id, personid, plus_minus`` (PLUS_MINUS_SCHEMA); players
        never seen on the court are absent.
    """
    if pbp_df.height == 0:
        return pl.DataFrame(schema=PLUS_MINUS_SCHEMA)

    out = []
    for game in _plus_minus_rows(pbp_df).partition_by("game_id", maintain_order=True):
        game_id = game["game_id"][0]
        for pid, value in _game_plus_minus(game.to_dicts()).items():
            out.append((game_id, pid, value))
    return pl.DataFrame(out, schema=PLUS_MINUS_SCHEMA, orient="row")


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
    """Calendar date (America/New_York) of each action, as ``game_date``."""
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
    ).with_columns(_points_value_expr().alias("points_value"))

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
                (pl.col("actiontype") == "turnover")
                .sum()
                .cast(pl.Int64)
                .alias("tov"),
                (pl.col("actiontype") == "steal").sum().cast(pl.Int64).alias("stl"),
                (pl.col("actiontype") == "block").sum().cast(pl.Int64).alias("blk"),
            ]
        )
    )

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

    final_df = stats.join(meta, on="game_id").join(
        compute_plus_minus(pbp_df), on=["game_id", "personid"], how="left"
    )

    final_df = final_df.with_columns(
        [
            (pl.col("fgm") / pl.col("fga")).fill_nan(0).alias("pct_fg"),
            (pl.col("ftm") / pl.col("fta")).fill_nan(0).alias("pct_ft"),
            (pl.col("3pm") / pl.col("3pa")).fill_nan(0).alias("pct_3"),
            pl.col("plus_minus").fill_null(0),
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

    final_df = final_df.filter(pl.col("player_name").is_not_null())

    for col_name, dtype in DASHBOARD_GOLD_SCHEMA.items():
        if col_name not in final_df.columns:
            final_df = final_df.with_columns(pl.lit(None, dtype=dtype).alias(col_name))

    final_cols = []
    for col_name, dtype in DASHBOARD_GOLD_SCHEMA.items():
        final_cols.append(pl.col(col_name).cast(dtype, strict=False))

    return final_df.select(final_cols).unique().sort("pts", descending=True)


# --------------------------------------------------------------------------
# Writers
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
    table_uri: Optional[str] = None,
) -> Optional[str]:
    """
    Write Silver PBP (partitioned year/month/day/game_id) replacing, in a single
    commit, the rows of the incoming games. Returns the id list written.
    """
    if df.height == 0:
        return None

    target_uri = table_uri or silver_uri("nba/pbp/")
    ids_string = ", ".join(
        f"'{gid}'" for gid in df["game_id"].unique().to_list()
    )
    delta_write_options = {
        "partition_by": ["year", "month", "day", "game_id"],
        "predicate": f"game_id IN ({ids_string})",
        "schema_mode": "overwrite",
    }
    df.write_delta(
        target_uri,
        mode="overwrite",
        storage_options=storage_options,
        delta_write_options=delta_write_options,
    )
    return ids_string


def write_gold(
    df: pl.DataFrame,
    storage_options: Optional[Dict[str, str]] = None,
    table_uri: Optional[str] = None,
) -> Optional[str]:
    """
    Write Gold stats atomically (replaceWhere on the incoming game_ids).
    Works on first run too (table does not exist yet). Returns the id list.
    """
    if df.height == 0:
        return None

    target_uri = table_uri or gold_uri("nba/pbp/")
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
        target_uri,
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
    bucket: Optional[str] = None,
) -> str:
    """Upload one raw game to Bronze S3 and return its key."""
    key = bronze_key(game_id, ingested_at)
    s3_client.put_object(
        Bucket=bucket or bronze_bucket(),
        Key=key,
        Body=raw_content,
        ContentType="application/json",
    )
    return key


def existing_gold_game_ids(
    storage_options: Optional[Dict[str, str]] = None,
    table_uri: Optional[str] = None,
) -> set:
    """
    game_ids already present in Gold (reads only the game_id column).
    Empty set when the table does not exist yet.
    """
    from deltalake import DeltaTable

    target_uri = table_uri or gold_uri("nba/pbp/")
    if not DeltaTable.is_deltatable(target_uri, storage_options=storage_options):
        return set()
    ids = (
        pl.scan_delta(target_uri, storage_options=storage_options)
        .select("game_id")
        .unique()
        .collect()["game_id"]
    )
    return {str(g) for g in ids.to_list()}
