"""
Data access for the dashboard: Gold Delta table on S3 / LocalStack (or a local path).

Environment variables (unchanged): S3_GOLD_BUCKET, GOLD_DELTA_PATH, AWS_REGION /
AWS_DEFAULT_REGION, AWS_ENDPOINT_URL, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY,
AWS_SESSION_TOKEN.
"""

import os
from typing import Dict, List, Optional

import polars as pl
import streamlit as st
from analytics import fill_metric_nulls
from deltalake import DeltaTable

S3_GOLD_BUCKET = (
    os.getenv("S3_GOLD_BUCKET", "playsynapse-gold-local").strip() or "playsynapse-gold-local"
)
GOLD_PATH = os.getenv("GOLD_DELTA_PATH", f"s3://{S3_GOLD_BUCKET}/nba/pbp/")
CACHE_TTL = 3600


def get_storage_options(path: Optional[str] = None) -> Dict[str, str]:
    """
    Builds Delta Lake / Polars storage options for Amazon S3 or LocalStack S3.

    Args:
        path (Optional[str]): Table URI. When given and it is not an S3 URI (for
            example a local directory), no cloud options are returned.

    Returns:
        Dict[str, str]: Storage options (empty for non-S3 paths).
    """
    if path is not None and not path.lower().startswith(("s3://", "s3a://")):
        return {}

    opts: Dict[str, str] = {
        "AWS_REGION": os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION") or "us-east-1",
    }

    endpoint = os.getenv("AWS_ENDPOINT_URL", "").strip()
    if endpoint:
        opts["AWS_ENDPOINT_URL"] = endpoint
        if endpoint.startswith("http://"):
            opts["AWS_ALLOW_HTTP"] = "true"

    access_key = os.getenv("AWS_ACCESS_KEY_ID", "").strip()
    secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "").strip()
    if access_key and secret_key:
        opts["AWS_ACCESS_KEY_ID"] = access_key
        opts["AWS_SECRET_ACCESS_KEY"] = secret_key

    session_token = os.getenv("AWS_SESSION_TOKEN", "").strip()
    if session_token:
        opts["AWS_SESSION_TOKEN"] = session_token

    return opts


@st.cache_data(ttl=CACHE_TTL)
def get_seasons() -> List[str]:
    """
    Lists the available seasons using only the Delta transaction log.
    """
    table = DeltaTable(GOLD_PATH, storage_options=get_storage_options(GOLD_PATH))
    actions = pl.DataFrame(table.get_add_actions(flatten=True))
    seasons_col = actions["partition.season"].drop_nulls().cast(pl.Utf8).unique()
    return seasons_col.sort(descending=True).to_list()


@st.cache_data(ttl=CACHE_TTL, max_entries=2)
def get_season_data(season: str) -> pl.DataFrame:
    """
    Loads the Gold player-per-game rows of a single season.
    """
    lf = pl.scan_delta(GOLD_PATH, storage_options=get_storage_options(GOLD_PATH))
    df = lf.filter(pl.col("season") == season).collect()
    df = df.with_columns(
        [
            pl.col("game_date").cast(pl.Date),
            pl.col("season").cast(pl.Utf8),
            pl.col("game_id").cast(pl.Utf8).str.strip_chars(),
            pl.col("player_id").cast(pl.Utf8),
        ]
    )
    return fill_metric_nulls(df)


def load_seasons_or_stop() -> List[str]:
    """
    Returns the available seasons, or shows an error and stops the page run.
    """
    try:
        with st.spinner("Reading the Gold lakehouse..."):
            seasons = get_seasons()
    except Exception as exc:  # noqa: BLE001 - surfaced to the user
        st.error(f"Could not read the Gold Delta table: {exc}", icon=":material/error:")
        st.caption(f"Source: `{GOLD_PATH}`")
        st.stop()
    if not seasons:
        st.warning(
            "The Gold table has no seasons yet. Run the pipeline and reload.",
            icon=":material/inbox:",
        )
        st.stop()
    return seasons


def load_season_or_stop(season: str) -> pl.DataFrame:
    """
    Returns one season of Gold rows, or shows an error and stops the page run.
    """
    try:
        with st.spinner(f"Loading season {season}..."):
            df = get_season_data(season)
    except Exception as exc:  # noqa: BLE001 - surfaced to the user
        st.error(f"Could not load season {season}: {exc}", icon=":material/error:")
        st.stop()
    if df.is_empty():
        st.warning(f"No games found for season {season}.", icon=":material/inbox:")
        st.stop()
    return df
