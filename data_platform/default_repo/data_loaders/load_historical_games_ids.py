"""
Data Loader: load_historical_games_ids.

Fetches all game IDs for specified historical seasons.
Used to bootstrap the PBP downloader.
"""

from default_repo.utils.connectors.basketball.league.nba import NbaConnector
import polars as pl
import time
from typing import Any, Dict, List

if "data_loader" not in globals():
    from mage_ai.data_preparation.decorators import data_loader


DEFAULT_SEASONS = ["2024-25", "2025-26"]


def _parse_seasons(value: Any) -> List[str]:
    """Accepts a list or a comma-separated string; falls back to the default."""
    if not value:
        return list(DEFAULT_SEASONS)
    if isinstance(value, str):
        value = value.split(",")
    seasons = [str(s).strip() for s in value if str(s).strip()]
    return seasons or list(DEFAULT_SEASONS)


@data_loader
def load_all_ids(*args, **kwargs) -> pl.DataFrame:
    """
    Fetches game IDs for historical seasons.

    Pipeline kwargs:
        seasons: list (or comma-separated string) of season labels such as
            "2024-25". Defaults to DEFAULT_SEASONS.

    Returns:
        pl.DataFrame: DataFrame with unique GAME_IDs.
    """
    connector = NbaConnector()
    seasons = _parse_seasons(kwargs.get("seasons"))
    all_dfs = []

    for season in seasons:
        data = connector.fetch_data(metric_type="season_games", season=season)
        res = data["resultSets"][0]

        df_season = pl.DataFrame(res["rowSet"], schema=res["headers"], orient="row")

        df_clean = df_season.select(
            [pl.col("GAME_ID"), pl.col("GAME_DATE"), pl.lit(season).alias("SEASON")]
        ).unique()

        all_dfs.append(df_clean)
        time.sleep(1)

    return pl.concat(all_dfs).unique(subset=["GAME_ID"], maintain_order=True)
