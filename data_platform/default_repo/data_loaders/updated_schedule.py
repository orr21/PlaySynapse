"""
Data Loader: updated_schedule.

Fetches the NBA league schedule and normalizes it for the data platform.
Handles nested JSON structures and ensures schema consistency.
"""

import polars as pl
import requests
from datetime import datetime
from typing import Any, Dict, List

from default_repo.utils.connectors.basketball.api_core import NBA_HEADERS

if "data_loader" not in globals():
    from mage_ai.data_preparation.decorators import data_loader


@data_loader
def load_and_transform_nba_schedule(*args, **kwargs) -> pl.DataFrame:
    """
    Loads and transforms the NBA schedule from the CDN.

    Returns:
        pl.DataFrame: Flattened and normalized schedule data.
    """

    url = "https://cdn.nba.com/static/json/staticData/scheduleLeagueV2.json"
    try:
        response = requests.get(url, headers=NBA_HEADERS, timeout=15)
        response.raise_for_status()
        data = response.json()
    except Exception as e:
        print(f"❌ Failed to fetch schedule: {e}")
        return pl.DataFrame()

    # Flatten leagueSchedule.gameDates[].games[] in Python (str.json_decode needs
    # an explicit dtype in Polars 2.x); nested objects (teams...) stay structs.
    records = [
        {**{k: v for k, v in game_date.items() if k != "games"}, **game}
        for game_date in data.get("leagueSchedule", {}).get("gameDates", [])
        for game in game_date.get("games", [])
    ]
    if not records:
        print("⚠️ Schedule response contained no games.")
        return pl.DataFrame()

    df = pl.DataFrame(records, infer_schema_length=None)

    df.columns = [c.lower() for c in df.columns]

    cols_to_cast = []
    for col_name, dtype in df.schema.items():
        if "Null" in str(dtype):
            cols_to_cast.append(pl.col(col_name).cast(pl.Utf8))

    if cols_to_cast:
        df = df.with_columns(cols_to_cast)

    df = df.with_columns(pl.lit(datetime.now()).alias("ingested_at"))

    print(f"✅ Processed {df.height} games from schedule.")
    return df
