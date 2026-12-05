"""
Data Exporter: save_players_to_minio_bronze.

Saves raw Player data to S3 storage (Bronze Layer).
Partitions by ingestion date.
"""

import json
import polars as pl
from datetime import datetime
from typing import Any, Dict, List

from default_repo.utils.pbp import make_s3_client

if "data_exporter" not in globals():
    from mage_ai.data_preparation.decorators import data_exporter


@data_exporter
def export_to_bronze(df: pl.DataFrame, **kwargs) -> None:
    """
    Exports Player DataFrame to the Bronze bucket.

    Args:
        df (pl.DataFrame): Raw player data.
    """
    s3_client = make_s3_client()

    records = df.to_dicts()

    for record in records:

        season = record["season"]
        ingested_at = record["ingested_at"]

        if isinstance(ingested_at, str):
            ingested_at = datetime.fromisoformat(ingested_at)

        raw_json = json.loads(record["raw_content"])

        partition_path = f"ingested_at={ingested_at.strftime('%Y-%m-%d')}"

        file_name = f"{season}.json"

        object_key = f"nba/players/{partition_path}/{file_name}"

        s3_client.put_object(
            Bucket="bronze",
            Key=object_key,
            Body=json.dumps(raw_json),
            ContentType="application/json",
        )

        print(f"✅ Archivo guardado: {object_key}")
