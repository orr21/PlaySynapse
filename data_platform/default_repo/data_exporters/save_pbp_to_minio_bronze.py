"""
Data Exporter: save_pbp_to_minio_bronze.

Saves raw Play-by-Play data to S3 storage (Bronze Layer).
Uses dynamic partitioning based on game date and ID.
"""

import polars as pl

from default_repo.utils.pbp import make_s3_client, put_bronze

if "data_exporter" not in globals():
    from mage_ai.data_preparation.decorators import data_exporter


@data_exporter
def export_to_bronze(df: pl.DataFrame, **kwargs) -> None:
    """
    Exports PBP DataFrame to the Bronze bucket.

    Args:
        df (pl.DataFrame): Data containing raw JSON content.
    """
    if df.height == 0:
        print("⚠️ No hay datos para exportar a Bronze.")
        return

    s3_client = make_s3_client()

    if isinstance(df["ingested_at"][0], str):
        df = df.with_columns(pl.col("ingested_at").str.to_datetime())

    for row in df.to_dicts():
        key = put_bronze(s3_client, row["game_id"], row["ingested_at"], row["raw_content"])
        print(key)

    print(f"✅ {df.height} partidos guardados en Bronze con rutas dinámicas.")
