"""
Data Exporter: save_pbp_to_silver.

Saves cleaned PBP data to MinIO (Silver Layer) using Delta Lake.
Applies partitioning by year/month/day/game_id.
"""

import polars as pl

from default_repo.utils.pbp import minio_storage_options, write_silver

if "data_exporter" not in globals():
    from mage_ai.data_preparation.decorators import data_exporter


@data_exporter
def export_to_delta(df: pl.DataFrame, **kwargs) -> None:
    """
    Exports PBP DataFrame to Silver Delta Table.

    Args:
        df (pl.DataFrame): Cleaned PBP data.
    """
    ids_string = write_silver(df, storage_options=minio_storage_options())
    if ids_string is not None:
        print(
            f"✅ PBP Silver organizado por Year/Month/Day para los juegos: {ids_string}"
        )
