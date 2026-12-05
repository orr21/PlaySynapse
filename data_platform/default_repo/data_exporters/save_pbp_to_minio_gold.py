"""
Data Exporter: save_pbp_to_minio_gold.

Writes PBP data into the Gold Layer (Delta Lake) with idempotency.
Replaces existing records of the incoming games atomically (replaceWhere).
"""

import polars as pl

from default_repo.utils.pbp import minio_storage_options, write_gold

if "data_exporter" not in globals():
    from mage_ai.data_preparation.decorators import data_exporter


@data_exporter
def export_to_delta(df: pl.DataFrame, **kwargs) -> None:
    """
    Exports data to Gold Layer (Delta Lake).

    Single atomic commit (replaceWhere): rows matching the incoming game_ids are
    replaced by the new data. If the write fails, the table is left untouched.
    Also works on the first run, when the table does not exist yet.

    Args:
        df (pl.DataFrame): PBP data to export.
    """
    ids_list_str = write_gold(df, storage_options=minio_storage_options())
    if ids_list_str is not None:
        print(f"✅ PBP Gold updated (atomic replaceWhere) for games: {ids_list_str}")
