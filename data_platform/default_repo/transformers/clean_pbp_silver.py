"""
Transformer: clean_pbp_silver.

Transforms raw Play-by-Play data (one row per game with the raw JSON) into the
Silver layer format. Thin wrapper over default_repo.utils.pbp.parse_pbp_games,
which parses one game at a time and conforms the output to PBP_SILVER_SCHEMA.
"""

import polars as pl

from default_repo.utils.pbp import parse_pbp_games

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test


@transformer
def transform_pbp_batch_optimized(
    df_bronze: pl.DataFrame, *args, **kwargs
) -> pl.DataFrame:
    """
    Transforms raw PBP data into the normalized Silver frame.

    Args:
        df_bronze (pl.DataFrame): Input DataFrame with raw JSON content
            (columns game_id, season, raw_content).

    Returns:
        pl.DataFrame: Flattened PBP data conforming to PBP_SILVER_SCHEMA.
    """
    errors = {}
    df_final = parse_pbp_games(df_bronze.iter_rows(named=True), errors=errors)

    for gid, msg in errors.items():
        print(f"⚠️ Partido {gid} omitido: {msg}")
    print(f"✅ Hecho. {df_final.height} filas generadas. Columnas: {df_final.columns}")
    return df_final


@test
def test_output(output, *args) -> None:
    """
    Template code for testing the output of the block.
    """
    from default_repo.utils.schemas import (
        validate_schema,
        PBP_SILVER_SCHEMA,
        PBP_SILVER_CRITICAL,
    )

    assert output is not None, "The output is undefined"

    validate_schema(output, PBP_SILVER_SCHEMA, PBP_SILVER_CRITICAL)
