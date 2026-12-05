"""
Transformer: clean_players_silver.

This block transforms raw Bronze Player data into the Silver layer schema (SCD Type 2).
It explodes the JSON structure, maps headers to columns, and ensures schema compliance.
"""

import polars as pl
from datetime import datetime
from typing import Any, Dict, List
from default_repo.utils.result_sets import result_set_frame
from default_repo.utils.schemas import PLAYERS_SILVER_SCHEMA, PLAYERS_SILVER_CRITICAL

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer

if "test" not in globals():
    from mage_ai.data_preparation.decorators import test


@transformer
def transform_to_weekly_scd2(df_bronze: pl.DataFrame, *args, **kwargs) -> pl.DataFrame:
    """
    Transforms Bronze Player data to Silver SCD2 format.

    Args:
        df_bronze (pl.DataFrame): Input DataFrame from Bronze layer.

    Returns:
        pl.DataFrame: Transformed DataFrame ready for Silver layer.
    """

    df_final = result_set_frame(df_bronze, passthrough=["season"])

    df_final = df_final.with_columns(
        pl.lit(datetime.now().date()).alias("ingested_date")
    )

    for col_name, dtype in PLAYERS_SILVER_SCHEMA.items():
        if col_name not in df_final.columns:
            df_final = df_final.with_columns(pl.lit(None, dtype=dtype).alias(col_name))

    final_cols = []
    for col_name, dtype in PLAYERS_SILVER_SCHEMA.items():
        final_cols.append(pl.col(col_name).cast(dtype, strict=False))

    return df_final.select(final_cols).unique()


@test
def test_output(output, *args) -> None:
    """
    Template code for testing the output of the block.
    """
    from default_repo.utils.schemas import validate_schema

    assert output is not None, "The output is undefined"

    validate_schema(output, PLAYERS_SILVER_SCHEMA, PLAYERS_SILVER_CRITICAL)
