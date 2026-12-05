"""
Transformer: dashboard_pbp_gold.

Aggregates Play-by-Play Silver data into player stats for the Gold Dashboard
(points, rebounds, assists, shooting efficiency, opponent). Thin wrapper over
default_repo.utils.pbp.aggregate_gold.
"""

import polars as pl

from default_repo.utils.pbp import aggregate_gold, fetch_player_names

if "transformer" not in globals():
    from mage_ai.data_preparation.decorators import transformer

if "test" not in globals():
    from mage_ai.data_preparation.decorators import test


@transformer
def transform_pbp_to_dashboard_schema(
    pbp_df: pl.DataFrame, *args, **kwargs
) -> pl.DataFrame:
    """
    Aggregates PBP data into Gold Dashboard stats.

    Args:
        pbp_df (pl.DataFrame): Input Play-by-Play (Silver) data.

    Returns:
        pl.DataFrame: Aggregated player statistics with calculated metrics
        (full player names when stats.nba.com is reachable).
    """
    # Names are fetched once per run; None -> Gold falls back to the PBP names.
    player_names = fetch_player_names() if pbp_df.height > 0 else None
    return aggregate_gold(pbp_df, player_names)


@test
def test_output(output, *args) -> None:
    """
    Template code for testing the output of the block.
    """
    from default_repo.utils.schemas import (
        validate_schema,
        DASHBOARD_GOLD_SCHEMA,
        DASHBOARD_GOLD_OUTPUT_CRITICAL,
    )

    assert output is not None, "The output is undefined"

    validate_schema(output, DASHBOARD_GOLD_SCHEMA, DASHBOARD_GOLD_OUTPUT_CRITICAL)
