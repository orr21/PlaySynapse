"""
Data Exporter: save_players_to_minio_silver.

Saves cleaned Player data to S3 storage (Silver Layer) using Delta Lake.
Partitions by season and replaces only the seasons present in the input.
"""

import polars as pl

from default_repo.utils.pbp import s3_storage_options

if "data_exporter" not in globals():
    from mage_ai.data_preparation.decorators import data_exporter


@data_exporter
def export_players_to_delta_silver(df, **kwargs):
    if df.height == 0:
        return

    if "season" not in df.columns:
        raise ValueError("La columna 'season' es necesaria para el particionamiento.")

    seasons = df.select("season").unique().to_series().to_list()

    predicate = " OR ".join([f"season = '{s}'" for s in seasons])

    storage_options = s3_storage_options()

    delta_write_options = {
        "partition_by": ["season"],
        "predicate": predicate,
        "schema_mode": "overwrite",
    }

    try:
        df.write_delta(
            "s3://silver/nba/players/",
            mode="overwrite",
            storage_options=storage_options,
            delta_write_options=delta_write_options,
        )
        print(f"✅ Silver Players actualizado por Season. Predicado: {predicate}")
    except Exception as e:
        if "partition" in str(e).lower():
            print(
                "⚠️ Error de partición. Si antes particionabas por year/month, debes borrar s3://silver/nba/players/ en el almacenamiento S3 para cambiar el esquema a 'season'."
            )
        raise e
