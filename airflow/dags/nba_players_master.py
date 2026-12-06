"""
Airflow DAG: nba_players_master (MWAA-compatible).

Weekly ingestion of current-season NBA player profiles:
    NBA Stats API -> Bronze S3 JSON -> Silver Delta Lake (partitioned by season).
"""

from datetime import datetime
import json
from typing import Any, Dict

import polars as pl
from airflow.decorators import dag, task

from playsynapse.aws import bronze_bucket, s3_storage_options, silver_uri
from playsynapse.connectors.basketball.league.nba import NbaConnector
from playsynapse.pbp import current_season_label, make_s3_client
from playsynapse.result_sets import result_set_frame
from playsynapse.schemas import (
    PLAYERS_SILVER_CRITICAL,
    PLAYERS_SILVER_SCHEMA,
    validate_schema,
)


@dag(
    dag_id="nba_players_master",
    description="Weekly NBA Players dimension pipeline (Bronze S3 -> Silver Delta)",
    schedule="0 6 * * 1",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["nba", "players"],
)
def nba_players_master():
    @task
    def extract_to_bronze() -> Dict[str, str]:
        now = datetime.now()
        season = current_season_label(now.date())
        connector = NbaConnector()
        payload = connector.fetch_data(
            metric_type="season_players", season=season, perMode="Totals"
        )

        key = f"nba/players/ingested_at={now.strftime('%Y-%m-%d')}/{season}.json"
        s3_client = make_s3_client()
        s3_client.put_object(
            Bucket=bronze_bucket(),
            Key=key,
            Body=json.dumps(payload),
            ContentType="application/json",
        )
        print(f"Uploaded Bronze players JSON to s3://{bronze_bucket()}/{key}")
        return {"season": season, "s3_key": key}

    @task
    def transform_to_silver(meta: Dict[str, str]) -> int:
        s3_client = make_s3_client()
        obj = s3_client.get_object(Bucket=bronze_bucket(), Key=meta["s3_key"])
        raw_content = obj["Body"].read().decode("utf-8")

        df_bronze = pl.DataFrame(
            [{"season": meta["season"], "raw_content": raw_content}]
        )
        df_final = result_set_frame(df_bronze, passthrough=["season"])
        if df_final.height == 0:
            return 0

        df_final = df_final.with_columns(
            pl.lit(datetime.now().date()).alias("ingested_date")
        )
        for col_name, dtype in PLAYERS_SILVER_SCHEMA.items():
            if col_name not in df_final.columns:
                df_final = df_final.with_columns(pl.lit(None, dtype=dtype).alias(col_name))

        df_final = df_final.select(
            [pl.col(c).cast(dt, strict=False) for c, dt in PLAYERS_SILVER_SCHEMA.items()]
        ).unique()

        validate_schema(df_final, PLAYERS_SILVER_SCHEMA, PLAYERS_SILVER_CRITICAL)

        seasons = df_final.select("season").unique().to_series().to_list()
        predicate = " OR ".join([f"season = '{s}'" for s in seasons])
        df_final.write_delta(
            silver_uri("nba/players/"),
            mode="overwrite",
            storage_options=s3_storage_options(),
            delta_write_options={
                "partition_by": ["season"],
                "predicate": predicate,
                "schema_mode": "overwrite",
            },
        )
        print(f"Updated Silver Players ({df_final.height} rows) for {predicate}")
        return df_final.height

    bronze_meta = extract_to_bronze()
    transform_to_silver(bronze_meta)


nba_players_master()
