"""
Airflow DAG: nba_pbp_daily (MWAA-compatible).

Fetches the NBA league schedule, identifies completed games from the last 3 days,
downloads play-by-play JSON, archives raw payloads to S3 Bronze, and updates
the Silver and Gold Delta Lake tables on S3.
"""

from datetime import date, datetime, timedelta
import time
from typing import Any, Dict, List

import polars as pl
import requests
from airflow.decorators import dag, task

from playsynapse.aws import s3_storage_options
from playsynapse.connectors.basketball.api_core import NBA_HEADERS
from playsynapse.pbp import (
    aggregate_gold,
    current_season_label,
    fetch_player_names,
    make_s3_client,
    parse_pbp_game,
    put_bronze,
    write_gold,
    write_silver,
)

SCHEDULE_URL = "https://cdn.nba.com/static/json/staticData/scheduleLeagueV2.json"
PBP_URL_TEMPLATE = "https://cdn.nba.com/static/json/liveData/playbyplay/playbyplay_{gid}.json"


@dag(
    dag_id="nba_pbp_daily",
    description="Daily NBA Play-by-Play Medallion pipeline (Bronze -> Silver -> Gold on S3)",
    schedule="0 9 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["nba", "pbp", "daily"],
)
def nba_pbp_daily():
    @task
    def discover_recent_games() -> List[Dict[str, str]]:
        """Fetches the NBA schedule and returns completed games from the last 3 days."""
        res = requests.get(SCHEDULE_URL, headers=NBA_HEADERS, timeout=15)
        res.raise_for_status()
        data = res.json()

        today = date.today()
        target_dates = {today - timedelta(days=i) for i in range(1, 4)}
        season = current_season_label(today)

        seen = set()
        games: List[Dict[str, str]] = []
        for game_date_entry in data.get("leagueSchedule", {}).get("gameDates", []):
            for game in game_date_entry.get("games", []):
                if game.get("gameStatus") != 3:
                    continue
                raw_date = game.get("gameDateEst") or game_date_entry.get("gameDate", "")
                parsed_date = None
                for fmt in ("%m/%d/%Y %H:%M:%S", "%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%d"):
                    try:
                        parsed_date = datetime.strptime(str(raw_date)[:19], fmt).date()
                        break
                    except ValueError:
                        continue
                if parsed_date not in target_dates:
                    continue
                gid = str(game.get("gameId", "")).strip()
                if gid and gid not in seen:
                    seen.add(gid)
                    games.append({"game_id": gid, "season": season})

        print(f"Found {len(games)} completed games in {sorted(str(d) for d in target_dates)}")
        return games

    @task
    def process_games_medallion(games: List[Dict[str, str]]) -> Dict[str, Any]:
        """Downloads PBP JSON and writes Bronze S3, Silver Delta, and Gold Delta."""
        if not games:
            print("No completed games in lookback window; skipping.")
            return {"processed": 0, "failed": 0}

        s3_client = make_s3_client()
        storage_options = s3_storage_options()
        player_names = fetch_player_names()
        ingested_at = datetime.now()

        frames: List[pl.DataFrame] = []
        failed = 0
        for game in games:
            gid = game["game_id"]
            season = game["season"]
            try:
                res = requests.get(
                    PBP_URL_TEMPLATE.format(gid=gid),
                    headers=NBA_HEADERS,
                    timeout=15,
                )
                if res.status_code != 200:
                    print(f"Skipping {gid}: HTTP {res.status_code}")
                    failed += 1
                    continue
                raw_text = res.text
                put_bronze(s3_client, gid, ingested_at, raw_text)
                frame = parse_pbp_game(gid, season, raw_text)
                if frame is not None:
                    frames.append(frame)
                time.sleep(0.5)
            except Exception as exc:
                print(f"Error processing {gid}: {exc}")
                failed += 1

        if not frames:
            return {"processed": 0, "failed": failed}

        silver_df = pl.concat(frames)
        write_silver(silver_df, storage_options=storage_options)
        gold_df = aggregate_gold(silver_df, player_names=player_names)
        write_gold(gold_df, storage_options=storage_options)
        return {"processed": len(frames), "failed": failed}

    recent = discover_recent_games()
    process_games_medallion(recent)


nba_pbp_daily()
