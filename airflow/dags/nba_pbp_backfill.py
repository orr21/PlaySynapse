"""
Airflow DAG: nba_pbp_backfill (MWAA-compatible).

Constant-memory batched historical play-by-play backfill:
    download (concurrent) -> Bronze (S3 JSON) -> Silver (Delta) -> Gold (Delta)

Designed to be triggered manually with optional DAG run configuration / params.
"""

import gc
import time
from concurrent.futures import ThreadPoolExecutor, wait
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

import polars as pl
import requests
from airflow.decorators import dag, task
from airflow.models.param import Param
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from playsynapse.aws import s3_storage_options
from playsynapse.connectors.basketball.api_core import NBA_HEADERS
from playsynapse.connectors.basketball.league.nba import NbaConnector
from playsynapse.pbp import (
    aggregate_gold,
    existing_gold_game_ids,
    fetch_player_names,
    make_s3_client,
    parse_pbp_game,
    put_bronze,
    write_gold,
    write_silver,
)

CDN_URL = "https://cdn.nba.com/static/json/liveData/playbyplay/playbyplay_{gid}.json"
REQUEST_TIMEOUT = (3, 10)
DEFAULT_SEASONS = ["2024-25", "2025-26"]


def _build_session(max_workers: int) -> requests.Session:
    retry = Retry(
        total=3,
        backoff_factor=1,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    adapter = HTTPAdapter(
        max_retries=retry, pool_connections=max_workers, pool_maxsize=max_workers
    )
    session = requests.Session()
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update(NBA_HEADERS)
    return session


def _fetch_game(session: requests.Session, gid: str) -> Tuple[Optional[str], Optional[str]]:
    try:
        response = session.get(CDN_URL.format(gid=gid), timeout=REQUEST_TIMEOUT)
        if response.status_code != 200:
            return None, f"HTTP {response.status_code}"
        text = response.text
        if not text.lstrip().startswith("{"):
            return None, "non-JSON body"
        return text, None
    except Exception as exc:
        return None, f"{type(exc).__name__}: {exc}"


def _download_batch(
    session: requests.Session,
    game_ids: List[str],
    max_workers: int,
    batch_timeout: float,
) -> Dict[str, Tuple[Optional[str], Optional[str]]]:
    results: Dict[str, Tuple[Optional[str], Optional[str]]] = {}
    executor = ThreadPoolExecutor(max_workers=max_workers)
    try:
        futures = {executor.submit(_fetch_game, session, gid): gid for gid in game_ids}
        done, not_done = wait(futures, timeout=batch_timeout)
        for fut in done:
            gid = futures[fut]
            try:
                results[gid] = fut.result()
            except Exception as exc:
                results[gid] = (None, f"{type(exc).__name__}: {exc}")
        for fut in not_done:
            fut.cancel()
            results[futures[fut]] = (None, f"download timeout (> {batch_timeout}s)")
    finally:
        executor.shutdown(wait=False, cancel_futures=True)
    return results


def _process_batch(
    games: List[Dict[str, Any]],
    session: requests.Session,
    s3_client: Any,
    storage_options: Dict[str, str],
    max_workers: int,
    batch_timeout: int,
    player_names: Optional[pl.DataFrame],
) -> Dict[str, int]:
    downloads = _download_batch(
        session, [g["game_id"] for g in games], max_workers, batch_timeout
    )
    season_by_gid = {g["game_id"]: g["season"] for g in games}
    ingested_at = datetime.now()
    frames: List[pl.DataFrame] = []
    counts = {"ok": 0, "failed": 0}

    for gid, (raw, error) in downloads.items():
        if raw is None:
            print(f"Download failed for {gid}: {error}")
            counts["failed"] += 1
            continue
        try:
            put_bronze(s3_client, gid, ingested_at, raw)
            frame = parse_pbp_game(gid, season_by_gid[gid], raw)
            if frame is None or frame["action_timestamp"].null_count() == frame.height:
                counts["failed"] += 1
                continue
            frames.append(frame)
            counts["ok"] += 1
        except Exception as exc:
            print(f"Batch error for {gid}: {exc}")
            counts["failed"] += 1

    del downloads
    if frames:
        silver = pl.concat(frames)
        del frames
        write_silver(silver, storage_options=storage_options)
        gold = aggregate_gold(silver, player_names=player_names)
        write_gold(gold, storage_options=storage_options)
        del silver, gold

    return counts


@dag(
    dag_id="nba_pbp_backfill",
    description="Batched historical NBA Play-by-Play backfill to S3 Delta Lake",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["nba", "pbp", "backfill"],
    params={
        "seasons": Param(DEFAULT_SEASONS, type="array"),
        "batch_size": Param(50, type="integer", minimum=1),
        "max_workers": Param(8, type="integer", minimum=1),
        "skip_existing": Param(True, type="boolean"),
        "batch_timeout": Param(300, type="integer", minimum=10),
    },
)
def nba_pbp_backfill():
    @task
    def list_target_games(**context) -> List[Dict[str, str]]:
        params = context["params"]
        seasons = params.get("seasons") or DEFAULT_SEASONS
        skip_existing = bool(params.get("skip_existing", True))

        connector = NbaConnector()
        seen = set()
        games: List[Dict[str, str]] = []
        for season in seasons:
            data = connector.fetch_data(metric_type="season_games", season=str(season))
            res = data["resultSets"][0]
            headers = list(res["headers"])
            gid_idx = headers.index("GAME_ID")
            for row in res["rowSet"]:
                gid = str(row[gid_idx])
                if gid not in seen:
                    seen.add(gid)
                    games.append({"game_id": gid, "season": str(season)})
            time.sleep(1)

        if skip_existing and games:
            try:
                existing = existing_gold_game_ids(storage_options=s3_storage_options())
                games = [g for g in games if g["game_id"] not in existing]
            except Exception as exc:
                print(f"Could not inspect existing Gold table ({exc}); backfilling all.")

        print(f"Games queued for backfill: {len(games)}")
        return games

    @task
    def run_batched_backfill(games: List[Dict[str, str]], **context) -> Dict[str, int]:
        if not games:
            return {"ok": 0, "failed": 0}

        params = context["params"]
        batch_size = max(1, int(params.get("batch_size", 50)))
        max_workers = max(1, int(params.get("max_workers", 8)))
        batch_timeout = max(10, int(params.get("batch_timeout", 300)))

        storage_options = s3_storage_options()
        player_names = fetch_player_names()
        session = _build_session(max_workers)
        s3_client = make_s3_client()

        totals = {"ok": 0, "failed": 0}
        try:
            for i in range(0, len(games), batch_size):
                batch = games[i : i + batch_size]
                counts = _process_batch(
                    batch,
                    session=session,
                    s3_client=s3_client,
                    storage_options=storage_options,
                    max_workers=max_workers,
                    batch_timeout=batch_timeout,
                    player_names=player_names,
                )
                totals["ok"] += counts["ok"]
                totals["failed"] += counts["failed"]
                gc.collect()
        finally:
            session.close()

        print(f"Backfill complete: {totals}")
        return totals

    target_games = list_target_games()
    run_batched_backfill(target_games)


nba_pbp_backfill()
