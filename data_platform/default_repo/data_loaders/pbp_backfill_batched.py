"""
Data Loader: pbp_backfill_batched.

Historical PBP backfill with constant memory. For each batch of games
(BATCH_SIZE, default 50) it:

    download (concurrent) -> Bronze (raw JSON) -> parse to Silver -> write Silver
    -> aggregate Gold (per game, so batch-local aggregation is exact) -> write Gold
    -> drop references (del + gc.collect())

Nothing but a small manifest DataFrame leaves the block, so Mage never has to
persist or reload the (huge) raw / silver data. Failed games are recorded in
the manifest and never abort the run.

Pipeline / block variables (all optional, read from kwargs):
    batch_size     (int, 50)    games per batch
    max_workers    (int, 8)     concurrent downloads
    skip_existing  (bool, True) skip game_ids already present in Gold (resume)
    batch_timeout  (int, 300)   max seconds to wait for one batch of downloads
"""

import gc
import time
from concurrent.futures import ThreadPoolExecutor, wait
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

import polars as pl
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from default_repo.utils.connectors.basketball.api_core import NBA_HEADERS
from default_repo.utils.pbp import (
    GOLD_URI,
    SILVER_URI,
    aggregate_gold,
    existing_gold_game_ids,
    fetch_player_names,
    make_s3_client,
    minio_storage_options,
    parse_pbp_game,
    put_bronze,
    write_gold,
    write_silver,
)

if "data_loader" not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if "test" not in globals():
    from mage_ai.data_preparation.decorators import test

CDN_URL = "https://cdn.nba.com/static/json/liveData/playbyplay/playbyplay_{gid}.json"
REQUEST_TIMEOUT = (3, 10)  # (connect, read) seconds, per request

MANIFEST_SCHEMA = {
    "game_id": pl.Utf8,
    "season": pl.Utf8,
    "status": pl.Utf8,
    "n_actions": pl.Int64,
    "error": pl.Utf8,
}


# --------------------------------------------------------------------------
# Config helpers
# --------------------------------------------------------------------------
def _as_bool(value: Any, default: bool) -> bool:
    if value is None:
        return default
    if isinstance(value, str):
        return value.strip().lower() in ("1", "true", "yes", "y")
    return bool(value)


def _as_int(value: Any, default: int, minimum: int = 1) -> int:
    try:
        return max(minimum, int(value))
    except (TypeError, ValueError):
        return default


# --------------------------------------------------------------------------
# Download
# --------------------------------------------------------------------------
def build_session(max_workers: int) -> requests.Session:
    """One shared Session: connection reuse, retries, pool sized to the workers."""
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
    """
    Download one game's raw JSON text.

    Returns (raw_text, None) on success or (None, error_message) on failure.
    Never raises; the request itself carries connect/read timeouts.
    """
    try:
        response = session.get(CDN_URL.format(gid=gid), timeout=REQUEST_TIMEOUT)
        if response.status_code != 200:
            return None, f"HTTP {response.status_code}"
        text = response.text
        if not text.lstrip().startswith("{"):
            return None, "non-JSON body"
        return text, None
    except Exception as exc:  # noqa: BLE001 - a failed game must not abort the run
        return None, f"{type(exc).__name__}: {exc}"


def download_batch(
    session: requests.Session,
    game_ids: List[str],
    max_workers: int,
    batch_timeout: float,
) -> Dict[str, Tuple[Optional[str], Optional[str]]]:
    """
    Download a batch concurrently and return {game_id: (raw, error)}.

    Uses concurrent.futures.wait (which never raises on timeout, unlike
    as_completed, whose TimeoutError differs from the builtin on Python < 3.11)
    and a per-batch executor shut down with wait=False, so a hung worker can
    never block the run: pending futures are cancelled and running ones die on
    their own request timeouts.
    """
    results: Dict[str, Tuple[Optional[str], Optional[str]]] = {}
    executor = ThreadPoolExecutor(max_workers=max_workers)
    try:
        futures = {executor.submit(_fetch_game, session, gid): gid for gid in game_ids}
        done, not_done = wait(futures, timeout=batch_timeout)
        for fut in done:
            gid = futures[fut]
            try:
                results[gid] = fut.result()
            except Exception as exc:  # noqa: BLE001
                results[gid] = (None, f"{type(exc).__name__}: {exc}")
        for fut in not_done:
            fut.cancel()
            results[futures[fut]] = (None, f"download timeout (> {batch_timeout}s)")
    finally:
        executor.shutdown(wait=False, cancel_futures=True)
    return results


# --------------------------------------------------------------------------
# Batch processing
# --------------------------------------------------------------------------
def _process_batch(
    games: List[Dict[str, Any]],
    session: requests.Session,
    s3_client: Any,
    storage_options: Dict[str, str],
    cfg: Dict[str, Any],
) -> List[Dict[str, Any]]:
    """Run one batch end to end; returns the manifest rows (one per game)."""
    manifest: Dict[str, Dict[str, Any]] = {
        str(g["GAME_ID"]): {
            "game_id": str(g["GAME_ID"]),
            "season": g.get("SEASON"),
            "status": "download_failed",
            "n_actions": None,
            "error": None,
        }
        for g in games
    }

    def fail(gid: str, status: str, error: str) -> None:
        manifest[gid].update(status=status, error=error[:500])

    downloads = download_batch(
        session, list(manifest), cfg["max_workers"], cfg["batch_timeout"]
    )

    # Bronze + parse (one game at a time: transient footprint = one game).
    ingested_at = datetime.now()
    frames: List[pl.DataFrame] = []
    for gid, (raw, error) in downloads.items():
        if raw is None:
            fail(gid, "download_failed", error or "unknown")
            continue
        try:
            put_bronze(s3_client, gid, ingested_at, raw)
        except Exception as exc:  # noqa: BLE001
            fail(gid, "write_failed", f"bronze: {type(exc).__name__}: {exc}")
            continue
        try:
            frame = parse_pbp_game(gid, manifest[gid]["season"], raw)
        except Exception as exc:  # noqa: BLE001
            fail(gid, "parse_failed", f"{type(exc).__name__}: {exc}")
            continue
        if frame is None:
            fail(gid, "parse_failed", "no actions")
            continue
        n_null_ts = frame["action_timestamp"].null_count()
        if n_null_ts == frame.height:
            # Every timestamp failed to parse: writing it would land the game
            # in __HIVE_DEFAULT_PARTITION__ with a null game_date. Fail loudly.
            sample = frame["timeactual"].drop_nulls().head(1).to_list()
            fail(
                gid,
                "parse_failed",
                f"action_timestamp is null for all {frame.height} rows "
                f"(timeActual sample: {sample})",
            )
            continue
        manifest[gid]["n_actions"] = frame.height
        manifest[gid]["status"] = "ok"
        manifest[gid]["error"] = None
        frames.append(frame)
    del downloads
    raw = error = None

    ok_ids = [g for g, m in manifest.items() if m["status"] == "ok"]
    if frames:
        silver = pl.concat(frames)
        del frames
        try:
            write_silver(silver, storage_options, cfg["silver_uri"])
        except Exception as exc:  # noqa: BLE001
            for gid in ok_ids:
                fail(gid, "write_failed", f"silver: {type(exc).__name__}: {exc}")
            ok_ids = []
        else:
            try:
                gold = aggregate_gold(silver, cfg.get("player_names"))
            except Exception as exc:  # noqa: BLE001
                for gid in ok_ids:
                    fail(gid, "parse_failed", f"gold aggregate: {type(exc).__name__}: {exc}")
            else:
                try:
                    write_gold(gold, storage_options, cfg["gold_uri"])
                except Exception as exc:  # noqa: BLE001
                    for gid in ok_ids:
                        fail(gid, "write_failed", f"gold: {type(exc).__name__}: {exc}")
                del gold
        del silver

    return list(manifest.values())


@data_loader
def backfill_pbp_batched(df_games: pl.DataFrame, *args, **kwargs) -> pl.DataFrame:
    """
    Backfills Bronze/Silver/Gold PBP in constant-memory batches.

    Args:
        df_games (pl.DataFrame): Games to backfill (GAME_ID, SEASON, ...).

    Returns:
        pl.DataFrame: Manifest (game_id, season, status, n_actions, error).
    """
    cfg = {
        "batch_size": _as_int(kwargs.get("batch_size"), 50),
        "max_workers": _as_int(kwargs.get("max_workers"), 8),
        "batch_timeout": _as_int(kwargs.get("batch_timeout"), 300),
        "skip_existing": _as_bool(kwargs.get("skip_existing"), True),
        "silver_uri": kwargs.get("silver_uri") or SILVER_URI,
        "gold_uri": kwargs.get("gold_uri") or GOLD_URI,
    }

    games = df_games.select(
        [
            pl.col("GAME_ID").cast(pl.Utf8),
            (
                pl.col("SEASON").cast(pl.Utf8)
                if "SEASON" in df_games.columns
                else pl.lit(None, dtype=pl.Utf8).alias("SEASON")
            ),
        ]
    ).to_dicts()
    total = len(games)

    storage_options = minio_storage_options()
    manifest: List[Dict[str, Any]] = []

    if cfg["skip_existing"] and total:
        try:
            existing = existing_gold_game_ids(storage_options, cfg["gold_uri"])
        except Exception as exc:  # noqa: BLE001 - resume is an optimisation only
            print(f"⚠️ No se pudo leer Gold para skip_existing ({exc}); se procesa todo.")
            existing = set()
        pending = []
        for g in games:
            if g["GAME_ID"] in existing:
                manifest.append(
                    {
                        "game_id": g["GAME_ID"],
                        "season": g["SEASON"],
                        "status": "skipped_existing",
                        "n_actions": None,
                        "error": None,
                    }
                )
            else:
                pending.append(g)
        print(f"⏭️ {len(games) - len(pending)}/{total} partidos ya en Gold; se omiten.")
        games = pending

    print(
        f"🏀 Backfill: {len(games)} partidos en lotes de {cfg['batch_size']} "
        f"({cfg['max_workers']} hilos)."
    )

    # Player-name dimension: fetched once per run; None means Gold falls back
    # to the PBP names (never fails the run).
    cfg["player_names"] = fetch_player_names() if games else None

    session = build_session(cfg["max_workers"])
    s3_client = make_s3_client()
    started = time.time()
    try:
        for i in range(0, len(games), cfg["batch_size"]):
            batch = games[i : i + cfg["batch_size"]]
            rows = _process_batch(batch, session, s3_client, storage_options, cfg)
            manifest.extend(rows)
            n_ok = sum(r["status"] == "ok" for r in rows)
            print(
                f"📦 Lote {i // cfg['batch_size'] + 1}: {n_ok}/{len(batch)} ok "
                f"({min(i + len(batch), len(games))}/{len(games)}, "
                f"{time.time() - started:.0f}s)"
            )
            del batch, rows
            gc.collect()
    finally:
        session.close()

    result = pl.DataFrame(manifest, schema=MANIFEST_SCHEMA)
    counts = result.group_by("status").len().sort("status")
    print(f"✅ Backfill terminado. Resumen: {dict(counts.iter_rows())}")
    return result


@test
def test_output(output, *args) -> None:
    """Manifest must be a small frame with the documented columns."""
    assert output is not None, "The output is undefined"
    assert output.columns == list(MANIFEST_SCHEMA), f"Unexpected columns: {output.columns}"
