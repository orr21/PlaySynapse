"""Data access to the Gold layer (per-player-per-game stats)."""

import logging
import threading
import time
from collections import OrderedDict
from contextlib import contextmanager
from typing import Any, Callable, Dict, Iterator, List, Optional, Protocol

import polars as pl

from playsynapse.aws import s3_storage_options
from playsynapse.schemas import DASHBOARD_GOLD_SCHEMA

logger = logging.getLogger("playsynapse.api.repository")

METRIC_COLS = [
    "pts", "reb", "ast", "stl", "blk", "tov",
    "fga", "fgm", "3pa", "3pm", "fta", "ftm", "plus_minus",
]  # fmt: skip
STRING_COLS = ["game_id", "player_id", "player_name", "team", "season", "opponent"]


def normalize_gold(df: pl.DataFrame) -> pl.DataFrame:
    """
    Coerces a raw Gold frame to the API's canonical shape: string ids/dimensions,
    a Date `game_date`, and zero-filled integer metrics. Missing columns are added.
    """
    exprs: List[pl.Expr] = []
    for col in STRING_COLS:
        base = pl.col(col).cast(pl.Utf8) if col in df.columns else pl.lit(None, dtype=pl.Utf8)
        if col in ("game_id", "player_id"):
            base = base.str.strip_chars()
        exprs.append(base.alias(col))
    exprs.append(
        (pl.col("game_date").cast(pl.Date) if "game_date" in df.columns else pl.lit(None, pl.Date))
        .alias("game_date")
    )  # fmt: skip
    for col in METRIC_COLS:
        base = pl.col(col).cast(pl.Int64) if col in df.columns else pl.lit(0, dtype=pl.Int64)
        exprs.append(base.fill_null(0).alias(col))
    return df.select(exprs)


def empty_gold() -> pl.DataFrame:
    """An empty frame with the canonical columns."""
    return normalize_gold(pl.DataFrame(schema=DASHBOARD_GOLD_SCHEMA))


class GoldUnavailable(Exception):
    """The Gold table cannot be read (missing table, S3 down, bad credentials...)."""


@contextmanager
def _unavailable() -> Iterator[None]:
    try:
        yield
    except GoldUnavailable:
        raise
    except Exception as exc:
        # Full detail (endpoints, credentials hints) stays in the logs, not in API responses.
        logger.warning("Gold read failed: %s: %s", type(exc).__name__, exc)
        raise GoldUnavailable(type(exc).__name__) from exc


class GoldRepository(Protocol):
    """Read-only access to Gold data. All frames are canonical (see `normalize_gold`)."""

    def check(self) -> None:
        """Raises when the Gold table is not reachable."""

    def seasons(self) -> List[str]:
        """Seasons available, newest first."""

    def season_frame(self, season: str) -> pl.DataFrame:
        """All rows of one season (empty frame when unknown)."""

    def game_frame(self, game_id: str) -> pl.DataFrame:
        """All rows of one game (empty frame when unknown)."""

    def player_frame(self, player_id: str) -> pl.DataFrame:
        """All rows of one player across seasons (empty frame when unknown)."""


class TTLCache:
    """Tiny thread-safe LRU cache with a per-entry time-to-live."""

    def __init__(self, ttl_seconds: float, max_entries: int = 8):
        self._ttl = ttl_seconds
        self._max = max_entries
        self._data: "OrderedDict[Any, tuple[float, Any]]" = OrderedDict()
        self._lock = threading.Lock()

    def get_or_load(self, key: Any, loader: Callable[[], Any]) -> Any:
        now = time.monotonic()
        with self._lock:
            hit = self._data.get(key)
            if hit and now - hit[0] < self._ttl:
                self._data.move_to_end(key)
                return hit[1]
        value = loader()
        with self._lock:
            self._data[key] = (time.monotonic(), value)
            self._data.move_to_end(key)
            while len(self._data) > self._max:
                self._data.popitem(last=False)
        return value

    def clear(self) -> None:
        with self._lock:
            self._data.clear()


class DeltaGoldRepository:
    """Gold repository backed by a Delta table on S3/LocalStack, read with Polars lazy scans."""

    def __init__(
        self,
        path: str,
        storage_options: Optional[Dict[str, str]] = None,
        cache_ttl_seconds: float = 300.0,
    ):
        self.path = path
        self._opts = storage_options if storage_options is not None else s3_storage_options()
        self._seasons_cache = TTLCache(cache_ttl_seconds, max_entries=1)
        self._season_cache = TTLCache(cache_ttl_seconds, max_entries=2)
        self._game_cache = TTLCache(cache_ttl_seconds, max_entries=64)

    def _scan(self) -> pl.LazyFrame:
        return pl.scan_delta(self.path, storage_options=self._opts)

    def check(self) -> None:
        from deltalake import DeltaTable

        with _unavailable():
            DeltaTable(self.path, storage_options=self._opts)

    def seasons(self) -> List[str]:
        return self._seasons_cache.get_or_load("seasons", self._load_seasons)

    def _load_seasons(self) -> List[str]:
        with _unavailable():
            return self._read_seasons()

    def _read_seasons(self) -> List[str]:
        from deltalake import DeltaTable

        table = DeltaTable(self.path, storage_options=self._opts)
        actions = pl.DataFrame(table.get_add_actions(flatten=True))
        if "partition.season" in actions.columns:
            col = actions["partition.season"]
            found = col.drop_nulls().cast(pl.Utf8).unique()
        else:  # unpartitioned table: fall back to a column scan
            found = self._scan().select(pl.col("season").cast(pl.Utf8).unique()).collect()["season"]
        return sorted((s for s in found.to_list() if s), reverse=True)

    def _collect(self, predicate: pl.Expr) -> pl.DataFrame:
        with _unavailable():
            return normalize_gold(self._scan().filter(predicate).collect())

    def season_frame(self, season: str) -> pl.DataFrame:
        return self._season_cache.get_or_load(
            season, lambda: self._collect(pl.col("season").cast(pl.Utf8) == season)
        )

    def game_frame(self, game_id: str) -> pl.DataFrame:
        return self._game_cache.get_or_load(
            ("game", game_id),
            lambda: self._collect(pl.col("game_id").cast(pl.Utf8).str.strip_chars() == game_id),
        )

    def player_frame(self, player_id: str) -> pl.DataFrame:
        return self._game_cache.get_or_load(
            ("player", player_id),
            lambda: self._collect(pl.col("player_id").cast(pl.Utf8) == player_id),
        )


class InMemoryGoldRepository:
    """Repository over an in-memory frame (tests, demos)."""

    def __init__(self, df: pl.DataFrame):
        self._df = normalize_gold(df)

    def check(self) -> None:
        return None

    def seasons(self) -> List[str]:
        found = self._df["season"].drop_nulls().unique().to_list()
        return sorted(found, reverse=True)

    def season_frame(self, season: str) -> pl.DataFrame:
        return self._df.filter(pl.col("season") == season)

    def game_frame(self, game_id: str) -> pl.DataFrame:
        return self._df.filter(pl.col("game_id") == game_id)

    def player_frame(self, player_id: str) -> pl.DataFrame:
        return self._df.filter(pl.col("player_id") == player_id)
