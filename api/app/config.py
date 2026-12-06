"""Runtime configuration of the PlaySynapse API (plain environment variables)."""

import os
from dataclasses import dataclass, field
from typing import List

from playsynapse.aws import gold_bucket, kinesis_gold_stream

_FALSE = {"0", "false", "no", "off", ""}


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() not in _FALSE


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, "").strip() or default)
    except ValueError:
        return default


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, "").strip() or default)
    except ValueError:
        return default


@dataclass(frozen=True)
class Settings:
    """Settings resolved from the environment when `load_settings()` is called."""

    gold_path: str = ""
    cache_ttl_seconds: float = 300.0
    cors_origins: List[str] = field(default_factory=lambda: ["*"])
    live_consumer_enabled: bool = True
    live_stream_name: str = "nba-gold-events"
    live_buffer_size: int = 50
    live_queue_size: int = 200
    live_game_ttl_seconds: float = 6 * 3600.0
    live_heartbeat_seconds: float = 15.0
    live_poll_seconds: float = 1.0
    live_retry_seconds: float = 5.0


def load_settings() -> Settings:
    """Builds Settings from env vars (GOLD_DELTA_PATH, API_CORS_ORIGINS, LIVE_*)."""
    origins = [o.strip() for o in os.getenv("API_CORS_ORIGINS", "*").split(",") if o.strip()]
    return Settings(
        gold_path=os.getenv("GOLD_DELTA_PATH", "").strip() or f"s3://{gold_bucket()}/nba/pbp/",
        cache_ttl_seconds=_env_float("API_CACHE_TTL_SECONDS", 300.0),
        cors_origins=origins or ["*"],
        live_consumer_enabled=_env_bool("LIVE_CONSUMER_ENABLED", True),
        live_stream_name=kinesis_gold_stream(),
        live_buffer_size=_env_int("LIVE_BUFFER_SIZE", 50),
        live_queue_size=_env_int("LIVE_QUEUE_SIZE", 200),
        live_game_ttl_seconds=_env_float("LIVE_GAME_TTL_SECONDS", 6 * 3600.0),
        live_heartbeat_seconds=_env_float("LIVE_HEARTBEAT_SECONDS", 15.0),
    )
