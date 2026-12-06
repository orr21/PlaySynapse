"""PlaySynapse REST + SSE API (FastAPI app factory)."""

import asyncio
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import JSONResponse

from playsynapse.aws import s3_storage_options

from .config import Settings, load_settings
from .errors import install_error_handlers
from .live import KinesisConsumer, LiveHub
from .repository import DeltaGoldRepository, GoldRepository, GoldUnavailable
from .routers import games, health, leaders, live, players, seasons, teams

API_PREFIX = "/api/v1"

TAGS = [
    {"name": "health", "description": "Liveness and readiness probes"},
    {"name": "seasons", "description": "Seasons and their games"},
    {"name": "games", "description": "Box scores"},
    {"name": "players", "description": "Player stats, season averages and game logs"},
    {"name": "teams", "description": "Team summaries"},
    {"name": "leaders", "description": "Stat leaders"},
    {"name": "live", "description": "Live games and Server-Sent Events"},
]


def create_app(
    repository: Optional[GoldRepository] = None, settings: Optional[Settings] = None
) -> FastAPI:
    """Builds the app. `repository`/`settings` can be injected (tests); otherwise from env."""
    settings = settings or load_settings()
    hub = LiveHub(
        buffer_size=settings.live_buffer_size,
        queue_size=settings.live_queue_size,
        game_ttl_seconds=settings.live_game_ttl_seconds,
    )
    consumer: Optional[KinesisConsumer] = None

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        nonlocal consumer
        hub.bind_loop(asyncio.get_running_loop())
        if settings.live_consumer_enabled:
            consumer = KinesisConsumer(
                hub,
                settings.live_stream_name,
                poll_seconds=settings.live_poll_seconds,
                retry_seconds=settings.live_retry_seconds,
            )
            consumer.start()
        try:
            yield
        finally:
            hub.close()
            if consumer:
                await asyncio.to_thread(consumer.stop)

    app = FastAPI(
        title="PlaySynapse API",
        version="0.1.0",
        description="NBA lakehouse data (Gold layer) and live enriched events.",
        openapi_tags=TAGS,
        lifespan=lifespan,
    )
    app.state.settings = settings
    app.state.hub = hub
    app.state.repository = repository or DeltaGoldRepository(
        settings.gold_path, s3_storage_options(), settings.cache_ttl_seconds
    )

    app.add_middleware(GZipMiddleware, minimum_size=1024)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.cors_origins,
        allow_methods=["GET", "OPTIONS"],
        allow_headers=["*"],
    )
    install_error_handlers(app)

    @app.exception_handler(GoldUnavailable)
    async def _gold_unavailable(_, __: GoldUnavailable) -> JSONResponse:
        return JSONResponse(
            status_code=503,
            content={"error": {"code": "unavailable", "message": "Gold data unavailable"}},
        )

    for router in (health, seasons, games, players, teams, leaders, live):
        app.include_router(router.router, prefix=API_PREFIX)
    return app


app = create_app()
