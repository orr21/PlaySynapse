from typing import Optional

from fastapi import APIRouter, Depends, Query
from fastapi.responses import StreamingResponse

from ..deps import get_hub, get_settings
from ..live import LiveHub, sse_stream
from ..schemas import LiveGame, LiveGames

router = APIRouter(prefix="/live", tags=["live"])


@router.get("/games", response_model=LiveGames, summary="Games seen recently on the live stream")
def live_games(hub: LiveHub = Depends(get_hub), settings=Depends(get_settings)) -> LiveGames:
    return LiveGames(
        consumer_enabled=settings.live_consumer_enabled,
        games=[LiveGame(**vars(m)) for m in hub.games()],
    )


@router.get(
    "/stream",
    summary="Server-Sent Events of enriched live events",
    description=(
        "Streams `play` events (JSON) from the gold Kinesis stream. New subscribers first get "
        "the last buffered events. A `: heartbeat` comment is sent every 15 seconds."
    ),
    response_class=StreamingResponse,
    responses={200: {"content": {"text/event-stream": {}}}},
)
async def live_stream(
    game_id: Optional[str] = Query(None, description="Only events of this game"),
    hub: LiveHub = Depends(get_hub),
    settings=Depends(get_settings),
) -> StreamingResponse:
    return StreamingResponse(
        sse_stream(hub, game_id, settings.live_heartbeat_seconds),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
