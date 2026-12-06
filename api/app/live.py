"""
Live layer: one Kinesis consumer fans enriched events out to SSE subscribers.

`LiveHub` is pure asyncio (no Kinesis): it keeps a per-game ring buffer so late
subscribers get the last N events, and one bounded queue per subscriber that drops
its oldest item when full. `KinesisConsumer` is a daemon thread feeding the hub.
"""

import asyncio
import json
import logging
import threading
import time
from collections import OrderedDict, deque
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Callable, Deque, Dict, List, Optional

from botocore.exceptions import ClientError

logger = logging.getLogger("playsynapse.api.live")

_CLOSED = object()


@dataclass
class GameMeta:
    game_id: str
    game_name: Optional[str] = None
    score_display: Optional[str] = None
    period: Optional[str] = None
    clock: Optional[str] = None
    last_description: Optional[str] = None
    last_event_at: float = 0.0
    events_seen: int = 0


@dataclass(eq=False)
class Subscription:
    """A subscriber: `backlog` is replayed first, then `queue` delivers live events."""

    game_id: Optional[str]
    queue: "asyncio.Queue[Any]"
    backlog: List[Dict[str, Any]] = field(default_factory=list)
    dropped: int = 0


class LiveHub:
    """Fan-out hub with per-game ring buffers and bounded, drop-oldest subscriber queues."""

    def __init__(
        self,
        buffer_size: int = 50,
        queue_size: int = 200,
        game_ttl_seconds: float = 6 * 3600.0,
        clock: Callable[[], float] = time.time,
    ):
        self.buffer_size = buffer_size
        self.queue_size = queue_size
        self.game_ttl_seconds = game_ttl_seconds
        self._clock = clock
        self._buffers: "OrderedDict[str, Deque[Dict[str, Any]]]" = OrderedDict()
        self._meta: Dict[str, GameMeta] = {}
        self._global: Deque[Dict[str, Any]] = deque(maxlen=buffer_size)
        self._subs: List[Subscription] = []
        self._seq = 0
        self._closed = False
        self._loop: Optional[asyncio.AbstractEventLoop] = None

    # ----- lifecycle -----
    def bind_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop

    def close(self) -> None:
        """Ends every stream: subscribers receive the sentinel and stop."""
        self._closed = True
        for sub in list(self._subs):
            self._put(sub, _CLOSED)

    @property
    def closed(self) -> bool:
        return self._closed

    # ----- publishing -----
    def publish_threadsafe(self, event: Dict[str, Any]) -> None:
        """Publishes from a non-loop thread (the Kinesis consumer)."""
        if self._loop is None or self._loop.is_closed():
            return
        self._loop.call_soon_threadsafe(self.publish, event)

    def publish(self, event: Dict[str, Any]) -> None:
        """Records and fans out an event (must run on the event loop)."""
        game_id = event.get("game_id")
        if not game_id or self._closed:
            return
        game_id = str(game_id)
        self._seq += 1
        item = {**event, "game_id": game_id, "_seq": self._seq}

        buf = self._buffers.setdefault(game_id, deque(maxlen=self.buffer_size))
        buf.append(item)
        self._buffers.move_to_end(game_id)
        self._global.append(item)
        self._update_meta(game_id, item)
        self._evict_stale()

        for sub in list(self._subs):
            if sub.game_id is None or sub.game_id == game_id:
                self._put(sub, item)

    def _update_meta(self, game_id: str, ev: Dict[str, Any]) -> None:
        meta = self._meta.setdefault(game_id, GameMeta(game_id=game_id))
        meta.game_name = ev.get("game_name") or meta.game_name
        meta.score_display = ev.get("score_display") or meta.score_display
        if ev.get("period") is not None:
            meta.period = str(ev["period"])
        meta.clock = ev.get("clock") or meta.clock
        meta.last_description = ev.get("description") or meta.last_description
        meta.last_event_at = self._clock()
        meta.events_seen += 1

    def _evict_stale(self) -> None:
        cutoff = self._clock() - self.game_ttl_seconds
        for gid in [g for g, m in self._meta.items() if m.last_event_at < cutoff]:
            self._meta.pop(gid, None)
            self._buffers.pop(gid, None)

    def _put(self, sub: Subscription, item: Any) -> None:
        try:
            sub.queue.put_nowait(item)
        except asyncio.QueueFull:
            try:
                sub.queue.get_nowait()  # drop oldest
                sub.dropped += 1
            except asyncio.QueueEmpty:  # pragma: no cover - raced with the consumer
                pass
            try:
                sub.queue.put_nowait(item)
            except asyncio.QueueFull:  # pragma: no cover
                pass

    # ----- subscribing -----
    def subscribe(
        self, game_id: Optional[str] = None, replay: Optional[int] = None
    ) -> Subscription:
        """Registers a subscriber; its backlog is the last `replay` buffered events."""
        n = self.buffer_size if replay is None else max(0, replay)
        source = self._buffers.get(game_id, ()) if game_id else self._global
        backlog = list(source)[-n:] if n else []
        sub = Subscription(game_id=game_id, queue=asyncio.Queue(maxsize=self.queue_size))
        sub.backlog = backlog
        if self._closed:
            self._put(sub, _CLOSED)
        self._subs.append(sub)
        return sub

    def unsubscribe(self, sub: Subscription) -> None:
        if sub in self._subs:
            self._subs.remove(sub)

    @property
    def subscriber_count(self) -> int:
        return len(self._subs)

    # ----- queries -----
    def games(self) -> List[GameMeta]:
        """Games seen within the TTL, most recently active first."""
        self._evict_stale()
        return sorted(self._meta.values(), key=lambda m: m.last_event_at, reverse=True)

    def recent(self, game_id: str) -> List[Dict[str, Any]]:
        return list(self._buffers.get(game_id, ()))


def format_sse(event: Dict[str, Any]) -> str:
    """Serializes an event as one SSE message (id = hub sequence number)."""
    payload = {k: v for k, v in event.items() if k != "_seq"}
    return f"id: {event.get('_seq', 0)}\nevent: play\ndata: {json.dumps(payload, default=str)}\n\n"


async def sse_stream(
    hub: LiveHub, game_id: Optional[str], heartbeat_seconds: float = 15.0
) -> AsyncIterator[str]:
    """Async generator of SSE frames: backlog, live events, and periodic heartbeat comments."""
    sub = hub.subscribe(game_id)
    try:
        yield ": connected\n\n"
        for ev in sub.backlog:
            yield format_sse(ev)
        while True:
            try:
                item = await asyncio.wait_for(sub.queue.get(), timeout=heartbeat_seconds)
            except asyncio.TimeoutError:
                yield ": heartbeat\n\n"
                continue
            if item is _CLOSED:
                return
            yield format_sse(item)
    finally:
        hub.unsubscribe(sub)


def decode_record(raw: bytes) -> Optional[Dict[str, Any]]:
    """Deserializes a Kinesis record payload, None when it is not a JSON object."""
    try:
        value = json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return None
    return value if isinstance(value, dict) else None


class KinesisConsumer:
    """Background thread reading the gold stream (LATEST) and publishing into the hub."""

    def __init__(
        self,
        hub: LiveHub,
        stream_name: str,
        client_factory: Optional[Callable[[], Any]] = None,
        poll_seconds: float = 1.0,
        retry_seconds: float = 5.0,
    ):
        self.hub = hub
        self.stream_name = stream_name
        self._client_factory = client_factory or _default_client
        self.poll_seconds = poll_seconds
        self.retry_seconds = retry_seconds
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self.connected = False

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, name="kinesis-live", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=5)

    def _iterator(self, client: Any, shard_id: str) -> str:
        resp = client.get_shard_iterator(
            StreamName=self.stream_name, ShardId=shard_id, ShardIteratorType="LATEST"
        )
        return resp["ShardIterator"]

    def poll_once(self, client: Any, iterators: Dict[str, str]) -> int:
        """Reads one batch from every shard, publishing events. Returns events published."""
        if not iterators:
            for shard in client.list_shards(StreamName=self.stream_name).get("Shards", []):
                iterators[shard["ShardId"]] = self._iterator(client, shard["ShardId"])
        published = 0
        for shard_id in list(iterators):
            try:
                resp = client.get_records(ShardIterator=iterators[shard_id], Limit=100)
            except ClientError as exc:
                if exc.response.get("Error", {}).get("Code") == "ExpiredIteratorException":
                    iterators[shard_id] = self._iterator(client, shard_id)
                    continue
                raise
            nxt = resp.get("NextShardIterator")
            if nxt:
                iterators[shard_id] = nxt
            else:
                iterators.pop(shard_id, None)  # shard closed: re-list on the next round
            for rec in resp.get("Records", []):
                event = decode_record(rec["Data"])
                if event:
                    self.hub.publish_threadsafe(event)
                    published += 1
        return published

    def _run(self) -> None:
        iterators: Dict[str, str] = {}
        client = None
        while not self._stop.is_set():
            try:
                if client is None:
                    client = self._client_factory()
                self.poll_once(client, iterators)
                self.connected = True
                self._stop.wait(self.poll_seconds)
            except Exception as exc:  # network/stream errors: reconnect with backoff
                self.connected = False
                logger.warning("Kinesis consumer error: %s (retry in %ss)", exc, self.retry_seconds)
                client = None
                iterators.clear()
                self._stop.wait(self.retry_seconds)


def _default_client() -> Any:
    from playsynapse.aws import make_boto3_client

    return make_boto3_client("kinesis")
