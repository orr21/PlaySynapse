"""
Real-Time NBA Simulator & Live Poller (Amazon Kinesis Data Streams).

Supports two modes:
- Replay mode (default): fetches a finished game's Play-by-Play from the NBA CDN
  and replays it to Kinesis ('nba-live-events') at a controlled speed.
- Live mode (--live): discovers active NBA games (gameStatus == 2) or watches
  specified --game-id values, polling cdn.nba.com with ETag / If-None-Match and
  emitting only newly arrived actions.
"""

import argparse
import json
import os
import re
import threading
import time
from typing import Any, Dict, List, Optional, Set

import boto3
import requests

DEFAULT_STREAM = os.getenv("KINESIS_RAW_STREAM", "nba-live-events")
DEFAULT_ENDPOINT_URL = os.getenv("AWS_ENDPOINT_URL", "http://localhost:4566")
DEFAULT_REGION = os.getenv("AWS_REGION", "us-east-1")

GAMES_TO_SIMULATE = [
    {"id": "0022300650", "name": "Lakers vs Celtics"},
]

SPEED_MULTIPLIER = 1.0
QUARTER_BREAK_SECONDS = 5.0
DEFAULT_POLL_INTERVAL = 10.0

# Browser-like headers: cdn.nba.com answers 403 to requests without them.
NBA_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
    "Accept": "application/json",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.nba.com/",
    "Origin": "https://www.nba.com",
    "Connection": "keep-alive",
}

CDN_URL_TEMPLATE = (
    "https://cdn.nba.com/static/json/liveData/playbyplay/playbyplay_{}.json"
)
SCOREBOARD_URL = (
    "https://cdn.nba.com/static/json/liveData/scoreboard/todaysScoreboard_00.json"
)


def make_kinesis_client(endpoint_url: Optional[str]) -> Any:
    """Builds a boto3 Kinesis client targeting LocalStack when endpoint_url is non-empty."""
    kwargs: Dict[str, Any] = {"region_name": DEFAULT_REGION}
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
        kwargs["aws_access_key_id"] = os.getenv("AWS_ACCESS_KEY_ID", "test")
        kwargs["aws_secret_access_key"] = os.getenv("AWS_SECRET_ACCESS_KEY", "test")
    return boto3.client("kinesis", **kwargs)


def clock_to_seconds(clock_str: str) -> float:
    """Converts NBA API clock format (PT12M00.00S) to remaining seconds."""
    if not clock_str:
        return 0.0

    match = re.search(r"PT(\d+)M(\d+\.?\d*)S", clock_str)
    if match:
        return (int(match.group(1)) * 60) + float(match.group(2))
    return 0.0


def get_period_duration(period: int) -> int:
    """Returns total duration of a period in seconds (720 regular, 300 OT)."""
    return 300 if period > 4 else 720


def put_action_to_kinesis(
    kinesis_client: Any,
    stream_name: str,
    game_id: str,
    action: Dict[str, Any],
) -> None:
    """Publishes a single NBA play-by-play action to Amazon Kinesis."""
    payload = dict(action)
    payload.setdefault("gameId", str(game_id))
    kinesis_client.put_record(
        StreamName=stream_name,
        Data=json.dumps(payload).encode("utf-8"),
        PartitionKey=str(game_id),
    )


def run_game_simulation(
    game_info: Dict[str, str],
    kinesis_client: Any,
    stream_name: str = DEFAULT_STREAM,
    speed: float = SPEED_MULTIPLIER,
    stop_event: Optional[threading.Event] = None,
) -> None:
    """Replays a single finished game to Kinesis in a thread."""
    stop_event = stop_event or threading.Event()
    game_id = game_info["id"]
    game_name = game_info.get("name", game_id)

    try:
        url = CDN_URL_TEMPLATE.format(game_id)
        print(f"📥 [{game_name}] Descargando datos...")
        response = requests.get(url, headers=NBA_HEADERS, timeout=10)

        if response.status_code != 200:
            print(f"❌ [{game_name}] Error HTTP {response.status_code}")
            return

        actions = response.json()["game"]["actions"]
        actions.sort(
            key=lambda x: (
                x.get("period") or 1,
                -clock_to_seconds(x.get("clock", "PT12M00.00S")),
                x.get("actionNumber", 0),
            )
        )

        print(f"🚀 [{game_name}] Iniciando simulación hacia Kinesis '{stream_name}'...")

        current_period = 0
        quarter_start_real_time = 0.0

        for action in actions:
            if stop_event.is_set():
                break

            action_period = action.get("period") or 1
            clock_remaining = clock_to_seconds(action.get("clock"))

            if action_period != current_period:
                if current_period != 0:
                    print(
                        f"⏸️  [{game_name}] Fin del Q{current_period}. Pausa de {QUARTER_BREAK_SECONDS}s..."
                    )
                    if stop_event.wait(QUARTER_BREAK_SECONDS):
                        break

                current_period = action_period
                quarter_start_real_time = time.time()
                print(f"▶️  [{game_name}] Inicio Q{current_period}")

            period_length = get_period_duration(current_period)
            game_seconds_elapsed = period_length - clock_remaining
            target_real_time = quarter_start_real_time + (game_seconds_elapsed / speed)

            wait_time = target_real_time - time.time()
            if wait_time > 0 and stop_event.wait(wait_time):
                break

            put_action_to_kinesis(kinesis_client, stream_name, game_id, action)

            clean_clock = (
                (action.get("clock") or "").replace("PT", "").replace("M", ":").replace("S", "")
            )
            print(
                f"🏀 [{game_name}] Q{current_period} {clean_clock} | {action.get('actionType')} - {action.get('description')}"
            )

    except Exception as e:
        print(f"❌ [{game_name}] Error crítico: {e}")
        import traceback

        traceback.print_exc()


def discover_live_games() -> List[Dict[str, str]]:
    """Polls todaysScoreboard_00.json for active NBA games (gameStatus == 2)."""
    res = requests.get(SCOREBOARD_URL, headers=NBA_HEADERS, timeout=10)
    res.raise_for_status()
    games = res.json().get("scoreboard", {}).get("games", [])
    live: List[Dict[str, str]] = []
    for g in games:
        if g.get("gameStatus") == 2:
            home = g.get("homeTeam", {}).get("teamTricode", "HOME")
            away = g.get("awayTeam", {}).get("teamTricode", "AWAY")
            live.append({"id": str(g["gameId"]), "name": f"{home} vs {away}"})
    return live


def run_live_poller(
    kinesis_client: Any,
    stream_name: str,
    game_ids: Optional[List[str]] = None,
    poll_interval: float = DEFAULT_POLL_INTERVAL,
    stop_event: Optional[threading.Event] = None,
) -> None:
    """
    Polls live NBA games from cdn.nba.com with ETag caching and publishes new
    actions (deduplicated by actionNumber) to Kinesis. Skips existing actions
    on first poll so mid-game joins do not flood the stream.
    """
    stop_event = stop_event or threading.Event()
    etags: Dict[str, str] = {}
    seen_actions: Dict[str, Set[int]] = {}
    session = requests.Session()
    session.headers.update(NBA_HEADERS)

    print(f"🔴 Live mode active -> Kinesis '{stream_name}' (poll every {poll_interval}s)")

    while not stop_event.is_set():
        try:
            if game_ids:
                targets = [{"id": gid, "name": gid} for gid in game_ids]
            else:
                targets = discover_live_games()

            if not targets:
                print("⏳ No live NBA games in progress right now. Checking again...")
            for game in targets:
                if stop_event.is_set():
                    break
                gid = game["id"]
                name = game["name"]
                headers = {}
                if gid in etags:
                    headers["If-None-Match"] = etags[gid]

                res = session.get(
                    CDN_URL_TEMPLATE.format(gid), headers=headers, timeout=10
                )
                if res.status_code == 304:
                    continue
                if res.status_code != 200:
                    print(f"⚠️ [{name}] CDN HTTP {res.status_code}")
                    continue

                if res.headers.get("ETag"):
                    etags[gid] = res.headers["ETag"]

                actions = res.json().get("game", {}).get("actions", [])
                actions.sort(key=lambda a: a.get("actionNumber", 0))

                if gid not in seen_actions:
                    seen_actions[gid] = {
                        int(a["actionNumber"])
                        for a in actions
                        if a.get("actionNumber") is not None
                    }
                    print(
                        f"👀 [{name}] Joined live game ({len(seen_actions[gid])} prior actions skipped)"
                    )
                    continue

                seen = seen_actions[gid]
                new_actions = [
                    a
                    for a in actions
                    if a.get("actionNumber") is not None
                    and int(a["actionNumber"]) not in seen
                ]
                for action in new_actions:
                    put_action_to_kinesis(kinesis_client, stream_name, gid, action)
                    seen.add(int(action["actionNumber"]))
                    print(
                        f"🔴 [{name}] Q{action.get('period')} | {action.get('actionType')} - {action.get('description')}"
                    )
        except Exception as exc:
            print(f"⚠️ Live poller error: {exc}")

        stop_event.wait(poll_interval)


def parse_args() -> argparse.Namespace:
    """Parses command line arguments."""
    parser = argparse.ArgumentParser(
        description="Replays or polls NBA play-by-play data into Amazon Kinesis."
    )
    parser.add_argument(
        "--game-id",
        action="append",
        dest="game_ids",
        metavar="GAME_ID",
        help="NBA game id to simulate or poll (repeatable). "
        "Default in replay mode: " + ", ".join(g["id"] for g in GAMES_TO_SIMULATE),
    )
    parser.add_argument(
        "--speed",
        type=float,
        default=SPEED_MULTIPLIER,
        help="Replay speed multiplier (default: %(default)s)",
    )
    parser.add_argument(
        "--stream",
        default=DEFAULT_STREAM,
        help="Target Kinesis stream name (default: env KINESIS_RAW_STREAM or %(default)s)",
    )
    parser.add_argument(
        "--endpoint-url",
        default=DEFAULT_ENDPOINT_URL,
        help="AWS/LocalStack endpoint URL; pass '' for real AWS (default: %(default)s)",
    )
    parser.add_argument(
        "--live",
        action="store_true",
        help="Poll live NBA games in real time instead of replaying a finished game.",
    )
    parser.add_argument(
        "--poll-interval",
        type=float,
        default=DEFAULT_POLL_INTERVAL,
        help="Seconds between CDN polls in --live mode (default: %(default)s)",
    )
    args = parser.parse_args()
    if args.speed <= 0:
        parser.error("--speed must be greater than 0")
    if args.poll_interval <= 0:
        parser.error("--poll-interval must be greater than 0")
    return args


if __name__ == "__main__":
    args = parse_args()
    endpoint = args.endpoint_url.strip() or None
    client = make_kinesis_client(endpoint)
    stop_event = threading.Event()

    if args.live:
        try:
            run_live_poller(
                kinesis_client=client,
                stream_name=args.stream,
                game_ids=args.game_ids,
                poll_interval=args.poll_interval,
                stop_event=stop_event,
            )
        except KeyboardInterrupt:
            print("\n🛑 Interrumpido por el usuario, cerrando...")
            stop_event.set()
    else:
        if args.game_ids:
            games = [{"id": gid, "name": gid} for gid in args.game_ids]
        else:
            games = GAMES_TO_SIMULATE

        threads = []
        for game in games:
            t = threading.Thread(
                target=run_game_simulation,
                args=(game, client, args.stream, args.speed, stop_event),
            )
            t.start()
            threads.append(t)

        try:
            for t in threads:
                while t.is_alive():
                    t.join(timeout=0.5)
        except KeyboardInterrupt:
            print("\n🛑 Interrumpido por el usuario, cerrando...")
            stop_event.set()
            for t in threads:
                t.join()

    print("🏁 Fin de la transmisión.")
