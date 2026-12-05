"""
Real-Time NBA Simulator.

This script simulates a live NBA game by fetching Play-by-Play data from the NBA CDN
and replaying it to a Kafka topic ('nba_live') at a controlled speed.
It handles time synchronization to mimic real-time data ingestion.
"""

import argparse
import json
import requests
import socket
import time
import re
import threading
from confluent_kafka import Producer
import os
from typing import List, Dict, Any, Optional

DEFAULT_BOOTSTRAP = os.getenv("BOOTSTRAP_SERVERS", "localhost:19092")

GAMES_TO_SIMULATE = [
    {"id": "0022300650", "name": "Lakers vs Celtics"},
]

TOPIC_NAME = "nba_live"


SPEED_MULTIPLIER = 1.0


QUARTER_BREAK_SECONDS = 5.0

KAFKA_CONF = {
    "bootstrap.servers": DEFAULT_BOOTSTRAP,
    "client.id": socket.gethostname(),
}

# Browser-like headers: cdn.nba.com answers 403 to requests without them.
# Same dict as NBA_HEADERS in
# data_platform/default_repo/utils/connectors/basketball/api_core.py (source:
# swar/nba_api). Duplicated here because this script cannot import data_platform.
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


def clock_to_seconds(clock_str: str) -> float:
    """
    Converts NBA API clock format (PT12M00.00S) to remaining seconds.

    Args:
        clock_str (str): Clock string from API.

    Returns:
        float: Remaining seconds in the period.
    """
    if not clock_str:
        return 0.0

    match = re.search(r"PT(\d+)M(\d+\.?\d*)S", clock_str)
    if match:
        return (int(match.group(1)) * 60) + float(match.group(2))
    return 0.0


def get_period_duration(period: int) -> int:
    """
    Returns total duration of a period in seconds.

    Args:
        period (int): Period number (1-4 for regular, >4 for OT).

    Returns:
        int: Duration in seconds (720 for regular, 300 for OT).
    """
    return 300 if period > 4 else 720


def delivery_report(err: Any, msg: Any) -> None:
    """
    Producer delivery callback: reports failed deliveries.

    Args:
        err: Delivery error, or None on success.
        msg: The message that was produced.
    """
    if err is not None:
        print(f"❌ Fallo de entrega en {msg.topic()} (key={msg.key()}): {err}")


def run_game_simulation(
    game_info: Dict[str, str],
    producer: Producer,
    speed: float = SPEED_MULTIPLIER,
    stop_event: Optional[threading.Event] = None,
) -> None:
    """
    Simulates a single game execution in a separate thread.

    Args:
        game_info (Dict): Dictionary with 'id' and 'name'.
        producer (Producer): Kafka Producer instance.
        speed (float): Replay speed multiplier (1.0 = real time).
        stop_event (threading.Event, optional): Set to stop the simulation early.
    """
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

        print(f"🚀 [{game_name}] Iniciando simulación sincronizada...")

        current_period = 0
        quarter_start_real_time = 0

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

            target_real_time = quarter_start_real_time + (
                game_seconds_elapsed / speed
            )

            now = time.time()
            wait_time = target_real_time - now

            if wait_time > 0 and stop_event.wait(wait_time):
                break

            producer.produce(
                TOPIC_NAME,
                key=str(game_id),
                value=json.dumps(action).encode("utf-8"),
                on_delivery=delivery_report,
            )

            producer.poll(0)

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


def parse_args() -> argparse.Namespace:
    """Parses command line arguments."""
    parser = argparse.ArgumentParser(
        description="Replays NBA play-by-play data to Kafka as if the game were live."
    )
    parser.add_argument(
        "--game-id",
        action="append",
        dest="game_ids",
        metavar="GAME_ID",
        help="NBA game id to simulate (repeatable). "
        "Default: " + ", ".join(g["id"] for g in GAMES_TO_SIMULATE),
    )
    parser.add_argument(
        "--speed",
        type=float,
        default=SPEED_MULTIPLIER,
        help="Replay speed multiplier (default: %(default)s)",
    )
    parser.add_argument(
        "--bootstrap",
        default=DEFAULT_BOOTSTRAP,
        help="Kafka bootstrap servers (default: env BOOTSTRAP_SERVERS or %(default)s)",
    )
    args = parser.parse_args()
    if args.speed <= 0:
        parser.error("--speed must be greater than 0")
    return args


if __name__ == "__main__":
    args = parse_args()

    if args.game_ids:
        games = [{"id": gid, "name": gid} for gid in args.game_ids]
    else:
        games = GAMES_TO_SIMULATE

    KAFKA_CONF["bootstrap.servers"] = args.bootstrap
    shared_producer = Producer(KAFKA_CONF)
    stop_event = threading.Event()
    threads = []

    for game in games:
        t = threading.Thread(
            target=run_game_simulation,
            args=(game, shared_producer, args.speed, stop_event),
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
    finally:
        shared_producer.flush()

    print("🏁 Fin de la transmisión.")
