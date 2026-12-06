"""
One-off helper to (re)create the data-quality fixtures. NOT used by the tests,
which never touch the network.

    python data_platform/tests/fixtures/fetch_fixtures.py [GAME_ID]

Downloads the play-by-play and boxscore of a finished game from cdn.nba.com
and stores them gzipped next to this file. The boxscore is trimmed to the
player statistics the data-quality test compares.
"""

import gzip
import json
import sys
import urllib.request
from pathlib import Path

GAME_ID = sys.argv[1] if len(sys.argv) > 1 else "0022300650"
HERE = Path(__file__).parent
BASE = "https://cdn.nba.com/static/json/liveData/{kind}/{kind}_{gid}.json"
# Same browser-like headers as default_repo/utils/connectors/basketball/api_core.py
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
    "Accept": "application/json",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.nba.com/",
    "Origin": "https://www.nba.com",
}
STAT_KEYS = [
    "points", "reboundsTotal", "assists", "steals", "blocks", "turnovers",
    "fieldGoalsMade", "fieldGoalsAttempted",
    "threePointersMade", "threePointersAttempted",
    "freeThrowsMade", "freeThrowsAttempted",
]


def fetch(kind: str) -> dict:
    req = urllib.request.Request(BASE.format(kind=kind, gid=GAME_ID), headers=HEADERS)
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.load(resp)


def trim_boxscore(box: dict) -> dict:
    game = box["game"]

    def team(t: dict) -> dict:
        return {
            "teamTricode": t["teamTricode"],
            "players": [
                {
                    "personId": p["personId"],
                    "name": p.get("name"),
                    "statistics": {k: p["statistics"].get(k) for k in STAT_KEYS},
                }
                for p in t["players"]
            ],
        }

    return {"game": {"gameId": game["gameId"], "homeTeam": team(game["homeTeam"]),
                     "awayTeam": team(game["awayTeam"])}}


def write(name: str, data: dict) -> None:
    path = HERE / f"{name}_{GAME_ID}.json.gz"
    with gzip.open(path, "wt", encoding="utf-8", compresslevel=9) as fh:
        json.dump(data, fh, separators=(",", ":"))
    print(f"wrote {path} ({path.stat().st_size / 1024:.0f} KiB)")


if __name__ == "__main__":
    write("playbyplay", fetch("playbyplay"))
    write("boxscore", trim_boxscore(fetch("boxscore")))
