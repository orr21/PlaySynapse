"""
Synthetic Gold data for local development and smoke tests.

Builds a small Delta table that matches ``DASHBOARD_GOLD_SCHEMA`` (partitioned by
season) so the dashboard can run without S3/LocalStack:

    python sample_data.py /tmp/gold_sample
    GOLD_DELTA_PATH=/tmp/gold_sample streamlit run app.py
"""

import random
import sys
from datetime import date, timedelta
from typing import Optional

import polars as pl

TEAMS = ["BOS", "DEN", "LAL", "MIL", "MIA", "PHX"]
FIRST = ["Jalen", "Marcus", "Tyrese", "Devin", "Luka", "Nikola", "Jayson", "Anthony", "Cade", "Trae"]
LAST = ["Brown", "Smart", "Maxey", "Booker", "Doncic", "Jokic", "Tatum", "Edwards", "Cunningham", "Young"]

SCHEMA = {
    "game_id": pl.Utf8,
    "player_id": pl.Int64,
    "player_name": pl.Utf8,
    "team": pl.Utf8,
    "game_date": pl.Date,
    "season": pl.Utf8,
    "opponent": pl.Utf8,
    "pts": pl.Int64,
    "reb": pl.Int64,
    "ast": pl.Int64,
    "stl": pl.Int64,
    "blk": pl.Int64,
    "tov": pl.Int64,
    "fga": pl.Int64,
    "fgm": pl.Int64,
    "3pa": pl.Int64,
    "3pm": pl.Int64,
    "fta": pl.Int64,
    "ftm": pl.Int64,
    "pct_fg": pl.Float64,
    "pct_3": pl.Float64,
    "pct_ft": pl.Float64,
    "plus_minus": pl.Int32,
}


def build_sample_rows(
    n_games: int = 10,
    players_per_team: int = 4,
    seed: int = 7,
    season: str = "2025-26",
    start: Optional[date] = None,
) -> pl.DataFrame:
    """
    Generates per-player-per-game Gold rows with a real-looking plus/minus.

    Args:
        n_games (int): Number of games to simulate.
        players_per_team (int): Players per team (shared by every game of that team).
        seed (int): RNG seed for reproducible data.
        season (str): Season label written to every row.
        start (Optional[date]): First game day (defaults to 2025-12-01).

    Returns:
        pl.DataFrame: Rows matching the Gold dashboard schema.
    """
    rng = random.Random(seed)
    start = start or date(2025, 12, 1)
    roster = {}
    pid = 1000
    for team in TEAMS:
        players = []
        for _ in range(players_per_team):
            pid += 1
            players.append((pid, f"{rng.choice(FIRST)} {rng.choice(LAST)} {pid % 97}"))
        roster[team] = players

    rows = []
    for g in range(n_games):
        day = start + timedelta(days=g // 3)
        home, away = rng.sample(TEAMS, 2)
        game_id = f"00225{g:05d}"
        margin = rng.randint(-18, 18)
        for team, opp, sign in ((home, away, 1), (away, home, -1)):
            for player_id, name in roster[team]:
                fga = rng.randint(6, 24)
                fgm = rng.randint(2, min(fga, 12))
                tpa = rng.randint(0, min(fga, 10))
                tpm = rng.randint(0, min(tpa, fgm))
                fta = rng.randint(0, 9)
                ftm = rng.randint(0, fta)
                rows.append(
                    {
                        "game_id": game_id,
                        "player_id": player_id,
                        "player_name": name,
                        "team": team,
                        "game_date": day,
                        "season": season,
                        "opponent": opp,
                        "pts": 2 * (fgm - tpm) + 3 * tpm + ftm,
                        "reb": rng.randint(0, 14),
                        "ast": rng.randint(0, 11),
                        "stl": rng.randint(0, 3),
                        "blk": rng.randint(0, 3),
                        "tov": rng.randint(0, 6),
                        "fga": fga,
                        "fgm": fgm,
                        "3pa": tpa,
                        "3pm": tpm,
                        "fta": fta,
                        "ftm": ftm,
                        "pct_fg": fgm / fga,
                        "pct_3": (tpm / tpa) if tpa else 0.0,
                        "pct_ft": (ftm / fta) if fta else 0.0,
                        "plus_minus": sign * margin + rng.randint(-6, 6),
                    }
                )
    return pl.DataFrame(rows, schema=SCHEMA)


def write_sample_delta(path: str, **kwargs) -> pl.DataFrame:
    """
    Writes the sample rows to a local Delta table partitioned by season.

    Args:
        path (str): Local directory for the Delta table.
        **kwargs: Forwarded to :func:`build_sample_rows`.

    Returns:
        pl.DataFrame: The rows that were written.
    """
    df = build_sample_rows(**kwargs)
    df.write_delta(path, mode="overwrite", delta_write_options={"partition_by": ["season"]})
    return df


if __name__ == "__main__":
    target = sys.argv[1] if len(sys.argv) > 1 else "sample_gold"
    written = write_sample_delta(target)
    print(f"Wrote {len(written)} rows to {target}")
