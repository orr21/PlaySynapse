from typing import Literal, Optional

import polars as pl
from fastapi import APIRouter, Depends, Query

from .. import analytics
from ..deps import get_repository, season_rows
from ..repository import GoldRepository
from ..schemas import ErrorResponse, LeaderEntry, Leaders

router = APIRouter(prefix="/leaders", tags=["leaders"])


@router.get(
    "",
    response_model=Leaders,
    responses={404: {"model": ErrorResponse}},
    summary="Top players for a stat (season averages or single-game highs)",
)
def leaders(
    season: Optional[str] = Query(None, description="Defaults to the latest season"),
    stat: Literal["pts", "reb", "ast", "stl", "blk", "plus_minus"] = "pts",
    mode: Literal["season", "game"] = "season",
    limit: int = Query(10, ge=1, le=100),
    min_games: int = Query(1, ge=1, description="Minimum games played (season mode)"),
    repo: GoldRepository = Depends(get_repository),
) -> Leaders:
    resolved, df = season_rows(repo, season)
    items = []
    if mode == "season":
        table = analytics.season_averages(df, by_team=False).filter(pl.col("gp") >= min_games)
        top = analytics.sort_page(table, stat, True, limit, 0)
        for i, r in enumerate(top.to_dicts(), start=1):
            items.append(
                LeaderEntry(
                    rank=i,
                    player_id=r["player_id"],
                    player_name=r["player_name"],
                    team=r["team"],
                    value=r[stat],
                    gp=r["gp"],
                )  # fmt: skip
            )
    else:
        top = analytics.sort_page(analytics.game_lines(df), stat, True, limit, 0)
        for i, r in enumerate(top.to_dicts(), start=1):
            items.append(
                LeaderEntry(
                    rank=i,
                    player_id=r["player_id"],
                    player_name=r["player_name"],
                    team=r["team"],
                    value=r[stat],
                    game_id=r["game_id"],
                    game_date=r["game_date"],
                    opponent=r["opponent"],
                )  # fmt: skip
            )
    return Leaders(season=resolved, stat=stat, mode=mode, items=items)
