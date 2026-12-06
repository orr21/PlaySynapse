from datetime import date
from typing import Optional

import polars as pl
from fastapi import APIRouter, Depends, Query

from .. import analytics
from ..deps import Pagination, get_repository, season_rows
from ..errors import ApiError
from ..repository import GoldRepository
from ..schemas import ErrorResponse, GameSummary, Page, SeasonList, TeamScore

router = APIRouter(prefix="/seasons", tags=["seasons"])
NOT_FOUND = {404: {"model": ErrorResponse}}


@router.get("", response_model=SeasonList, summary="Available seasons (newest first)")
def list_seasons(repo: GoldRepository = Depends(get_repository)) -> SeasonList:
    return SeasonList(seasons=repo.seasons())


@router.get(
    "/{season}/games",
    response_model=Page[GameSummary],
    responses=NOT_FOUND,
    summary="Games of a season with final points per team",
)
def season_games(
    season: str,
    date_: Optional[date] = Query(None, alias="date", description="Only games on this date"),
    team: Optional[str] = Query(None, description="Team tricode, e.g. BOS"),
    page: Pagination = Depends(),
    repo: GoldRepository = Depends(get_repository),
) -> Page[GameSummary]:
    if not season.strip():
        raise ApiError(404, "not_found", "Season not found")
    _, df = season_rows(repo, season)
    if date_ is not None:
        df = df.filter(pl.col("game_date") == date_)
    if team:
        ids = analytics.filter_team(df, team)["game_id"].unique()
        df = df.filter(pl.col("game_id").is_in(ids.implode()))
    games = analytics.games_table(df)
    rows = games.slice(page.offset, page.limit).to_dicts()
    items = [
        GameSummary(
            game_id=r["game_id"],
            game_date=r["game_date"],
            season=r["season"],
            teams=[s["team"] for s in r["scores"] if s["team"]],
            scores=[TeamScore(**s) for s in r["scores"]],
        )
        for r in rows
    ]
    return Page[GameSummary](items=items, total=games.height, limit=page.limit, offset=page.offset)
