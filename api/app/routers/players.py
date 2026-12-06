from typing import Literal, Optional, Union

from fastapi import APIRouter, Depends, Query

from .. import analytics
from ..deps import Pagination, get_repository, resolve_season, season_rows
from ..errors import ApiError, not_found
from ..repository import GoldRepository
from ..schemas import (
    ErrorResponse,
    Page,
    PlayerDetail,
    PlayerGameLine,
    PlayerSeasonAverages,
)

router = APIRouter(prefix="/players", tags=["players"])

SortField = Literal[
    "pts", "reb", "ast", "stl", "blk", "tov", "plus_minus", "fgm", "fga", "tpm", "tpa",
    "ftm", "fta", "pct_fg", "pct_3", "pct_ft", "player_name", "team", "gp", "game_date",
]  # fmt: skip


@router.get(
    "/stats",
    response_model=Union[Page[PlayerGameLine], Page[PlayerSeasonAverages]],
    responses={404: {"model": ErrorResponse}},
    summary="Player game lines (mode=game) or season averages (mode=season)",
)
def player_stats(
    season: Optional[str] = Query(None, description="Defaults to the latest season"),
    team: Optional[str] = Query(None, description="Team tricode, e.g. BOS"),
    search: Optional[str] = Query(None, description="Case-insensitive player name substring"),
    mode: Literal["game", "season"] = "season",
    sort: SortField = "pts",
    order: Literal["asc", "desc"] = "desc",
    page: Pagination = Depends(),
    repo: GoldRepository = Depends(get_repository),
):
    if mode == "game" and sort == "gp":
        raise ApiError(422, "validation_error", "sort=gp is only valid with mode=season")
    if mode == "season" and sort == "game_date":
        raise ApiError(422, "validation_error", "sort=game_date is only valid with mode=game")
    _, df = season_rows(repo, season)
    df = analytics.filter_search(analytics.filter_team(df, team), search)
    table = analytics.game_lines(df) if mode == "game" else analytics.season_averages(df)
    out = analytics.sort_page(table, sort, order == "desc", page.limit, page.offset)
    model = PlayerGameLine if mode == "game" else PlayerSeasonAverages
    return {
        "items": [model(**r) for r in out.to_dicts()],
        "total": table.height,
        "limit": page.limit,
        "offset": page.offset,
    }


@router.get(
    "/{player_id}",
    response_model=PlayerDetail,
    responses={404: {"model": ErrorResponse}},
    summary="Season averages and game log of one player",
)
def player_detail(
    player_id: str,
    season: Optional[str] = Query(None, description="Defaults to the player's latest season"),
    repo: GoldRepository = Depends(get_repository),
) -> PlayerDetail:
    player_id = player_id.strip()
    df = repo.player_frame(player_id)
    if df.is_empty():
        raise not_found("Player", player_id)
    available = sorted(df["season"].drop_nulls().unique().to_list(), reverse=True)
    if season is None:
        chosen = available[0] if available else resolve_season(repo, None)
    else:
        resolve_season(repo, season)
        chosen = season
    rows = df.filter(df["season"] == chosen)
    if rows.is_empty():
        raise ApiError(404, "not_found", f"Player '{player_id}' has no games in season '{chosen}'")
    overall = analytics.season_averages(rows, by_team=False).to_dicts()[0]
    log = analytics.game_lines(rows).sort(
        ["game_date", "game_id"], descending=[True, False], nulls_last=True
    )
    return PlayerDetail(
        player_id=player_id,
        player_name=overall["player_name"],
        season=chosen,
        available_seasons=available,
        averages=PlayerSeasonAverages(**overall),
        by_team=[PlayerSeasonAverages(**r) for r in analytics.season_averages(rows).to_dicts()],
        game_log=[PlayerGameLine(**r) for r in log.to_dicts()],
    )
