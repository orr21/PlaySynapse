from typing import Optional

import polars as pl
from fastapi import APIRouter, Depends, Query

from .. import analytics
from ..deps import get_repository, season_rows
from ..repository import GoldRepository
from ..schemas import ErrorResponse, TeamList, TeamSummary

router = APIRouter(prefix="/teams", tags=["teams"])


@router.get(
    "",
    response_model=TeamList,
    responses={404: {"model": ErrorResponse}},
    summary="Team summary for a season (defaults to the latest)",
)
def teams(
    season: Optional[str] = Query(None, description="Season, e.g. 2023-24"),
    repo: GoldRepository = Depends(get_repository),
) -> TeamList:
    resolved, df = season_rows(repo, season)
    rows = analytics.team_summary(df.filter(pl.col("team").is_not_null())).to_dicts()
    return TeamList(season=resolved, teams=[TeamSummary(**r) for r in rows])
