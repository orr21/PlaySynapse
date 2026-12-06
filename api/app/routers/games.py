from fastapi import APIRouter, Depends

from .. import analytics
from ..deps import get_repository
from ..errors import not_found
from ..repository import GoldRepository
from ..schemas import Boxscore, ErrorResponse, PlayerGameLine, TeamBoxscore

router = APIRouter(prefix="/games", tags=["games"])


@router.get(
    "/{game_id}/boxscore",
    response_model=Boxscore,
    responses={404: {"model": ErrorResponse}},
    summary="Player lines of a game grouped by team",
)
def boxscore(game_id: str, repo: GoldRepository = Depends(get_repository)) -> Boxscore:
    df = repo.game_frame(game_id.strip())
    if df.is_empty():
        raise not_found("Game", game_id)
    lines = analytics.game_lines(df).sort(
        ["team", "pts", "player_name"], descending=[False, True, False], nulls_last=True
    )
    teams = []
    for (team,), part in lines.group_by(["team"], maintain_order=True):
        opponents = part["opponent"].drop_nulls()
        teams.append(
            TeamBoxscore(
                team=team,
                opponent=opponents[0] if len(opponents) else None,
                pts=int(part["pts"].sum()),
                players=[PlayerGameLine(**r) for r in part.to_dicts()],
            )
        )
    first = lines.row(0, named=True)
    return Boxscore(
        game_id=first["game_id"],
        game_date=first["game_date"],
        season=first["season"],
        teams=teams,
    )
