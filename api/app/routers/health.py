from fastapi import APIRouter, Depends

from ..deps import get_repository, get_settings
from ..errors import ApiError
from ..repository import GoldRepository, GoldUnavailable
from ..schemas import ErrorResponse, Health, Ready

router = APIRouter(prefix="/health", tags=["health"])


@router.get("", response_model=Health, summary="Liveness probe")
def liveness() -> Health:
    return Health()


@router.get(
    "/ready",
    response_model=Ready,
    responses={503: {"model": ErrorResponse}},
    summary="Readiness probe (Gold table reachable)",
)
def readiness(
    repo: GoldRepository = Depends(get_repository), settings=Depends(get_settings)
) -> Ready:
    try:
        repo.check()
    except GoldUnavailable as exc:
        raise ApiError(503, "unavailable", "Gold table not reachable") from exc
    return Ready(gold_path=settings.gold_path)
