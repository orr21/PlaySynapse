"""FastAPI dependencies shared by the routers."""

from typing import Optional

import polars as pl
from fastapi import Query, Request

from .config import Settings
from .errors import ApiError, not_found
from .live import LiveHub
from .repository import GoldRepository


def get_repository(request: Request) -> GoldRepository:
    return request.app.state.repository


def get_hub(request: Request) -> LiveHub:
    return request.app.state.hub


def get_settings(request: Request) -> Settings:
    return request.app.state.settings


class Pagination:
    """`limit` (1-500) and `offset` query parameters."""

    def __init__(
        self,
        limit: int = Query(50, ge=1, le=500, description="Page size (max 500)"),
        offset: int = Query(0, ge=0, description="Rows to skip"),
    ):
        self.limit = limit
        self.offset = offset


def resolve_season(repo: GoldRepository, season: Optional[str]) -> str:
    """Validates `season` (404 when unknown) or defaults to the latest one."""
    seasons = repo.seasons()
    if season is None:
        if not seasons:
            raise ApiError(404, "not_found", "No seasons available")
        return seasons[0]
    if season not in seasons:
        raise not_found("Season", season)
    return season


def season_rows(repo: GoldRepository, season: Optional[str]) -> tuple[str, pl.DataFrame]:
    resolved = resolve_season(repo, season)
    return resolved, repo.season_frame(resolved)
