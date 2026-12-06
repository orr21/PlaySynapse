"""Pydantic v2 response models."""

from datetime import date
from typing import Generic, List, Literal, Optional, TypeVar

from pydantic import BaseModel, ConfigDict, Field

T = TypeVar("T")


class ErrorBody(BaseModel):
    code: str
    message: str
    details: Optional[list] = None


class ErrorResponse(BaseModel):
    """Envelope returned for every non-2xx response."""

    error: ErrorBody


class Page(BaseModel, Generic[T]):
    items: List[T]
    total: int = Field(description="Total rows matching the filters (before pagination)")
    limit: int
    offset: int


class Health(BaseModel):
    status: Literal["ok"] = "ok"


class Ready(BaseModel):
    status: Literal["ready"] = "ready"
    gold_path: str


class SeasonList(BaseModel):
    seasons: List[str]


class TeamScore(BaseModel):
    team: Optional[str] = None
    pts: int


class GameSummary(BaseModel):
    game_id: str
    game_date: Optional[date] = None
    season: Optional[str] = None
    teams: List[str]
    scores: List[TeamScore] = Field(description="Final points per team (sum of player pts)")


class PlayerGameLine(BaseModel):
    game_id: str
    game_date: Optional[date] = None
    season: Optional[str] = None
    player_id: str
    player_name: Optional[str] = None
    team: Optional[str] = None
    opponent: Optional[str] = None
    pts: int
    reb: int
    ast: int
    stl: int
    blk: int
    tov: int
    plus_minus: int
    fgm: int
    fga: int
    tpm: int
    tpa: int
    ftm: int
    fta: int
    pct_fg: float
    pct_3: float
    pct_ft: float


class PlayerSeasonAverages(BaseModel):
    player_id: str
    player_name: Optional[str] = None
    team: Optional[str] = None
    gp: int
    pts: float
    reb: float
    ast: float
    stl: float
    blk: float
    tov: float
    plus_minus: float
    fgm: int = Field(description="Season total")
    fga: int
    tpm: int
    tpa: int
    ftm: int
    fta: int
    pct_fg: float = Field(description="Sum of makes / sum of attempts (0.0 without attempts)")
    pct_3: float
    pct_ft: float


class TeamBoxscore(BaseModel):
    team: Optional[str] = None
    opponent: Optional[str] = None
    pts: int
    players: List[PlayerGameLine]


class Boxscore(BaseModel):
    game_id: str
    game_date: Optional[date] = None
    season: Optional[str] = None
    teams: List[TeamBoxscore]


class PlayerDetail(BaseModel):
    player_id: str
    player_name: Optional[str] = None
    season: str
    available_seasons: List[str]
    averages: PlayerSeasonAverages
    by_team: List[PlayerSeasonAverages] = Field(
        description="Per-team split (more than one entry for traded players)"
    )
    game_log: List[PlayerGameLine] = Field(description="Newest game first")


class TeamSummary(BaseModel):
    model_config = ConfigDict(extra="forbid")

    team: Optional[str] = None
    players: int
    games: int
    avg_pts: float
    avg_reb: float
    avg_ast: float
    fg_pct: float


class TeamList(BaseModel):
    season: str
    teams: List[TeamSummary]


class LeaderEntry(BaseModel):
    rank: int
    player_id: str
    player_name: Optional[str] = None
    team: Optional[str] = None
    value: float
    gp: Optional[int] = Field(default=None, description="Games played (season mode)")
    game_id: Optional[str] = Field(default=None, description="Game of the line (game mode)")
    game_date: Optional[date] = None
    opponent: Optional[str] = None


class Leaders(BaseModel):
    season: str
    stat: str
    mode: Literal["season", "game"]
    items: List[LeaderEntry]


class LiveGame(BaseModel):
    game_id: str
    game_name: Optional[str] = None
    score_display: Optional[str] = None
    period: Optional[str] = None
    clock: Optional[str] = None
    last_description: Optional[str] = None
    last_event_at: float = Field(description="Unix timestamp of the last event seen")
    events_seen: int


class LiveGames(BaseModel):
    consumer_enabled: bool
    games: List[LiveGame]
