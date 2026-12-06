"""
Reusable Streamlit UI building blocks shared by the dashboard pages.
"""

from typing import Any, Dict, List, Optional

import plotly.graph_objects as go
import polars as pl
import streamlit as st
from analytics import (
    apply_theme,
    build_player_trend_figure,
    has_plus_minus,
    player_game_log,
    player_season_line,
)
from html_cards import (
    fmt_signed,
    render_empty_state_html,
    render_game_card_html,
    render_player_header_html,
)

PLAYERS_PAGE = "views/players.py"
GAMES_PAGE = "views/games.py"


def theme_mode() -> str:
    """Current Streamlit theme type ('dark' or 'light'); dark when unknown."""
    try:
        return "light" if st.context.theme.type == "light" else "dark"
    except Exception:  # noqa: BLE001 - context may be unavailable in tests
        return "dark"


def show_figure(fig: go.Figure, key: str) -> None:
    """
    Renders a Plotly figure with the shared template for the active theme.

    Args:
        fig (go.Figure): Figure built by ``analytics``.
        key (str): Unique Streamlit element key.
    """
    apply_theme(fig, theme_mode())
    st.plotly_chart(
        fig,
        theme=None,
        width="stretch",
        key=key,
        config={"displaylogo": False, "displayModeBar": False},
    )


def empty_state(title: str, body: Optional[str] = None, icon: str = "") -> None:
    """Renders a bordered empty state with guidance (all text escaped)."""
    st.markdown(render_empty_state_html(title, body, icon), unsafe_allow_html=True)


def page_header(title: str, caption: str, seasons: List[str]) -> str:
    """
    Page title, caption and the shared season picker (synced to the URL).

    Args:
        title (str): Page title.
        caption (str): One-line description.
        seasons (List[str]): Available seasons, newest first.

    Returns:
        str: The selected season.
    """
    if st.session_state.get("season") not in seasons:
        st.session_state.pop("season", None)

    left, right = st.columns([5, 2], gap="medium", vertical_alignment="bottom")
    with left:
        st.title(title, anchor=False)
        st.caption(caption)
    with right, st.container(horizontal=True, vertical_alignment="bottom", gap="small"):
        season = st.selectbox(
            "Season",
            seasons,
            key="season",
            bind="query-params",
            persist_state="session",
            width="stretch",
        )
        if st.button(
            "",
            icon=":material/refresh:",
            help="Reload data from the lakehouse",
            key=f"reload_{title}",
            width="content",
        ):
            st.cache_data.clear()
            st.rerun()
    return season


def set_query_param(name: str, value: Optional[str]) -> None:
    """Sets or removes a (non-widget) URL query parameter."""
    if value is None or value == "":
        if name in st.query_params:
            del st.query_params[name]
    else:
        st.query_params[name] = str(value)


def game_card(game: Dict[str, Any], key: str, selected: bool = False) -> bool:
    """
    A bordered scoreboard card with an "open box score" button.

    Args:
        game (Dict[str, Any]): Row of ``analytics.game_summaries``.
        key (str): Unique key for the button.
        selected (bool): Highlights the open game.

    Returns:
        bool: True when the button was clicked this run.
    """
    with st.container(border=True, key=f"card_{key}"):
        st.markdown(render_game_card_html(game), unsafe_allow_html=True)
        return st.button(
            "Viewing box score" if selected else "Box score",
            key=f"btn_{key}",
            icon=":material/receipt_long:",
            type="primary" if selected else "secondary",
            width="stretch",
        )


def game_log_table(log: pl.DataFrame) -> None:
    """Newest-first game log table for a player."""
    shown = log.sort(["game_date", "game_id"], descending=True).with_columns(
        [
            (pl.col("fgm").cast(pl.Utf8) + "-" + pl.col("fga").cast(pl.Utf8)).alias("fg"),
            (pl.col("3pm").cast(pl.Utf8) + "-" + pl.col("3pa").cast(pl.Utf8)).alias("tp"),
            (pl.col("ftm").cast(pl.Utf8) + "-" + pl.col("fta").cast(pl.Utf8)).alias("ft"),
        ]
    )
    cols = ["game_date", "opponent", "result", "pts", "reb", "ast", "stl", "blk", "tov", "fg", "tp", "ft"]
    if has_plus_minus(log):
        cols.append("plus_minus")
    st.dataframe(
        shown.select(cols),
        hide_index=True,
        width="stretch",
        height=min(400, 38 + 35 * len(shown)),
        column_config={
            "game_date": st.column_config.DateColumn("Date", format="MMM DD"),
            "opponent": st.column_config.TextColumn("Opp", width="small"),
            "result": st.column_config.TextColumn("Result", width="small"),
            "pts": st.column_config.NumberColumn("PTS", format="%d"),
            "reb": st.column_config.NumberColumn("REB", format="%d"),
            "ast": st.column_config.NumberColumn("AST", format="%d"),
            "stl": st.column_config.NumberColumn("STL", format="%d"),
            "blk": st.column_config.NumberColumn("BLK", format="%d"),
            "tov": st.column_config.NumberColumn("TOV", format="%d"),
            "fg": st.column_config.TextColumn("FG", width="small"),
            "tp": st.column_config.TextColumn("3P", width="small"),
            "ft": st.column_config.TextColumn("FT", width="small"),
            "plus_minus": st.column_config.NumberColumn("+/-", format="%+d"),
        },
    )


def _clear_player_param() -> None:
    set_query_param("player", None)


@st.dialog("Player profile", width="large", on_dismiss=_clear_player_param)
def player_profile_dialog(df: pl.DataFrame, player_id: str, season: str) -> None:
    """
    Modal with a player's season averages, trend and full game log.

    Args:
        df (pl.DataFrame): The full season (unfiltered) Gold rows.
        player_id (str): Player identifier.
        season (str): Season label.
    """
    line = player_season_line(df, player_id)
    if line is None:
        st.warning(f"No games found for player {player_id} in {season}.", icon=":material/search_off:")
        return

    log = player_game_log(df, player_id)
    st.markdown(render_player_header_html(line, season), unsafe_allow_html=True)

    has_pm = has_plus_minus(log)
    with st.container(horizontal=True, gap="small"):
        for label, value, help_text in [
            ("PPG", f"{line['pts']:.1f}", None),
            ("RPG", f"{line['reb']:.1f}", None),
            ("APG", f"{line['ast']:.1f}", None),
            (
                "+/- per game",
                fmt_signed(line["plus_minus"], True) if has_pm else "n/a",
                None if has_pm else "Plus/minus is not available for this player yet.",
            ),
            ("FG%", f"{line['pct_fg'] * 100:.1f}%", None),
            ("3P%", f"{line['pct_3'] * 100:.1f}%", None),
        ]:
            st.metric(label, value, border=True, help=help_text, width="stretch")

    st.subheader("Season trend")
    show_figure(build_player_trend_figure(log, window=5), key=f"trend_{player_id}")
    st.subheader("Game log")
    game_log_table(log)


def request_profile(player_id: str) -> None:
    """Callback: asks the current page to open a player's profile (via the URL)."""
    set_query_param("player", player_id)


def render_requested_profile(df: pl.DataFrame, season: str) -> None:
    """
    Opens the profile dialog when ``?player=<id>`` is set (or another page asked for it).

    Call once, at the end of a page, so the dialog opens at most once per run.

    Args:
        df (pl.DataFrame): The full season Gold rows.
        season (str): Season label.
    """
    pending = st.session_state.pop("_open_player", None)
    if pending:
        set_query_param("player", str(pending))
    pid = st.query_params.get("player")
    if pid:
        player_profile_dialog(df, str(pid), season)


def data_status_caption(df: pl.DataFrame) -> str:
    """One-line freshness caption for a season's data."""
    last = df["game_date"].max()
    games = df["game_id"].n_unique()
    return f"{games:,} games through {last:%b %d, %Y}"
