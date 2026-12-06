"""Overview: season KPI tiles, leaders and recent games."""

import data
import streamlit as st
from analytics import (
    aggregate_season_averages,
    game_summaries,
    has_plus_minus,
    leaders,
    min_games_threshold,
    season_kpis,
)
from components import (
    GAMES_PAGE,
    PLAYERS_PAGE,
    data_status_caption,
    empty_state,
    game_card,
    page_header,
)
from html_cards import render_leader_card_html

seasons = data.load_seasons_or_stop()
season = page_header(
    "Overview", "League snapshot: season pace, leaders and the latest results.", seasons
)
df = data.load_season_or_stop(season)
st.caption(data_status_caption(df))

# ---- KPI tiles -------------------------------------------------------------
kpi = season_kpis(df)
tiles = st.columns(4, gap="medium")
with tiles[0]:
    st.metric(
        "Games played",
        f"{kpi['games']:,}",
        delta=f"{kpi['games_last_day']} on {kpi['last_date']:%b %d}",
        delta_color="off",
        delta_arrow="off",
        chart_data=kpi["games_series"],
        chart_type="bar",
        border=True,
        help=f"{kpi['players']:,} players across {kpi['teams']} teams.",
    )


def _tile(col, label: str, key: str, unit: str, help_text: str) -> None:
    item = kpi[key]
    delta = item["delta"]
    with col:
        st.metric(
            label,
            f"{item['value']:.1f}{unit}",
            delta=None if delta is None else f"{delta:+.1f}{unit if unit == '%' else ''}",
            delta_description="last 7 game days vs season",
            chart_data=item["series"],
            chart_type="line",
            border=True,
            help=help_text,
        )


_tile(tiles[1], "Points per team", "avg_pts", "", "Average team score per game.")
_tile(tiles[2], "FG%", "fg_pct", "%", "League field goal percentage.")
_tile(tiles[3], "3P%", "pct_3", "%", "League three-point percentage.")

# ---- Leaders ---------------------------------------------------------------
agg = aggregate_season_averages(df)
min_gp = min_games_threshold(agg)
top = leaders(agg, min_gp=min_gp)
pm_ready = has_plus_minus(df)

st.subheader("Season leaders")
st.caption(f"Per-game averages · minimum {min_gp} games played")
cards = [
    ("pts", "Points", "PPG", False),
    ("reb", "Rebounds", "RPG", False),
    ("ast", "Assists", "APG", False),
    ("plus_minus", "Plus / minus", "+/- per game", True),
]
leader_cols = st.columns(4, gap="medium")
for col, (metric, label, unit, signed) in zip(leader_cols, cards, strict=False):
    rows = top.get(metric, []) if (metric != "plus_minus" or pm_ready) else []
    with col, st.container(border=True):
        st.markdown(render_leader_card_html(label, unit, rows, signed), unsafe_allow_html=True)
        if not rows and metric == "plus_minus":
            st.caption("Plus/minus has not been published for this season yet.")
        elif rows and st.button(
            "Open profile",
            key=f"lead_{metric}",
            type="tertiary",
            icon=":material/person:",
        ):
            st.session_state["_open_player"] = rows[0]["player_id"]
            st.switch_page(PLAYERS_PAGE)

# ---- Recent games ----------------------------------------------------------
st.subheader("Recent games")
games = game_summaries(df)
recent = games.head(6)
if recent.is_empty():
    empty_state("No games yet", "Games appear here once the Gold layer has box scores.", "🏀")
else:
    st.caption(f"Latest results through {games['game_date'].max():%b %d}")
    for start in range(0, len(recent), 3):
        row_cols = st.columns(3, gap="medium")
        for col, game in zip(row_cols, recent.slice(start, 3).iter_rows(named=True), strict=False):
            with col:
                if game_card(game, key=f"ov_{game['game_id']}"):
                    st.session_state["_open_game"] = game["game_id"]
                    st.switch_page(GAMES_PAGE)
