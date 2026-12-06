"""Players: filterable leaderboard, comparison panel, efficiency map and profiles."""

from typing import List

import data
import polars as pl
import streamlit as st
from analytics import (
    COMPARISON_PALETTE,
    aggregate_season_averages,
    build_radar_figure,
    build_scoring_efficiency_chart,
    filter_by_dates,
    filter_by_teams,
    filter_players,
    has_plus_minus,
)
from components import (
    data_status_caption,
    empty_state,
    page_header,
    render_requested_profile,
    request_profile,
    show_figure,
)
from html_cards import render_player_card_html

MODES = ["Season averages", "Per game"]

seasons = data.load_seasons_or_stop()
season = page_header(
    "Players", "Leaderboard, side-by-side comparison and full player profiles.", seasons
)
df = data.load_season_or_stop(season)
st.caption(data_status_caption(df))

min_d, max_d = df["game_date"].min(), df["game_date"].max()
all_teams = sorted({str(t) for t in df["team"].drop_nulls().unique().to_list() if t})

# Drop stale filter state that no longer fits this season (e.g. after switching season).
stale = st.session_state.get("p_dates")
if isinstance(stale, (tuple, list)) and stale and not all(min_d <= d <= max_d for d in stale):
    st.session_state.pop("p_dates", None)
if any(t not in all_teams for t in st.session_state.get("p_teams", [])):
    st.session_state.pop("p_teams", None)


def _reset_filters() -> None:
    st.session_state["p_mode"] = MODES[0]
    st.session_state["p_teams"] = []
    st.session_state["p_dates"] = (min_d, max_d)
    st.session_state["p_q"] = ""


# ---- Filter bar ------------------------------------------------------------
with st.container(border=True):
    c_mode, c_teams, c_dates, c_search = st.columns([1.4, 1.6, 1.5, 1.5], gap="medium")
    mode = (
        c_mode.segmented_control(
            "View",
            MODES,
            default=MODES[0],
            key="p_mode",
            bind="query-params",
            persist_state="session",
            width="stretch",
        )
        or MODES[0]
    )
    teams: List[str] = c_teams.multiselect(
        "Teams",
        all_teams,
        placeholder="All teams",
        key="p_teams",
        bind="query-params",
        persist_state="session",
    )
    date_range = c_dates.date_input(
        "Dates",
        value=(min_d, max_d),
        min_value=min_d,
        max_value=max_d,
        format="YYYY-MM-DD",
        key="p_dates",
        bind="query-params",
        persist_state="session",
    )
    query = c_search.text_input(
        "Search player",
        placeholder="e.g. Jokic",
        key="p_q",
        bind="query-params",
        persist_state="session",
    )

is_aggregated = mode == MODES[0]
start, end = (
    (date_range[0], date_range[-1]) if isinstance(date_range, (tuple, list)) and date_range else (min_d, max_d)
)
if isinstance(date_range, (tuple, list)) and len(date_range) == 1:
    end = max_d

filtered = filter_by_dates(df, start, end)
filtered = filter_by_teams(filtered, teams)
filtered = filter_players(filtered, query)

if filtered.is_empty():
    empty_state(
        "No players match these filters",
        "Try a different spelling, remove a team or widen the date range.",
        "🔍",
    )
    st.button("Reset filters", on_click=_reset_filters, icon=":material/restart_alt:")
    st.stop()

final = (
    aggregate_season_averages(filtered)
    if is_aggregated
    else filtered.sort(["pts", "game_date"], descending=True)
)
show_pm = has_plus_minus(df)

active = []
if teams:
    active.append(f"{len(teams)} team{'s' if len(teams) != 1 else ''}")
if (start, end) != (min_d, max_d):
    active.append(f"{start:%b %d} – {end:%b %d}")
if query.strip():
    active.append(f"“{query.strip()}”")
meta = st.columns([6, 1.2], vertical_alignment="center")
meta[0].caption(
    f"{len(final):,} {'players' if is_aggregated else 'game lines'} · "
    f"{filtered['game_id'].n_unique():,} games"
    + (f" · filtered by {', '.join(active)}" if active else "")
)
if active:
    meta[1].button(
        "Reset", on_click=_reset_filters, icon=":material/restart_alt:", type="tertiary", width="stretch"
    )

tab_board, tab_map = st.tabs(["Leaderboard", "Efficiency map"])

# ---- Leaderboard + comparison ---------------------------------------------
with tab_board:
    display = final.with_columns(
        [
            (pl.col("pct_fg") * 100.0).round(1),
            (pl.col("pct_3") * 100.0).round(1),
            (pl.col("pct_ft") * 100.0).round(1),
        ]
    )
    cols = ["player_name", "team"]
    if is_aggregated:
        cols += ["gp", "pts", "reb", "ast", "stl", "blk", "tov"]
    else:
        cols += ["opponent", "game_date", "pts", "reb", "ast", "stl", "blk", "tov"]
    if show_pm:
        cols.append("plus_minus")
    cols += ["pct_fg", "pct_3", "pct_ft"]
    num_fmt = "%.1f" if is_aggregated else "%d"
    pm_fmt = "%+.1f" if is_aggregated else "%+d"

    event = st.dataframe(
        display.select(cols),
        width="stretch",
        hide_index=True,
        height=420,
        key="players_table",
        on_select="rerun",
        selection_mode="multi-row",
        column_config={
            "player_name": st.column_config.TextColumn("Player", width="medium"),
            "team": st.column_config.TextColumn("Team", width="small"),
            "opponent": st.column_config.TextColumn("Opp", width="small"),
            "game_date": st.column_config.DateColumn("Date", format="MMM DD"),
            "gp": st.column_config.NumberColumn("GP", format="%d", help="Games played"),
            "pts": st.column_config.NumberColumn("PPG" if is_aggregated else "PTS", format=num_fmt),
            "reb": st.column_config.NumberColumn("RPG" if is_aggregated else "REB", format=num_fmt),
            "ast": st.column_config.NumberColumn("APG" if is_aggregated else "AST", format=num_fmt),
            "stl": st.column_config.NumberColumn("STL", format=num_fmt),
            "blk": st.column_config.NumberColumn("BLK", format=num_fmt),
            "tov": st.column_config.NumberColumn("TOV", format=num_fmt),
            "plus_minus": st.column_config.NumberColumn("+/-", format=pm_fmt, help="Plus/minus"),
            "pct_fg": st.column_config.ProgressColumn(
                "FG%", format="%.1f%%", min_value=0, max_value=100, help="Field goal %"
            ),
            "pct_3": st.column_config.NumberColumn("3P%", format="%.1f%%"),
            "pct_ft": st.column_config.NumberColumn("FT%", format="%.1f%%"),
        },
    )
    if not show_pm:
        st.caption("+/- will appear here once plus/minus is published for this season.")

    selected_rows = event.selection.rows[:4]
    if selected_rows:
        picked = [final.row(i, named=True) for i in selected_rows]
        st.subheader("Comparison")
        if len(event.selection.rows) > 4:
            st.info(f"Showing the first 4 of {len(event.selection.rows)} selected rows.")
        radar_col, cards_col = st.columns([5, 6], gap="large")
        with radar_col, st.container(border=True):
            show_figure(
                build_radar_figure(picked, is_aggregated=is_aggregated),
                key="radar_compare_" + "_".join(str(i) for i in selected_rows),
            )
        with cards_col:
            card_cols = st.columns(2 if len(picked) > 1 else 1, gap="medium")
            for idx, player in enumerate(picked):
                with card_cols[idx % len(card_cols)]:
                    st.markdown(
                        render_player_card_html(
                            player, COMPARISON_PALETTE[idx % len(COMPARISON_PALETTE)], is_aggregated
                        ),
                        unsafe_allow_html=True,
                    )
                    st.button(
                        "Profile",
                        key=f"profile_{idx}_{player['player_id']}",
                        icon=":material/person:",
                        on_click=request_profile,
                        args=(str(player["player_id"]),),
                        width="stretch",
                    )
    else:
        empty_state(
            "Compare players",
            "Tick up to 4 rows in the table to overlay their radars and shooting splits, "
            "then open a profile for the full game log and trend.",
            "👆",
        )

# ---- Efficiency map --------------------------------------------------------
with tab_map:
    st.caption(
        "Top 40 scorers in the current filters. Bubble size is rebounds + assists; "
        "players ticked in the leaderboard are highlighted."
    )
    highlighted = [str(final.row(i, named=True)["player_id"]) for i in selected_rows]
    show_figure(
        build_scoring_efficiency_chart(final, is_aggregated=is_aggregated, highlight_ids=highlighted),
        key="scoring_efficiency",
    )

render_requested_profile(df, season)
