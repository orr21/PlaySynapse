"""Teams: ranked bar chart of one metric plus a sortable efficiency table."""

import data
import streamlit as st
from analytics import build_team_bar_chart, build_team_table, filter_by_teams
from components import data_status_caption, empty_state, page_header, show_figure

METRICS = {
    "PTS": ("pts", "Points per game", "", False),
    "Opp PTS": ("opp_pts", "Opponent points per game", "", False),
    "Net": ("net", "Average margin", "", True),
    "FG%": ("fg_pct", "Field goal %", "%", False),
    "3P%": ("pct_3", "Three-point %", "%", False),
    "REB": ("reb", "Rebounds per game", "", False),
    "AST": ("ast", "Assists per game", "", False),
    "TOV": ("tov", "Turnovers per game", "", False),
}

seasons = data.load_seasons_or_stop()
season = page_header("Teams", "Scoring, margins and shooting efficiency by team.", seasons)
df = data.load_season_or_stop(season)
st.caption(data_status_caption(df))

table = build_team_table(df)
all_teams = table["team"].sort().to_list()
if any(t not in all_teams for t in st.session_state.get("t_teams", [])):
    st.session_state.pop("t_teams", None)

with st.container(border=True):
    c_metric, c_teams = st.columns([3, 2], gap="medium")
    choice = (
        c_metric.segmented_control(
            "Rank by",
            list(METRICS),
            default="PTS",
            key="t_metric",
            bind="query-params",
            persist_state="session",
        )
        or "PTS"
    )
    teams = c_teams.multiselect(
        "Teams",
        all_teams,
        placeholder="All teams",
        key="t_teams",
        bind="query-params",
        persist_state="session",
    )

shown = filter_by_teams(table, teams)
if shown.is_empty():
    empty_state("No teams to show", "Clear the team filter to see the whole league.", "🏀")
    st.stop()

metric, label, suffix, signed = METRICS[choice]
chart_col, table_col = st.columns([4, 8], gap="large")
with chart_col, st.container(border=True):
    st.markdown(f"**{label}**")
    show_figure(
        build_team_bar_chart(shown, metric, label, suffix, signed),
        key=f"team_bar_{metric}",
    )

with table_col, st.container(border=True):
    st.markdown("**Efficiency table**")
    view = shown.with_columns(
        (shown["wins"].cast(str) + "-" + shown["losses"].cast(str)).alias("record")
    )
    st.dataframe(
        view.select(
            ["team", "record", "games", "pts", "opp_pts", "net", "reb", "ast", "tov",
             "fg_pct", "pct_3", "pct_ft"]
        ),
        hide_index=True,
        width="stretch",
        height=min(640, 38 + 35 * len(view)),
        column_config={
            "team": st.column_config.TextColumn("Team", width="small"),
            "record": st.column_config.TextColumn("W-L", width="small"),
            "games": st.column_config.NumberColumn("GP", format="%d"),
            "pts": st.column_config.NumberColumn("PTS", format="%.1f"),
            "opp_pts": st.column_config.NumberColumn("OPP", format="%.1f"),
            "net": st.column_config.NumberColumn("NET", format="%+.1f", help="Average margin"),
            "reb": st.column_config.NumberColumn("REB", format="%.1f"),
            "ast": st.column_config.NumberColumn("AST", format="%.1f"),
            "tov": st.column_config.NumberColumn("TOV", format="%.1f"),
            "fg_pct": st.column_config.NumberColumn("FG%", format="%.1f%%"),
            "pct_3": st.column_config.NumberColumn("3P%", format="%.1f%%"),
            "pct_ft": st.column_config.NumberColumn("FT%", format="%.1f%%"),
        },
    )
    st.caption("Click a column header to sort.")
