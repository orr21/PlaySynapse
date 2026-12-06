"""Games: pick a day, see scoreboards, open a box score."""

import data
import polars as pl
import streamlit as st
from analytics import box_score, game_summaries, has_plus_minus, team_game_totals
from components import (
    data_status_caption,
    empty_state,
    game_card,
    page_header,
    render_requested_profile,
    request_profile,
    set_query_param,
)

seasons = data.load_seasons_or_stop()
season = page_header("Games", "Scoreboard by day with full box scores.", seasons)
df = data.load_season_or_stop(season)
st.caption(data_status_caption(df))

summaries = game_summaries(df)
game_days = sorted(summaries["game_date"].unique().to_list())
first_day, last_day = game_days[0], game_days[-1]

# A game opened from another page (or a shared link) decides the day.
handoff = st.session_state.pop("_open_game", None)
if handoff:
    set_query_param("game", handoff)
linked = st.query_params.get("game")
if linked:
    match = summaries.filter(pl.col("game_id") == linked)
    if match.is_empty():
        set_query_param("game", None)
        linked = None
    elif handoff or "g_date" not in st.session_state:
        st.session_state["g_date"] = match["game_date"][0]

stale = st.session_state.get("g_date")
if stale is not None and not (first_day <= stale <= last_day):
    st.session_state.pop("g_date", None)


def _step_day(direction: int) -> None:
    current = st.session_state.get("g_date", last_day)
    if direction < 0:
        options = [d for d in game_days if d < current]
        target = options[-1] if options else None
    else:
        options = [d for d in game_days if d > current]
        target = options[0] if options else None
    if target is not None:
        st.session_state["g_date"] = target
        set_query_param("game", None)


def _jump_latest() -> None:
    st.session_state["g_date"] = last_day
    set_query_param("game", None)


def _open_game(game_id: str) -> None:
    set_query_param("game", game_id)


# ---- Day picker ------------------------------------------------------------
with st.container(border=True):
    with st.container(horizontal=True, vertical_alignment="bottom", gap="small"):
        st.button(
            "",
            icon=":material/chevron_left:",
            help="Previous game day",
            key="g_prev",
            on_click=_step_day,
            args=(-1,),
            width="content",
        )
        day = st.date_input(
            "Game day",
            value=last_day,
            min_value=first_day,
            max_value=last_day,
            format="YYYY-MM-DD",
            key="g_date",
            bind="query-params",
            persist_state="session",
            width="stretch",
        )
        st.button(
            "",
            icon=":material/chevron_right:",
            help="Next game day",
            key="g_next",
            on_click=_step_day,
            args=(1,),
            width="content",
        )
        st.button(
            "Latest",
            icon=":material/last_page:",
            help="Jump to the latest game day",
            key="g_latest",
            on_click=_jump_latest,
            width="content",
        )

day_games = summaries.filter(pl.col("game_date") == day)
if day_games.is_empty():
    nearest = min(game_days, key=lambda d: abs((d - day).days))
    empty_state(
        f"No games on {day:%A, %b %d}",
        f"The closest game day is {nearest:%b %d}. Use Previous / Next to jump between game days.",
        "📅",
    )
    st.stop()

selected = st.query_params.get("game")
if selected not in set(day_games["game_id"].to_list()):
    selected = day_games["game_id"][0]

st.subheader(f"{len(day_games)} game{'s' if len(day_games) != 1 else ''} · {day:%A, %b %d}")
rows = list(day_games.iter_rows(named=True))
for start in range(0, len(rows), 3):
    cols = st.columns(3, gap="medium")
    for col, game in zip(cols, rows[start : start + 3], strict=False):
        with col:
            if game_card(game, key=f"g_{game['game_id']}", selected=game["game_id"] == selected):
                _open_game(game["game_id"])
                selected = game["game_id"]

# ---- Box score -------------------------------------------------------------
game = next(g for g in rows if g["game_id"] == selected)
team_a, team_b = game["team_a"], game["team_b"]
totals = team_game_totals(df.filter(pl.col("game_id") == selected))

st.subheader(f"Box score · {team_a} vs {team_b}")
with st.container(border=True):
    head = st.columns(2, gap="medium")
    for col, team, pts in ((head[0], team_a, game["pts_a"]), (head[1], team_b, game["pts_b"])):
        col.metric(
            team,
            "—" if pts is None else str(pts),
            delta="Winner" if game["winner"] == team else None,
            delta_color="off",
            delta_arrow="off",
            border=False,
        )

    lines = {r["team"]: r for r in totals.iter_rows(named=True)}
    comp_rows = []
    for label, key, pct in [
        ("FG%", "fg_pct", True),
        ("3P%", "pct_3", True),
        ("FT%", "pct_ft", True),
        ("Rebounds", "reb", False),
        ("Assists", "ast", False),
        ("Steals", "stl", False),
        ("Blocks", "blk", False),
        ("Turnovers", "tov", False),
    ]:
        row = {"Team totals": label}
        for team in (team_a, team_b):
            val = lines.get(team, {}).get(key)
            row[team] = "—" if val is None else (f"{val * 100:.1f}%" if pct else str(val))
        comp_rows.append(row)
    st.dataframe(pl.DataFrame(comp_rows), hide_index=True, width="stretch")

show_pm = has_plus_minus(df)
team_tabs = st.tabs([f"{team_a}", f"{team_b}"])
for tab, team in zip(team_tabs, (team_a, team_b), strict=False):
    with tab:
        lines_df = box_score(df, selected, team)
        if lines_df.is_empty():
            empty_state(f"No player lines for {team}", "This team's box score has not landed yet.", "🧾")
            continue
        cols = ["player_name", "pts", "reb", "ast", "stl", "blk", "tov", "fg", "tp", "ft"]
        if show_pm:
            cols.append("plus_minus")
        event = st.dataframe(
            lines_df.select(cols),
            hide_index=True,
            width="stretch",
            height=min(520, 38 + 35 * len(lines_df)),
            key=f"box_{selected}_{team}",
            on_select="rerun",
            selection_mode="single-row",
            column_config={
                "player_name": st.column_config.TextColumn("Player", width="medium"),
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
        if event.selection.rows:
            who = lines_df.row(event.selection.rows[0], named=True)
            st.button(
                f"Open profile: {who['player_name']}",
                key=f"open_{selected}_{team}",
                icon=":material/person:",
                on_click=request_profile,
                args=(str(who["player_id"]),),
            )
        else:
            st.caption("Select a row to open that player's profile.")

render_requested_profile(df, season)
