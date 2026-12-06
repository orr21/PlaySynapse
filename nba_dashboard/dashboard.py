"""
NBA Gold Analytics Dashboard (Streamlit).

Visualizes data from the Gold layer (Delta Lake on Amazon S3 / LocalStack) with season/day/game/team/player
filtering, Season Averages vs Game Performances views, KPI summary cards, overlaid
multi-player radar comparisons, scoring-efficiency visuals, and team breakdowns.
"""

import html
import os
from typing import Dict, List

import polars as pl
import streamlit as st
from deltalake import DeltaTable

from analytics import (
    COMPARISON_PALETTE,
    NBA_GOLD,
    aggregate_season_averages,
    build_radar_figure,
    build_scoring_efficiency_chart,
    build_team_scoring_chart,
    build_team_summary_df,
    compute_kpis,
    fill_metric_nulls,
    filter_by_teams,
    filter_players,
    render_player_card_html,
)

__all__ = ["fill_metric_nulls", "filter_players"]

st.set_page_config(
    page_title="PlaySynapse · NBA Gold Analytics",
    page_icon="🏀",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown(
    f"""
    <style>
    .block-container {{
        padding-top: 1.5rem;
        padding-bottom: 2.5rem;
    }}
    .ps-hero {{
        background: linear-gradient(135deg, #141A24 0%, #0E131B 100%);
        border: 1px solid #243042;
        border-left: 4px solid {NBA_GOLD};
        border-radius: 10px;
        padding: 1rem 1.25rem;
        margin-bottom: 1rem;
    }}
    .ps-hero-title {{
        font-size: 1.65rem;
        font-weight: 800;
        color: #F0F6FC;
        margin: 0;
        letter-spacing: -0.02em;
    }}
    .ps-hero-sub {{
        color: #94A3B8;
        font-size: 0.92rem;
        margin-top: 0.25rem;
    }}
    .ps-pills {{
        display: flex;
        flex-wrap: wrap;
        gap: 0.45rem;
        margin-top: 0.65rem;
    }}
    .ps-pill {{
        background: #1C2534;
        border: 1px solid #2C3B52;
        color: #CBD5E1;
        font-size: 0.78rem;
        padding: 0.2rem 0.6rem;
        border-radius: 999px;
    }}
    .ps-pill b {{
        color: {NBA_GOLD};
    }}
    div[data-testid="stMetric"] {{
        background: #141A24;
        border: 1px solid #222C3C;
        border-radius: 10px;
        padding: 0.85rem 1rem;
    }}
    .ps-player-card {{
        background: #141A24;
        border: 1px solid #243042;
        border-radius: 10px;
        padding: 0.9rem 1rem;
        margin-bottom: 0.75rem;
    }}
    .ps-card-head {{
        display: flex;
        align-items: center;
        gap: 0.75rem;
        margin-bottom: 0.75rem;
    }}
    .ps-card-avatar {{
        width: 58px;
        height: 44px;
        object-fit: cover;
        border-radius: 6px;
        background: #0B0E14;
        border: 1px solid #263244;
    }}
    .ps-card-name {{
        font-size: 1.05rem;
        font-weight: 800;
        line-height: 1.2;
    }}
    .ps-card-sub {{
        font-size: 0.8rem;
        color: #94A3B8;
        margin-top: 0.15rem;
    }}
    .ps-card-grid {{
        display: grid;
        grid-template-columns: repeat(4, 1fr);
        gap: 0.4rem;
        margin-bottom: 0.65rem;
    }}
    .ps-stat-pill {{
        background: #0B0E14;
        border: 1px solid #1E293B;
        border-radius: 6px;
        padding: 0.35rem 0.25rem;
        text-align: center;
    }}
    .ps-stat-val {{
        display: block;
        font-size: 1.02rem;
        font-weight: 700;
        color: #F8FAFC;
    }}
    .ps-stat-lbl {{
        display: block;
        font-size: 0.68rem;
        color: #94A3B8;
        letter-spacing: 0.04em;
    }}
    .ps-card-splits {{
        display: flex;
        justify-content: space-between;
        font-size: 0.78rem;
        color: #CBD5E1;
        border-top: 1px solid #1E293B;
        padding-top: 0.5rem;
    }}
    .ps-hint-box {{
        background: #141A24;
        border: 1px dashed #334155;
        border-radius: 10px;
        padding: 1.1rem 1.25rem;
        color: #CBD5E1;
        font-size: 0.92rem;
        margin-top: 0.5rem;
    }}
    .ps-empty-box {{
        background: #141A24;
        border: 1px solid #2C3B52;
        border-radius: 10px;
        padding: 2rem 1.5rem;
        text-align: center;
        color: #CBD5E1;
        margin-top: 1rem;
    }}
    </style>
    """,
    unsafe_allow_html=True,
)

S3_GOLD_BUCKET = os.getenv("S3_GOLD_BUCKET", "playsynapse-gold-local").strip() or "playsynapse-gold-local"
GOLD_PATH = os.getenv("GOLD_DELTA_PATH", f"s3://{S3_GOLD_BUCKET}/nba/pbp/")
CACHE_TTL = 3600


def get_storage_options() -> Dict[str, str]:
    """
    Builds Delta Lake / Polars storage options for Amazon S3 or LocalStack S3.
    """
    opts: Dict[str, str] = {
        "AWS_REGION": os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION") or "us-east-1",
    }

    endpoint = os.getenv("AWS_ENDPOINT_URL", "").strip()
    if endpoint:
        opts["AWS_ENDPOINT_URL"] = endpoint
        if endpoint.startswith("http://"):
            opts["AWS_ALLOW_HTTP"] = "true"

    access_key = os.getenv("AWS_ACCESS_KEY_ID", "").strip()
    secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "").strip()
    if access_key and secret_key:
        opts["AWS_ACCESS_KEY_ID"] = access_key
        opts["AWS_SECRET_ACCESS_KEY"] = secret_key

    session_token = os.getenv("AWS_SESSION_TOKEN", "").strip()
    if session_token:
        opts["AWS_SESSION_TOKEN"] = session_token

    return opts


@st.cache_data(ttl=CACHE_TTL)
def get_seasons() -> List[str]:
    """
    Lists the available seasons using only the Delta transaction log.
    """
    table = DeltaTable(GOLD_PATH, storage_options=get_storage_options())
    actions = pl.DataFrame(table.get_add_actions(flatten=True))
    seasons_col = actions["partition.season"].drop_nulls().cast(pl.Utf8).unique()
    return seasons_col.sort(descending=True).to_list()


@st.cache_data(ttl=CACHE_TTL, max_entries=2)
def get_season_data(season: str) -> pl.DataFrame:
    """
    Loads the Gold play-by-play rows of a single season.
    """
    lf = pl.scan_delta(GOLD_PATH, storage_options=get_storage_options())
    df = lf.filter(pl.col("season") == season).collect()
    df = df.with_columns(
        [
            pl.col("game_date").cast(pl.Date),
            pl.col("season").cast(pl.Utf8),
            pl.col("game_id").cast(pl.Utf8).str.strip_chars(),
            pl.col("player_id").cast(pl.Utf8),
        ]
    )
    return fill_metric_nulls(df)


def _reset_filters() -> None:
    st.session_state["view_mode_key"] = "Game Performances"
    st.session_state["teams_key"] = []
    st.session_state["use_date_key"] = False
    st.session_state["sel_game"] = "ALL"
    st.session_state["search_key"] = ""


def _render_filter_pills(
    season: str,
    view_mode: str,
    game_label: str,
    teams: List[str],
    search: str,
    date_label: str,
) -> str:
    pills = [
        f"<span class='ps-pill'><b>Season:</b> {html.escape(season)}</span>",
        f"<span class='ps-pill'><b>Mode:</b> {html.escape(view_mode)}</span>",
    ]
    if date_label:
        pills.append(
            f"<span class='ps-pill'><b>Date:</b> {html.escape(date_label)}</span>"
        )
    if game_label != "All games":
        pills.append(
            f"<span class='ps-pill'><b>Game:</b> {html.escape(game_label)}</span>"
        )
    if teams:
        joined = ", ".join(teams[:5]) + ("…" if len(teams) > 5 else "")
        pills.append(
            f"<span class='ps-pill'><b>Teams:</b> {html.escape(joined)}</span>"
        )
    if search.strip():
        pills.append(
            f"<span class='ps-pill'><b>Player:</b> “{html.escape(search.strip())}”</span>"
        )
    return f"<div class='ps-pills'>{''.join(pills)}</div>"


# --------------------------------------------------------------------------
# Sidebar Controls
# --------------------------------------------------------------------------
st.sidebar.title("🏀 NBA Control Panel")

btn_col1, btn_col2 = st.sidebar.columns(2)
with btn_col1:
    if st.button("🔄 Reload", use_container_width=True):
        st.cache_data.clear()
        st.rerun()
with btn_col2:
    if st.button("↺ Reset", use_container_width=True):
        _reset_filters()
        st.rerun()

st.sidebar.divider()

try:
    seasons = get_seasons()
except Exception as e:
    st.error(f"Error loading Delta Lake: {e}")
    seasons = []

if not seasons:
    st.error("Could not load data from Gold layer.")
    st.stop()

sel_season = st.sidebar.selectbox("📅 Season", seasons, key="season_key")

try:
    df_season = get_season_data(sel_season)
except Exception as e:
    st.error(f"Error loading Delta Lake: {e}")
    st.stop()

view_mode = st.sidebar.radio(
    "📊 View Mode",
    options=["Game Performances", "Season Averages"],
    horizontal=True,
    key="view_mode_key",
)
is_aggregated = view_mode == "Season Averages"

available_teams = sorted(
    {str(t) for t in df_season["team"].drop_nulls().unique().to_list() if t}
)
selected_teams = st.sidebar.multiselect(
    "🏀 Teams",
    options=available_teams,
    placeholder="All teams",
    key="teams_key",
)

use_date = st.sidebar.checkbox(
    "Filter by specific day", value=False, key="use_date_key"
)
date_label = ""
if use_date:
    min_d = df_season["game_date"].min()
    max_d = df_season["game_date"].max()
    sel_date = st.sidebar.date_input(
        "Day",
        value=max_d,
        min_value=min_d,
        max_value=max_d,
        key="date_key",
    )
    df_period = df_season.filter(pl.col("game_date") == sel_date)
    date_label = sel_date.strftime("%d/%m/%Y")
else:
    df_period = df_season

df_period = filter_by_teams(df_period, selected_teams)

games_meta = df_period.unique(subset=["game_id"]).sort(
    ["game_date", "team"], descending=True
)
game_map = {"ALL": "All games"}
for row in games_meta.iter_rows(named=True):
    gid = row["game_id"]
    t1, t2 = sorted([str(row["team"]), str(row["opponent"])])
    d_str = row["game_date"].strftime("%d/%m")
    game_map[gid] = f"{t1} vs {t2} ({d_str})"

available_ids = list(game_map.keys())
if st.session_state.get("sel_game") not in available_ids:
    st.session_state["sel_game"] = "ALL"

if is_aggregated:
    selected_game_id = "ALL"
    st.sidebar.caption("Game filter applies in Game Performances mode.")
else:
    selected_game_id = st.sidebar.selectbox(
        "🏟️ Select Game",
        options=available_ids,
        format_func=lambda x: game_map[x],
        key="sel_game",
    )

df_filtered = (
    df_period.filter(pl.col("game_id") == selected_game_id)
    if selected_game_id != "ALL"
    else df_period
)

search = st.sidebar.text_input(
    "🔍 Search player",
    placeholder="e.g. LeBron, Jokic...",
    key="search_key",
)
df_filtered = filter_players(df_filtered, search)

if is_aggregated:
    df_final = aggregate_season_averages(df_filtered)
else:
    df_final = df_filtered.sort("pts", descending=True)

st.sidebar.markdown("---")
with st.sidebar.expander("📚 Glossary & Benchmarks", expanded=False):
    st.markdown(
        """
        **Data Source:** NBA Stats API (Gold Delta Lake)

        **Box Score Metrics:**
        * **PTS / PPG**: Points Scored (or per game)
        * **REB / RPG**: Total Rebounds
        * **AST / APG**: Assists
        * **STL / BLK**: Steals & Blocks (**DEF** = STL + BLK)
        * **TOV**: Turnovers
        * **FG% / 3P% / FT%**: Field Goal, 3-Point & Free Throw %

        **Radar Chart Benchmarks (100%):**
        * 🎯 **PTS**: 40+ · 🏀 **REB**: 15+ · 🤝 **AST**: 12+
        * 🛡️ **DEF**: 6+ · 🔥 **EFF**: 100% FG
        """
    )

# --------------------------------------------------------------------------
# Main Dashboard Area
# --------------------------------------------------------------------------
filter_pills_html = _render_filter_pills(
    season=sel_season,
    view_mode=view_mode,
    game_label=game_map.get(selected_game_id, "All games"),
    teams=selected_teams,
    search=search,
    date_label=date_label,
)

st.markdown(
    f"""
    <div class="ps-hero">
      <div class="ps-hero-title">🏟️ PlaySynapse · NBA Gold Analytics</div>
      <div class="ps-hero-sub">Historical lakehouse explorer for player box scores, efficiency splits, and multi-player comparisons.</div>
      {filter_pills_html}
    </div>
    """,
    unsafe_allow_html=True,
)

if df_final.is_empty():
    st.markdown(
        """
        <div class="ps-empty-box">
          <h3 style="margin-top:0;">No matching player records</h3>
          <p style="color:#94A3B8; margin-bottom:0;">
            Try clearing your player search, broadening team/date filters, or clicking <b>↺ Reset</b> in the sidebar.
          </p>
        </div>
        """,
        unsafe_allow_html=True,
    )
    st.stop()

unique_games = (
    int(df_filtered["game_id"].n_unique()) if "game_id" in df_filtered.columns else 0
)
kpis = compute_kpis(df_final, is_aggregated=is_aggregated, total_games=unique_games)

k1, k2, k3, k4 = st.columns(4)
with k1:
    label = "Players (GP Scope)" if is_aggregated else "Games / Performances"
    value = (
        f"{kpis['records_count']:,} players"
        if is_aggregated
        else f"{kpis['games_count']:,} games"
    )
    delta = (
        f"{kpis['games_count']:,} games covered"
        if is_aggregated
        else f"{kpis['records_count']:,} player lines · {kpis['avg_fg_pct']*100:.1f}% FG"
    )
    st.metric(label, value, delta=delta, delta_color="off")

with k2:
    top_pts = kpis["top_scorer"]
    if top_pts:
        unit = "PPG" if is_aggregated else "PTS"
        val_fmt = f"{top_pts['pts']:.1f} {unit}" if is_aggregated else f"{int(top_pts['pts'])} {unit}"
        st.metric(
            "Scoring Leader",
            val_fmt,
            delta=f"{top_pts['name']} ({top_pts['team']})",
            delta_color="off",
        )

with k3:
    top_ast = kpis["top_playmaker"]
    if top_ast:
        unit = "APG" if is_aggregated else "AST"
        val_fmt = f"{top_ast['ast']:.1f} {unit}" if is_aggregated else f"{int(top_ast['ast'])} {unit}"
        st.metric(
            "Playmaking Leader",
            val_fmt,
            delta=f"{top_ast['name']} ({top_ast['team']})",
            delta_color="off",
        )

with k4:
    top_reb = kpis["top_rebounder"]
    if top_reb:
        unit = "RPG" if is_aggregated else "REB"
        val_fmt = f"{top_reb['reb']:.1f} {unit}" if is_aggregated else f"{int(top_reb['reb'])} {unit}"
        st.metric(
            "Rebounding Leader",
            val_fmt,
            delta=f"{top_reb['name']} ({top_reb['team']})",
            delta_color="off",
        )

tab_board, tab_visuals, tab_teams = st.tabs(
    ["📋 Leaderboard & Comparison", "📈 Visual Insights", "🏆 Team Breakdown"]
)

with tab_board:
    st.caption(
        f"Showing {len(df_final):,} {'players' if is_aggregated else 'box score records'}. "
        "Select up to 4 rows to compare side-by-side."
    )

    df_display = df_final.with_columns(
        [
            (pl.col("pct_fg") * 100.0).round(1).alias("pct_fg"),
            (pl.col("pct_3") * 100.0).round(1).alias("pct_3"),
            (pl.col("pct_ft") * 100.0).round(1).alias("pct_ft"),
        ]
    )

    if is_aggregated:
        display_cols = [
            "player_name",
            "team",
            "gp",
            "pts",
            "reb",
            "ast",
            "stl",
            "blk",
            "tov",
            "pct_fg",
            "pct_3",
            "pct_ft",
        ]
    else:
        display_cols = [
            "player_name",
            "team",
            "pts",
            "reb",
            "ast",
            "stl",
            "blk",
            "tov",
            "pct_fg",
            "pct_3",
            "pct_ft",
            "game_date",
        ]
        if selected_game_id == "ALL":
            display_cols.insert(2, "opponent")

    num_fmt = "%.1f" if is_aggregated else "%d"
    event = st.dataframe(
        df_display.select(display_cols),
        width="stretch",
        hide_index=True,
        on_select="rerun",
        selection_mode="multi-row",
        height=470,
        column_config={
            "player_name": st.column_config.TextColumn("Player", width="medium"),
            "team": st.column_config.TextColumn("Team", width="small"),
            "opponent": st.column_config.TextColumn("Opp", width="small"),
            "gp": st.column_config.NumberColumn("GP", format="%d", help="Games Played"),
            "pts": st.column_config.NumberColumn("PPG" if is_aggregated else "PTS", format=num_fmt),
            "reb": st.column_config.NumberColumn("RPG" if is_aggregated else "REB", format=num_fmt),
            "ast": st.column_config.NumberColumn("APG" if is_aggregated else "AST", format=num_fmt),
            "stl": st.column_config.NumberColumn("STL", format=num_fmt),
            "blk": st.column_config.NumberColumn("BLK", format=num_fmt),
            "tov": st.column_config.NumberColumn("TOV", format=num_fmt),
            "pct_fg": st.column_config.ProgressColumn(
                "FG%",
                format="%.1f%%",
                min_value=0,
                max_value=100,
                help="Field Goal Percentage",
            ),
            "pct_3": st.column_config.NumberColumn("3P%", format="%.1f%%"),
            "pct_ft": st.column_config.NumberColumn("FT%", format="%.1f%%"),
            "game_date": st.column_config.DateColumn("Date", format="DD/MM/YY"),
        },
    )

    selected_indices = event.selection.rows
    if selected_indices:
        st.divider()
        st.subheader("📊 Player Comparison")
        if len(selected_indices) > 4:
            st.info(
                f"Showing the first 4 of {len(selected_indices)} selected players."
            )

        selected_players = [
            df_final.row(idx, named=True) for idx in selected_indices[:4]
        ]

        radar_col, cards_col = st.columns([5, 6], gap="large")
        with radar_col:
            radar_fig = build_radar_figure(
                selected_players, is_aggregated=is_aggregated
            )
            st.plotly_chart(
                radar_fig,
                width="stretch",
                key=f"radar_compare_{'_'.join(str(i) for i in selected_indices[:4])}",
            )
        with cards_col:
            card_cols = st.columns(min(2, len(selected_players)))
            for idx, player_row in enumerate(selected_players):
                accent = COMPARISON_PALETTE[idx % len(COMPARISON_PALETTE)]
                with card_cols[idx % 2]:
                    st.markdown(
                        render_player_card_html(
                            player_row, accent_color=accent, is_aggregated=is_aggregated
                        ),
                        unsafe_allow_html=True,
                    )
    else:
        st.markdown(
            """
            <div class="ps-hint-box">
              👆 <b>Compare Players:</b> Click checkboxes on up to <b>4 rows</b> in the leaderboard above to overlay their performance radars and shooting splits side-by-side.
            </div>
            """,
            unsafe_allow_html=True,
        )

with tab_visuals:
    st.subheader("🎯 Scoring Volume vs. Field Goal Efficiency")
    st.caption(
        "Top 40 scorers in the active filter slice. Bubble size scales with combined Rebounds + Assists."
    )
    scatter_fig = build_scoring_efficiency_chart(
        df_final, is_aggregated=is_aggregated, top_n=40
    )
    st.plotly_chart(scatter_fig, width="stretch", key="scoring_efficiency_scatter")

with tab_teams:
    st.subheader("🏆 Team Scoring & Efficiency Breakdown")
    chart_col, table_col = st.columns([6, 5], gap="large")
    with chart_col:
        team_fig = build_team_scoring_chart(df_filtered, top_n=15)
        st.plotly_chart(team_fig, width="stretch", key="team_scoring_bar")
    with table_col:
        team_summary = build_team_summary_df(df_filtered)
        st.dataframe(
            team_summary,
            width="stretch",
            hide_index=True,
            height=420,
            column_config={
                "team": st.column_config.TextColumn("Team"),
                "players": st.column_config.NumberColumn("Players", format="%d"),
                "games": st.column_config.NumberColumn("Games", format="%d"),
                "avg_pts": st.column_config.NumberColumn("PTS/G", format="%.1f"),
                "avg_reb": st.column_config.NumberColumn("REB/G", format="%.1f"),
                "avg_ast": st.column_config.NumberColumn("AST/G", format="%.1f"),
                "fg_pct": st.column_config.ProgressColumn(
                    "FG%", format="%.1f%%", min_value=0, max_value=100
                ),
            },
        )
