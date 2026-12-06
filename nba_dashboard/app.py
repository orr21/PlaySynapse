"""
PlaySynapse NBA Analytics (Streamlit entry point).

Visualizes the Gold layer (Delta Lake on Amazon S3 / LocalStack) with top
navigation: Overview, Players, Games and Teams.

    streamlit run app.py
"""

import streamlit as st
from styles import styles_html

st.set_page_config(
    page_title="PlaySynapse · NBA Analytics",
    page_icon="🏀",
    layout="wide",
    initial_sidebar_state="collapsed",
)
st.html(styles_html())

navigation = st.navigation(
    [
        st.Page("views/overview.py", title="Overview", icon=":material/dashboard:", default=True),
        st.Page("views/players.py", title="Players", icon=":material/groups:"),
        st.Page("views/games.py", title="Games", icon=":material/sports_basketball:"),
        st.Page("views/teams.py", title="Teams", icon=":material/leaderboard:"),
    ],
    position="top",
)
navigation.run()
