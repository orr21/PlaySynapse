"""
PlaySynapse AWS / LocalStack Resource Console (Streamlit).

Read-only inspector for S3 (Bronze/Silver/Gold), Kinesis, SQS (incl. the stream
DLQ), DynamoDB Delta lock tables, and IAM. Theme lives in .streamlit/config.toml.
"""

import streamlit as st
import views

st.set_page_config(page_title="PlaySynapse AWS Console", page_icon=":material/cloud:", layout="wide")

st.markdown(
    """
    <style>
    .block-container { padding-top: 2rem; }
    [data-testid="stMetricValue"] { font-variant-numeric: tabular-nums; }
    </style>
    """,
    unsafe_allow_html=True,
)

pages = [
    st.Page(views.page_overview, title="Overview", icon=":material/dashboard:", url_path="overview", default=True),
    st.Page(views.page_s3, title="S3", icon=":material/inventory_2:", url_path="s3"),
    st.Page(views.page_kinesis, title="Kinesis", icon=":material/stream:", url_path="kinesis"),
    st.Page(views.page_sqs, title="SQS / DLQ", icon=":material/mark_email_unread:", url_path="sqs"),
    st.Page(views.page_dynamodb, title="DynamoDB", icon=":material/table_chart:", url_path="dynamodb"),
    st.Page(views.page_iam, title="IAM", icon=":material/admin_panel_settings:", url_path="iam"),
]
st.navigation(pages, position="top").run()
