"""
PlaySynapse AWS / LocalStack Resource Console (Streamlit).

Read-only inspector for Amazon S3 (Bronze/Silver/Gold), Kinesis Data Streams,
DynamoDB Delta lock tables, and IAM roles & policies.
"""

import html
import json

import streamlit as st

from explorer import (
    aws_endpoint_url,
    aws_region,
    list_buckets,
    list_objects,
    list_roles,
    list_streams,
    list_tables,
    make_client,
    peek_stream_records,
    preview_object,
    scan_table,
)

st.set_page_config(
    page_title="PlaySynapse · AWS Resource Console",
    page_icon="☁️",
    layout="wide",
)

st.markdown(
    """
    <style>
    .block-container { padding-top: 1.5rem; padding-bottom: 2.5rem; }
    .aws-hero {
        background: linear-gradient(135deg, #141A24 0%, #0E131B 100%);
        border: 1px solid #243042;
        border-left: 4px solid #F5B700;
        border-radius: 10px;
        padding: 1rem 1.25rem;
        margin-bottom: 1rem;
    }
    .aws-hero h1 { margin: 0; font-size: 1.55rem; color: #F0F6FC; }
    .aws-hero p { margin: 0.25rem 0 0 0; color: #94A3B8; font-size: 0.9rem; }
    </style>
    """,
    unsafe_allow_html=True,
)

endpoint = html.escape(aws_endpoint_url() or "AWS Production (default endpoints)")
region = html.escape(aws_region())

col_head, col_btn = st.columns([6, 1])
with col_head:
    st.markdown(
        f"""
        <div class="aws-hero">
            <h1>☁️ PlaySynapse · AWS / LocalStack Resource Console</h1>
            <p>Read-only Lakehouse &amp; Streaming Inspector &nbsp;·&nbsp; <b>Region:</b> {region} &nbsp;·&nbsp; <b>Endpoint:</b> {endpoint}</p>
        </div>
        """,
        unsafe_allow_html=True,
    )
with col_btn:
    st.write("")
    if st.button("🔄 Refresh", use_container_width=True):
        st.rerun()

tab_s3, tab_kinesis, tab_ddb, tab_iam = st.tabs(
    ["🪣 S3 Lakehouse", "🌊 Kinesis Streams", "🔒 DynamoDB", "🛡️ IAM Roles & Policies"]
)

# --------------------------------------------------------------------------
# TAB 1: S3
# --------------------------------------------------------------------------
with tab_s3:
    try:
        s3 = make_client("s3")
        buckets = list_buckets(s3)
        if not buckets:
            st.info(
                "No S3 buckets found yet. Provision them with: "
                "`terraform -chdir=terraform apply -var-file=profiles/localstack.tfvars`"
            )
        else:
            b_names = [b["name"] for b in buckets]
            c1, c2 = st.columns([2, 3])
            with c1:
                selected_bucket = st.selectbox("Bucket", b_names)
            with c2:
                prefix = st.text_input("Prefix filter", value="", placeholder="e.g. nba/streaming/pbp/")

            objects = list_objects(s3, selected_bucket, prefix=prefix)
            st.caption(f"Showing {len(objects)} object(s) in `s3://{selected_bucket}/{prefix}`")

            if not objects:
                st.info("Bucket/prefix is currently empty.")
            else:
                st.dataframe(objects, use_container_width=True, hide_index=True)
                obj_keys = [o["key"] for o in objects]
                selected_key = st.selectbox("Preview object", obj_keys)
                if selected_key:
                    info = preview_object(s3, selected_bucket, selected_key)
                    meta = f"`{selected_key}` · {info['size_bytes']:,} bytes"
                    if info["truncated"]:
                        meta += " (truncated to first 64 KiB)"
                    st.caption(meta)
                    if info["is_binary"]:
                        st.info(info["preview"])
                    else:
                        lang = "json" if selected_key.lower().endswith((".json", ".jsonl", ".ndjson")) else None
                        st.code(info["preview"], language=lang)
    except Exception as exc:
        st.error(f"Could not connect to S3: {exc}")

# --------------------------------------------------------------------------
# TAB 2: KINESIS
# --------------------------------------------------------------------------
with tab_kinesis:
    try:
        kinesis = make_client("kinesis")
        streams = list_streams(kinesis)
        if not streams:
            st.info(
                "No Kinesis Data Streams found. Provision them with Terraform first."
            )
        else:
            st.dataframe(streams, use_container_width=True, hide_index=True)
            s_names = [s["name"] for s in streams]
            c1, c2 = st.columns([3, 1])
            with c1:
                selected_stream = st.selectbox("Inspect Stream Records", s_names)
            with c2:
                limit = st.number_input("Max records", min_value=5, max_value=100, value=20, step=5)

            records = peek_stream_records(kinesis, selected_stream, limit=int(limit))
            if not records:
                st.info(f"No records currently buffered in `{selected_stream}`.")
            else:
                st.caption(f"Latest {len(records)} record(s) from `{selected_stream}`")
                for rec in records:
                    title = (
                        f"{rec['shard_id']} · PartitionKey={rec['partition_key']} "
                        f"· Seq={rec['sequence_number'][-12:]}"
                    )
                    with st.expander(title, expanded=False):
                        if isinstance(rec["payload"], (dict, list)):
                            st.json(rec["payload"])
                        else:
                            st.code(str(rec["payload"]))
    except Exception as exc:
        st.error(f"Could not connect to Kinesis: {exc}")

# --------------------------------------------------------------------------
# TAB 3: DYNAMODB
# --------------------------------------------------------------------------
with tab_ddb:
    try:
        ddb = make_client("dynamodb")
        tables = list_tables(ddb)
        if not tables:
            st.info("No DynamoDB tables found.")
        else:
            selected_table = st.selectbox("DynamoDB Table", tables)
            info = scan_table(ddb, selected_table)
            m1, m2, m3 = st.columns(3)
            m1.metric("Table", info["table_name"])
            m2.metric("Status", info["status"])
            m3.metric("Reported Items", info["item_count"])
            if info["key_schema"]:
                st.caption("Key Schema: " + ", ".join(f"{k['AttributeName']} ({k['KeyType']})" for k in info["key_schema"]))
            if not info["items"]:
                st.info("Table is empty (no active Delta Lake locks).")
            else:
                st.json(info["items"])
    except Exception as exc:
        st.error(f"Could not connect to DynamoDB: {exc}")

# --------------------------------------------------------------------------
# TAB 4: IAM
# --------------------------------------------------------------------------
with tab_iam:
    try:
        iam = make_client("iam")
        roles = list_roles(iam)
        if not roles:
            st.info("No IAM roles found.")
        else:
            st.caption(f"{len(roles)} IAM role(s) provisioned")
            for role in roles:
                with st.expander(f"🛡️ {role['role_name']} — {role['arn']}", expanded=False):
                    if not role["inline_policies"]:
                        st.info("No inline policies attached.")
                    else:
                        for pname, doc in role["inline_policies"].items():
                            st.markdown(f"**Policy:** `{pname}`")
                            st.code(json.dumps(doc, indent=2), language="json")
    except Exception as exc:
        st.error(f"Could not connect to IAM: {exc}")
