"""
Page renderers for the PlaySynapse AWS / LocalStack Resource Console.

Each ``page_*`` function renders one navigation page. Kept separate from
``app.py`` (navigation + theme glue) so pages can be tested with AppTest.
"""

import json
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional, Tuple

import streamlit as st

try:  # Docker / `streamlit run app.py` from aws_console/
    import explorer
except ImportError:  # imported as a package
    from aws_console import explorer

TF_HINT = "terraform -chdir=terraform apply -var-file=profiles/localstack.tfvars"
LAYERS = ("bronze", "silver", "gold")


# --------------------------------------------------------------------------
# Clients and cached reads (underscore args are not hashed)
# --------------------------------------------------------------------------
@st.cache_resource
def get_client(service: str) -> Any:
    return explorer.make_client(service)


@st.cache_data(ttl=10, show_spinner=False)
def c_buckets(_s3: Any) -> List[Dict[str, Any]]:
    return explorer.list_buckets(_s3)


@st.cache_data(ttl=10, show_spinner=False)
def c_bucket_stats(_s3: Any, bucket: str) -> Dict[str, Any]:
    return explorer.bucket_stats(_s3, bucket)


@st.cache_data(ttl=10, show_spinner=False)
def c_prefix(_s3: Any, bucket: str, prefix: str) -> Dict[str, List[Any]]:
    return explorer.list_prefix(_s3, bucket, prefix)


@st.cache_data(ttl=10, show_spinner=False)
def c_preview(_s3: Any, bucket: str, key: str) -> Dict[str, Any]:
    return explorer.preview_object(_s3, bucket, key)


@st.cache_data(ttl=10, show_spinner=False)
def c_streams(_kinesis: Any) -> List[Dict[str, Any]]:
    return explorer.list_streams(_kinesis)


@st.cache_data(ttl=10, show_spinner=False)
def c_stream_records(_kinesis: Any, stream: str, limit: int) -> List[Dict[str, Any]]:
    return explorer.peek_stream_records(_kinesis, stream, limit=limit)


@st.cache_data(ttl=10, show_spinner=False)
def c_queues(_sqs: Any) -> List[Dict[str, Any]]:
    return explorer.list_queues(_sqs)


@st.cache_data(ttl=10, show_spinner=False)
def c_queue_messages(_sqs: Any, url: str, limit: int) -> List[Dict[str, Any]]:
    return explorer.peek_queue_messages(_sqs, url, limit)


@st.cache_data(ttl=10, show_spinner=False)
def c_tables(_ddb: Any) -> List[str]:
    return explorer.list_tables(_ddb)


@st.cache_data(ttl=10, show_spinner=False)
def c_scan(_ddb: Any, table: str) -> Dict[str, Any]:
    return explorer.scan_table(_ddb, table)


@st.cache_data(ttl=10, show_spinner=False)
def c_roles(_iam: Any) -> List[Dict[str, Any]]:
    return explorer.list_roles(_iam)


def attempt(fn: Callable[[], Any], default: Any = None) -> Tuple[Any, Optional[str]]:
    """Runs ``fn`` and returns (value, error_message) so one failing service never blanks a page."""
    try:
        return fn(), None
    except Exception as exc:  # noqa: BLE001 - surfaced to the user
        return default, str(exc)


def is_dlq(name: str) -> bool:
    return "dlq" in name.lower()


def empty_state(what: str) -> None:
    st.info(f"No {what} found yet. Provision the platform with:")
    st.code(TF_HINT, language="bash")


# --------------------------------------------------------------------------
# Page chrome
# --------------------------------------------------------------------------
def page_header(title: str, caption: str = "") -> None:
    left, right = st.columns([5, 3], vertical_alignment="center")
    with left:
        st.title(title)
        if caption:
            st.caption(caption)
    with right:
        with st.container(horizontal=True, horizontal_alignment="right"):
            st.badge(f"Region {explorer.aws_region()}", icon=":material/public:", color="gray")
            st.badge(
                explorer.aws_endpoint_url() or "AWS (default endpoints)",
                icon=":material/dns:",
                color="orange" if explorer.aws_endpoint_url() else "green",
            )


def refresh_bar() -> None:
    if "last_refreshed" not in st.session_state:
        st.session_state["last_refreshed"] = datetime.now()
    left, right = st.columns([5, 1], vertical_alignment="center")
    left.caption(f"Last refreshed {st.session_state['last_refreshed']:%Y-%m-%d %H:%M:%S}")
    if right.button("Refresh", icon=":material/refresh:", width="stretch"):
        st.cache_data.clear()
        st.session_state["last_refreshed"] = datetime.now()
        st.rerun()


# --------------------------------------------------------------------------
# Overview
# --------------------------------------------------------------------------
def page_overview() -> None:
    page_header("Overview", "Read-only Lakehouse & streaming inspector")
    refresh_bar()

    # S3 per Medallion layer
    st.subheader("Lakehouse (S3)")
    buckets, err = attempt(lambda: c_buckets(get_client("s3")), [])
    if err:
        st.error(f"Could not reach S3: {err}")
    elif not buckets:
        empty_state("S3 buckets")
    else:
        layers: Dict[str, Dict[str, Any]] = {
            k: {"buckets": 0, "objects": 0, "size": 0, "truncated": False}
            for k in (*LAYERS, "other")
        }
        s3 = get_client("s3")
        for b in buckets:
            agg = layers[explorer.medallion_layer(b["name"])]
            agg["buckets"] += 1
            stats, serr = attempt(lambda name=b["name"]: c_bucket_stats(s3, name))
            if stats:
                agg["objects"] += stats["objects"]
                agg["size"] += stats["size_bytes"]
                agg["truncated"] |= stats["truncated"]
        shown = [k for k in (*LAYERS, "other") if layers[k]["buckets"]]
        cols = st.columns(len(shown))
        for col, key in zip(cols, shown, strict=False):
            agg = layers[key]
            with col.container(border=True):
                st.metric(
                    f"{key.title()} · {agg['buckets']} bucket(s)",
                    f"{agg['objects']:,}{'+' if agg['truncated'] else ''} objects",
                )
                st.caption(explorer.humanize_bytes(agg["size"]))

    # Streaming + other services
    streams, serr = attempt(lambda: c_streams(get_client("kinesis")), [])
    queues, qerr = attempt(lambda: c_queues(get_client("sqs")), [])
    tables, terr = attempt(lambda: c_tables(get_client("dynamodb")), [])
    roles, rerr = attempt(lambda: c_roles(get_client("iam")), [])

    dlq_depth = sum(q["visible"] + q["in_flight"] + q["delayed"] for q in queues if is_dlq(q["name"]))

    st.subheader("Platform")
    c1, c2, c3, c4 = st.columns(4)
    with c1.container(border=True):
        st.metric("Kinesis streams", len(streams), border=False)
        for s in streams[:3]:
            st.caption(f"`{s['name']}` · {s['open_shards']} shard(s) · {s['status']}")
        if serr:
            st.caption(f":red[{serr}]")
    with c2.container(border=True):
        st.metric(
            "DLQ depth",
            dlq_depth,
            delta="needs attention" if dlq_depth else None,
            delta_color="inverse",
            border=False,
        )
        if qerr:
            st.caption(f":red[{qerr}]")
        elif not any(is_dlq(q["name"]) for q in queues):
            st.caption("No dead-letter queue found")
    with c3.container(border=True):
        st.metric("DynamoDB tables", len(tables), border=False)
        if terr:
            st.caption(f":red[{terr}]")
    with c4.container(border=True):
        st.metric("IAM roles", len(roles), border=False)
        if rerr:
            st.caption(f":red[{rerr}]")

    if dlq_depth:
        st.warning(
            f"{dlq_depth} message(s) sit in the dead-letter queue. Open the SQS / DLQ page to inspect them.",
            icon=":material/warning:",
        )

    if streams:
        st.dataframe(
            streams,
            hide_index=True,
            width="stretch",
            column_config={
                "name": "Stream",
                "status": "Status",
                "open_shards": st.column_config.NumberColumn("Open shards"),
                "retention_hours": st.column_config.NumberColumn("Retention (h)"),
            },
        )


# --------------------------------------------------------------------------
# S3
# --------------------------------------------------------------------------
def _reset_prefix() -> None:
    st.session_state["s3_prefix"] = ""


def _set_prefix(value: str) -> None:
    st.session_state["s3_prefix"] = value


def _breadcrumbs(bucket: str, prefix: str) -> None:
    parts = [p for p in prefix.split("/") if p]
    crumbs = [(bucket, "")] + [
        (part, "/".join(parts[: i + 1]) + "/") for i, part in enumerate(parts)
    ]
    with st.container(horizontal=True, gap="xxsmall"):
        for i, (label, target) in enumerate(crumbs):
            last = i == len(crumbs) - 1
            st.button(
                label if i else f":material/folder_open: {label}",
                key=f"crumb_{i}",
                type="primary" if last else "tertiary",
                on_click=_set_prefix,
                args=(target,),
            )
            if not last:
                st.markdown("/")


def page_s3() -> None:
    page_header("S3 Lakehouse", "Browse Bronze, Silver and Gold buckets")
    refresh_bar()
    s3 = get_client("s3")
    buckets, err = attempt(lambda: c_buckets(s3), [])
    if err:
        st.error(f"Could not connect to S3: {err}")
        return
    if not buckets:
        empty_state("S3 buckets")
        return

    st.session_state.setdefault("s3_prefix", "")
    top = st.columns([2, 3], vertical_alignment="bottom")
    bucket = top[0].selectbox("Bucket", [b["name"] for b in buckets], key="s3_bucket", on_change=_reset_prefix)
    text_filter = top[1].text_input("Filter", placeholder="Filter names in this folder", key="s3_filter")
    prefix = st.session_state["s3_prefix"]
    _breadcrumbs(bucket, prefix)

    listing, lerr = attempt(lambda: c_prefix(s3, bucket, prefix), {"folders": [], "files": []})
    if lerr:
        st.error(f"Could not list s3://{bucket}/{prefix}: {lerr}")
        return

    needle = text_filter.strip().lower()
    folders = [f for f in listing["folders"] if needle in f.lower()]
    files = [f for f in listing["files"] if needle in f["key"].lower()]

    main, side = st.columns([3, 2])
    with main:
        with st.container(border=True):
            st.caption(f"{len(folders)} folder(s) · {len(files)} object(s) in `s3://{bucket}/{prefix}`")
            if not folders and not files:
                st.info("This prefix is empty." if not needle else "Nothing matches the filter.")
            if folders:
                with st.container(horizontal=True):
                    for i, folder in enumerate(folders[:40]):
                        name = folder[len(prefix):].rstrip("/")
                        st.button(
                            name,
                            key=f"folder_{i}",
                            icon=":material/folder:",
                            on_click=_set_prefix,
                            args=(folder,),
                        )
                if len(folders) > 40:
                    st.caption(f"+{len(folders) - 40} more folders. Use the filter to narrow down.")
            if files:
                st.dataframe(
                    [
                        {"name": f["key"][len(prefix):], "size": f["size_bytes"], "modified": f["last_modified"]}
                        for f in files
                    ],
                    hide_index=True,
                    width="stretch",
                    column_config={
                        "name": st.column_config.TextColumn("Object", width="large"),
                        "size": st.column_config.NumberColumn("Size", format="bytes"),
                        "modified": st.column_config.DatetimeColumn("Last modified", format="YYYY-MM-DD HH:mm:ss"),
                    },
                )

    with side:
        with st.container(border=True):
            st.markdown("**Object preview**")
            if not files:
                st.caption("Select a folder containing objects to preview one.")
                return
            key = st.selectbox(
                "Object",
                [f["key"] for f in files],
                index=None,
                placeholder="Choose an object",
                format_func=lambda k: k[len(prefix):],
                key="s3_object",
            )
            if key:
                info, perr = attempt(lambda: c_preview(s3, bucket, key))
                if perr:
                    st.error(f"Could not read object: {perr}")
                    return
                note = f"{explorer.humanize_bytes(info['size_bytes'])}"
                if info["truncated"]:
                    note += " · truncated to first 64 KiB"
                st.caption(f"`{key}` · {note}")
                if info["is_binary"]:
                    st.info(info["preview"])
                else:
                    parsed = _try_json(info["preview"]) if key.lower().endswith(".json") else None
                    if parsed is not None:
                        st.json(parsed, expanded=2)
                    else:
                        lang = "json" if key.lower().endswith((".json", ".jsonl", ".ndjson")) else None
                        st.code(info["preview"], language=lang, wrap_lines=True)


def _try_json(text: str) -> Any:
    try:
        return json.loads(text)
    except ValueError:
        return None


# --------------------------------------------------------------------------
# Kinesis
# --------------------------------------------------------------------------
def page_kinesis() -> None:
    page_header("Kinesis Streams", "Stream status and a peek at buffered records")
    refresh_bar()
    kinesis = get_client("kinesis")
    streams, err = attempt(lambda: c_streams(kinesis), [])
    if err:
        st.error(f"Could not connect to Kinesis: {err}")
        return
    if not streams:
        empty_state("Kinesis streams")
        return

    cols = st.columns(min(len(streams), 4))
    for col, s in zip(cols, streams, strict=False):
        with col.container(border=True):
            st.metric(s["name"], f"{s['open_shards']} shard(s)", border=False)
            st.caption(f"{s['status']} · retention {s['retention_hours']} h")

    top = st.columns([3, 1], vertical_alignment="bottom")
    stream = top[0].selectbox("Stream", [s["name"] for s in streams])
    limit = top[1].number_input("Max records", min_value=5, max_value=100, value=20, step=5)

    records, rerr = attempt(lambda: c_stream_records(kinesis, stream, int(limit)), [])
    if rerr:
        st.error(f"Could not read records: {rerr}")
        return
    if not records:
        st.info(f"No records currently buffered in `{stream}`.")
        return
    st.caption(f"Latest {len(records)} record(s), newest first")
    st.dataframe(
        [
            {
                "arrival": r["arrival_time"],
                "shard": r["shard_id"],
                "partition_key": r["partition_key"],
                "sequence": r["sequence_number"],
            }
            for r in records
        ],
        hide_index=True,
        width="stretch",
    )
    for rec in records:
        with st.expander(f"{rec['partition_key']} · {rec['sequence_number'][-12:]}"):
            if isinstance(rec["payload"], (dict, list)):
                st.json(rec["payload"])
            else:
                st.code(str(rec["payload"]))


# --------------------------------------------------------------------------
# SQS / DLQ
# --------------------------------------------------------------------------
def page_sqs() -> None:
    page_header("SQS / DLQ", "Queue depth and non-destructive message peek")
    refresh_bar()
    sqs = get_client("sqs")
    queues, err = attempt(lambda: c_queues(sqs), [])
    if err:
        st.error(f"Could not connect to SQS: {err}")
        return
    if not queues:
        empty_state("SQS queues")
        return

    for q in queues:
        depth = q["visible"] + q["in_flight"] + q["delayed"]
        with st.container(border=True):
            head, a, b, c = st.columns([3, 1, 1, 1], vertical_alignment="center")
            head.markdown(f"**{q['name']}**" + (" :material/warning:" if is_dlq(q["name"]) and depth else ""))
            a.metric("Visible", q["visible"], border=False)
            b.metric("In flight", q["in_flight"], border=False)
            c.metric("Delayed", q["delayed"], border=False)

    dlqs = [q for q in queues if is_dlq(q["name"])]
    names = [q["name"] for q in queues]
    default = names.index(dlqs[0]["name"]) if dlqs else 0
    top = st.columns([3, 1], vertical_alignment="bottom")
    selected = top[0].selectbox("Queue to inspect", names, index=default)
    limit = top[1].number_input("Max messages", min_value=1, max_value=10, value=10)
    queue = next(q for q in queues if q["name"] == selected)

    if is_dlq(selected) and queue["visible"] + queue["in_flight"] + queue["delayed"] > 0:
        st.warning(
            f"Dead-letter queue `{selected}` holds "
            f"{queue['visible'] + queue['in_flight'] + queue['delayed']} message(s).",
            icon=":material/warning:",
        )

    messages, merr = attempt(lambda: c_queue_messages(sqs, queue["url"], int(limit)), [])
    if merr:
        st.error(f"Could not read messages: {merr}")
        return
    if not messages:
        st.success("No messages visible right now." if is_dlq(selected) else "Queue is empty.")
        return

    st.caption("Peek only: messages are made visible again immediately and are not deleted.")
    st.dataframe(
        [
            {
                "failed_at": m["failed_at"],
                "stage": m["stage"],
                "source": m["source"],
                "reason": m["reason"],
                "message_id": m["message_id"],
            }
            for m in messages
        ],
        hide_index=True,
        width="stretch",
        column_config={
            "failed_at": st.column_config.DatetimeColumn("Failed at", format="YYYY-MM-DD HH:mm:ss"),
            "stage": "Stage",
            "source": "Source",
            "reason": st.column_config.TextColumn("Reason", width="large"),
            "message_id": "Message ID",
        },
    )
    for m in messages:
        with st.expander(f"{m['stage'] or 'message'} · {m['message_id'][:8]} · {m['reason'] or ''}"):
            st.json(m["body"] if isinstance(m["body"], (dict, list)) else {"body": m["body"]})


# --------------------------------------------------------------------------
# DynamoDB
# --------------------------------------------------------------------------
def page_dynamodb() -> None:
    page_header("DynamoDB", "Delta Lake lock tables")
    refresh_bar()
    ddb = get_client("dynamodb")
    tables, err = attempt(lambda: c_tables(ddb), [])
    if err:
        st.error(f"Could not connect to DynamoDB: {err}")
        return
    if not tables:
        empty_state("DynamoDB tables")
        return
    selected = st.selectbox("Table", tables)
    info, serr = attempt(lambda: c_scan(ddb, selected))
    if serr:
        st.error(f"Could not scan table: {serr}")
        return
    m1, m2, m3 = st.columns(3)
    with m1.container(border=True):
        st.metric("Status", info["status"], border=False)
    with m2.container(border=True):
        st.metric("Reported items", info["item_count"], border=False)
    with m3.container(border=True):
        schema = ", ".join(f"{k['AttributeName']} ({k['KeyType']})" for k in info["key_schema"]) or "n/a"
        st.metric("Key schema", schema, border=False)
    if not info["items"]:
        st.info("Table is empty (no active Delta Lake locks).")
    else:
        st.json(info["items"], expanded=2)


# --------------------------------------------------------------------------
# IAM
# --------------------------------------------------------------------------
def page_iam() -> None:
    page_header("IAM", "Roles and inline policies")
    refresh_bar()
    roles, err = attempt(lambda: c_roles(get_client("iam")), [])
    if err:
        st.error(f"Could not connect to IAM: {err}")
        return
    if not roles:
        empty_state("IAM roles")
        return
    st.dataframe(
        [{"role": r["role_name"], "arn": r["arn"], "policies": len(r["inline_policies"])} for r in roles],
        hide_index=True,
        width="stretch",
        column_config={"policies": st.column_config.NumberColumn("Inline policies")},
    )
    for role in roles:
        with st.expander(role["role_name"]):
            if not role["inline_policies"]:
                st.info("No inline policies attached.")
            for pname, doc in role["inline_policies"].items():
                st.markdown(f"**Policy:** `{pname}`")
                st.code(json.dumps(doc, indent=2), language="json")
