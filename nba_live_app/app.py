"""
NBA Live Commentary App (Gradio).

Consumes enriched real-time game events from Amazon Kinesis Data Streams
('nba-gold-events'), uses Groq or Amazon Bedrock to generate "Andrés Montes"
style commentary, and displays a broadcast-style live dashboard.
"""

import json
import os
import threading
import time
from collections import deque
from datetime import datetime
from typing import Any, Deque, Dict, List, Optional, Set, Tuple

import boto3
from botocore.exceptions import ClientError
import gradio as gr
from groq import Groq

from ui import (
    CUSTOM_CSS,
    format_period,
    render_feed,
    render_play_by_play,
    render_scoreboard,
    render_status_bar,
)

__all__ = ["render_feed", "get_montes_commentary"]

KINESIS_GOLD_STREAM = os.getenv("KINESIS_GOLD_STREAM", "nba-gold-events")
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
AWS_ENDPOINT_URL = os.getenv("AWS_ENDPOINT_URL", "").strip() or None

LLM_PROVIDER = os.getenv("LLM_PROVIDER", "groq").strip().lower()
GROQ_MODEL = os.getenv("GROQ_MODEL", "llama-3.1-8b-instant")
BEDROCK_MODEL_ID = os.getenv("BEDROCK_MODEL_ID", "meta.llama3-8b-instruct-v1:0")

MAX_PENDING_EVENTS = 200
MAX_LLM_EVENTS = 15
MAX_HISTORY = 6
MAX_LOGS = 50
MAX_PLAY_LOGS = 40
KINESIS_POLL_SECONDS = 1.0
KINESIS_RETRY_SECONDS = 5.0

FALLBACK_COMMENTARY = "¡Daimiel, algo pasa en la centralita!"

SYSTEM_PROMPT = """
Eres un comentarista estrella de la NBA en español estilo narración televisiva.
Tono: emocionante, fluido y natural, como si estuvieras en directo.

REGLAS IMPORTANTES:
- No enumeres jugadas.
- No leas estadísticas como robot.
- Conecta lo que está pasando con el MOMENTUM del partido.
- Si un jugador está en racha, destácalo.
- Si hay cambio de dinámica, dilo.
- Si es clutch time, transmite tensión.
- Sé breve pero impactante (máx 4-5 frases).
- Evita repetir frases recientes.
- Usa energía narrativa.
"""

_groq_client: Optional[Groq] = None
_groq_lock = threading.Lock()
_bedrock_client: Any = None
_bedrock_lock = threading.Lock()


def make_kinesis_client() -> Any:
    """Creates a boto3 Kinesis client for LocalStack or AWS."""
    kwargs: Dict[str, Any] = {"region_name": AWS_REGION}
    if AWS_ENDPOINT_URL:
        kwargs["endpoint_url"] = AWS_ENDPOINT_URL
    access_key = os.getenv("AWS_ACCESS_KEY_ID", "").strip()
    secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "").strip()
    if access_key and secret_key:
        kwargs["aws_access_key_id"] = access_key
        kwargs["aws_secret_access_key"] = secret_key
    return boto3.client("kinesis", **kwargs)


def get_groq_client() -> Optional[Groq]:
    """Lazily creates the Groq client, or returns None if GROQ_API_KEY is unset."""
    global _groq_client
    api_key = os.environ.get("GROQ_API_KEY")
    if not api_key:
        return None
    with _groq_lock:
        if _groq_client is None:
            _groq_client = Groq(api_key=api_key)
        return _groq_client


def get_bedrock_client() -> Any:
    """Lazily creates the Amazon Bedrock Runtime client."""
    global _bedrock_client
    with _bedrock_lock:
        if _bedrock_client is None:
            kwargs: Dict[str, Any] = {"region_name": os.getenv("BEDROCK_REGION", AWS_REGION)}
            access_key = os.getenv("AWS_ACCESS_KEY_ID", "").strip()
            secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "").strip()
            if access_key and secret_key:
                kwargs["aws_access_key_id"] = access_key
                kwargs["aws_secret_access_key"] = secret_key
            _bedrock_client = boto3.client("bedrock-runtime", **kwargs)
        return _bedrock_client


class SharedState:
    """Thread-safe state for sharing data between Kinesis consumer and UI."""

    def __init__(self):
        self.game_list: Dict[str, str] = {}
        self.pending_events: Dict[str, Deque[Dict[str, Any]]] = {}
        self.visual_logs: Dict[str, List[Tuple[str, str, str, str]]] = {}
        self.play_logs: Dict[str, List[Tuple[str, str, str, str]]] = {}
        self.current_scores: Dict[str, str] = {}
        self.current_clock: Dict[str, Tuple[Any, str]] = {}
        self.last_plays: Dict[str, str] = {}
        self.game_histories: Dict[str, List[str]] = {}
        self.narrating: Set[str] = set()
        self.stream_connected: bool = False
        self.lock = threading.Lock()


state = SharedState()


def _call_groq(ai_input: str, game_history: Optional[List[str]]) -> str:
    client = get_groq_client()
    if client is None:
        return FALLBACK_COMMENTARY

    messages = [{"role": "system", "content": SYSTEM_PROMPT}]
    if game_history:
        for past_comment in game_history[-MAX_HISTORY:]:
            messages.append({"role": "assistant", "content": past_comment})
    messages.append({"role": "user", "content": ai_input})

    try:
        res = client.chat.completions.create(
            messages=messages,
            model=GROQ_MODEL,
            temperature=0.9,
            max_completion_tokens=300,
        )
        return res.choices[0].message.content or FALLBACK_COMMENTARY
    except Exception as e:
        print(f"Error Groq: {e}", flush=True)
        return FALLBACK_COMMENTARY


def _call_bedrock(ai_input: str, game_history: Optional[List[str]]) -> str:
    try:
        client = get_bedrock_client()
        messages = []
        if game_history:
            for past_comment in game_history[-MAX_HISTORY:]:
                messages.append({"role": "assistant", "content": [{"text": past_comment}]})
        messages.append({"role": "user", "content": [{"text": ai_input}]})

        res = client.converse(
            modelId=BEDROCK_MODEL_ID,
            system=[{"text": SYSTEM_PROMPT}],
            messages=messages,
            inferenceConfig={"temperature": 0.9, "maxTokens": 300},
        )
        content = res.get("output", {}).get("message", {}).get("content", [])
        if content and isinstance(content[0], dict) and content[0].get("text"):
            return content[0]["text"]
        return FALLBACK_COMMENTARY
    except Exception as e:
        print(f"Error Bedrock: {e}", flush=True)
        return FALLBACK_COMMENTARY


def get_montes_commentary(
    ai_input: str, game_history: Optional[List[str]] = None
) -> str:
    """
    Generates NBA commentary in the style of Andrés Montes using the configured
    LLM_PROVIDER ('groq' or 'bedrock').
    """
    provider = os.getenv("LLM_PROVIDER", LLM_PROVIDER).strip().lower()
    if provider == "bedrock":
        return _call_bedrock(ai_input, game_history)
    return _call_groq(ai_input, game_history)


def _decode_message(raw: bytes) -> Optional[Dict[str, Any]]:
    """Deserializes a Kinesis record payload, returning None if invalid JSON dict."""
    try:
        value = json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return None
    return value if isinstance(value, dict) else None


def _ingest_event(ev: Dict[str, Any]) -> None:
    g_id = ev.get("game_id")
    if not g_id:
        return
    score = str(ev.get("score_display") or "0-0")
    period = ev.get("period")
    clock = str(ev.get("clock") or "00:00")
    desc = str(ev.get("description") or "").strip()
    hora_sys = datetime.now().strftime("%H:%M:%S")
    nba_clock = f"{format_period(period)} · {clock}"

    with state.lock:
        if g_id not in state.game_list:
            state.game_list[g_id] = ev.get("game_name") or g_id
        state.current_scores[g_id] = score
        state.current_clock[g_id] = (period, clock)
        if desc:
            state.last_plays[g_id] = desc
            p_logs = state.play_logs.setdefault(g_id, [])
            p_logs.insert(0, (hora_sys, nba_clock, score, desc))
            del p_logs[MAX_PLAY_LOGS:]
        state.pending_events.setdefault(
            g_id, deque(maxlen=MAX_PENDING_EVENTS)
        ).append(ev)


def kinesis_worker() -> None:
    """Background thread that consumes enriched events from Amazon Kinesis."""
    shard_iterators: Dict[str, str] = {}
    while True:
        try:
            client = make_kinesis_client()
            if not shard_iterators:
                resp = client.list_shards(StreamName=KINESIS_GOLD_STREAM)
                for shard in resp.get("Shards", []):
                    shard_id = shard["ShardId"]
                    it_resp = client.get_shard_iterator(
                        StreamName=KINESIS_GOLD_STREAM,
                        ShardId=shard_id,
                        ShardIteratorType="LATEST",
                    )
                    shard_iterators[shard_id] = it_resp["ShardIterator"]
                if not shard_iterators:
                    with state.lock:
                        state.stream_connected = False
                    time.sleep(KINESIS_RETRY_SECONDS)
                    continue
                with state.lock:
                    state.stream_connected = True
                print(
                    f"Kinesis conectado a '{KINESIS_GOLD_STREAM}' ({len(shard_iterators)} shard(s))",
                    flush=True,
                )

            had_records = False
            for shard_id in list(shard_iterators.keys()):
                iterator = shard_iterators.get(shard_id)
                if not iterator:
                    continue
                try:
                    resp = client.get_records(ShardIterator=iterator, Limit=100)
                except ClientError as exc:
                    if exc.response.get("Error", {}).get("Code") == "ExpiredIteratorException":
                        it_resp = client.get_shard_iterator(
                            StreamName=KINESIS_GOLD_STREAM,
                            ShardId=shard_id,
                            ShardIteratorType="LATEST",
                        )
                        shard_iterators[shard_id] = it_resp["ShardIterator"]
                        continue
                    raise

                next_it = resp.get("NextShardIterator")
                if next_it:
                    shard_iterators[shard_id] = next_it
                else:
                    shard_iterators.pop(shard_id, None)

                for record in resp.get("Records", []):
                    raw_data = record.get("Data")
                    if raw_data is None:
                        continue
                    raw_bytes = raw_data if isinstance(raw_data, (bytes, bytearray)) else str(raw_data).encode("utf-8")
                    ev = _decode_message(bytes(raw_bytes))
                    if ev:
                        had_records = True
                        _ingest_event(ev)

            if not had_records:
                time.sleep(KINESIS_POLL_SECONDS)

        except Exception as e:
            with state.lock:
                state.stream_connected = False
            shard_iterators.clear()
            print(
                f"Error Kinesis: {e}. Reintentando en {KINESIS_RETRY_SECONDS}s...",
                flush=True,
            )
            time.sleep(KINESIS_RETRY_SECONDS)


def _snapshot_status(paused: bool) -> str:
    with state.lock:
        stream_ok = state.stream_connected
        active_games = len(state.game_list)
    provider = os.getenv("LLM_PROVIDER", LLM_PROVIDER).strip().lower()
    llm_ok = True if provider == "bedrock" else bool(os.environ.get("GROQ_API_KEY"))
    return render_status_bar(
        stream_connected=stream_ok,
        active_games=active_games,
        llm_enabled=llm_ok,
        paused=paused,
        llm_provider=provider,
    )


def refresh_interface(
    game_id: Optional[str], paused: bool = False
) -> Tuple[str, str, str, str]:
    """
    Updates the UI with the latest events for the selected game.
    """
    status_html = _snapshot_status(paused=paused)

    if not game_id:
        return (
            status_html,
            render_scoreboard("ESPERANDO PARTIDO", is_live=False),
            "<div class='ps-empty-card'>Selecciona un partido en el desplegable superior para comenzar la retransmisión.</div>",
            "<div class='ps-empty-card'>Esperando partido seleccionado...</div>",
        )

    events: List[Dict[str, Any]] = []
    history: List[str] = []

    with state.lock:
        game_name = state.game_list.get(game_id, game_id)
        if not paused and game_id not in state.narrating:
            queue = state.pending_events.get(game_id)
            if queue:
                events = list(queue)
                queue.clear()
                history = list(state.game_histories.get(game_id, []))
                state.narrating.add(game_id)

    if events:
        try:
            llm_inputs = [e["ai_input"] for e in events if e.get("ai_input")]
            narration = None
            if llm_inputs:
                narration = get_montes_commentary(
                    "\n---\n".join(llm_inputs[-MAX_LLM_EVENTS:]),
                    game_history=history,
                )

            last_ev = events[-1]
            score = str(last_ev.get("score_display") or "0-0")
            period = last_ev.get("period")
            clock = str(last_ev.get("clock") or "00:00")
            hora_sys = datetime.now().strftime("%H:%M:%S")
            nba_clock = f"{format_period(period)} · {clock}"

            with state.lock:
                state.current_scores[game_id] = score
                state.current_clock[game_id] = (period, clock)
                if narration is not None:
                    game_history = state.game_histories.setdefault(game_id, [])
                    game_history.append(narration)
                    del game_history[:-MAX_HISTORY]

                    logs = state.visual_logs.setdefault(game_id, [])
                    logs.insert(0, (hora_sys, nba_clock, score, narration))
                    del logs[MAX_LOGS:]
        finally:
            with state.lock:
                state.narrating.discard(game_id)

    with state.lock:
        score = state.current_scores.get(game_id, "CONECTANDO...")
        period, clock = state.current_clock.get(game_id, (None, None))
        last_play = state.last_plays.get(game_id)
        logs = list(state.visual_logs.get(game_id, []))
        plays = list(state.play_logs.get(game_id, []))
        is_live = game_id in state.current_scores and not paused

    return (
        _snapshot_status(paused=paused),
        render_scoreboard(
            score_display=score,
            period=period,
            clock=clock,
            last_play=last_play,
            is_live=is_live,
        ),
        render_feed(logs, game_name),
        render_play_by_play(plays, game_name),
    )


def clear_game_feed(
    game_id: Optional[str], paused: bool = False
) -> Tuple[str, str, str, str]:
    """Clears the rendered commentary and play-by-play history for the active game."""
    if game_id:
        with state.lock:
            state.visual_logs.pop(game_id, None)
            state.play_logs.pop(game_id, None)
    return refresh_interface(game_id, paused=paused)


def update_dropdown(current: Optional[str] = None) -> Any:
    """Refreshes the dropdown choices as (name, game_id) tuples."""
    with state.lock:
        choices = [(name, gid) for gid, name in state.game_list.items()]
    return gr.update(choices=choices, value=current)


def build_demo() -> gr.Blocks:
    """Constructs the Gradio Blocks application."""
    with gr.Blocks(title="NBA AI Live · PlaySynapse") as demo:
        with gr.Column(elem_classes="ps-live-shell"):
            gr.HTML(
                """
                <div class="ps-live-header">
                    <h1 class="ps-live-title">🏀 NBA AI LIVE · EL CLUB DE LOS JUGONES</h1>
                    <p class="ps-live-sub">Amazon Kinesis Streaming &amp; Narración Generativa (Groq / Bedrock)</p>
                </div>
                """
            )

            status_bar = gr.HTML(value=_snapshot_status(paused=False))

            with gr.Row():
                game_selector = gr.Dropdown(
                    choices=[],
                    label="Sintonizar Partido",
                    scale=4,
                )
                pause_toggle = gr.Checkbox(
                    label="⏸️ Pausar",
                    value=False,
                    scale=1,
                )
                refresh_btn = gr.Button(
                    "🔄 Actualizar", variant="secondary", scale=1
                )
                clear_btn = gr.Button(
                    "🗑️ Limpiar", variant="secondary", scale=1
                )

            scoreboard = gr.HTML(
                value=render_scoreboard("ESPERANDO PARTIDO", is_live=False)
            )

            with gr.Row():
                with gr.Column(scale=7):
                    gr.Markdown("### 🎙️ Narración en Directo")
                    feed = gr.HTML(
                        value="<div class='ps-empty-card'>Selecciona un partido en el desplegable superior para comenzar la retransmisión.</div>"
                    )
                with gr.Column(scale=4):
                    gr.Markdown("### ⚡ Play-by-Play")
                    pbp_feed = gr.HTML(
                        value="<div class='ps-empty-card'>Esperando partido seleccionado...</div>"
                    )

            dropdown_timer = gr.Timer(3.0)
            auto_refresh = gr.Timer(5.0)

            outputs = [status_bar, scoreboard, feed, pbp_feed]
            inputs = [game_selector, pause_toggle]

            game_selector.change(
                refresh_interface, inputs=inputs, outputs=outputs
            )
            pause_toggle.change(
                refresh_interface, inputs=inputs, outputs=outputs
            )
            refresh_btn.click(
                refresh_interface, inputs=inputs, outputs=outputs
            )
            clear_btn.click(
                clear_game_feed, inputs=inputs, outputs=outputs
            )

            dropdown_timer.tick(
                update_dropdown, inputs=[game_selector], outputs=[game_selector]
            )
            auto_refresh.tick(
                refresh_interface, inputs=inputs, outputs=outputs
            )

    return demo


if __name__ == "__main__":
    threading.Thread(target=kinesis_worker, daemon=True).start()
    demo = build_demo()
    demo.launch(server_name="0.0.0.0", server_port=7860, css=CUSTOM_CSS)
