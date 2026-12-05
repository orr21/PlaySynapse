"""
NBA Live Commentary App (Gradio).

Consumes real-time game events from Kafka/Redpanda, uses the Groq API to generate
"Andrés Montes" style commentary, and displays a broadcast-style live dashboard
with live scoreboard, AI narration feed, and real-time play-by-play ticker.
"""

import json
import os
import threading
import time
from collections import deque
from datetime import datetime
from typing import Any, Deque, Dict, List, Optional, Set, Tuple

import gradio as gr
from groq import Groq
from kafka import KafkaConsumer
from kafka.serializer import Deserializer

from ui import (
    CUSTOM_CSS,
    format_period,
    render_feed,
    render_play_by_play,
    render_scoreboard,
    render_status_bar,
)

__all__ = ["render_feed"]

REDPANDA_TOPIC = "nba_gold_events"
REDPANDA_SERVER = os.getenv("REDPANDA_SERVER", "redpanda:9092")
GROQ_MODEL = os.getenv("GROQ_MODEL", "llama-3.1-8b-instant")

MAX_PENDING_EVENTS = 200  # Bounded buffer per game (unwatched games can't leak memory)
MAX_LLM_EVENTS = 15  # Most recent events fed to the LLM per narration
MAX_HISTORY = 6  # Previous narrations kept as LLM context
MAX_LOGS = 50  # Narrations kept per game for the feed
MAX_PLAY_LOGS = 40  # Raw play-by-play entries kept per game
KAFKA_RETRY_SECONDS = 5

FALLBACK_COMMENTARY = "¡Daimiel, algo pasa en la centralita!"

_groq_client: Optional[Groq] = None
_groq_lock = threading.Lock()


def get_groq_client() -> Optional[Groq]:
    """
    Lazily creates the Groq client.

    Returns:
        Optional[Groq]: The client, or None if GROQ_API_KEY is not configured.
    """
    global _groq_client
    api_key = os.environ.get("GROQ_API_KEY")
    if not api_key:
        return None
    with _groq_lock:
        if _groq_client is None:
            _groq_client = Groq(api_key=api_key)
        return _groq_client


class SharedState:
    """Thread-safe state for sharing data between Kafka consumer and UI.

    Everything is keyed by game_id so several viewers can watch different games
    at the same time without interfering with each other.
    """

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
        self.kafka_connected: bool = False
        self.lock = threading.Lock()


state = SharedState()


def get_montes_commentary(
    ai_input: str, game_history: Optional[List[str]] = None
) -> str:
    """
    Generates NBA commentary using Groq LLM in the style of Andrés Montes.
    """
    client = get_groq_client()
    if client is None:
        return FALLBACK_COMMENTARY

    messages = [
        {
            "role": "system",
            "content": """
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
        """,
        }
    ]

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


def _decode_message(raw: bytes) -> Optional[Dict[str, Any]]:
    """Deserializes a Kafka message, returning None if it is not a valid JSON object."""
    try:
        value = json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return None
    return value if isinstance(value, dict) else None


class JsonEventDeserializer(Deserializer):
    """kafka-python 3 deserializer: raw bytes -> event dict (None if invalid)."""

    def deserialize(self, topic: str, headers: Any, data: bytes) -> Optional[Dict[str, Any]]:
        return _decode_message(data) if data is not None else None


def kafka_worker() -> None:
    """Background thread that consumes events from Redpanda/Kafka, reconnecting on failure."""
    while True:
        consumer = None
        try:
            consumer = KafkaConsumer(
                REDPANDA_TOPIC,
                bootstrap_servers=[REDPANDA_SERVER],
                value_deserializer=JsonEventDeserializer(),
                auto_offset_reset="latest",
            )
            with state.lock:
                state.kafka_connected = True
            print(f"Kafka conectado a {REDPANDA_SERVER}", flush=True)
            for message in consumer:
                ev = message.value
                if not ev:
                    continue
                g_id = ev.get("game_id")
                if not g_id:
                    continue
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
        except Exception as e:
            with state.lock:
                state.kafka_connected = False
            print(
                f"Error Kafka: {e}. Reintentando en {KAFKA_RETRY_SECONDS}s...",
                flush=True,
            )
        finally:
            if consumer is not None:
                try:
                    consumer.close()
                except Exception:
                    pass
        time.sleep(KAFKA_RETRY_SECONDS)


def _snapshot_status(paused: bool) -> str:
    with state.lock:
        kafka_ok = state.kafka_connected
        active_games = len(state.game_list)
    groq_ok = bool(os.environ.get("GROQ_API_KEY"))
    return render_status_bar(
        kafka_connected=kafka_ok,
        active_games=active_games,
        groq_enabled=groq_ok,
        paused=paused,
    )


def refresh_interface(
    game_id: Optional[str], paused: bool = False
) -> Tuple[str, str, str, str]:
    """
    Updates the UI with the latest events for the selected game.

    The lock is only held to snapshot/update state, never while calling the LLM.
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
    """
    Refreshes the dropdown choices as (name, game_id) tuples, keeping the current value.
    """
    with state.lock:
        choices = [(name, gid) for gid, name in state.game_list.items()]
    return gr.update(choices=choices, value=current)


def build_demo() -> gr.Blocks:
    """Constructs the Gradio Blocks application."""
    # Gradio 6: css/theme/head are passed to launch(), not to gr.Blocks().
    with gr.Blocks(title="NBA AI Live · PlaySynapse") as demo:
        with gr.Column(elem_classes="ps-live-shell"):
            gr.HTML(
                """
                <div class="ps-live-header">
                    <h1 class="ps-live-title">🏀 NBA AI LIVE · EL CLUB DE LOS JUGONES</h1>
                    <p class="ps-live-sub">Retransmisión en directo sobre Redpanda Streaming &amp; Narración Generativa Groq</p>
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
    threading.Thread(target=kafka_worker, daemon=True).start()
    demo = build_demo()
    demo.launch(server_name="0.0.0.0", server_port=7860, css=CUSTOM_CSS)
