"""
NBA Live Commentary App (Gradio).

This application consumes real-time game events from Kafka, interactions with the Groq API
to generate "Andrés Montes" style commentary, and displays a live dashboard using Gradio.
"""

import gradio as gr
import html
import json
import threading
import os
import time
from collections import deque
from datetime import datetime
from kafka import KafkaConsumer
from groq import Groq
from typing import Any, Deque, Dict, List, Optional, Set, Tuple

REDPANDA_TOPIC = "nba_gold_events"
REDPANDA_SERVER = os.getenv("REDPANDA_SERVER", "redpanda:9092")
GROQ_MODEL = os.getenv("GROQ_MODEL", "llama-3.1-8b-instant")

MAX_PENDING_EVENTS = 200  # Bounded buffer per game (unwatched games can't leak memory)
MAX_LLM_EVENTS = 15  # Most recent events fed to the LLM per narration
MAX_HISTORY = 6  # Previous narrations kept as LLM context
MAX_LOGS = 50  # Narrations kept per game for the feed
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
        self.current_scores: Dict[str, str] = {}
        self.game_histories: Dict[str, List[str]] = {}
        self.narrating: Set[str] = set()
        self.lock = threading.Lock()


state = SharedState()


def get_montes_commentary(ai_input: str, game_history: List[str] = None) -> str:
    """
    Generates NBA commentary using Groq LLM in the style of Andrés Montes.

    Args:
        ai_input (str): The structured text describing the event.
        game_history (List[str], optional): List of previous commentaries.

    Returns:
        str: Generated commentary (a fallback string if the LLM is unavailable).
    """
    client = get_groq_client()
    if client is None:
        return FALLBACK_COMMENTARY

    messages = []

    messages.append(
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
    )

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


def kafka_worker() -> None:
    """Background thread that consumes events from Redpanda/Kafka, reconnecting on failure."""
    while True:
        consumer = None
        try:
            consumer = KafkaConsumer(
                REDPANDA_TOPIC,
                bootstrap_servers=[REDPANDA_SERVER],
                value_deserializer=_decode_message,
                auto_offset_reset="latest",
            )
            print(f"Kafka conectado a {REDPANDA_SERVER}", flush=True)
            for message in consumer:
                ev = message.value
                if not ev:
                    continue
                g_id = ev.get("game_id")
                if not g_id:
                    continue
                with state.lock:
                    if g_id not in state.game_list:
                        state.game_list[g_id] = ev.get("game_name") or g_id
                    state.pending_events.setdefault(
                        g_id, deque(maxlen=MAX_PENDING_EVENTS)
                    ).append(ev)
        except Exception as e:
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


threading.Thread(target=kafka_worker, daemon=True).start()


def render_feed(
    logs: List[Tuple[str, str, str, str]], game_name: str
) -> str:
    """
    Builds the feed HTML for a list of narrations (all values are HTML-escaped).

    Args:
        logs: Entries of (system time, NBA clock, score, narration), newest first.
        game_name: Display name of the game.

    Returns:
        str: HTML for the feed.
    """
    if not logs:
        return (
            "<div style='text-align:center; color:#8b949e;'>"
            f"Esperando eventos de {html.escape(game_name)}...</div>"
        )

    out = "<div style='display: flex; flex-direction: column; gap: 15px;'>"
    for h, n, sc, txt in logs[:12]:
        out += f"""
                <div class="commentary-card">
                    <div class="header-meta">
                        <span>[{html.escape(h)}] <b style="color:#ef4444; margin-left:10px;">{html.escape(n)}</b></span>
                        <span style="color:#58a6ff; font-weight:bold;">{html.escape(sc)}</span>
                    </div>
                    <div style="color: #f0f6fc; font-size: 1.15em; line-height: 1.5;">{html.escape(txt)}</div>
                </div>
                """
    out += "</div>"
    return out


def refresh_interface(game_id: Optional[str]) -> Tuple[str, str]:
    """
    Updates the UI with the latest events for the selected game.

    The lock is only held to snapshot/update state, never while calling the LLM.
    A per-game guard prevents overlapping calls from narrating the same events twice.

    Args:
        game_id (Optional[str]): Id of the game selected in the dropdown.

    Returns:
        Tuple[str, str]: (Scoreboard Markdown, Feed HTML)
    """
    if not game_id:
        return (
            "## ESPERANDO PARTIDO",
            "<div style='text-align:center;'>Selecciona un partido...</div>",
        )

    events: List[Dict[str, Any]] = []
    history: List[str] = []

    with state.lock:
        game_name = state.game_list.get(game_id, game_id)
        if game_id not in state.narrating:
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
            hora_sys = datetime.now().strftime("%H:%M:%S")
            nba_clock = f"Q{last_ev.get('period')} - {last_ev.get('clock')}"

            with state.lock:
                state.current_scores[game_id] = score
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
        logs = list(state.visual_logs.get(game_id, []))

    return f"## {html.escape(score)}", render_feed(logs, game_name)


def update_dropdown(current: Optional[str] = None) -> Any:
    """
    Refreshes the dropdown choices as (name, game_id) tuples, keeping the current value.

    Args:
        current (Optional[str]): Currently selected game id.

    Returns:
        Any: Gradio update for the dropdown.
    """
    with state.lock:
        choices = [(name, gid) for gid, name in state.game_list.items()]
    return gr.update(choices=choices, value=current)


custom_css = """
.container { background-color: #0b0e14; padding: 20px; }
.score-box { 
    background: linear-gradient(135deg, #1e293b 0%, #000000 100%);
    border: 2px solid #3b82f6;
    color: #3b82f6 !important;
    font-family: 'Courier New', monospace;
    font-size: 1.8em !important;
    text-align: center;
}
.commentary-card {
    background: #161b22;
    border-left: 5px solid #ef4444;
    padding: 18px;
    border-radius: 4px;
}
.header-meta { 
    color: #8b949e; 
    font-family: monospace; 
    font-size: 0.9em; 
    border-bottom: 1px solid #30363d;
    margin-bottom: 10px;
    padding-bottom: 5px;
    display: flex;
    justify-content: space-between;
}
"""

with gr.Blocks() as demo:
    with gr.Column(elem_classes="container"):
        gr.Markdown("# 🏀 **NBA AI LIVE: EL CLUB DE LOS JUGONES**")

        with gr.Row():
            game_selector = gr.Dropdown(choices=[], label="Sintonizar Partido")
            scoreboard = gr.Markdown(
                value="## ESPERANDO PARTIDO", elem_classes="score-box"
            )

        gr.HTML("<hr style='border: 0.5px solid #333; margin: 20px 0;'>")
        feed = gr.HTML()

        dropdown_timer = gr.Timer(3.0)
        auto_refresh = gr.Timer(5.0)

        game_selector.change(
            refresh_interface, inputs=[game_selector], outputs=[scoreboard, feed]
        )

        dropdown_timer.tick(
            update_dropdown, inputs=[game_selector], outputs=[game_selector]
        )
        auto_refresh.tick(
            refresh_interface, inputs=[game_selector], outputs=[scoreboard, feed]
        )

demo.launch(server_name="0.0.0.0", server_port=7860, css=custom_css)
