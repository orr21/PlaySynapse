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
from typing import Any, Callable, Deque, Dict, List, Optional, Set, Tuple

import boto3
import gradio as gr
from botocore.exceptions import ClientError
from groq import Groq
from theme import build_theme
from ui import (
    CUSTOM_CSS,
    PlayEntry,
    compute_score_run,
    format_period,
    render_empty_state,
    render_feed,
    render_no_game_state,
    render_play_by_play,
    render_scoreboard,
    render_section_title,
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
DEFAULT_NARRATION_INTERVAL_SECONDS = 6.0
UI_REFRESH_SECONDS = 2.0
# Up to this many live games the selector is a segmented radio; above it, a dropdown.
MAX_RADIO_GAMES = 4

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
    """Thread-safe state shared by the Kinesis consumer, the narrator worker and the UI."""

    def __init__(self):
        self.game_list: Dict[str, str] = {}
        self.pending_events: Dict[str, Deque[Dict[str, Any]]] = {}
        self.visual_logs: Dict[str, List[Tuple[str, str, str, str]]] = {}
        self.play_logs: Dict[str, List[PlayEntry]] = {}
        self.current_scores: Dict[str, str] = {}
        self.current_clock: Dict[str, Tuple[Any, str]] = {}
        self.last_plays: Dict[str, str] = {}
        self.game_histories: Dict[str, List[str]] = {}
        self.narrating: Set[str] = set()
        self.paused_games: Set[str] = set()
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


def _opt_int(value: Any) -> Optional[int]:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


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
            p_logs.insert(
                0,
                PlayEntry(
                    time=hora_sys,
                    nba_clock=nba_clock,
                    score=score,
                    desc=desc,
                    action_type=ev.get("action_type"),
                    sub_type=ev.get("sub_type"),
                    shot_result=ev.get("shot_result"),
                    team_tricode=ev.get("team_tricode"),
                    player_name=ev.get("player_name"),
                    score_home=_opt_int(ev.get("score_home")),
                    score_away=_opt_int(ev.get("score_away")),
                    home_tricode=ev.get("home_tricode"),
                    away_tricode=ev.get("away_tricode"),
                ),
            )
            del p_logs[MAX_PLAY_LOGS:]
        state.pending_events.setdefault(
            g_id, deque(maxlen=MAX_PENDING_EVENTS)
        ).append(ev)




def _sleep(stop_event: Optional[threading.Event], seconds: float) -> None:
    """Sleeps, waking early if the optional stop event is set."""
    if stop_event is not None:
        stop_event.wait(seconds)
    else:
        time.sleep(seconds)


def kinesis_worker(
    client_factory: Optional[Callable[[], Any]] = None,
    stop_event: Optional[threading.Event] = None,
) -> None:
    """
    Background thread that consumes enriched events from Amazon Kinesis.

    The boto3 client is created once and only recreated after an error.
    ``client_factory`` and ``stop_event`` exist so tests can drive the loop.
    """
    factory = client_factory or make_kinesis_client
    client: Any = None
    shard_iterators: Dict[str, str] = {}
    while stop_event is None or not stop_event.is_set():
        try:
            if client is None:
                client = factory()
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
                    _sleep(stop_event, KINESIS_RETRY_SECONDS)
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
                _sleep(stop_event, KINESIS_POLL_SECONDS)

        except Exception as e:
            with state.lock:
                state.stream_connected = False
            shard_iterators.clear()
            client = None
            print(
                f"Error Kinesis: {e}. Reintentando en {KINESIS_RETRY_SECONDS}s...",
                flush=True,
            )
            _sleep(stop_event, KINESIS_RETRY_SECONDS)


# --- Narrator worker (LLM calls live here, never in the UI tick) ---------------------


def get_narration_interval() -> float:
    """Seconds between narration passes (env NARRATION_INTERVAL_SECONDS, default 6)."""
    raw = os.getenv("NARRATION_INTERVAL_SECONDS", "").strip()
    try:
        value = float(raw) if raw else DEFAULT_NARRATION_INTERVAL_SECONDS
    except ValueError:
        return DEFAULT_NARRATION_INTERVAL_SECONDS
    return value if value > 0 else DEFAULT_NARRATION_INTERVAL_SECONDS


def narrate_game(
    game_id: str, llm_fn: Optional[Callable[..., str]] = None
) -> bool:
    """
    Drains the pending events of one game and writes a commentary entry for them.

    Returns True when an LLM pass ran. Does nothing if the game is paused, already
    being narrated, or has no pending events. The LLM call happens outside the lock.
    """
    llm = llm_fn or get_montes_commentary
    with state.lock:
        if game_id in state.paused_games or game_id in state.narrating:
            return False
        queue = state.pending_events.get(game_id)
        if not queue:
            return False
        events = list(queue)
        queue.clear()
        history = list(state.game_histories.get(game_id, []))
        state.narrating.add(game_id)

    try:
        llm_inputs = [e["ai_input"] for e in events if e.get("ai_input")]
        if not llm_inputs:
            return False
        narration = llm("\n---\n".join(llm_inputs[-MAX_LLM_EVENTS:]), game_history=history)

        last_ev = events[-1]
        score = str(last_ev.get("score_display") or "0-0")
        nba_clock = f"{format_period(last_ev.get('period'))} · {last_ev.get('clock') or '00:00'}"
        hora_sys = datetime.now().strftime("%H:%M:%S")

        with state.lock:
            if narration != FALLBACK_COMMENTARY:
                # Fallback text must not pollute the LLM's context window.
                game_history = state.game_histories.setdefault(game_id, [])
                game_history.append(narration)
                del game_history[:-MAX_HISTORY]
            logs = state.visual_logs.setdefault(game_id, [])
            logs.insert(0, (hora_sys, nba_clock, score, narration))
            del logs[MAX_LOGS:]
        return True
    except Exception as exc:
        print(f"Error narrando {game_id}: {exc}", flush=True)
        return False
    finally:
        with state.lock:
            state.narrating.discard(game_id)


def narrate_pending_games(llm_fn: Optional[Callable[..., str]] = None) -> int:
    """One narrator pass over every known game. Returns how many games were narrated."""
    with state.lock:
        game_ids = list(state.game_list.keys())
    return sum(1 for gid in game_ids if narrate_game(gid, llm_fn=llm_fn))


def narrator_worker(
    interval: Optional[float] = None,
    stop_event: Optional[threading.Event] = None,
    llm_fn: Optional[Callable[..., str]] = None,
    max_cycles: Optional[int] = None,
) -> None:
    """
    Background thread: every ``interval`` seconds narrate each active game.
    ``max_cycles`` and ``stop_event`` let tests bound the loop.
    """
    wait = get_narration_interval() if interval is None else interval
    cycles = 0
    while (stop_event is None or not stop_event.is_set()) and (
        max_cycles is None or cycles < max_cycles
    ):
        try:
            narrate_pending_games(llm_fn=llm_fn)
        except Exception as exc:
            print(f"Error en narrador: {exc}", flush=True)
        cycles += 1
        _sleep(stop_event, wait)


# --- UI (read-only snapshots of state; never calls the LLM) ---------------------------


def _llm_enabled() -> bool:
    provider = os.getenv("LLM_PROVIDER", LLM_PROVIDER).strip().lower()
    return True if provider == "bedrock" else bool(os.environ.get("GROQ_API_KEY"))


def _snapshot_status(paused: bool) -> str:
    with state.lock:
        stream_ok = state.stream_connected
        active_games = len(state.game_list)
    provider = os.getenv("LLM_PROVIDER", LLM_PROVIDER).strip().lower()
    return render_status_bar(
        stream_connected=stream_ok,
        active_games=active_games,
        llm_enabled=_llm_enabled(),
        paused=paused,
        llm_provider=provider,
    )


def render_game_panels(game_id: Optional[str]) -> Tuple[str, str, str, str]:
    """Returns (status, scoreboard, feed, play-by-play) HTML for a game from current state."""
    if not game_id:
        return (
            _snapshot_status(paused=False),
            render_scoreboard("ESPERANDO PARTIDO", is_live=False),
            render_no_game_state(),
            render_empty_state("Sin jugadas todavía", "La línea de tiempo se rellenará en cuanto llegue el primer evento."),
        )

    with state.lock:
        game_name = state.game_list.get(game_id, game_id)
        paused = game_id in state.paused_games
        score = state.current_scores.get(game_id, "CONECTANDO...")
        period, clock = state.current_clock.get(game_id, (None, None))
        last_play = state.last_plays.get(game_id)
        logs = list(state.visual_logs.get(game_id, []))
        plays = list(state.play_logs.get(game_id, []))
        is_live = game_id in state.current_scores

    run = compute_score_run(plays)
    return (
        _snapshot_status(paused=paused),
        render_scoreboard(
            score_display=score,
            period=period,
            clock=clock,
            last_play=last_play,
            is_live=is_live and not paused,
            paused=paused,
            run=run,
            last_play_kind=plays[0].kind if plays else None,
        ),
        render_feed(logs, game_name),
        render_play_by_play(plays, game_name),
    )


def _game_choices() -> List[Tuple[str, str]]:
    with state.lock:
        return [(name, gid) for gid, name in state.game_list.items()]


def render_all(
    selected: Optional[str],
    sig: Any,
    prev_selected: Optional[str] = None,
) -> Tuple[Any, ...]:
    """
    Builds every output of the live view for ``selected`` (auto-selecting the first
    game when nothing valid is selected). Selector / pause-button updates are only
    sent when their signature changed, so open dropdowns are not disturbed by ticks.

    Output order: selected, signature, radio, dropdown, pause button, status,
    scoreboard, feed, play-by-play.
    """
    choices = _game_choices()
    ids = [gid for _, gid in choices]
    if selected not in ids:
        selected = ids[0] if ids else None
    with state.lock:
        paused = selected in state.paused_games if selected else False

    new_sig = (tuple(choices), selected, paused)
    if new_sig != sig:
        n = len(choices)
        radio_u: Any = gr.update(choices=choices, value=selected, visible=0 < n <= MAX_RADIO_GAMES)
        dropdown_u: Any = gr.update(choices=choices, value=selected, visible=n > MAX_RADIO_GAMES)
        pause_u: Any = gr.update(
            value="▶ Reanudar" if paused else "⏸ Pausar",
            interactive=bool(selected),
        )
    else:
        radio_u = dropdown_u = pause_u = gr.skip()

    status, scoreboard, feed, pbp = render_game_panels(selected)
    return (
        selected if selected != prev_selected else gr.skip(),
        new_sig if new_sig != sig else gr.skip(),
        radio_u,
        dropdown_u,
        pause_u,
        status,
        scoreboard,
        feed,
        pbp,
    )


def tick(selected: Optional[str], sig: Any) -> Tuple[Any, ...]:
    """Periodic UI refresh: pure state read, safe to call every second or two."""
    return render_all(selected, sig, prev_selected=selected)


def select_game(game_id: Optional[str], sig: Any) -> Tuple[Any, ...]:
    """User picked a game in the radio list or dropdown."""
    return render_all(game_id, None)


def toggle_pause(selected: Optional[str], sig: Any) -> Tuple[Any, ...]:
    """Pauses/resumes narration of the selected game (events keep accumulating)."""
    if selected:
        with state.lock:
            if selected in state.paused_games:
                state.paused_games.discard(selected)
            else:
                state.paused_games.add(selected)
    return render_all(selected, sig, prev_selected=selected)


def clear_game_feed(selected: Optional[str], sig: Any) -> Tuple[Any, ...]:
    """Clears the rendered commentary, history and play-by-play of the selected game."""
    if selected:
        with state.lock:
            state.visual_logs.pop(selected, None)
            state.play_logs.pop(selected, None)
            state.game_histories.pop(selected, None)
            state.last_plays.pop(selected, None)
            queue = state.pending_events.get(selected)
            if queue:
                queue.clear()
    return render_all(selected, sig, prev_selected=selected)


def build_demo() -> gr.Blocks:
    """Constructs the Gradio Blocks application."""
    with gr.Blocks(title="NBA AI Live · PlaySynapse") as demo:
        selected_state = gr.State(None)
        sig_state = gr.State(None)

        with gr.Column(elem_classes="ps-live-shell"):
            status_bar = gr.HTML(value=_snapshot_status(paused=False))

            with gr.Row(elem_classes="ps-selector-row"):
                game_radio = gr.Radio(
                    choices=[],
                    show_label=False,
                    container=False,
                    visible=False,
                    scale=8,
                    elem_classes="ps-game-radio",
                )
                game_dropdown = gr.Dropdown(
                    choices=[],
                    label="Sintonizar partido",
                    visible=False,
                    scale=8,
                    elem_classes="ps-game-dropdown",
                )
                pause_btn = gr.Button(
                    "⏸ Pausar", size="sm", scale=0, min_width=120, interactive=False
                )
                clear_btn = gr.Button("🗑 Limpiar", size="sm", scale=0, min_width=120)

            scoreboard = gr.HTML(
                value=render_scoreboard("ESPERANDO PARTIDO", is_live=False)
            )

            with gr.Row(equal_height=False):
                with gr.Column(scale=7, min_width=320):
                    gr.HTML(render_section_title("🎙️", "Narración"))
                    feed = gr.HTML(value=render_no_game_state())
                with gr.Column(scale=5, min_width=320):
                    gr.HTML(render_section_title("⚡", "Jugada a jugada"))
                    pbp_feed = gr.HTML(value=render_game_panels(None)[3])

            ui_timer = gr.Timer(UI_REFRESH_SECONDS)

        inputs = [selected_state, sig_state]
        outputs = [
            selected_state,
            sig_state,
            game_radio,
            game_dropdown,
            pause_btn,
            status_bar,
            scoreboard,
            feed,
            pbp_feed,
        ]
        quiet = {"show_progress": "hidden"}

        demo.load(tick, inputs=inputs, outputs=outputs, **quiet)
        ui_timer.tick(tick, inputs=inputs, outputs=outputs, **quiet)
        game_radio.input(select_game, inputs=[game_radio, sig_state], outputs=outputs, **quiet)
        game_dropdown.input(select_game, inputs=[game_dropdown, sig_state], outputs=outputs, **quiet)
        pause_btn.click(toggle_pause, inputs=inputs, outputs=outputs, **quiet)
        clear_btn.click(clear_game_feed, inputs=inputs, outputs=outputs, **quiet)

    return demo


if __name__ == "__main__":
    threading.Thread(target=kinesis_worker, daemon=True).start()
    threading.Thread(target=narrator_worker, daemon=True).start()
    demo = build_demo()
    demo.launch(
        server_name=os.getenv("GRADIO_SERVER_NAME", "0.0.0.0"),
        server_port=int(os.getenv("GRADIO_SERVER_PORT", "7860")),
        css=CUSTOM_CSS,
        theme=build_theme(),
    )
