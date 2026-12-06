"""Tests for the nba_live_app narrator worker and Kinesis client lifecycle (no real LLM/AWS)."""

import sys
import threading
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "nba_live_app"))

import app as live_app  # noqa: E402

GAME = "0022300650"


def _event(n: int, with_input: bool = True) -> dict:
    ev = {
        "game_id": GAME,
        "game_name": "Boston vs Miami",
        "score_display": f"Boston {n} - 0 Miami",
        "clock": "10:00",
        "period": 1,
        "description": f"Jugada {n}",
    }
    if with_input:
        ev["ai_input"] = f"input-{n}"
    return ev


class _StateCase(unittest.TestCase):
    def setUp(self):
        self._original = live_app.state
        live_app.state = live_app.SharedState()

    def tearDown(self):
        live_app.state = self._original


class TestNarrator(_StateCase):
    def test_narrates_pending_events_into_state(self):
        for n in range(1, 4):
            live_app._ingest_event(_event(n))
        calls = []

        def fake_llm(text, game_history=None):
            calls.append((text, list(game_history or [])))
            return "¡Gran jugada!"

        self.assertEqual(live_app.narrate_pending_games(llm_fn=fake_llm), 1)
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][0], "input-1\n---\ninput-2\n---\ninput-3")
        logs = live_app.state.visual_logs[GAME]
        self.assertEqual(len(logs), 1)
        self.assertEqual(logs[0][1], "Q1 · 10:00")
        self.assertEqual(logs[0][2], "Boston 3 - 0 Miami")
        self.assertEqual(logs[0][3], "¡Gran jugada!")
        self.assertEqual(live_app.state.game_histories[GAME], ["¡Gran jugada!"])
        self.assertFalse(live_app.state.pending_events[GAME])
        self.assertNotIn(GAME, live_app.state.narrating)

        # Nothing pending: the LLM is not called again.
        self.assertEqual(live_app.narrate_pending_games(llm_fn=fake_llm), 0)
        self.assertEqual(len(calls), 1)

    def test_history_is_passed_and_bounded(self):
        calls = []

        def fake_llm(text, game_history=None):
            calls.append(list(game_history or []))
            return f"c{len(calls)}"

        for n in range(live_app.MAX_HISTORY + 3):
            live_app._ingest_event(_event(n))
            live_app.narrate_game(GAME, llm_fn=fake_llm)
        self.assertEqual(calls[1], ["c1"])
        self.assertEqual(len(live_app.state.game_histories[GAME]), live_app.MAX_HISTORY)
        self.assertEqual(live_app.state.visual_logs[GAME][0][3], f"c{len(calls)}")

    def test_pause_stops_narration_but_events_accumulate_bounded(self):
        live_app.state.paused_games.add(GAME)
        for n in range(live_app.MAX_PENDING_EVENTS + 25):
            live_app._ingest_event(_event(n))
        llm = MagicMock(return_value="x")
        self.assertEqual(live_app.narrate_pending_games(llm_fn=llm), 0)
        llm.assert_not_called()
        self.assertEqual(len(live_app.state.pending_events[GAME]), live_app.MAX_PENDING_EVENTS)

        live_app.state.paused_games.discard(GAME)
        self.assertEqual(live_app.narrate_pending_games(llm_fn=llm), 1)
        llm.assert_called_once()
        self.assertLessEqual(llm.call_args.args[0].count("input-"), live_app.MAX_LLM_EVENTS)

    def test_fallback_is_shown_but_not_kept_in_history(self):
        live_app._ingest_event(_event(1))
        live_app.narrate_game(GAME, llm_fn=lambda *_a, **_k: live_app.FALLBACK_COMMENTARY)
        self.assertEqual(live_app.state.visual_logs[GAME][0][3], live_app.FALLBACK_COMMENTARY)
        self.assertEqual(live_app.state.game_histories.get(GAME, []), [])

    def test_llm_error_releases_game_and_drops_no_state(self):
        live_app._ingest_event(_event(1))

        def boom(*_a, **_k):
            raise RuntimeError("llm down")

        self.assertFalse(live_app.narrate_game(GAME, llm_fn=boom))
        self.assertNotIn(GAME, live_app.state.narrating)
        self.assertNotIn(GAME, live_app.state.visual_logs)

    def test_events_without_ai_input_are_consumed_without_llm_call(self):
        live_app._ingest_event(_event(1, with_input=False))
        llm = MagicMock()
        self.assertFalse(live_app.narrate_game(GAME, llm_fn=llm))
        llm.assert_not_called()
        self.assertFalse(live_app.state.pending_events[GAME])

    def test_already_narrating_game_is_skipped(self):
        live_app._ingest_event(_event(1))
        live_app.state.narrating.add(GAME)
        llm = MagicMock()
        self.assertFalse(live_app.narrate_game(GAME, llm_fn=llm))
        llm.assert_not_called()

    def test_narrator_worker_runs_bounded_cycles_without_sleeping(self):
        live_app._ingest_event(_event(1))
        llm = MagicMock(return_value="ok")
        live_app.narrator_worker(interval=0, llm_fn=llm, max_cycles=3)
        llm.assert_called_once()

    def test_narrator_worker_stops_on_event(self):
        stop = threading.Event()
        stop.set()
        llm = MagicMock()
        live_app._ingest_event(_event(1))
        live_app.narrator_worker(interval=60, stop_event=stop, llm_fn=llm)
        llm.assert_not_called()

    def test_narration_interval_env(self):
        with patch.dict("os.environ", {"NARRATION_INTERVAL_SECONDS": "2.5"}):
            self.assertEqual(live_app.get_narration_interval(), 2.5)
        with patch.dict("os.environ", {"NARRATION_INTERVAL_SECONDS": "abc"}):
            self.assertEqual(live_app.get_narration_interval(), 6.0)
        with patch.dict("os.environ", {"NARRATION_INTERVAL_SECONDS": "0"}):
            self.assertEqual(live_app.get_narration_interval(), 6.0)
        with patch.dict("os.environ", {}, clear=True):
            self.assertEqual(live_app.get_narration_interval(), 6.0)


class TestUiTick(_StateCase):
    def test_tick_autoselects_first_game_and_never_calls_llm(self):
        live_app._ingest_event(_event(1))
        with patch.object(live_app, "get_montes_commentary") as llm:
            out = live_app.tick(None, None)
        llm.assert_not_called()
        self.assertEqual(out[0], GAME)
        # Pending events were not drained by the UI.
        self.assertEqual(len(live_app.state.pending_events[GAME]), 1)

    def test_tick_without_games_shows_empty_state(self):
        out = live_app.tick(None, None)
        self.assertIn("realtime_simulator.py", out[7])

    def test_toggle_pause_roundtrip(self):
        live_app._ingest_event(_event(1))
        live_app.toggle_pause(GAME, None)
        self.assertIn(GAME, live_app.state.paused_games)
        live_app.toggle_pause(GAME, None)
        self.assertNotIn(GAME, live_app.state.paused_games)


class TestKinesisClientLifecycle(_StateCase):
    def _run(self, client_factory, iterations):
        stop = threading.Event()
        seen = {"n": 0}

        def sleep_and_count(stop_event, seconds):
            seen["n"] += 1
            if seen["n"] >= iterations:
                stop.set()

        with patch.object(live_app, "_sleep", sleep_and_count):
            live_app.kinesis_worker(client_factory=client_factory, stop_event=stop)

    def test_client_created_once_across_iterations(self):
        client = MagicMock()
        client.list_shards.return_value = {"Shards": [{"ShardId": "s-1"}]}
        client.get_shard_iterator.return_value = {"ShardIterator": "it-0"}
        client.get_records.return_value = {"Records": [], "NextShardIterator": "it-1"}
        factory = MagicMock(return_value=client)

        self._run(factory, iterations=5)
        self.assertEqual(factory.call_count, 1)
        self.assertGreaterEqual(client.get_records.call_count, 5)
        self.assertTrue(live_app.state.stream_connected)

    def test_client_recreated_only_after_error(self):
        bad = MagicMock()
        bad.list_shards.side_effect = RuntimeError("no endpoint")
        good = MagicMock()
        good.list_shards.return_value = {"Shards": [{"ShardId": "s-1"}]}
        good.get_shard_iterator.return_value = {"ShardIterator": "it-0"}
        good.get_records.return_value = {"Records": [], "NextShardIterator": "it-1"}
        factory = MagicMock(side_effect=[bad, good])

        self._run(factory, iterations=4)
        self.assertEqual(factory.call_count, 2)
        self.assertTrue(live_app.state.stream_connected)


if __name__ == "__main__":
    unittest.main()
