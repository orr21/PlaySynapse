import unittest

from ui import (
    PlayEntry,
    action_icon,
    classify_action,
    compact_score,
    compute_score_run,
    format_period,
    is_clutch_time,
    parse_score_display,
    render_feed,
    render_no_game_state,
    render_play_by_play,
    render_scoreboard,
    render_status_bar,
)


class TestLiveAppUI(unittest.TestCase):
    def test_parse_score_display_standard_and_malformed(self):
        parsed = parse_score_display("Boston Celtics 112 - 109 Miami Heat")
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["home_team"], "Boston Celtics")
        self.assertEqual(parsed["home_score"], 112)
        self.assertEqual(parsed["away_score"], 109)
        self.assertEqual(parsed["away_team"], "Miami Heat")

        self.assertIsNone(parse_score_display("CONECTANDO..."))
        self.assertIsNone(parse_score_display(""))
        self.assertIsNone(parse_score_display(None))

    def test_format_period(self):
        self.assertEqual(format_period(1), "Q1")
        self.assertEqual(format_period(4), "Q4")
        self.assertEqual(format_period(5), "OT")
        self.assertEqual(format_period(6), "2OT")
        self.assertEqual(format_period(None), "Q?")
        self.assertEqual(format_period("invalid"), "Q?")

    def test_is_clutch_time_boundaries(self):
        close_score = parse_score_display("BOS 105 - 101 MIA")
        wide_score = parse_score_display("BOS 115 - 101 MIA")

        self.assertTrue(is_clutch_time(4, "04:59", close_score))
        self.assertTrue(is_clutch_time(4, "05:00", close_score))
        self.assertTrue(is_clutch_time(5, "01:20", close_score))
        self.assertFalse(is_clutch_time(4, "05:01", close_score))
        self.assertFalse(is_clutch_time(3, "01:00", close_score))
        self.assertFalse(is_clutch_time(4, "01:00", wide_score))
        self.assertFalse(is_clutch_time(4, "01:00", None))

    def test_render_status_bar(self):
        html_out = render_status_bar(
            stream_connected=True,
            active_games=2,
            llm_enabled=False,
            paused=True,
            llm_provider="groq",
        )
        self.assertIn("Kinesis Conectado", html_out)
        self.assertIn("2", html_out)
        self.assertIn("partidos activos", html_out)
        self.assertIn("Sin GROQ_API_KEY", html_out)
        self.assertIn("En Pausa", html_out)

        bedrock_out = render_status_bar(
            stream_connected=False,
            active_games=1,
            llm_enabled=True,
            paused=False,
            llm_provider="bedrock",
        )
        self.assertIn("Reconectando Kinesis", bedrock_out)
        self.assertIn("1", bedrock_out)
        self.assertIn("partido activo", bedrock_out)
        self.assertIn("Bedrock AI Activo", bedrock_out)

    def test_render_scoreboard_live_clutch_fallback_and_xss(self):
        clutch_sb = render_scoreboard(
            "BOS 102 - 100 MIA",
            period=4,
            clock="01:12",
            last_play="<script>alert(1)</script> Triple de Tatum",
            is_live=True,
        )
        self.assertIn("EN DIRECTO", clutch_sb)
        self.assertIn("CLUTCH TIME", clutch_sb)
        self.assertIn("Q4 · 01:12", clutch_sb)
        self.assertIn("leading", clutch_sb)
        self.assertNotIn("<script>", clutch_sb)
        self.assertIn("&lt;script&gt;alert(1)&lt;/script&gt;", clutch_sb)

        fallback_sb = render_scoreboard("CONECTANDO...", is_live=False)
        self.assertIn("EN ESPERA", fallback_sb)
        self.assertIn("CONECTANDO...", fallback_sb)

    def test_render_feed_empty_multiple_and_xss(self):
        empty_html = render_feed([], "Celtics <script>x</script>")
        self.assertIn("Esperando narraciones", empty_html)
        self.assertNotIn("<script>", empty_html)

        logs = [
            ("12:00:05", "Q4 · 01:10", "BOS 102 - 100 MIA", "<b>Jugón</b>!"),
            ("11:59:50", "Q4 · 01:35", "BOS 99 - 100 MIA", "Tiempo muerto."),
        ]
        feed_html = render_feed(logs, "BOS vs MIA")
        self.assertIn("commentary-card latest", feed_html)
        self.assertIn("ÚLTIMA", feed_html)
        self.assertIn("&lt;b&gt;Jugón&lt;/b&gt;!", feed_html)

    def test_render_play_by_play(self):
        empty = render_play_by_play([], "BOS vs MIA")
        self.assertIn("Sin jugadas registradas", empty)

        plays = [
            PlayEntry("12:00:05", "Q4 · 01:10", "BOS 102 - 100 MIA", "Tatum <3PT> Made"),
        ]
        pbp_html = render_play_by_play(plays, "BOS vs MIA")
        self.assertIn("ps-pbp-row", pbp_html)
        self.assertIn("Tatum &lt;3PT&gt; Made", pbp_html)

    def test_classify_action_and_icons(self):
        cases = {
            "Tatum 3PT Jump Shot (3 PTS) (Brown 1 AST)": ("three", "🎯"),
            "Brown Layup (2 PTS)": ("score", "🏀"),
            "Tatum Free Throw 1 of 2 (7 PTS)": ("score", "🏀"),
            "MISS Brown 26' 3PT Jump Shot": ("miss", "❌"),
            "Smith BLOCK (1 BLK)": ("block", "🛡️"),
            "Tatum REBOUND (Off:0 Def:3)": ("rebound", "🔁"),
            "Tatum Personal Foul (P2.T1)": ("foul", "⚠️"),
            "Brown Bad Pass Turnover (P1.T2) (Smith STEAL (1 STL))": ("turnover", "⚠️"),
            "Timeout: Regular": ("timeout", "⏱️"),
            "Substitution: Smith replaced by Jones": ("other", "▫️"),
            "": ("other", "▫️"),
            None: ("other", "▫️"),
        }
        for desc, (kind, icon) in cases.items():
            self.assertEqual(classify_action(desc), kind, desc)
            self.assertEqual(action_icon(desc), icon, desc)

    def test_classify_action_structured_wins_over_description(self):
        cases = [
            (dict(action_type="3pt", shot_result="made"), "three", "🎯"),
            (dict(action_type="3pt", shot_result="missed"), "miss", "❌"),
            (dict(action_type="2pt", shot_result="made"), "score", "🏀"),
            (dict(action_type="2pt", shot_result="missed"), "miss", "❌"),
            (dict(action_type="freethrow", shot_result="made"), "freethrow", "☝️"),
            (dict(action_type="freethrow", shot_result="missed"), "miss", "❌"),
            (dict(action_type="rebound"), "rebound", "🔁"),
            (dict(action_type="block"), "block", "🛡️"),
            (dict(action_type="steal"), "steal", "🖐️"),
            (dict(action_type="turnover"), "turnover", "⚠️"),
            (dict(action_type="foul"), "foul", "⚠️"),
            (dict(action_type="timeout"), "timeout", "⏱️"),
            (dict(action_type="substitution"), "substitution", "🔄"),
            (dict(action_type="jumpball"), "jumpball", "🏁"),
            (dict(action_type="period", sub_type="end"), "period", "🔔"),
        ]
        for fields, kind, icon in cases:
            # Description is deliberately misleading / empty: structured fields must win.
            self.assertEqual(classify_action("???", **fields), kind, fields)
            self.assertEqual(action_icon("", **fields), icon, fields)
        # Unknown structured type falls back to the description keywords.
        self.assertEqual(classify_action("Timeout: Regular", action_type="stoppage"), "timeout")
        self.assertEqual(classify_action("Brown Layup (2 PTS)", action_type="2pt"), "score")
        entry = PlayEntry("t", "Q1 · 10:00", "BOS 2 - 0 MIA", "Brown Layup", action_type="2pt", shot_result="missed")
        self.assertEqual(entry.kind, "miss")
        pbp = render_play_by_play([entry], "BOS vs MIA")
        self.assertIn("k-miss", pbp)

    def test_compute_score_run_structured_entries(self):
        def play(h, a, tri):
            return PlayEntry("t", "Q2 · 05:00", "garbage", "x", team_tricode=tri,
                             score_home=h, score_away=a, home_tricode="BOS", away_tricode="MIA")

        plays = [play(62, 52, "BOS"), play(60, 52, "BOS"), play(57, 52, "BOS"), play(52, 52, "BOS"), play(52, 50, "MIA")]
        run = compute_score_run(plays)
        self.assertEqual(run, {"side": "home", "team": "BOS", "points": 10})
        self.assertIsNone(compute_score_run(plays[:2]))

    def test_compact_score(self):
        self.assertEqual(compact_score("BOS 102 - 100 MIA"), "102–100")
        self.assertEqual(compact_score("CONECTANDO..."), "CONECTANDO...")
        self.assertEqual(compact_score(None), "")

    def test_compute_score_run(self):
        scores = [  # newest first: BOS 8-0 run since MIA's last basket
            "BOS 62 - 52 MIA",
            "BOS 62 - 52 MIA",  # miss in between: no change
            "BOS 59 - 52 MIA",
            "BOS 57 - 52 MIA",
            "BOS 54 - 52 MIA",
            "BOS 54 - 50 MIA",  # MIA's last score ends the walk
            "BOS 50 - 50 MIA",
        ]
        run = compute_score_run(scores)
        self.assertEqual(run, {"side": "home", "team": "BOS", "points": 8})

        away = compute_score_run(["BOS 40 - 50 MIA", "BOS 40 - 44 MIA", "BOS 40 - 40 MIA"])
        self.assertEqual(away, {"side": "away", "team": "MIA", "points": 10})

        # Mixed scoring breaks the run before it reaches the threshold.
        self.assertIsNone(compute_score_run(["BOS 50 - 48 MIA", "BOS 47 - 48 MIA", "BOS 47 - 46 MIA"]))
        # Below threshold, single score, empty and unparseable inputs.
        self.assertIsNone(compute_score_run(["BOS 52 - 50 MIA", "BOS 50 - 50 MIA"]))
        self.assertIsNone(compute_score_run(["BOS 52 - 50 MIA"]))
        self.assertIsNone(compute_score_run([]))
        self.assertIsNone(compute_score_run(["CONECTANDO...", "BOS 50 - 50 MIA"]))
        # Corrections (score going down) stop the walk.
        self.assertIsNone(compute_score_run(["BOS 52 - 50 MIA", "BOS 60 - 50 MIA", "BOS 50 - 50 MIA"]))
        # Custom threshold.
        self.assertEqual(compute_score_run(["BOS 52 - 50 MIA", "BOS 50 - 50 MIA"], min_points=2)["points"], 2)

    def test_scoreboard_run_chip_paused_and_escape(self):
        sb = render_scoreboard(
            "BOS 62 - 52 MIA",
            period=2,
            clock="03:00",
            last_play="Brown 3PT Jump Shot (3 PTS)",
            is_live=True,
            run={"side": "home", "team": "<b>BOS</b>", "points": 10},
        )
        self.assertIn("Racha 10-0", sb)
        self.assertIn("&lt;b&gt;BOS&lt;/b&gt;", sb)
        self.assertNotIn("<b>BOS</b>", sb)
        self.assertIn("🎯", sb)

        paused = render_scoreboard("BOS 62 - 52 MIA", period=2, clock="03:00", is_live=False, paused=True)
        self.assertIn("EN PAUSA", paused)
        self.assertNotIn("EN DIRECTO", paused)
        self.assertNotIn("Racha", paused)

    def test_feed_marks_only_newest_card_and_play_icons(self):
        logs = [
            ("12:00:05", "Q4 · 01:10", "BOS 102 - 100 MIA", "A"),
            ("11:59:50", "Q4 · 01:35", "BOS 99 - 100 MIA", "B"),
        ]
        out = render_feed(logs, "BOS vs MIA")
        self.assertEqual(out.count("ps-new"), 1)
        self.assertIn("102–100", out)

        pbp = render_play_by_play(
            [PlayEntry("12:00:05", "Q4 · 01:10", "BOS 102 - 100 MIA", "Smith BLOCK (1 BLK)")], "BOS vs MIA"
        )
        self.assertIn("🛡️", pbp)
        self.assertIn("k-block", pbp)

    def test_empty_states_explain_simulator(self):
        out = render_no_game_state()
        self.assertIn("realtime_simulator.py --game-id 0022300650 --speed 2", out)


if __name__ == "__main__":
    unittest.main()
