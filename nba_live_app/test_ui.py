import unittest

from ui import (
    format_period,
    is_clutch_time,
    parse_score_display,
    render_feed,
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
            ("12:00:05", "Q4 · 01:10", "BOS 102 - 100 MIA", "Tatum <3PT> Made"),
        ]
        pbp_html = render_play_by_play(plays, "BOS vs MIA")
        self.assertIn("ps-pbp-row", pbp_html)
        self.assertIn("Tatum &lt;3PT&gt; Made", pbp_html)


if __name__ == "__main__":
    unittest.main()
