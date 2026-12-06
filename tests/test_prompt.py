"""Unit tests for playsynapse.prompt event enrichment and prompt formatting."""

import unittest

from playsynapse.prompt import enrich_event, format_clock, generar_prompt_nba


class TestPromptHelpers(unittest.TestCase):
    def test_format_clock(self):
        self.assertEqual(format_clock("PT11M30.00S"), "11:30")
        self.assertEqual(format_clock("PT01M05.50S"), "01:05")
        self.assertEqual(format_clock("04:12"), "04:12")

    def test_generar_prompt_nba_3pt_made(self):
        row = {
            "actionType": "3pt",
            "subType": "Jump Shot",
            "shotResult": "Made",
            "playerName": "Tatum",
            "teamTricode": "BOS",
            "period": 4,
            "scoreHome": 108,
            "scoreAway": 105,
            "pointsTotal": 31,
            "shotDistance": 26.5,
            "assistPlayerNameInitial": "J. Brown",
            "assistTotal": 6,
        }
        prompt = generar_prompt_nba(row, clock="01:12")
        self.assertIn("TIPO: 3PT (jump shot)", prompt)
        self.assertIn("PROTAGONISTA: Tatum (BOS)", prompt)
        self.assertIn("Cuarto 4 | Reloj: 01:12 | Marcador: 108-105", prompt)
        self.assertIn("PUNTOS EN LA ACCIÓN: +3", prompt)
        self.assertIn("ASISTENCIA DE: J. Brown", prompt)

    def test_enrich_event_builds_gold_payload(self):
        raw = {
            "gameId": "0022300650",
            "actionType": "2pt",
            "shotResult": "Made",
            "playerName": "Davis",
            "teamTricode": "LAL",
            "period": 2,
            "clock": "PT05M42.00S",
            "scoreHome": 48,
            "scoreAway": 51,
            "description": "Davis Driving Layup",
        }
        teams = {
            "home_full": "Boston Celtics",
            "away_full": "Los Angeles Lakers",
            "home_tri": "BOS",
            "away_tri": "LAL",
        }
        enriched = enrich_event(raw, teams=teams)
        self.assertIsNotNone(enriched)
        self.assertEqual(enriched["game_id"], "0022300650")
        self.assertEqual(enriched["game_name"], "Boston Celtics vs Los Angeles Lakers")
        self.assertEqual(enriched["score_display"], "Boston Celtics 48 - 51 Los Angeles Lakers")
        self.assertEqual(enriched["clock"], "05:42")
        self.assertIn("FICHA TÉCNICA DE ACCIÓN", enriched["ai_input"])

    def test_enrich_event_returns_none_when_description_empty(self):
        self.assertIsNone(enrich_event({"description": ""}))


if __name__ == "__main__":
    unittest.main()
