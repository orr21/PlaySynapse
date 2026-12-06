"""Unit tests for playsynapse.prompt event enrichment and prompt formatting."""

import unittest
from unittest.mock import patch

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
            "subType": "Driving Layup",
            "playerName": "Davis",
            "playerNameI": "A. Davis",
            "personId": 203076,
            "actionNumber": 211,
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
        self.assertEqual(enriched["action_type"], "2pt")
        self.assertEqual(enriched["sub_type"], "driving layup")
        self.assertEqual(enriched["shot_result"], "made")
        self.assertEqual(enriched["team_tricode"], "LAL")
        self.assertEqual(enriched["player_name"], "A. Davis")
        self.assertEqual(enriched["person_id"], 203076)
        self.assertEqual(enriched["action_number"], 211)
        self.assertEqual((enriched["score_home"], enriched["score_away"]), (48, 51))
        self.assertEqual((enriched["home_tricode"], enriched["away_tricode"]), ("BOS", "LAL"))

    def test_enrich_event_structured_fields_default_to_none(self):
        with patch("playsynapse.prompt.fetch_team_names", return_value=None):
            enriched = enrich_event({"description": "Timeout", "scoreHome": "x"}, game_id="1")
        self.assertIsNotNone(enriched)
        for key in ("action_type", "sub_type", "shot_result", "team_tricode", "player_name",
                    "person_id", "action_number", "score_home", "score_away"):
            self.assertIsNone(enriched[key], key)

    def test_enrich_event_returns_none_when_description_empty(self):
        self.assertIsNone(enrich_event({"description": ""}))


if __name__ == "__main__":
    unittest.main()
