"""Unit tests for nba_live_app LLM provider routing (Groq and Amazon Bedrock)."""

import os
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "nba_live_app"))

import app as live_app  # noqa: E402


class TestLiveAppLLM(unittest.TestCase):
    @patch.dict(os.environ, {"LLM_PROVIDER": "groq", "GROQ_API_KEY": ""}, clear=False)
    def test_groq_without_api_key_returns_fallback(self):
        live_app._groq_client = None
        out = live_app.get_montes_commentary("Triple de Tatum")
        self.assertEqual(out, live_app.FALLBACK_COMMENTARY)

    @patch.dict(os.environ, {"LLM_PROVIDER": "groq", "GROQ_API_KEY": "gsk_test"}, clear=False)
    @patch.object(live_app, "get_groq_client")
    def test_groq_provider_calls_chat_completions(self, mock_get_groq):
        client = MagicMock()
        client.chat.completions.create.return_value = MagicMock(
            choices=[MagicMock(message=MagicMock(content="¡Jugón!"))]
        )
        mock_get_groq.return_value = client

        out = live_app.get_montes_commentary("Triple de Tatum", game_history=["Inicio"])
        self.assertEqual(out, "¡Jugón!")
        client.chat.completions.create.assert_called_once()

    @patch.dict(os.environ, {"LLM_PROVIDER": "bedrock"}, clear=False)
    @patch.object(live_app, "get_bedrock_client")
    def test_bedrock_provider_calls_converse(self, mock_get_bedrock):
        client = MagicMock()
        client.converse.return_value = {
            "output": {"message": {"content": [{"text": "¡Tiki-taka en el Garden!"}]}}
        }
        mock_get_bedrock.return_value = client

        out = live_app.get_montes_commentary("Triple de Tatum", game_history=["Previo"])
        self.assertEqual(out, "¡Tiki-taka en el Garden!")
        client.converse.assert_called_once()
        kwargs = client.converse.call_args.kwargs
        self.assertEqual(kwargs["modelId"], live_app.BEDROCK_MODEL_ID)
        self.assertEqual(len(kwargs["messages"]), 2)


if __name__ == "__main__":
    unittest.main()
