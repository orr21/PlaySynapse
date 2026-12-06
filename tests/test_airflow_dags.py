"""Static syntax & structure validation for Airflow MWAA-compatible DAGs."""

import ast
import unittest
from pathlib import Path

DAGS_DIR = Path(__file__).resolve().parents[1] / "airflow" / "dags"
EXPECTED_DAGS = {
    "nba_pbp_daily.py": "nba_pbp_daily",
    "nba_pbp_backfill.py": "nba_pbp_backfill",
    "nba_players_master.py": "nba_players_master",
    "nba_teams_master.py": "nba_teams_master",
}


class TestAirflowDags(unittest.TestCase):
    def test_all_expected_dags_exist_and_parse(self):
        for filename, expected_dag_id in EXPECTED_DAGS.items():
            path = DAGS_DIR / filename
            self.assertTrue(path.is_file(), f"Missing DAG file: {path}")
            source = path.read_text(encoding="utf-8")
            tree = ast.parse(source, filename=str(path))
            self.assertIn(f'dag_id="{expected_dag_id}"', source)
            self.assertIn("@dag(", source)
            self.assertIn("@task", source)
            self.assertIsInstance(tree, ast.Module)


if __name__ == "__main__":
    unittest.main()
