import unittest
from datetime import date

import polars as pl

from analytics import (
    COMPARISON_PALETTE,
    aggregate_season_averages,
    build_radar_figure,
    build_scoring_efficiency_chart,
    build_team_scoring_chart,
    build_team_summary_df,
    compute_kpis,
    fill_metric_nulls,
    filter_by_teams,
    filter_players,
    render_player_card_html,
)


def _sample_df() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "game_id": ["g1", "g1", "g2", "g2"],
            "player_id": ["101", "102", "101", "103"],
            "player_name": [
                "Nikola Jokic",
                "LeBron James",
                "Nikola Jokic",
                "A.J. Green.*",
            ],
            "team": ["DEN", "LAL", "DEN", "MIL"],
            "opponent": ["LAL", "DEN", "MIL", "DEN"],
            "game_date": [
                date(2025, 1, 10),
                date(2025, 1, 10),
                date(2025, 1, 12),
                date(2025, 1, 12),
            ],
            "season": ["2024-25"] * 4,
            "pts": [30, 28, 20, None],
            "reb": [12, 7, 10, 2],
            "ast": [10, 9, 8, 1],
            "stl": [2, 1, 1, 0],
            "blk": [1, 1, 2, 0],
            "tov": [3, 4, 2, 1],
            "fgm": [12, 10, 8, 0],
            "fga": [20, 20, 10, 0],
            "3pm": [2, 2, 2, 0],
            "3pa": [5, 6, 4, 0],
            "ftm": [4, 6, 2, 0],
            "fta": [4, 8, 2, 0],
            "pct_fg": [0.60, 0.50, 0.80, None],
            "pct_3": [0.40, 0.333, 0.50, 0.0],
            "pct_ft": [1.0, 0.75, 1.0, 0.0],
        }
    )


class TestDashboardAnalytics(unittest.TestCase):
    def test_fill_metric_nulls(self):
        df = fill_metric_nulls(_sample_df())
        self.assertEqual(df["pts"].null_count(), 0)
        self.assertEqual(df["pct_fg"].null_count(), 0)

    def test_filter_players_literal_and_case_insensitive(self):
        df = _sample_df()
        res_empty = filter_players(df, "   ")
        self.assertEqual(len(res_empty), 4)

        res_jokic = filter_players(df, "jokic")
        self.assertEqual(len(res_jokic), 2)

        res_regex = filter_players(df, ".*")
        self.assertEqual(len(res_regex), 1)
        self.assertEqual(res_regex["player_name"][0], "A.J. Green.*")

    def test_filter_by_teams(self):
        df = _sample_df()
        self.assertEqual(len(filter_by_teams(df, [])), 4)
        self.assertEqual(len(filter_by_teams(df, ["DEN", "MIL"])), 3)

    def test_aggregate_season_averages(self):
        df = _sample_df()
        agg = aggregate_season_averages(df)
        self.assertEqual(len(agg), 3)
        jokic = agg.filter(pl.col("player_id") == "101").row(0, named=True)
        self.assertEqual(jokic["gp"], 2)
        self.assertAlmostEqual(jokic["pts"], 25.0)
        self.assertAlmostEqual(jokic["pct_fg"], 20 / 30)

        green = agg.filter(pl.col("player_id") == "103").row(0, named=True)
        self.assertEqual(green["pct_fg"], 0.0)
        self.assertEqual(green["pct_3"], 0.0)
        self.assertEqual(green["pct_ft"], 0.0)

        empty_agg = aggregate_season_averages(df.head(0))
        self.assertTrue(empty_agg.is_empty())

    def test_compute_kpis_empty_and_populated(self):
        empty = compute_kpis(_sample_df().head(0), is_aggregated=False)
        self.assertEqual(empty["games_count"], 0)
        self.assertIsNone(empty["top_scorer"])

        df = fill_metric_nulls(_sample_df())
        kpis = compute_kpis(df, is_aggregated=False)
        self.assertEqual(kpis["games_count"], 2)
        self.assertEqual(kpis["records_count"], 4)
        self.assertEqual(kpis["top_scorer"]["name"], "Nikola Jokic")
        self.assertEqual(kpis["top_scorer"]["pts"], 30)
        self.assertAlmostEqual(kpis["avg_fg_pct"], 30 / 50)

    def test_charts_build_without_error(self):
        df = fill_metric_nulls(_sample_df())
        players = [df.row(0, named=True), df.row(1, named=True)]

        radar = build_radar_figure(players, is_aggregated=False)
        self.assertEqual(len(radar.data), 2)
        self.assertTrue(radar.layout.showlegend)

        scatter = build_scoring_efficiency_chart(df, is_aggregated=False)
        self.assertGreaterEqual(len(scatter.data), 1)

        bar = build_team_scoring_chart(df)
        self.assertEqual(len(bar.data), 1)

        team_summary = build_team_summary_df(df)
        self.assertEqual(team_summary["team"][0], "LAL")
        self.assertAlmostEqual(team_summary["avg_pts"][0], 28.0)
        den_row = team_summary.filter(pl.col("team") == "DEN").row(0, named=True)
        self.assertAlmostEqual(den_row["avg_pts"], 25.0)

    def test_render_player_card_html_escapes_xss(self):
        player = {
            "player_id": "203999",
            "player_name": "<script>alert(1)</script>",
            "team": "DEN",
            "opponent": "<img onerror=alert(1)>",
            "pts": 32,
            "reb": 12,
            "ast": 11,
            "stl": 2,
            "blk": 1,
            "tov": 3,
            "pct_fg": 0.62,
            "pct_3": 0.5,
            "pct_ft": 0.9,
        }
        rendered = render_player_card_html(
            player, accent_color=COMPARISON_PALETTE[0], is_aggregated=False
        )
        self.assertNotIn("<script>", rendered)
        self.assertIn("&lt;script&gt;alert(1)&lt;/script&gt;", rendered)
        self.assertIn("&lt;img onerror=alert(1)&gt;", rendered)
        self.assertIn("62.0%", rendered)


if __name__ == "__main__":
    unittest.main()
