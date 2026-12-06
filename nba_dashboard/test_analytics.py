import unittest
from datetime import date

import polars as pl
from analytics import (
    COMPARISON_PALETTE,
    PLOTLY_TEMPLATE,
    aggregate_season_averages,
    box_score,
    build_player_trend_figure,
    build_radar_figure,
    build_scoring_efficiency_chart,
    build_team_bar_chart,
    build_team_scoring_chart,
    build_team_summary_df,
    build_team_table,
    compute_kpis,
    daily_series,
    fill_metric_nulls,
    filter_by_dates,
    filter_by_teams,
    filter_players,
    game_summaries,
    has_plus_minus,
    leaders,
    min_games_threshold,
    player_game_log,
    player_season_line,
    season_kpis,
    team_game_totals,
    trend_series,
)
from html_cards import (
    render_game_card_html,
    render_leader_card_html,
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
            "plus_minus": [8, -8, 4, -4],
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


class TestNewHelpers(unittest.TestCase):
    def setUp(self):
        self.df = fill_metric_nulls(_sample_df())

    def test_plus_minus_is_aggregated_and_detected(self):
        agg = aggregate_season_averages(self.df)
        self.assertEqual(agg.filter(pl.col("player_id") == "101")["plus_minus"][0], 6.0)
        self.assertTrue(has_plus_minus(self.df))
        self.assertFalse(has_plus_minus(self.df.with_columns(pl.lit(0).alias("plus_minus"))))
        self.assertFalse(has_plus_minus(self.df.drop("plus_minus")))
        # Datasets without the column still aggregate (older Gold snapshots).
        legacy = aggregate_season_averages(self.df.drop("plus_minus"))
        self.assertEqual(legacy["plus_minus"].sum(), 0.0)

    def test_filter_by_dates_is_inclusive(self):
        sliced = filter_by_dates(self.df, date(2025, 1, 12), date(2025, 1, 12))
        self.assertEqual(sliced["game_id"].unique().to_list(), ["g2"])
        self.assertEqual(len(filter_by_dates(self.df)), 4)

    def test_leaders_rank_and_min_games(self):
        agg = aggregate_season_averages(self.df)
        self.assertEqual(min_games_threshold(agg, 0.5), 1)
        top = leaders(agg, metrics=("pts", "plus_minus"), top_n=2, min_gp=2)
        self.assertEqual(top["pts"][0]["name"], "Nikola Jokic")
        self.assertEqual(len(top["pts"]), 1)  # only Jokic played 2 games
        loose = leaders(agg, metrics=("plus_minus",), top_n=3)
        self.assertEqual(loose["plus_minus"][0]["name"], "Nikola Jokic")
        self.assertEqual(loose["plus_minus"][-1]["value"], -8.0)
        self.assertEqual(leaders(agg.head(0))["pts"], [])

    def test_team_game_totals_and_opponent_points(self):
        totals = team_game_totals(self.df)
        den_g1 = totals.filter((pl.col("game_id") == "g1") & (pl.col("team") == "DEN")).row(
            0, named=True
        )
        self.assertEqual(den_g1["pts"], 30)
        self.assertEqual(den_g1["opp_pts"], 28)
        self.assertEqual(den_g1["margin"], 2)
        self.assertAlmostEqual(den_g1["fg_pct"], 12 / 20)
        # g2: MIL has a line but DEN's opponent row exists too; both resolve.
        mil = totals.filter((pl.col("game_id") == "g2") & (pl.col("team") == "MIL")).row(0, named=True)
        self.assertEqual(mil["opp_pts"], 20)
        self.assertTrue(team_game_totals(self.df.head(0)).is_empty())

    def test_game_summaries_orders_teams_and_picks_winner(self):
        games = game_summaries(self.df)
        self.assertEqual(games["game_id"].to_list(), ["g2", "g1"])  # newest first
        g1 = games.filter(pl.col("game_id") == "g1").row(0, named=True)
        self.assertEqual((g1["team_a"], g1["pts_a"], g1["team_b"], g1["pts_b"]), ("DEN", 30, "LAL", 28))
        self.assertEqual(g1["winner"], "DEN")
        self.assertEqual(g1["margin"], 2)
        self.assertEqual(g1["top_name"], "Nikola Jokic")
        g2 = games.filter(pl.col("game_id") == "g2").row(0, named=True)
        self.assertEqual(g2["winner"], "DEN")
        self.assertEqual(g2["top_pts"], 20)
        self.assertTrue(game_summaries(self.df.head(0)).is_empty())

    def test_game_summaries_handles_missing_opponent_lines(self):
        one_side = self.df.filter(pl.col("team") == "DEN")
        games = game_summaries(one_side)
        g1 = games.filter(pl.col("game_id") == "g1").row(0, named=True)
        self.assertIsNone(g1["pts_b"] if g1["team_a"] == "DEN" else g1["pts_a"])
        self.assertIsNone(g1["winner"])

    def test_box_score_sorted_with_shooting_strings(self):
        rows = box_score(self.df, "g1", "DEN")
        self.assertEqual(rows["player_name"].to_list(), ["Nikola Jokic"])
        self.assertEqual(rows["fg"][0], "12-20")
        self.assertEqual(rows["tp"][0], "2-5")
        self.assertTrue(box_score(self.df, "nope", "DEN").is_empty())

    def test_build_team_table(self):
        table = build_team_table(self.df)
        den = table.filter(pl.col("team") == "DEN").row(0, named=True)
        self.assertEqual((den["games"], den["wins"], den["losses"]), (2, 2, 0))
        self.assertAlmostEqual(den["pts"], 25.0)
        self.assertAlmostEqual(den["net"], (2 + 20) / 2)
        self.assertAlmostEqual(den["fg_pct"], 20 / 30 * 100, places=1)
        lal = table.filter(pl.col("team") == "LAL").row(0, named=True)
        self.assertEqual((lal["wins"], lal["losses"]), (0, 1))
        self.assertTrue(build_team_table(self.df.head(0)).is_empty())

    def test_daily_series_and_season_kpis(self):
        daily = daily_series(self.df)
        self.assertEqual(daily["game_date"].to_list(), [date(2025, 1, 10), date(2025, 1, 12)])
        self.assertEqual(daily["games"].to_list(), [1, 1])
        kpis = season_kpis(self.df, recent_days=1)
        self.assertEqual((kpis["games"], kpis["teams"], kpis["players"]), (2, 3, 3))
        self.assertEqual(kpis["last_date"], date(2025, 1, 12))
        self.assertEqual(len(kpis["avg_pts"]["series"]), 2)
        self.assertIsNotNone(kpis["avg_pts"]["delta"])
        flat = season_kpis(self.df, recent_days=7)  # no history beyond the window
        self.assertIsNone(flat["fg_pct"]["delta"])
        empty = season_kpis(self.df.head(0))
        self.assertEqual(empty["games"], 0)
        self.assertEqual(empty["avg_pts"]["series"], [])

    def test_player_game_log_result_and_trend(self):
        log = player_game_log(self.df, "101")
        self.assertEqual(log["game_id"].to_list(), ["g1", "g2"])
        self.assertEqual(log["result"].to_list(), ["W 30-28", "W 20-0"])
        newest = player_game_log(self.df, "101", descending=True)
        self.assertEqual(newest["game_id"][0], "g2")
        self.assertTrue(player_game_log(self.df, "missing").is_empty())

        trend = trend_series(log, "pts", window=2)
        self.assertEqual(trend["value"].to_list(), [30.0, 20.0])
        self.assertEqual(trend["rolling"].to_list(), [30.0, 25.0])
        self.assertTrue(trend_series(log.head(0), "pts").is_empty())

    def test_player_season_line_merges_teams(self):
        traded = self.df.with_columns(
            pl.when(pl.col("game_id") == "g2").then(pl.lit("MIL")).otherwise(pl.col("team")).alias("team")
        )
        line = player_season_line(traded, "101")
        self.assertEqual(line["gp"], 2)
        self.assertEqual(line["team"], "MIL")  # latest team
        self.assertIsNone(player_season_line(self.df, "missing"))

    def test_new_figures_use_shared_template(self):
        log = player_game_log(self.df, "101")
        trend = build_player_trend_figure(log)
        self.assertEqual(len(trend.data), 3)  # points, rolling avg, +/- bars
        no_pm = build_player_trend_figure(log.with_columns(pl.lit(0).alias("plus_minus")))
        self.assertEqual(len(no_pm.data), 2)
        self.assertEqual(len(build_player_trend_figure(log.head(0)).data), 0)

        table = build_team_table(self.df)
        bars = build_team_bar_chart(table, "net", "Average margin", signed=True)
        self.assertEqual(len(bars.data), 1)
        self.assertEqual(bars.data[0].text[-1][0], "+")
        self.assertEqual(len(build_team_bar_chart(table.head(0)).data), 0)

        agg = aggregate_season_averages(self.df)
        scatter = build_scoring_efficiency_chart(agg, True, highlight_ids=["101"])
        self.assertEqual([t.name for t in scatter.data], ["Players", "Compared"])
        self.assertEqual(len(build_scoring_efficiency_chart(agg.head(0)).data), 0)

        for fig in (trend, bars, scatter, build_radar_figure([self.df.row(0, named=True)])):
            self.assertEqual(fig.layout.template.layout.font.family, PLOTLY_TEMPLATE.layout.font.family)
            self.assertEqual(list(fig.layout.template.layout.colorway), COMPARISON_PALETTE)

    def test_card_renderers_escape_html(self):
        rows = [
            {"player_id": "1", "name": "<b>X</b>", "team": "<i>T</i>", "gp": 3, "value": 2.5},
            {"player_id": "2", "name": "Y&Z", "team": "LAL", "gp": 3, "value": -1.0},
        ]
        html_out = render_leader_card_html("Plus <minus>", "+/-", rows, signed=True)
        self.assertNotIn("<b>X</b>", html_out)
        self.assertIn("&lt;b&gt;X&lt;/b&gt;", html_out)
        self.assertIn("Y&amp;Z", html_out)
        self.assertIn("+2.5", html_out)
        self.assertIn("-1.0", html_out)
        self.assertIn("No data yet", render_leader_card_html("Empty", "x", []))

        game = game_summaries(self.df).row(0, named=True)
        game["top_name"] = "<script>alert(1)</script>"
        card = render_game_card_html(game)
        self.assertNotIn("<script>", card)
        self.assertIn("ps-win", card)


if __name__ == "__main__":
    unittest.main()
