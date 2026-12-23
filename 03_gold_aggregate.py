# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold: analysis-ready tables
# MAGIC | Table | Grain | Answers |
# MAGIC |---|---|---|
# MAGIC | `gold_team_season` | team × season | wins, losses, win % |
# MAGIC | `gold_toss_impact` | season × toss decision | does winning the toss win the match? |
# MAGIC | `gold_innings_totals` | match × innings | team totals |
# MAGIC | `gold_venue_stats` | venue | average first-innings score, bat-first vs chase win % |
# MAGIC | `gold_batting_season` | batter × season | runs, average, strike rate, 50s, 100s |
# MAGIC | `gold_bowling_season` | bowler × season | wickets, economy, average, best figures |
# MAGIC | `gold_phase_season` | season × phase | run rate and wickets in powerplay / middle / death |
# MAGIC | `gold_matchups` | batter × bowler | head-to-head record |
# MAGIC | `gold_season_summary` | season | champion, Orange Cap, Purple Cap |
# MAGIC
# MAGIC Super-over deliveries are excluded from all player and team statistics.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql.window import Window

def safe_div(num, den):
    """Division that returns null instead of failing when the denominator is 0."""
    return F.when(den != 0, num / den)

m = spark.table(tbl("silver_matches"))
d = spark.table(tbl("silver_deliveries")).filter(~F.col("is_super_over"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Team performance by season

# COMMAND ----------

team_matches = (
    m.select("id", "season_year", F.col("team1").alias("team"), "winner", "is_no_result")
     .unionByName(m.select("id", "season_year", F.col("team2").alias("team"), "winner", "is_no_result"))
)

gold_team_season = (
    team_matches.groupBy("season_year", "team")
      .agg(F.count("*").alias("played"),
           F.sum((F.col("winner") == F.col("team")).cast("int")).alias("won"),
           F.sum(F.col("is_no_result").cast("int")).alias("no_result"))
      .withColumn("won", F.coalesce("won", F.lit(0)))
      .withColumn("lost", F.col("played") - F.col("won") - F.col("no_result"))
      .withColumn("win_pct", F.round(100 * safe_div(F.col("won"), F.col("played") - F.col("no_result")), 1))
)
write_table(gold_team_season, "gold_team_season")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Toss impact

# COMMAND ----------

gold_toss_impact = (
    m.filter(~F.col("is_no_result"))
     .groupBy("season_year", "toss_decision")
     .agg(F.count("*").alias("matches"),
          F.sum("toss_winner_won").alias("toss_winner_won"))
     .withColumn("toss_winner_win_pct", F.round(100 * safe_div(F.col("toss_winner_won"), F.col("matches")), 1))
)
write_table(gold_toss_impact, "gold_toss_impact")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Innings totals and venue stats

# COMMAND ----------

gold_innings_totals = (
    d.groupBy("match_id", "season_year", "venue", "inning", "batting_team", "bowling_team")
     .agg(F.sum("total_runs").alias("runs"),
          F.sum("is_wicket").alias("wickets"),
          F.sum("is_legal_ball").alias("legal_balls"),
          F.sum("is_six").alias("sixes"))
     .withColumn("overs", F.concat_ws(".",
                                      F.floor(F.col("legal_balls") / 6).cast("string"),
                                      (F.col("legal_balls") % 6).cast("string")))
)
write_table(gold_innings_totals, "gold_innings_totals")

first_innings = (
    spark.table(tbl("gold_innings_totals"))
         .filter(F.col("inning") == 1)
         .select("match_id", F.col("runs").alias("first_innings_runs"))
)

gold_venue_stats = (
    m.join(first_innings, m.id == first_innings.match_id, "left")
     .groupBy("venue")
     .agg(F.count("*").alias("matches"),
          F.round(F.avg("first_innings_runs"), 1).alias("avg_first_innings_score"),
          F.max("first_innings_runs").alias("highest_first_innings_score"),
          F.round(100 * F.avg("bat_first_won"), 1).alias("bat_first_win_pct"))
     .withColumn("chase_win_pct", F.round(100 - F.col("bat_first_win_pct"), 1))
)
write_table(gold_venue_stats, "gold_venue_stats")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Batting by season

# COMMAND ----------

batting = (
    d.groupBy("season_year", "batter")
     .agg(F.countDistinct("match_id").alias("innings"),
          F.sum("batsman_runs").alias("runs"),
          F.sum("is_ball_faced").alias("balls_faced"),
          F.sum("is_four").alias("fours"),
          F.sum("is_six").alias("sixes"))
)

# Dismissals come from player_dismissed, so a non-striker run out counts against the right player
outs = (
    d.filter((F.col("is_wicket") == 1) & F.col("player_dismissed").isNotNull()
             & (F.coalesce(F.col("dismissal_kind"), F.lit("")) != "retired hurt"))
     .groupBy("season_year", F.col("player_dismissed").alias("batter"))
     .agg(F.count("*").alias("outs"))
)

innings_scores = d.groupBy("season_year", "match_id", "batter").agg(F.sum("batsman_runs").alias("score"))
milestones = (
    innings_scores.groupBy("season_year", "batter")
      .agg(F.max("score").alias("highest_score"),
           F.sum(F.col("score").between(50, 99).cast("int")).alias("fifties"),
           F.sum((F.col("score") >= 100).cast("int")).alias("hundreds"))
)

gold_batting_season = (
    batting.join(outs, ["season_year", "batter"], "left")
           .join(milestones, ["season_year", "batter"], "left")
           .fillna({"outs": 0})
           .withColumn("average",     F.round(safe_div(F.col("runs"), F.col("outs")), 2))
           .withColumn("strike_rate", F.round(100 * safe_div(F.col("runs"), F.col("balls_faced")), 2))
)
write_table(gold_batting_season, "gold_batting_season")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bowling by season

# COMMAND ----------

bowling = (
    d.groupBy("season_year", "bowler")
     .agg(F.countDistinct("match_id").alias("matches"),
          F.sum("is_legal_ball").alias("balls"),
          F.sum("bowler_runs").alias("runs_conceded"),
          F.sum("is_bowler_wicket").alias("wickets"),
          F.sum("is_dot").alias("dot_balls"))
)

# Best figures in a match: most wickets, then fewest runs (window function)
match_figures = (
    d.groupBy("season_year", "match_id", "bowler")
     .agg(F.sum("is_bowler_wicket").alias("w"), F.sum("bowler_runs").alias("r"))
)
best_window = Window.partitionBy("season_year", "bowler").orderBy(F.desc("w"), F.asc("r"))
best_figures = (
    match_figures.withColumn("rn", F.row_number().over(best_window))
                 .filter("rn = 1")
                 .select("season_year", "bowler",
                         F.concat_ws("/", F.col("w").cast("string"), F.col("r").cast("string")).alias("best_figures"))
)

gold_bowling_season = (
    bowling.join(best_figures, ["season_year", "bowler"], "left")
           .withColumn("overs",       F.round(F.col("balls") / 6, 1))
           .withColumn("economy",     F.round(safe_div(F.col("runs_conceded") * 6, F.col("balls")), 2))
           .withColumn("average",     F.round(safe_div(F.col("runs_conceded"), F.col("wickets")), 2))
           .withColumn("strike_rate", F.round(safe_div(F.col("balls"), F.col("wickets")), 2))
           .withColumn("dot_ball_pct", F.round(100 * safe_div(F.col("dot_balls"), F.col("balls")), 1))
)
write_table(gold_bowling_season, "gold_bowling_season")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Phase of play by season

# COMMAND ----------

gold_phase_season = (
    d.groupBy("season_year", "phase")
     .agg(F.sum("total_runs").alias("runs"),
          F.sum("is_legal_ball").alias("balls"),
          F.sum("is_wicket").alias("wickets"),
          F.sum("is_four").alias("fours"),
          F.sum("is_six").alias("sixes"),
          F.sum("is_dot").alias("dot_balls"))
     .withColumn("run_rate",         F.round(safe_div(F.col("runs") * 6, F.col("balls")), 2))
     .withColumn("balls_per_wicket", F.round(safe_div(F.col("balls"), F.col("wickets")), 1))
     .withColumn("boundary_pct",     F.round(100 * safe_div(F.col("fours") + F.col("sixes"), F.col("balls")), 1))
)
write_table(gold_phase_season, "gold_phase_season")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Batter vs bowler matchups

# COMMAND ----------

gold_matchups = (
    d.groupBy("batter", "bowler")
     .agg(F.sum("is_ball_faced").alias("balls"),
          F.sum("batsman_runs").alias("runs"),
          F.sum(((F.col("is_bowler_wicket") == 1)
                 & (F.col("player_dismissed") == F.col("batter"))).cast("int")).alias("dismissals"),
          F.sum("is_dot").alias("dot_balls"))
     .filter(F.col("balls") >= 12)                       # keep the table small
     .withColumn("strike_rate", F.round(100 * safe_div(F.col("runs"), F.col("balls")), 2))
)
write_table(gold_matchups, "gold_matchups")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Season summary: champion, Orange Cap, Purple Cap

# COMMAND ----------

champions = (
    m.filter(F.col("match_type") == "Final")
     .select("season_year", F.col("winner").alias("champion"), F.col("player_of_match").alias("final_player_of_match"))
)

orange_cap = (
    spark.table(tbl("gold_batting_season"))
         .withColumn("rk", F.row_number().over(
             Window.partitionBy("season_year").orderBy(F.desc("runs"), F.desc("strike_rate"))))
         .filter("rk = 1")
         .select("season_year", F.col("batter").alias("orange_cap"), F.col("runs").alias("orange_cap_runs"))
)

purple_cap = (
    spark.table(tbl("gold_bowling_season"))
         .withColumn("rk", F.row_number().over(
             Window.partitionBy("season_year").orderBy(F.desc("wickets"), F.asc("economy"))))
         .filter("rk = 1")
         .select("season_year", F.col("bowler").alias("purple_cap"), F.col("wickets").alias("purple_cap_wickets"))
)

season_matches = m.groupBy("season_year").agg(F.count("*").alias("matches"))

gold_season_summary = (
    season_matches.join(champions, "season_year", "left")
                  .join(orange_cap, "season_year", "left")
                  .join(purple_cap, "season_year", "left")
                  .orderBy("season_year")
)
write_table(gold_season_summary, "gold_season_summary")
