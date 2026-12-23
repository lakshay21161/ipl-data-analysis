# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver: validate, clean and enrich
# MAGIC 1. Runs data-quality checks on the bronze tables and stops the pipeline on critical failures.
# MAGIC 2. Standardises renamed franchises and messy venue names.
# MAGIC 3. Adds the derived columns every analysis needs: season year, batting-first team,
# MAGIC    match phase, legal-ball and bowler-credit flags.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

bm = spark.table(tbl("bronze_matches"))
bd = spark.table(tbl("bronze_deliveries"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data-quality checks
# MAGIC Each check returns the rows that break a rule. `error` checks stop the pipeline; `warn` checks only report.

# COMMAND ----------

def run_dq_checks(checks):
    results, failed = [], []
    for name, severity, bad_rows in checks:
        n = bad_rows.count()
        results.append((name, severity, n, "PASS" if n == 0 else "FAIL"))
        if n > 0 and severity == "error":
            failed.append(name)
    display(spark.createDataFrame(
        results, "check STRING, severity STRING, failing_rows LONG, status STRING"))
    if failed:
        raise ValueError(f"Data-quality checks failed: {failed}")

run_dq_checks([
    ("matches: id is not null",               "error", bm.filter(F.col("id").isNull())),
    ("matches: id is unique",                 "error", bm.groupBy("id").count().filter("count > 1")),
    ("matches: date parsed",                  "error", bm.filter(F.col("date").isNull())),
    ("matches: team1 differs from team2",     "error", bm.filter(F.col("team1") == F.col("team2"))),
    ("matches: winner is one of the teams",   "warn",  bm.filter(F.col("winner").isNotNull()
                                                                 & (F.col("winner") != F.col("team1"))
                                                                 & (F.col("winner") != F.col("team2")))),
    ("deliveries: key columns not null",      "error", bd.filter(F.col("match_id").isNull() | F.col("inning").isNull()
                                                                 | F.col("over").isNull() | F.col("ball").isNull())),
    ("deliveries: match_id exists in matches","error", bd.join(bm.select(F.col("id").alias("match_id")),
                                                               "match_id", "left_anti")),
    ("deliveries: is_wicket is 0 or 1",       "error", bd.filter(~F.col("is_wicket").isin(0, 1))),
    ("deliveries: over between 0 and 19",     "warn",  bd.filter(~F.col("over").between(0, 19))),
    ("deliveries: total = batsman + extras",  "warn",  bd.filter(F.col("total_runs")
                                                                 != F.col("batsman_runs") + F.col("extra_runs"))),
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver matches

# COMMAND ----------

def clean_venue(col):
    # "M.Chinnaswamy Stadium, Bengaluru" -> "M Chinnaswamy Stadium"
    name = F.split(col, ",").getItem(0)
    name = F.regexp_replace(name, r"\.", " ")
    return F.trim(F.regexp_replace(name, r"\s+", " "))

# Who batted first is read from the ball-by-ball data (inning 1), which is more
# reliable than working it out from the toss.
first_innings_team = (
    bd.filter(F.col("inning") == 1)
      .groupBy("match_id")
      .agg(F.first("batting_team", ignorenulls=True).alias("first_innings_team"))
)

silver_matches = (
    bm.join(first_innings_team, bm.id == first_innings_team.match_id, "left")
      .withColumn("batting_first_team",
                  F.coalesce(
                      F.col("first_innings_team"),
                      F.when(F.col("toss_decision") == "bat", F.col("toss_winner"))
                       .when(F.col("toss_winner") == F.col("team1"), F.col("team2"))
                       .otherwise(F.col("team1"))))
      .drop("match_id", "first_innings_team", "_source_file", "_ingested_at")
      .replace(TEAM_NAME_MAP, subset=["team1", "team2", "toss_winner", "winner", "batting_first_team"])
      .withColumn("season_year", F.year("date"))
      .withColumn("venue", clean_venue(F.col("venue")))
      .withColumn("chasing_team",
                  F.when(F.col("batting_first_team") == F.col("team1"), F.col("team2"))
                   .otherwise(F.col("team1")))
      .withColumn("is_no_result", F.col("winner").isNull())
      # 1/0 flags; null for no-result matches so they drop out of averages
      .withColumn("toss_winner_won", (F.col("toss_winner") == F.col("winner")).cast("int"))
      .withColumn("bat_first_won",   (F.col("batting_first_team") == F.col("winner")).cast("int"))
)

write_table(silver_matches, "silver_matches")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver deliveries

# COMMAND ----------

extras = F.coalesce(F.col("extras_type"), F.lit(""))
dismissal = F.coalesce(F.col("dismissal_kind"), F.lit(""))

match_context = spark.table(tbl("silver_matches")).select(
    F.col("id").alias("match_id"), "season_year", "venue", "match_type")

silver_deliveries = (
    bd.drop("_source_file", "_ingested_at")
      .replace(TEAM_NAME_MAP, subset=["batting_team", "bowling_team"])
      .join(F.broadcast(match_context), "match_id", "left")      # small table -> broadcast join
      .withColumn("is_super_over", F.col("inning") > 2)
      .withColumn("phase",
                  F.when(F.col("over") <= POWERPLAY_LAST_OVER, "Powerplay")
                   .when(F.col("over") <= MIDDLE_LAST_OVER, "Middle")
                   .otherwise("Death"))
      .withColumn("is_legal_ball",    (~extras.isin(*NON_LEGAL_EXTRAS)).cast("int"))
      .withColumn("is_ball_faced",    (extras != "wides").cast("int"))          # no-balls count as faced
      .withColumn("bowler_runs",      F.col("batsman_runs")
                                      + F.when(extras.isin(*NON_LEGAL_EXTRAS), F.col("extra_runs")).otherwise(0))
      .withColumn("is_bowler_wicket", ((F.col("is_wicket") == 1)
                                       & ~dismissal.isin(*NON_BOWLER_DISMISSALS)).cast("int"))
      .withColumn("is_four",          (F.col("batsman_runs") == 4).cast("int"))
      .withColumn("is_six",           (F.col("batsman_runs") == 6).cast("int"))
      .withColumn("is_dot",           ((F.col("is_legal_ball") == 1) & (F.col("total_runs") == 0)).cast("int"))
)

write_table(silver_deliveries, "silver_deliveries")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check the standardised names
# MAGIC Look through these lists once. If a team or venue still appears under two spellings,
# MAGIC add it to `TEAM_NAME_MAP` in `00_config` or extend `clean_venue` above, then rerun.

# COMMAND ----------

display(spark.table(tbl("silver_matches")).groupBy("team1").count().orderBy("team1"))

# COMMAND ----------

display(spark.table(tbl("silver_matches")).groupBy("venue").count().orderBy("venue"))
