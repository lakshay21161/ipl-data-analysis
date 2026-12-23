# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04 · Analysis and visualisations
# MAGIC Questions answered from the gold tables. Under each result, click **+ → Visualization**
# MAGIC and pick the chart type named in the cell's comment.
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG workspace;
# MAGIC USE SCHEMA ipl;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Champions, Orange Cap and Purple Cap by season
# MAGIC Chart: **Table**

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT season_year, matches, champion, orange_cap, orange_cap_runs, purple_cap, purple_cap_wickets
# MAGIC FROM gold_season_summary
# MAGIC ORDER BY season_year;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Most successful teams of all time
# MAGIC Chart: **Bar**, X = team, Y = won (sort descending). Add win_pct as a second series or tooltip.

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH titles AS (
# MAGIC   SELECT champion AS team, COUNT(*) AS titles
# MAGIC   FROM gold_season_summary
# MAGIC   WHERE champion IS NOT NULL
# MAGIC   GROUP BY champion
# MAGIC )
# MAGIC SELECT t.team,
# MAGIC        SUM(t.played) AS played,
# MAGIC        SUM(t.won)    AS won,
# MAGIC        SUM(t.lost)   AS lost,
# MAGIC        ROUND(100 * SUM(t.won) / NULLIF(SUM(t.played) - SUM(t.no_result), 0), 1) AS win_pct,
# MAGIC        COALESCE(MAX(ti.titles), 0) AS titles
# MAGIC FROM gold_team_season t
# MAGIC LEFT JOIN titles ti ON t.team = ti.team
# MAGIC GROUP BY t.team
# MAGIC ORDER BY won DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Win % by season for today's teams
# MAGIC Chart: **Line**, X = season_year, Y = win_pct, Group by = team

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH current_teams AS (
# MAGIC   SELECT team FROM gold_team_season
# MAGIC   WHERE season_year = (SELECT MAX(season_year) FROM gold_team_season)
# MAGIC )
# MAGIC SELECT season_year, team, win_pct
# MAGIC FROM gold_team_season
# MAGIC WHERE team IN (SELECT team FROM current_teams)
# MAGIC ORDER BY season_year, team;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Does winning the toss help, and what do captains choose?
# MAGIC Chart: **Line**, X = season_year, Y = pct_chose_field and toss_winner_win_pct

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT season_year,
# MAGIC        ROUND(100 * SUM(CASE WHEN toss_decision = 'field' THEN matches ELSE 0 END) / SUM(matches), 1) AS pct_chose_field,
# MAGIC        ROUND(100 * SUM(toss_winner_won) / SUM(matches), 1) AS toss_winner_win_pct
# MAGIC FROM gold_toss_impact
# MAGIC GROUP BY season_year
# MAGIC ORDER BY season_year;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Bat first or chase? By venue
# MAGIC Chart: **Bar** (horizontal), X = venue, Y = bat_first_win_pct and chase_win_pct, stacked

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT venue, matches, avg_first_innings_score, bat_first_win_pct, chase_win_pct
# MAGIC FROM gold_venue_stats
# MAGIC WHERE matches >= 20
# MAGIC ORDER BY chase_win_pct DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. How safe is a first-innings score?
# MAGIC Chart: **Line** or **Bar**, X = score_band, Y = bat_first_win_pct.
# MAGIC Shows the score above which the team batting first usually wins.

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH first_innings AS (
# MAGIC   SELECT CASE WHEN m.season_year >= 2023 THEN '2023+ (Impact Player era)'
# MAGIC               ELSE '2008–2022' END                       AS era,
# MAGIC          CAST(FLOOR(i.runs / 20) * 20 AS INT)            AS band_start,
# MAGIC          m.bat_first_won
# MAGIC   FROM gold_innings_totals i
# MAGIC   JOIN silver_matches m ON i.match_id = m.id
# MAGIC   WHERE i.inning = 1 AND NOT m.is_no_result
# MAGIC )
# MAGIC SELECT era,
# MAGIC        band_start,
# MAGIC        CONCAT(band_start, '–', band_start + 19)  AS score_band,
# MAGIC        COUNT(*)                                  AS matches,
# MAGIC        ROUND(100 * AVG(bat_first_won), 1)        AS bat_first_win_pct
# MAGIC FROM first_innings
# MAGIC GROUP BY era, band_start
# MAGIC HAVING COUNT(*) >= 10
# MAGIC ORDER BY band_start, era;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Top run-scorers of all time
# MAGIC Chart: **Bar**, X = batter, Y = runs. Then a **Scatter**, X = average, Y = strike_rate,
# MAGIC size = runs, to show who scores both fast and consistently.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT batter,
# MAGIC        SUM(innings) AS innings,
# MAGIC        SUM(runs)    AS runs,
# MAGIC        ROUND(SUM(runs) / NULLIF(SUM(outs), 0), 2)              AS average,
# MAGIC        ROUND(100 * SUM(runs) / NULLIF(SUM(balls_faced), 0), 2) AS strike_rate,
# MAGIC        SUM(fifties)  AS fifties,
# MAGIC        SUM(hundreds) AS hundreds,
# MAGIC        SUM(sixes)    AS sixes,
# MAGIC        MAX(highest_score) AS highest_score
# MAGIC FROM gold_batting_season
# MAGIC GROUP BY batter
# MAGIC HAVING SUM(runs) >= 1000
# MAGIC ORDER BY runs DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Top wicket-takers of all time
# MAGIC Chart: **Bar**, X = bowler, Y = wickets

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT bowler,
# MAGIC        SUM(matches) AS matches,
# MAGIC        SUM(wickets) AS wickets,
# MAGIC        ROUND(SUM(runs_conceded) * 6 / NULLIF(SUM(balls), 0), 2) AS economy,
# MAGIC        ROUND(SUM(runs_conceded) / NULLIF(SUM(wickets), 0), 2)   AS average,
# MAGIC        ROUND(100 * SUM(dot_balls) / NULLIF(SUM(balls), 0), 1)   AS dot_ball_pct
# MAGIC FROM gold_bowling_season
# MAGIC GROUP BY bowler
# MAGIC ORDER BY wickets DESC
# MAGIC LIMIT 25;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Best death-over bowlers (overs 16–20)
# MAGIC Chart: **Bar**, X = bowler, Y = economy (sort ascending). Minimum 300 balls bowled at the death.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT bowler,
# MAGIC        SUM(is_legal_ball) AS balls,
# MAGIC        SUM(is_bowler_wicket) AS wickets,
# MAGIC        ROUND(SUM(bowler_runs) * 6 / NULLIF(SUM(is_legal_ball), 0), 2) AS economy,
# MAGIC        ROUND(100 * SUM(is_dot) / NULLIF(SUM(is_legal_ball), 0), 1)    AS dot_ball_pct
# MAGIC FROM silver_deliveries
# MAGIC WHERE phase = 'Death' AND NOT is_super_over
# MAGIC GROUP BY bowler
# MAGIC HAVING SUM(is_legal_ball) >= 300
# MAGIC ORDER BY economy
# MAGIC LIMIT 15;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. How scoring has changed: run rate by phase and season
# MAGIC Chart: **Line**, X = season_year, Y = run_rate, Group by = phase.
# MAGIC Look for the jump in recent seasons.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT season_year, phase, run_rate, boundary_pct, balls_per_wicket
# MAGIC FROM gold_phase_season
# MAGIC ORDER BY season_year, phase;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 11. Sixes per match by season
# MAGIC Chart: **Bar** or **Line**, X = season_year, Y = sixes_per_match

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT p.season_year,
# MAGIC        SUM(p.sixes) AS sixes,
# MAGIC        MAX(s.matches) AS matches,
# MAGIC        ROUND(SUM(p.sixes) / MAX(s.matches), 1) AS sixes_per_match
# MAGIC FROM gold_phase_season p
# MAGIC JOIN gold_season_summary s ON p.season_year = s.season_year
# MAGIC GROUP BY p.season_year
# MAGIC ORDER BY p.season_year;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 12. Highest team totals
# MAGIC Chart: **Table**

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT season_year, batting_team, bowling_team, venue, inning,
# MAGIC        CONCAT(runs, '/', wickets) AS score, overs
# MAGIC FROM gold_innings_totals
# MAGIC ORDER BY runs DESC
# MAGIC LIMIT 15;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 13. Biggest batter vs bowler rivalries
# MAGIC Chart: **Table**. Minimum 30 balls faced.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT batter, bowler, balls, runs, dismissals, strike_rate
# MAGIC FROM gold_matchups
# MAGIC WHERE balls >= 30
# MAGIC ORDER BY dismissals DESC, strike_rate ASC
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 14. Most Player of the Match awards
# MAGIC Chart: **Bar**, X = player_of_match, Y = awards

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT player_of_match, COUNT(*) AS awards
# MAGIC FROM silver_matches
# MAGIC WHERE player_of_match IS NOT NULL
# MAGIC GROUP BY player_of_match
# MAGIC ORDER BY awards DESC
# MAGIC LIMIT 15;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 15. How batters get out
# MAGIC Chart: **Pie**, Category = dismissal_kind, Value = dismissals

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT dismissal_kind, COUNT(*) AS dismissals
# MAGIC FROM silver_deliveries
# MAGIC WHERE is_wicket = 1 AND NOT is_super_over
# MAGIC GROUP BY dismissal_kind
# MAGIC ORDER BY dismissals DESC;
