# IPL Cricket Analytics: Lakehouse Pipeline on Databricks

An end-to-end data engineering project that turns raw IPL ball-by-ball data (2008 onwards) into analysis-ready Delta tables and a dashboard, using a medallion (bronze → silver → gold) architecture on Databricks.

## Architecture

```
CSV files (Unity Catalog volume)
   │
   ▼
01 Bronze   raw data as Delta tables + audit columns (source file, ingestion time)
   │
   ▼
02 Silver   data-quality gate → franchise and venue name standardisation → derived columns
   │        (season, batting-first team, match phase, legal-ball and bowler-credit flags)
   ▼
03 Gold     9 aggregate tables: team seasons, toss impact, venues, batting, bowling,
   │        phases, matchups, season summary (champion, Orange Cap, Purple Cap)
   ▼
04 Analysis 15 SQL analyses and charts → Databricks dashboard
```

## Tech
PySpark, Spark SQL, Delta Lake, Unity Catalog (volumes, three-level namespace), Databricks serverless compute, Databricks Workflows, Databricks dashboards.

## Engineering highlights
- **Explicit schemas** for both sources instead of schema inference; `NA` handled as null so numeric columns keep numeric types.
- **Data-quality gate**: 10 checks (key uniqueness, nulls, referential integrity between deliveries and matches, value ranges, run arithmetic). Critical failures stop the pipeline; warnings are reported.
- **Standardisation** of renamed franchises (for example Delhi Daredevils → Delhi Capitals) and inconsistent venue spellings, so history aggregates correctly.
- **Cricket rules modelled correctly**: wides and no-balls are not legal deliveries; byes and leg-byes are not charged to the bowler; run outs are not credited to the bowler; non-striker run outs count against the right batter; super overs are excluded from statistics.
- **Window functions** for best bowling figures and season leaders; **broadcast join** of the small matches table onto ~260k deliveries.
- **Config-driven**: one config notebook holds paths, schemas and business rules; table names are validated before use in SQL.

## Sample insights
- How much does winning the toss help, and how has the choice to field first changed over time?
- Which venues favour chasing?
- The first-innings score above which the team batting first usually wins.
- How the run rate in powerplay, middle and death overs has risen across seasons.
- Best death-over bowlers by economy; biggest batter-vs-bowler rivalries.

## How to run
1. Upload `matches.csv` and `deliveries.csv` to a Unity Catalog volume and set `RAW_PATH` in `00_config`.
2. Import the notebooks into one workspace folder.
3. Run `01` → `02` → `03` (or create a Databricks Job with these three tasks in order), then `04`.
