# IPL Cricket Analytics: Lakehouse Pipeline on Databricks

An end-to-end data engineering project that turns raw IPL ball-by-ball data (2008–2024) into analysis-ready Delta tables, then uses them to answer questions about how T20 cricket has changed.

**Stack:** PySpark · Spark SQL · Delta Lake · Unity Catalog · Databricks serverless compute

---

## Architecture

```
matches.csv + deliveries.csv  (Unity Catalog volume)
        │
        ▼
01 Bronze   raw data as Delta tables + audit columns (source file, ingestion time)
        │
        ▼
02 Silver   data-quality gate → franchise and venue standardisation → derived columns
        │   (season, batting-first team, match phase, legal-ball and bowler-credit flags)
        ▼
03 Gold     9 aggregate tables: team seasons, toss impact, innings totals, venues,
        │   batting, bowling, phases, batter-vs-bowler matchups, season summary
        ▼
04 Analysis SQL analyses and Databricks visualisations
```

| Notebook | Purpose |
|---|---|
| `00_config.py` | Paths, explicit schemas and cricket business rules in one place |
| `01_bronze_ingest.py` | Loads raw CSVs into Delta with source-file and load-time columns |
| `02_silver_transform.py` | Runs data-quality checks, standardises names, adds derived columns |
| `03_gold_aggregate.py` | Builds 9 analysis-ready gold tables |
| `04_analysis.py` | SQL queries behind the charts below |

## Engineering highlights

- **Explicit schemas** for both sources instead of schema inference; `NA` handled as null so numeric columns keep numeric types.
- **Data-quality gate:** 10 checks covering key uniqueness, nulls, referential integrity between deliveries and matches, value ranges and run arithmetic. Critical failures stop the pipeline; warnings are reported.
- **Standardisation** of renamed franchises (for example Delhi Daredevils → Delhi Capitals, Kings XI Punjab → Punjab Kings) and inconsistent venue spellings, so each team's history aggregates correctly.
- **Cricket rules modelled correctly:** wides and no-balls are not legal deliveries; byes and leg-byes are not charged to the bowler; run outs are not credited to the bowler; non-striker run outs count against the right batter; super overs are excluded from statistics.
- **Spark techniques:** window functions for best bowling figures and season leaders, a broadcast join of the small matches table onto the deliveries table, Delta tables with overwrite-safe writes.
- **Config-driven:** one config notebook holds paths, schemas and rules; table names are validated before use in SQL.

---

## Results

### 1. Data-quality gate
Every run starts with 10 checks on the raw data. Critical failures stop the pipeline before any bad data reaches the silver and gold layers.

![Data quality checks](images/01_data_quality.png)

### 2. Scoring has accelerated sharply since 2022
Run rates in every phase were stable for about 15 seasons, then rose steeply. Powerplay scoring went from ~7.8 to ~9.5 runs per over between 2022 and 2024, the steepest rise of any phase, and overtook the middle overs in 2023. Death-over scoring reached ~11.2 in 2024. The jump coincides with the 2023 Impact Player rule, which lets teams field an extra specialist batter.

![Run rate by phase](images/02_run_rate_by_phase.png)

### 3. Most successful franchises
Mumbai Indians and Chennai Super Kings lead on both total wins and titles, with Kolkata Knight Riders third. Win totals also reflect how many seasons a franchise has played, so newer teams such as Gujarat Titans and Lucknow Super Giants rank lower despite strong records.

![Team wins](images/03_team_wins.png)

### 4. Captains now prefer to chase, but the toss barely matters
Choosing to field first rose from a minority choice in 2008–2013 (as low as ~35% in 2010) to over 80% in 2016–2019, and has stayed at ~70–80% since. Yet toss winners won between ~42% and ~61% of matches each season, close to a coin flip. In 2022–2024 they won fewer than half, even while mostly choosing to chase.

![Toss impact](images/04_toss_impact.png)

### 5. The Impact Player era raised the par score by ~20 runs
Comparing 2008–2022 with 2023 onwards, a given first-innings total is less safe at every level from 140 up. A score of 200–219 used to win ~81% of the time; since 2023 it wins ~62%, about what 180–199 used to deliver. The old par score of 160–179 now loses more often than it wins (~43%). The 2023+ period covers two seasons, so bands with few matches are less reliable.

![First-innings score by era](images/05_first_innings_score_by_era.png)

### 6. Top run-scorers
V Kohli leads all IPL batters with ~8,000 runs, about 1,200 clear of second-placed S Dhawan, the largest gap in the top 10. Places 2–4 (Dhawan, Rohit Sharma, Warner) are separated by only ~200 runs. Seven of the top 10 are Indian players; career length drives run totals.

![Top run scorers](images/06_top_run_scorers.png)

### 7. Best death-over bowlers (overs 16–20, min. 300 balls)
The most economical death bowler is a spinner: SP Narine concedes ~7.4 runs per over, about 2–3 below the typical death-over run rate. Six of the top 15 are spinners, which challenges the idea that the death overs belong to pace. Among fast bowlers, yorker specialists SL Malinga and JJ Bumrah lead. Bumrah and Rashid Khan have kept these numbers through the high-scoring post-2022 era, so their economy is more impressive than it looks.

![Death bowlers](images/07_death_bowlers.png)

*Figures marked ~ are read from the charts and rounded.*

---

## How to run

1. Upload `matches.csv` and `deliveries.csv` to a Unity Catalog volume.
2. Set `MATCHES_FILE` and `DELIVERIES_FILE` in `00_config` to their paths.
3. Import the notebooks into one Databricks workspace folder (they load the config with `%run ./00_config`).
4. Run `01` → `02` → `03` in order, or as a Databricks Job with three dependent tasks. Then run `04`.

## Possible extensions

- Schedule the pipeline as a Databricks Job with failure alerts.
- Incremental loading with Auto Loader and `MERGE INTO`, so new matches are added without reprocessing everything.
- Send rows that fail quality checks to a quarantine table instead of only counting them.
