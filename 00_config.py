# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Project config
# MAGIC Shared settings, schemas and helpers for the IPL pipeline.
# MAGIC Every other notebook loads this with `%run ./00_config`, so change paths and names here only.

# COMMAND ----------

import re
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, IntegerType, StringType, DateType, DoubleType
)

# ---- Locations -------------------------------------------------------------
CATALOG  = "workspace"                              # Unity Catalog catalog
SCHEMA   = "ipl"                                    # schema that holds bronze/silver/gold tables
RAW_PATH = "/Volumes/workspace/default/ipl_data"    # volume holding the raw CSV files

MATCHES_FILE    = f"{RAW_PATH}/matches.csv"
DELIVERIES_FILE = f"{RAW_PATH}/deliveries.csv"

# ---- Name validation (names are used inside SQL strings) -------------------
_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

def _check_ident(name: str) -> str:
    if not _IDENT.match(name):
        raise ValueError(f"Invalid identifier: {name!r}")
    return name

_check_ident(CATALOG)
_check_ident(SCHEMA)

def tbl(name: str) -> str:
    """Fully qualified table name, e.g. tbl('silver_matches') -> workspace.ipl.silver_matches"""
    return f"{CATALOG}.{SCHEMA}.{_check_ident(name)}"

def write_table(df, name: str) -> None:
    """Overwrite a Delta table and print its row count."""
    (df.write
       .format("delta")
       .mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(tbl(name)))
    print(f"{tbl(name)}: {spark.table(tbl(name)).count():,} rows")

# COMMAND ----------

# ---- Raw file schemas ------------------------------------------------------
MATCHES_SCHEMA = StructType([
    StructField("id",              IntegerType(), False),
    StructField("season",          StringType(),  True),
    StructField("city",            StringType(),  True),
    StructField("date",            DateType(),    True),
    StructField("match_type",      StringType(),  True),
    StructField("player_of_match", StringType(),  True),
    StructField("venue",           StringType(),  True),
    StructField("team1",           StringType(),  True),
    StructField("team2",           StringType(),  True),
    StructField("toss_winner",     StringType(),  True),
    StructField("toss_decision",   StringType(),  True),
    StructField("winner",          StringType(),  True),
    StructField("result",          StringType(),  True),
    StructField("result_margin",   IntegerType(), True),
    StructField("target_runs",     IntegerType(), True),
    StructField("target_overs",    DoubleType(),  True),
    StructField("super_over",      StringType(),  True),
    StructField("method",          StringType(),  True),
    StructField("umpire1",         StringType(),  True),
    StructField("umpire2",         StringType(),  True),
])

DELIVERIES_SCHEMA = StructType([
    StructField("match_id",         IntegerType(), True),
    StructField("inning",           IntegerType(), True),
    StructField("batting_team",     StringType(),  True),
    StructField("bowling_team",     StringType(),  True),
    StructField("over",             IntegerType(), True),
    StructField("ball",             IntegerType(), True),
    StructField("batter",           StringType(),  True),
    StructField("bowler",           StringType(),  True),
    StructField("non_striker",      StringType(),  True),
    StructField("batsman_runs",     IntegerType(), True),
    StructField("extra_runs",       IntegerType(), True),
    StructField("total_runs",       IntegerType(), True),
    StructField("extras_type",      StringType(),  True),
    StructField("is_wicket",        IntegerType(), True),
    StructField("player_dismissed", StringType(),  True),
    StructField("dismissal_kind",   StringType(),  True),
    StructField("fielder",          StringType(),  True),
])

# COMMAND ----------

# ---- Business rules --------------------------------------------------------
# Franchises that were renamed: map the old name to the current one so a team's
# history is counted as one team. Deccan Chargers / Sunrisers Hyderabad and
# Gujarat Lions / Gujarat Titans are different franchises, so they stay separate.
TEAM_NAME_MAP = {
    "Delhi Daredevils":            "Delhi Capitals",
    "Kings XI Punjab":             "Punjab Kings",
    "Rising Pune Supergiants":     "Rising Pune Supergiant",
    "Royal Challengers Bangalore": "Royal Challengers Bengaluru",
}

# Extras that do not count as a legal delivery
NON_LEGAL_EXTRAS = ["wides", "noballs"]

# Dismissals that are not credited to the bowler
NON_BOWLER_DISMISSALS = ["run out", "retired hurt", "retired out", "obstructing the field"]

# Overs are 0-indexed in the data (0-19)
POWERPLAY_LAST_OVER = 5    # overs 0-5   -> Powerplay
MIDDLE_LAST_OVER    = 14   # overs 6-14  -> Middle, 15-19 -> Death
