# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze: ingest raw CSV files
# MAGIC Reads `matches.csv` and `deliveries.csv` with explicit schemas and stores them as Delta tables,
# MAGIC unchanged apart from two audit columns: the source file and the ingestion time.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

def read_raw_csv(path, schema):
    return (
        spark.read
             .format("csv")
             .schema(schema)
             .option("header", "true")
             .option("nullValue", "NA")          # the dataset writes missing values as NA
             .option("dateFormat", "yyyy-MM-dd")
             .option("mode", "PERMISSIVE")
             .load(path)
             .withColumn("_source_file", F.col("_metadata.file_path"))
             .withColumn("_ingested_at", F.current_timestamp())
    )

bronze_matches    = read_raw_csv(MATCHES_FILE, MATCHES_SCHEMA)
bronze_deliveries = read_raw_csv(DELIVERIES_FILE, DELIVERIES_SCHEMA)

# COMMAND ----------

write_table(bronze_matches, "bronze_matches")
write_table(bronze_deliveries, "bronze_deliveries")
