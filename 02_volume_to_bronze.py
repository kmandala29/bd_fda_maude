# Databricks notebook source
# MAGIC %md
# MAGIC # bd_fda_maude — 02 Volume to Bronze
# MAGIC
# MAGIC Reads all JSONL files from UC Volume and writes to Bronze Delta table.
# MAGIC
# MAGIC **Source** : `/Volumes/bd_demo_kam/bd_fda_maude/raw_data/`
# MAGIC **Target**  : `bd_demo_kam.bd_fda_maude.maude_events_bronze`

# COMMAND ----------

import json
from pyspark.sql import functions as F

CATALOG      = "bd_demo_kam"
SCHEMA       = "bd_fda_maude"
VOLUME_PATH  = f"/Volumes/{CATALOG}/{SCHEMA}/raw_data"
BRONZE_TABLE = f"{CATALOG}.{SCHEMA}.maude_events_bronze"

# COMMAND ----------

# ── Verify files exist ─────────────────────────────────────────────────────────

import os

print("Files in volume:")
total_files = 0
for mfr in ["becton_dickinson", "omnicell"]:
    path  = f"{VOLUME_PATH}/{mfr}"
    files = sorted([f for f in os.listdir(path) if f.endswith(".jsonl")])
    size_mb = sum(os.path.getsize(f"{path}/{f}") for f in files) / 1024 / 1024
    print(f"  {mfr}: {len(files)} files  |  {size_mb:.1f} MB")
    total_files += len(files)

assert total_files > 0, "No JSONL files found — run 01_pull_to_volume first"

# COMMAND ----------

# ── Read all JSONL from Volume ─────────────────────────────────────────────────

raw = (
    spark.read
         .option("multiline", "false")
         .json(f"{VOLUME_PATH}/*/*.jsonl")
)

print(f"Raw records loaded : {raw.count():,}")
print(f"Schema fields      : {len(raw.columns)}")

# COMMAND ----------

# ── Flatten to Bronze schema ───────────────────────────────────────────────────

bronze_df = (
    raw
    .withColumn("device0",  F.get(F.col("device"),  0))
    .withColumn("patient0", F.get(F.col("patient"), 0))
    .withColumn("openfda0", F.col("device0.openfda"))
    .select(
        # Core identifiers
        F.col("report_number"),
        F.col("mdr_report_key"),
        F.col("report_source_code"),
        # Dates (raw yyyyMMdd strings — Silver will parse)
        F.col("date_received"),
        F.col("date_of_event"),
        F.col("date_report"),
        # Event flags
        F.col("event_type"),
        F.col("adverse_event_flag"),
        F.col("product_problem_flag"),
        F.col("single_use_flag"),
        # Device (first entry)
        F.col("device0.brand_name").alias("brand_name"),
        F.col("device0.generic_name").alias("generic_name"),
        F.col("device0.model_number").alias("model_number"),
        F.col("device0.catalog_number").alias("catalog_number"),
        F.col("device0.lot_number").alias("lot_number"),
        F.col("device0.implant_flag").alias("implant_flag"),
        F.col("openfda0.device_class").alias("device_class"),
        # medical_specialty_description may be inferred as string or array — cast safely
        F.col("openfda0.medical_specialty_description").cast("string").alias("medical_specialty"),
        # Manufacturer (from device record)
        F.col("device0.manufacturer_d_name").alias("manufacturer_name"),
        F.col("device0.manufacturer_d_country").alias("manufacturer_country"),
        # Nested arrays as JSON strings (Silver explodes these)
        F.to_json(F.col("device")).alias("device_raw"),
        F.to_json(F.col("mdr_text")).alias("mdr_text_raw"),
        F.to_json(F.col("patient")).alias("patient_raw"),
        F.to_json(
            F.col("patient0.sequence_number_outcome")
        ).alias("patient_outcome"),
        # Audit columns
        F.col("_manufacturer_key"),
        F.col("_chunk_id"),
        F.col("_page_num"),
        F.col("_ingest_ts"),
        # Partition helpers
        F.substring(F.col("date_received"), 1, 4).cast("int").alias("event_year"),
        F.substring(F.col("date_received"), 5, 2).cast("int").alias("event_month"),
    )
)

print(f"Bronze records     : {bronze_df.count():,}")

# COMMAND ----------

# ── Write to Bronze Delta (idempotent MERGE) ──────────────────────────────────

bronze_df.createOrReplaceTempView("bronze_incoming")

# Create table if first run (empty schema from incoming)
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {BRONZE_TABLE}
    USING DELTA
    COMMENT 'Raw FDA MAUDE adverse event reports — Becton Dickinson and Omnicell, last 5 years'
    TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite' = 'true',
        'delta.autoOptimize.autoCompact'   = 'true'
    )
    AS SELECT * FROM bronze_incoming WHERE 1=0
""")

# MERGE on report_number — deduplicates on re-runs
spark.sql(f"""
    MERGE INTO {BRONZE_TABLE}  AS target
    USING  bronze_incoming     AS source
    ON target.report_number = source.report_number
    WHEN NOT MATCHED THEN INSERT *
""")

count = spark.table(BRONZE_TABLE).count()
print(f"\nBronze table : {BRONZE_TABLE}")
print(f"Total rows   : {count:,}")

# COMMAND ----------

# ── Verify by manufacturer and year ───────────────────────────────────────────

display(
    spark.table(BRONZE_TABLE)
    .groupBy("_manufacturer_key", "event_year")
    .count()
    .orderBy("_manufacturer_key", "event_year")
)
