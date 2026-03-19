# Databricks notebook source
# MAGIC %md
# MAGIC # bd_fda_maude — 00 Setup
# MAGIC Creates catalog schema, UC volume, and manufacturer subdirectories.

# COMMAND ----------

import os

CATALOG      = "bd_demo_kam"
SCHEMA       = "bd_fda_maude"
VOLUME       = "raw_data"
VOLUME_PATH  = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
MANUFACTURERS = ["becton_dickinson", "omnicell"]

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME  IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")
print(f"Schema : {CATALOG}.{SCHEMA}")
print(f"Volume : {VOLUME_PATH}")

for mfr in MANUFACTURERS:
    path = f"{VOLUME_PATH}/{mfr}"
    os.makedirs(path, exist_ok=True)
    print(f"  Dir ready: {path}")

print("\nSetup complete.")
