# Databricks notebook source
# MAGIC %md
# MAGIC # bd_fda_maude — 02 Transform Silver
# MAGIC
# MAGIC Reads `maude_events_bronze`, cleans and explodes nested arrays into:
# MAGIC - `maude_events_silver`     — one row per MDR report
# MAGIC - `maude_devices_silver`    — one row per device within a report
# MAGIC - `maude_narratives_silver` — one row per narrative text block

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StructType, StructField, StringType
from pyspark.sql.functions import from_json, explode_outer

CATALOG = "bd_demo_kam"
SCHEMA  = "bd_fda_maude"
BRONZE  = f"{CATALOG}.{SCHEMA}.maude_events_bronze"

bronze = spark.table(BRONZE)
print(f"Bronze rows   : {bronze.count():,}")
print(f"Manufacturers : {[r[0] for r in bronze.select('_manufacturer_key').distinct().collect()]}")

# COMMAND ----------

# ── 1. Events Silver — one row per report ─────────────────────────────────────

events_silver = (
    bronze
    # Keep the most recently ingested version of each report
    .dropDuplicates(["report_number"])
    .withColumn("date_received", F.to_date(F.col("date_received"), "yyyyMMdd"))
    .withColumn("date_of_event", F.to_date(F.col("date_of_event"), "yyyyMMdd"))
    .withColumn("date_report",   F.to_date(F.col("date_report"),   "yyyyMMdd"))
    .withColumn("is_adverse_event",   F.col("adverse_event_flag")   == "Y")
    .withColumn("is_product_problem", F.col("product_problem_flag") == "Y")
    .withColumn("is_implant",         F.col("implant_flag")         == "Y")
    .withColumn("report_lag_days",
        F.datediff(F.col("date_received"), F.col("date_of_event")))
    .withColumn("silver_processed_at", F.current_timestamp())
    .select(
        "report_number", "mdr_report_key", "report_source_code",
        "_manufacturer_key",
        "date_received", "date_of_event", "date_report",
        "event_type", "adverse_event_flag", "product_problem_flag", "single_use_flag",
        "is_adverse_event", "is_product_problem", "is_implant",
        "brand_name", "generic_name", "model_number", "catalog_number", "lot_number",
        "implant_flag", "device_class", "medical_specialty",
        "manufacturer_name", "manufacturer_country",
        "patient_outcome",
        "report_lag_days",
        "event_year", "event_month",
        "silver_processed_at",
    )
)

(events_silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("_manufacturer_key", "event_year")
    .saveAsTable(f"{CATALOG}.{SCHEMA}.maude_events_silver"))

cnt = events_silver.count()
print(f"maude_events_silver : {cnt:,} rows")

# COMMAND ----------

# ── 2. Devices Silver — explode device array ──────────────────────────────────

device_schema = ArrayType(StructType([
    StructField("brand_name",                 StringType()),
    StructField("generic_name",               StringType()),
    StructField("manufacturer_d_name",        StringType()),
    StructField("manufacturer_d_country",     StringType()),
    StructField("model_number",               StringType()),
    StructField("catalog_number",             StringType()),
    StructField("lot_number",                 StringType()),
    StructField("device_sequence_no",         StringType()),
    StructField("implant_flag",               StringType()),
    StructField("device_availability",        StringType()),
    StructField("device_report_product_code", StringType()),
    StructField("openfda", StructType([
        StructField("device_name",                   ArrayType(StringType())),
        StructField("device_class",                  StringType()),
        StructField("medical_specialty_description", ArrayType(StringType())),
        StructField("regulation_number",             ArrayType(StringType())),
    ])),
]))

devices_silver = (
    bronze
    .select("report_number", "_manufacturer_key", "device_raw")
    .withColumn("device_arr", from_json("device_raw", device_schema))
    .withColumn("device",     explode_outer("device_arr"))
    .select(
        "report_number",
        "_manufacturer_key",
        F.col("device.brand_name").alias("brand_name"),
        F.col("device.generic_name").alias("generic_name"),
        F.col("device.manufacturer_d_name").alias("manufacturer_name"),
        F.col("device.manufacturer_d_country").alias("manufacturer_country"),
        F.col("device.model_number").alias("model_number"),
        F.col("device.catalog_number").alias("catalog_number"),
        F.col("device.lot_number").alias("lot_number"),
        F.col("device.device_sequence_no").alias("device_sequence_no"),
        F.col("device.implant_flag").alias("implant_flag"),
        F.col("device.device_report_product_code").alias("product_code"),
        F.col("device.openfda.device_class").alias("device_class"),
        F.get(F.col("device.openfda.device_name"), 0).alias("device_name_fda"),
        F.get(F.col("device.openfda.medical_specialty_description"), 0).alias("medical_specialty"),
        F.get(F.col("device.openfda.regulation_number"), 0).alias("regulation_number"),
    )
    .dropDuplicates(["report_number", "device_sequence_no"])
)

(devices_silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("_manufacturer_key")
    .saveAsTable(f"{CATALOG}.{SCHEMA}.maude_devices_silver"))

cnt = devices_silver.count()
print(f"maude_devices_silver : {cnt:,} rows")

# COMMAND ----------

# ── 3. Narratives Silver — explode mdr_text array ────────────────────────────

narrative_schema = ArrayType(StructType([
    StructField("text_type_code",          StringType()),
    StructField("text",                    StringType()),  # openFDA uses "text" not "foi_text"
    StructField("mdr_text_key",            StringType()),
    StructField("patient_sequence_number", StringType()),
]))

narratives_silver = (
    bronze
    .select("report_number", "_manufacturer_key", "mdr_text_raw", "date_received")
    .withColumn("text_arr",   from_json("mdr_text_raw", narrative_schema))
    .withColumn("text_block", explode_outer("text_arr"))
    .select(
        "report_number",
        "_manufacturer_key",
        F.to_date(F.col("date_received"), "yyyyMMdd").alias("date_received"),
        F.col("text_block.text_type_code").alias("text_type_code"),
        F.col("text_block.text").alias("narrative_text"),  # actual field name is "text"
        F.col("text_block.mdr_text_key").alias("mdr_text_key"),
        F.col("text_block.patient_sequence_number").alias("patient_sequence_number"),
    )
    .filter(F.col("narrative_text").isNotNull())
    .filter(F.length(F.col("narrative_text")) > 0)
)

(narratives_silver.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("_manufacturer_key")
    .saveAsTable(f"{CATALOG}.{SCHEMA}.maude_narratives_silver"))

cnt = narratives_silver.count()
print(f"maude_narratives_silver : {cnt:,} rows")

# COMMAND ----------

# ── Summary ───────────────────────────────────────────────────────────────────

silver_tables = [
    "maude_events_silver",
    "maude_devices_silver",
    "maude_narratives_silver",
]
print(f"\n{'Table':<40} {'Rows':>10}")
print("-" * 52)
for t in silver_tables:
    cnt = spark.table(f"{CATALOG}.{SCHEMA}.{t}").count()
    print(f"  {t:<38} {cnt:>10,}")
