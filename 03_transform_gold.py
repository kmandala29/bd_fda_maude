# Databricks notebook source
# MAGIC %md
# MAGIC # bd_fda_maude — 03 Transform Gold
# MAGIC
# MAGIC Business-ready aggregations for compliance and safety analysis:
# MAGIC - `gold_event_summary`           — monthly event counts by manufacturer + type
# MAGIC - `gold_product_risk`            — adverse event rate by product/brand
# MAGIC - `gold_outcome_breakdown`       — patient outcome distribution per manufacturer/year
# MAGIC - `gold_manufacturer_comparison` — BD vs Omnicell side-by-side annual KPIs
# MAGIC - `gold_narrative_flagged`       — reports containing high-risk keywords

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.functions import from_json, explode_outer
from pyspark.sql.types import ArrayType, StringType

CATALOG = "bd_demo_kam"
SCHEMA  = "bd_fda_maude"

events     = spark.table(f"{CATALOG}.{SCHEMA}.maude_events_silver")
devices    = spark.table(f"{CATALOG}.{SCHEMA}.maude_devices_silver")
narratives = spark.table(f"{CATALOG}.{SCHEMA}.maude_narratives_silver")

print(f"Events silver    : {events.count():,}")
print(f"Devices silver   : {devices.count():,}")
print(f"Narratives silver: {narratives.count():,}")


def write_gold(df, name):
    (df.write.format("delta")
       .mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(f"{CATALOG}.{SCHEMA}.{name}"))
    cnt = spark.table(f"{CATALOG}.{SCHEMA}.{name}").count()
    print(f"  {name}: {cnt:,} rows")
    return cnt

# COMMAND ----------

# ── 1. Event Summary — monthly counts ────────────────────────────────────────

gold_event_summary = (
    events
    .withColumn("year_month", F.date_format("date_received", "yyyy-MM"))
    .groupBy("_manufacturer_key", "event_year", "year_month", "event_type")
    .agg(
        F.count("report_number").alias("report_count"),
        F.sum(F.col("is_adverse_event").cast("int")).alias("adverse_event_count"),
        F.sum(F.col("is_product_problem").cast("int")).alias("product_problem_count"),
        F.avg("report_lag_days").alias("avg_report_lag_days"),
    )
    .orderBy("_manufacturer_key", "year_month", "event_type")
    .withColumn("gold_processed_at", F.current_timestamp())
)

write_gold(gold_event_summary, "gold_event_summary")
display(gold_event_summary.limit(10))

# COMMAND ----------

# ── 2. Product Risk — adverse event rate by brand ─────────────────────────────

gold_product_risk = (
    events
    .groupBy("_manufacturer_key", "brand_name", "generic_name", "device_class")
    .agg(
        F.count("report_number").alias("total_reports"),
        F.sum(F.col("is_adverse_event").cast("int")).alias("adverse_events"),
        F.sum(F.col("is_product_problem").cast("int")).alias("product_problems"),
        F.sum(F.col("is_implant").cast("int")).alias("implant_events"),
        F.min("date_received").alias("first_report_date"),
        F.max("date_received").alias("last_report_date"),
    )
    .withColumn("adverse_event_rate_pct",
        F.round(F.col("adverse_events") / F.col("total_reports") * 100, 1))
    .withColumn("risk_tier",
        F.when(F.col("adverse_event_rate_pct") >= 50, "High")
         .when(F.col("adverse_event_rate_pct") >= 20, "Medium")
         .otherwise("Low"))
    .orderBy(F.desc("total_reports"))
    .withColumn("gold_processed_at", F.current_timestamp())
)

write_gold(gold_product_risk, "gold_product_risk")
display(gold_product_risk.limit(15))

# COMMAND ----------

# ── 3. Outcome Breakdown — patient outcomes per manufacturer/year ──────────────

gold_outcome_breakdown = (
    events
    .withColumn("outcome_arr",  from_json("patient_outcome", ArrayType(StringType())))
    .withColumn("outcome_code", explode_outer("outcome_arr"))
    .withColumn("outcome_label",
        F.when(F.col("outcome_code") == "1", "Death")
         .when(F.col("outcome_code") == "2", "Life Threatening")
         .when(F.col("outcome_code") == "3", "Hospitalization")
         .when(F.col("outcome_code") == "4", "Disability")
         .when(F.col("outcome_code") == "5", "Congenital Anomaly")
         .when(F.col("outcome_code") == "6", "Required Intervention")
         .when(F.col("outcome_code") == "7", "Other")
         .otherwise("No Information"))
    .groupBy("_manufacturer_key", "event_year", "outcome_label")
    .agg(F.count("report_number").alias("report_count"))
    .orderBy("_manufacturer_key", "event_year", F.desc("report_count"))
    .withColumn("gold_processed_at", F.current_timestamp())
)

write_gold(gold_outcome_breakdown, "gold_outcome_breakdown")
display(gold_outcome_breakdown.limit(20))

# COMMAND ----------

# ── 4. Manufacturer Comparison — BD vs Omnicell annual KPIs ──────────────────

gold_manufacturer_comparison = (
    events
    .groupBy("_manufacturer_key", "event_year")
    .agg(
        F.count("report_number").alias("total_reports"),
        F.sum(F.when(F.col("event_type") == "Death",       1).otherwise(0)).alias("death_reports"),
        F.sum(F.when(F.col("event_type") == "Injury",      1).otherwise(0)).alias("injury_reports"),
        F.sum(F.when(F.col("event_type") == "Malfunction", 1).otherwise(0)).alias("malfunction_reports"),
        F.sum(F.col("is_adverse_event").cast("int")).alias("adverse_events"),
        F.sum(F.col("is_product_problem").cast("int")).alias("product_problems"),
        F.countDistinct("brand_name").alias("distinct_products"),
        F.avg("report_lag_days").alias("avg_report_lag_days"),
        F.min("date_received").alias("earliest_report"),
        F.max("date_received").alias("latest_report"),
    )
    .withColumn("adverse_event_rate_pct",
        F.round(F.col("adverse_events") / F.col("total_reports") * 100, 2))
    .withColumn("product_problem_rate_pct",
        F.round(F.col("product_problems") / F.col("total_reports") * 100, 2))
    .orderBy("_manufacturer_key", "event_year")
    .withColumn("gold_processed_at", F.current_timestamp())
)

write_gold(gold_manufacturer_comparison, "gold_manufacturer_comparison")
display(gold_manufacturer_comparison)

# COMMAND ----------

# ── 5. Narrative Flagged — high-risk keyword scan ─────────────────────────────

HIGH_RISK_KEYWORDS = [
    "death", "died", "fatal", "deceased",
    "severe", "serious injury", "permanent",
    "infection", "sepsis", "contamination",
    "malfunction", "failure", "breakage", "leakage",
    "recall", "field correction",
]

keyword_pattern = "|".join(HIGH_RISK_KEYWORDS)

# Explicitly select only the columns we need from narratives to avoid ambiguity
narr = narratives.select(
    "report_number", "_manufacturer_key",
    "text_type_code", "narrative_text",
)

evts = events.select(
    "report_number", "_manufacturer_key",
    "date_received", "event_year",
    "brand_name", "generic_name", "event_type",
)

gold_narrative_flagged = (
    narr
    .join(evts, on=["report_number", "_manufacturer_key"], how="left")
    .withColumn("narrative_lower", F.lower("narrative_text"))
    .filter(F.col("narrative_lower").rlike(keyword_pattern))
    .withColumn("matched_keywords",
        F.concat_ws(", ", *[
            F.when(F.col("narrative_lower").contains(kw), F.lit(kw))
             .otherwise(F.lit(None))
            for kw in HIGH_RISK_KEYWORDS
        ])
    )
    .select(
        "report_number", "_manufacturer_key",
        "date_received", "event_year",
        "brand_name", "generic_name", "event_type",
        "text_type_code", "narrative_text", "matched_keywords",
    )
    .orderBy(F.desc("date_received"))
    .withColumn("gold_processed_at", F.current_timestamp())
)

write_gold(gold_narrative_flagged, "gold_narrative_flagged")
display(gold_narrative_flagged.limit(20))

# COMMAND ----------

# ── Summary ───────────────────────────────────────────────────────────────────

gold_tables = [
    "gold_event_summary",
    "gold_product_risk",
    "gold_outcome_breakdown",
    "gold_manufacturer_comparison",
    "gold_narrative_flagged",
]
print(f"\n{'Table':<45} {'Rows':>10}")
print("-" * 57)
for t in gold_tables:
    cnt = spark.table(f"{CATALOG}.{SCHEMA}.{t}").count()
    print(f"  {t:<43} {cnt:>10,}")
