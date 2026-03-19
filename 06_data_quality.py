# Databricks notebook source
# MAGIC %md
# MAGIC # bd_fda_maude — 06 Data Quality
# MAGIC
# MAGIC Automated data quality checks across all pipeline layers.
# MAGIC Each check returns PASS / WARN / FAIL with counts and details.
# MAGIC A final summary table is displayed and any FAIL will raise an exception.
# MAGIC
# MAGIC **Checks:**
# MAGIC 1. Row counts — layer-to-layer consistency
# MAGIC 2. Completeness — nulls in critical columns
# MAGIC 3. Validity — impossible values (negative lag, rate > 100%, etc.)
# MAGIC 4. Deduplication — no duplicate report_numbers in Silver events
# MAGIC 5. Cross-layer reconciliation — Silver counts roll up to Gold
# MAGIC 6. API cross-check — sample quarters validated against openFDA totals
# MAGIC 7. Manufacturer coverage — both BD and Omnicell present in every layer

# COMMAND ----------

import requests
import time
from pyspark.sql import functions as F
from pyspark.sql import DataFrame

CATALOG = "bd_demo_kam"
SCHEMA  = "bd_fda_maude"

def tbl(name):
    return spark.table(f"{CATALOG}.{SCHEMA}.{name}")

# ── Results collector ──────────────────────────────────────────────────────────

results = []

def record(check, layer, status, detail, count=None):
    """status: PASS | WARN | FAIL"""
    icon = {"PASS": "✅", "WARN": "⚠️", "FAIL": "❌"}[status]
    results.append({
        "check":  check,
        "layer":  layer,
        "status": status,
        "icon":   icon,
        "detail": detail,
        "count":  count,
    })
    marker = f"[{status}]"
    cnt_str = f"  ({count:,} rows)" if count is not None else ""
    print(f"  {marker:<8} {layer:<35} {check}{cnt_str}")
    if detail:
        print(f"           → {detail}")

print(f"{'='*70}")
print(f"  bd_fda_maude  Data Quality Report")
print(f"{'='*70}\n")

# COMMAND ----------

# ── 1. Load all tables ─────────────────────────────────────────────────────────

print("Loading tables...")
bronze   = tbl("maude_events_bronze")
ev_sil   = tbl("maude_events_silver")
dev_sil  = tbl("maude_devices_silver")
nar_sil  = tbl("maude_narratives_silver")
g_event  = tbl("gold_event_summary")
g_risk   = tbl("gold_product_risk")
g_out    = tbl("gold_outcome_breakdown")
g_mfr    = tbl("gold_manufacturer_comparison")
g_narr   = tbl("gold_narrative_flagged")

cnt_bronze  = bronze.count()
cnt_ev_sil  = ev_sil.count()
cnt_dev_sil = dev_sil.count()
cnt_nar_sil = nar_sil.count()

print(f"\n  maude_events_bronze      : {cnt_bronze:>10,}")
print(f"  maude_events_silver      : {cnt_ev_sil:>10,}")
print(f"  maude_devices_silver     : {cnt_dev_sil:>10,}")
print(f"  maude_narratives_silver  : {cnt_nar_sil:>10,}")
print()

# COMMAND ----------

# ── 2. Row count checks ────────────────────────────────────────────────────────

print(f"\n{'─'*70}")
print("  CHECK 1 — Row Count Consistency")
print(f"{'─'*70}")

# Bronze must have records
if cnt_bronze == 0:
    record("row_count", "maude_events_bronze", "FAIL",
           "Table is empty — pipeline did not ingest any data", cnt_bronze)
else:
    record("row_count", "maude_events_bronze", "PASS",
           "Table has records", cnt_bronze)

# Silver events ≤ Bronze (dedup removes duplicates)
if cnt_ev_sil == 0:
    record("row_count", "maude_events_silver", "FAIL", "Table is empty", cnt_ev_sil)
elif cnt_ev_sil > cnt_bronze:
    record("row_count", "maude_events_silver", "FAIL",
           f"Silver ({cnt_ev_sil:,}) > Bronze ({cnt_bronze:,}) — unexpected after dedup", cnt_ev_sil)
else:
    dedup_pct = round((1 - cnt_ev_sil / cnt_bronze) * 100, 1)
    record("row_count", "maude_events_silver", "PASS",
           f"{dedup_pct}% duplicates removed from Bronze", cnt_ev_sil)

# Silver devices ≥ Bronze (multi-device reports expand rows)
if cnt_dev_sil == 0:
    record("row_count", "maude_devices_silver", "FAIL", "Table is empty", cnt_dev_sil)
elif cnt_dev_sil < cnt_bronze * 0.5:
    record("row_count", "maude_devices_silver", "WARN",
           f"Devices ({cnt_dev_sil:,}) much lower than expected vs Bronze ({cnt_bronze:,})", cnt_dev_sil)
else:
    record("row_count", "maude_devices_silver", "PASS",
           f"Device explode ratio: {cnt_dev_sil/cnt_bronze:.2f}x Bronze", cnt_dev_sil)

# Narratives should have records
if cnt_nar_sil == 0:
    record("row_count", "maude_narratives_silver", "FAIL", "Table is empty", cnt_nar_sil)
else:
    record("row_count", "maude_narratives_silver", "PASS",
           f"Narrative ratio: {cnt_nar_sil/cnt_bronze:.2f}x Bronze", cnt_nar_sil)

# Gold tables must be non-empty
for gname, gtbl in [
    ("gold_event_summary",           g_event),
    ("gold_product_risk",            g_risk),
    ("gold_outcome_breakdown",       g_out),
    ("gold_manufacturer_comparison", g_mfr),
    ("gold_narrative_flagged",       g_narr),
]:
    cnt = gtbl.count()
    if cnt == 0:
        record("row_count", gname, "FAIL", "Gold table is empty", cnt)
    else:
        record("row_count", gname, "PASS", "Table has records", cnt)

# COMMAND ----------

# ── 3. Manufacturer coverage ───────────────────────────────────────────────────

print(f"\n{'─'*70}")
print("  CHECK 2 — Manufacturer Coverage (BD + Omnicell in every layer)")
print(f"{'─'*70}")

EXPECTED_MFRS = {"becton_dickinson", "omnicell"}

for lname, ltbl in [
    ("maude_events_bronze",      bronze),
    ("maude_events_silver",      ev_sil),
    ("gold_manufacturer_comparison", g_mfr),
]:
    found = {r[0] for r in ltbl.select("_manufacturer_key").distinct().collect()}
    missing = EXPECTED_MFRS - found
    if missing:
        record("manufacturer_coverage", lname, "FAIL",
               f"Missing manufacturers: {missing}", len(found))
    else:
        record("manufacturer_coverage", lname, "PASS",
               f"Both manufacturers present: {found}", len(found))

# COMMAND ----------

# ── 4. Completeness — null critical columns ────────────────────────────────────

print(f"\n{'─'*70}")
print("  CHECK 3 — Completeness (nulls in critical columns)")
print(f"{'─'*70}")

NULL_CHECKS = [
    (ev_sil, "maude_events_silver",  ["report_number", "date_received", "_manufacturer_key", "event_type"]),
    (dev_sil, "maude_devices_silver", ["report_number", "_manufacturer_key"]),
    (nar_sil, "maude_narratives_silver", ["report_number", "narrative_text"]),
]

for df, tname, cols in NULL_CHECKS:
    total = df.count()
    for col in cols:
        null_cnt = df.filter(F.col(col).isNull()).count()
        null_pct = round(null_cnt / total * 100, 2) if total > 0 else 0
        if null_cnt == 0:
            record(f"null_check:{col}", tname, "PASS", "No nulls", 0)
        elif null_pct < 1.0:
            record(f"null_check:{col}", tname, "WARN",
                   f"{null_cnt:,} nulls ({null_pct}%) — acceptable threshold", null_cnt)
        else:
            record(f"null_check:{col}", tname, "FAIL",
                   f"{null_cnt:,} nulls ({null_pct}%) — exceeds 1% threshold", null_cnt)

# COMMAND ----------

# ── 5. Validity checks ─────────────────────────────────────────────────────────

print(f"\n{'─'*70}")
print("  CHECK 4 — Validity (impossible or anomalous values)")
print(f"{'─'*70}")

# Negative report lag (event date after received date)
neg_lag = ev_sil.filter(F.col("report_lag_days") < -30).count()
if neg_lag == 0:
    record("negative_lag_days", "maude_events_silver", "PASS",
           "No reports with lag < -30 days", 0)
elif neg_lag < 50:
    record("negative_lag_days", "maude_events_silver", "WARN",
           f"{neg_lag:,} reports with lag < -30 days (minor data entry issues)", neg_lag)
else:
    record("negative_lag_days", "maude_events_silver", "FAIL",
           f"{neg_lag:,} reports with lag < -30 days — investigate", neg_lag)

# Adverse event rate > 100% (math error)
bad_rate = g_risk.filter(F.col("adverse_event_rate_pct") > 100).count()
if bad_rate == 0:
    record("adverse_event_rate", "gold_product_risk", "PASS",
           "All rates ≤ 100%", 0)
else:
    record("adverse_event_rate", "gold_product_risk", "FAIL",
           f"{bad_rate:,} products with adverse event rate > 100% — calculation error", bad_rate)

# Future dates (date_received > today)
from datetime import date
future_dates = ev_sil.filter(F.col("date_received") > F.current_date()).count()
if future_dates == 0:
    record("future_dates", "maude_events_silver", "PASS",
           "No future-dated records", 0)
else:
    record("future_dates", "maude_events_silver", "FAIL",
           f"{future_dates:,} records with date_received in the future", future_dates)

# Extremely old dates (before 2000 — likely data entry error)
old_dates = ev_sil.filter(F.col("date_received") < F.lit("2000-01-01")).count()
if old_dates == 0:
    record("old_dates", "maude_events_silver", "PASS",
           "No records dated before year 2000", 0)
else:
    record("old_dates", "maude_events_silver", "WARN",
           f"{old_dates:,} records dated before 2000 — possible data entry errors", old_dates)

# event_type should only be known values
known_types = {"Death", "Injury", "Malfunction", "No answer provided", ""}
unknown_types = (
    ev_sil
    .filter(~F.col("event_type").isin(list(known_types)) & F.col("event_type").isNotNull())
    .select("event_type")
    .distinct()
    .collect()
)
if not unknown_types:
    record("event_type_values", "maude_events_silver", "PASS",
           "All event_type values are known", 0)
else:
    vals = [r[0] for r in unknown_types[:5]]
    record("event_type_values", "maude_events_silver", "WARN",
           f"Unexpected event_type values: {vals}", len(unknown_types))

# COMMAND ----------

# ── 6. Deduplication check ─────────────────────────────────────────────────────

print(f"\n{'─'*70}")
print("  CHECK 5 — Deduplication (no duplicate report_numbers in Silver events)")
print(f"{'─'*70}")

total_ev   = ev_sil.count()
distinct_ev = ev_sil.select("report_number").distinct().count()
dupes = total_ev - distinct_ev

if dupes == 0:
    record("deduplication", "maude_events_silver", "PASS",
           "All report_numbers are unique", total_ev)
else:
    record("deduplication", "maude_events_silver", "FAIL",
           f"{dupes:,} duplicate report_numbers found", dupes)

# COMMAND ----------

# ── 7. Cross-layer reconciliation ─────────────────────────────────────────────

print(f"\n{'─'*70}")
print("  CHECK 6 — Cross-Layer Reconciliation (Gold rolls up to Silver)")
print(f"{'─'*70}")

# gold_event_summary total report_count should equal silver event count
gold_sum_total = g_event.agg(F.sum("report_count")).collect()[0][0] or 0
silver_total   = ev_sil.count()

diff = abs(gold_sum_total - silver_total)
diff_pct = round(diff / silver_total * 100, 2) if silver_total > 0 else 0

if diff == 0:
    record("gold_silver_reconciliation", "gold_event_summary", "PASS",
           f"Gold sum ({gold_sum_total:,}) matches Silver count ({silver_total:,})", 0)
elif diff_pct < 1.0:
    record("gold_silver_reconciliation", "gold_event_summary", "WARN",
           f"Diff of {diff:,} rows ({diff_pct}%) — within tolerance", diff)
else:
    record("gold_silver_reconciliation", "gold_event_summary", "FAIL",
           f"Gold sum ({gold_sum_total:,}) vs Silver ({silver_total:,}) — diff {diff_pct}%", diff)

# gold_manufacturer_comparison total_reports should sum to silver total
mfr_total = g_mfr.agg(F.sum("total_reports")).collect()[0][0] or 0
if mfr_total == silver_total:
    record("mfr_comparison_reconciliation", "gold_manufacturer_comparison", "PASS",
           f"Manufacturer totals ({mfr_total:,}) match Silver ({silver_total:,})", 0)
else:
    diff2 = abs(mfr_total - silver_total)
    record("mfr_comparison_reconciliation", "gold_manufacturer_comparison", "WARN",
           f"Diff of {diff2:,} rows — may reflect groupBy year aggregation", diff2)

# COMMAND ----------

# ── 8. API spot-check — validate 2 sample quarters against openFDA ─────────────

print(f"\n{'─'*70}")
print("  CHECK 7 — API Spot-Check (sample quarters vs openFDA live counts)")
print(f"{'─'*70}")

BASE_URL  = "https://api.fda.gov/device/event.json"
SPOT_QUARTERS = [
    ("becton dickinson", "becton_dickinson", "20230101", "20230331", "2023Q1"),
    ("omnicell",         "omnicell",         "20230101", "20230331", "2023Q1"),
]

def api_total(mfr, date_from, date_to):
    mfr_enc = mfr.replace(" ", "+")
    url = (f"{BASE_URL}?search=device.manufacturer_d_name:{mfr_enc}"
           f"+AND+date_received:[{date_from}+TO+{date_to}]&limit=1")
    try:
        resp = requests.get(url, timeout=15,
                            headers={"User-Agent": "Mozilla/5.0 (compatible; bd-maude-dq/1.0)"})
        if resp.status_code == 404:
            return 0
        resp.raise_for_status()
        return resp.json().get("meta", {}).get("results", {}).get("total", 0)
    except Exception as e:
        return None

for mfr_q, mfr_key, d_from, d_to, chunk in SPOT_QUARTERS:
    api_cnt = api_total(mfr_q, d_from, d_to)
    time.sleep(3)

    if api_cnt is None:
        record(f"api_spot_check:{chunk}", f"{mfr_key}", "WARN",
               "Could not reach openFDA API — skipping spot-check", None)
        continue

    silver_cnt = (
        ev_sil
        .filter(
            (F.col("_manufacturer_key") == mfr_key) &
            (F.col("date_received") >= d_from[:4]+"-"+d_from[4:6]+"-"+d_from[6:]) &
            (F.col("date_received") <= d_to[:4]+"-"+d_to[4:6]+"-"+d_to[6:])
        )
        .count()
    )

    if api_cnt == 0 and silver_cnt == 0:
        record(f"api_spot_check:{chunk}", mfr_key, "PASS",
               "Both API and Silver show 0 records for this period", 0)
    elif api_cnt == 0:
        record(f"api_spot_check:{chunk}", mfr_key, "WARN",
               f"API returned 0 but Silver has {silver_cnt:,} rows", silver_cnt)
    else:
        diff_pct = round(abs(silver_cnt - api_cnt) / api_cnt * 100, 1)
        if diff_pct <= 5:
            record(f"api_spot_check:{chunk}", mfr_key, "PASS",
                   f"Silver {silver_cnt:,} vs API {api_cnt:,} ({diff_pct}% diff — within 5%)", silver_cnt)
        elif diff_pct <= 15:
            record(f"api_spot_check:{chunk}", mfr_key, "WARN",
                   f"Silver {silver_cnt:,} vs API {api_cnt:,} ({diff_pct}% diff — investigate)", silver_cnt)
        else:
            record(f"api_spot_check:{chunk}", mfr_key, "FAIL",
                   f"Silver {silver_cnt:,} vs API {api_cnt:,} ({diff_pct}% diff — data loss likely)", silver_cnt)

# COMMAND ----------

# ── 9. Risk tier distribution sanity check ────────────────────────────────────

print(f"\n{'─'*70}")
print("  CHECK 8 — Risk Tier Distribution (gold_product_risk)")
print(f"{'─'*70}")

risk_dist = (
    g_risk
    .groupBy("_manufacturer_key", "risk_tier")
    .count()
    .orderBy("_manufacturer_key", "risk_tier")
)

tier_counts = {r["risk_tier"]: r["count"] for r in risk_dist.collect()}
high_cnt = tier_counts.get("High", 0)
med_cnt  = tier_counts.get("Medium", 0)
low_cnt  = tier_counts.get("Low", 0)
total_products = high_cnt + med_cnt + low_cnt

if total_products == 0:
    record("risk_tier_distribution", "gold_product_risk", "FAIL",
           "No products found in risk tier table", 0)
elif high_cnt / total_products > 0.8:
    record("risk_tier_distribution", "gold_product_risk", "WARN",
           f"Over 80% of products are High risk — check adverse_event_flag quality", high_cnt)
else:
    record("risk_tier_distribution", "gold_product_risk", "PASS",
           f"High={high_cnt:,} / Medium={med_cnt:,} / Low={low_cnt:,}", total_products)

display(risk_dist)

# COMMAND ----------

# ── Final Summary ──────────────────────────────────────────────────────────────

print(f"\n{'='*70}")
print("  FINAL DATA QUALITY SUMMARY")
print(f"{'='*70}")

pass_cnt  = sum(1 for r in results if r["status"] == "PASS")
warn_cnt  = sum(1 for r in results if r["status"] == "WARN")
fail_cnt  = sum(1 for r in results if r["status"] == "FAIL")
total_cnt = len(results)

print(f"\n  Total checks : {total_cnt}")
print(f"  ✅ PASS      : {pass_cnt}")
print(f"  ⚠️  WARN      : {warn_cnt}")
print(f"  ❌ FAIL      : {fail_cnt}")

# Display as a Spark DataFrame
summary_df = spark.createDataFrame([
    (r["icon"], r["status"], r["layer"], r["check"], r["detail"],
     r["count"] if r["count"] is not None else -1)
    for r in results
], ["icon", "status", "layer", "check", "detail", "count"])

display(
    summary_df
    .orderBy(
        F.when(F.col("status") == "FAIL", 0)
         .when(F.col("status") == "WARN", 1)
         .otherwise(2)
    )
)

# Write results to a Delta table for tracking over time
(summary_df
 .withColumn("dq_run_at", F.current_timestamp())
 .write.format("delta")
 .mode("append")
 .option("mergeSchema", "true")
 .saveAsTable(f"{CATALOG}.{SCHEMA}.dq_results"))

print(f"\n  Results saved to {CATALOG}.{SCHEMA}.dq_results")

# ── Raise on failures ──────────────────────────────────────────────────────────
if fail_cnt > 0:
    failed = [f"  ❌ [{r['layer']}] {r['check']}: {r['detail']}" for r in results if r["status"] == "FAIL"]
    raise Exception(
        f"\n\n{'='*70}\n"
        f"DATA QUALITY FAILED — {fail_cnt} check(s) did not pass:\n\n"
        + "\n".join(failed) +
        f"\n{'='*70}\n"
        "Fix the issues above before proceeding."
    )

print("\n  ✅ All critical checks passed. Pipeline data quality is healthy.")
