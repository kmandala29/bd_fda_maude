# Databricks notebook source
# MAGIC %md
# MAGIC # bd_fda_maude — 04 Genie Setup
# MAGIC
# MAGIC Applies AI-generated table and column comments across all layers.
# MAGIC These comments surface in Genie Space as context for natural-language queries.

# COMMAND ----------

CATALOG = "bd_demo_kam"
SCHEMA  = "bd_fda_maude"

ALL_TABLES = [
    "maude_events_bronze",
    "maude_events_silver",
    "maude_devices_silver",
    "maude_narratives_silver",
    "gold_event_summary",
    "gold_product_risk",
    "gold_outcome_breakdown",
    "gold_manufacturer_comparison",
    "gold_narrative_flagged",
]

# COMMAND ----------

# ── Apply AI-generated table and column comments ───────────────────────────────

for table in ALL_TABLES:
    full = f"{CATALOG}.{SCHEMA}.{table}"
    print(f"\n── {full}")

    # Column comments
    cols = [
        row["col_name"]
        for row in spark.sql(f"DESCRIBE TABLE {full}").collect()
        if row["col_name"] and not row["col_name"].startswith("#")
    ]
    for col in cols:
        try:
            spark.sql(f"""
                ALTER TABLE {full}
                ALTER COLUMN `{col}`
                COMMENT (AI_GENERATE_COLUMN_COMMENT('{full}', '{col}'))
            """)
        except Exception as e:
            print(f"  col [{col}]: {e}")

    # Table comment
    try:
        spark.sql(f"""
            COMMENT ON TABLE {full}
            IS (AI_GENERATE_TABLE_COMMENT('{full}'))
        """)
        print(f"  Table + {len(cols)} column comments applied")
    except Exception as e:
        print(f"  table comment: {e}")

# COMMAND ----------

# ── Grant access to Genie service principal ────────────────────────────────────
# Grants SELECT on all gold and silver tables so Genie can query them.

GENIE_TABLES = [
    "maude_events_silver",
    "maude_devices_silver",
    "maude_narratives_silver",
    "gold_event_summary",
    "gold_product_risk",
    "gold_outcome_breakdown",
    "gold_manufacturer_comparison",
    "gold_narrative_flagged",
]

for table in GENIE_TABLES:
    full = f"{CATALOG}.{SCHEMA}.{table}"
    try:
        spark.sql(f"GRANT SELECT ON TABLE {full} TO `account users`")
        print(f"  Granted SELECT: {table}")
    except Exception as e:
        print(f"  Grant skipped ({table}): {e}")

# COMMAND ----------

# ── Genie Space setup instructions ────────────────────────────────────────────

print("""
╔══════════════════════════════════════════════════════════════════╗
║        CREATE YOUR GENIE SPACE — Step-by-Step                   ║
╚══════════════════════════════════════════════════════════════════╝

1. Open Databricks workspace
2. Left nav → Genie → New Space
3. Name: "FDA MAUDE — BD & Omnicell Safety Analysis"
4. Add these tables:
     bd_demo_kam.bd_fda_maude.gold_event_summary
     bd_demo_kam.bd_fda_maude.gold_product_risk
     bd_demo_kam.bd_fda_maude.gold_outcome_breakdown
     bd_demo_kam.bd_fda_maude.gold_manufacturer_comparison
     bd_demo_kam.bd_fda_maude.gold_narrative_flagged

5. Sample questions to add as trusted assets:
   • "How many adverse events did Becton Dickinson report each year?"
   • "Compare total reports between BD and Omnicell by year"
   • "Which BD products have the highest adverse event rate?"
   • "Show death outcomes trend for both manufacturers"
   • "List all reports with recall in the narrative text"
   • "What is the average report lag in days for each manufacturer?"
   • "Which months had the highest malfunction reports for BD?"
   • "Show product problem rate by year for Omnicell"
   • "Top 10 BD devices by total adverse events"
   • "How many unique device brands does each manufacturer have?"
""")
