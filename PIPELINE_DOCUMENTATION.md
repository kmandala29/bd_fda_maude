# bd_fda_maude — FDA MAUDE Adverse Event Pipeline
### Documentation | Databricks Medallion Architecture

---

## Overview

This pipeline ingests FDA MAUDE (Manufacturer and User Facility Device Experience) adverse event data for **Becton Dickinson** and **Omnicell** covering the **last 5 years**, transforms it through a medallion architecture (Bronze → Silver → Gold), and exposes it via a **Databricks Genie Space** for natural-language analytics.

**Catalog:** `bd_demo_kam`
**Schema:** `bd_fda_maude`
**Job ID:** `161110291783312`
**Source API:** `https://api.fda.gov/device/event.json`

---

## Architecture

![Pipeline Architecture](bd_fda_maude_architecture.png)

The pipeline follows the **Medallion Architecture** pattern on Databricks:

```
openFDA API  →  UC Volume (JSONL)  →  Bronze  →  Silver  →  Gold  →  Genie Space
```

All notebooks run on **Databricks Serverless Compute** and are orchestrated as a single multi-task **Databricks Workflow**.

---

## Pipeline Steps

### Step 0 — Setup (`00_setup.py`)

Creates the Unity Catalog schema and volume if they do not already exist, and ensures the manufacturer subdirectories are present inside the volume.

**Actions:**
- `CREATE SCHEMA IF NOT EXISTS bd_demo_kam.bd_fda_maude`
- `CREATE VOLUME IF NOT EXISTS bd_demo_kam.bd_fda_maude.raw_data`
- `os.makedirs(...)` for `becton_dickinson/` and `omnicell/` under the volume path

**Key path:** `/Volumes/bd_demo_kam/bd_fda_maude/raw_data/`

---

### Step 1 — Pull to Volume (`01_pull_to_volume.py`)

Fetches raw FDA MAUDE event records from the openFDA REST API and writes them as JSONL files to the Unity Catalog Volume.

**Design decisions:**

| Decision | Rationale |
|----------|-----------|
| **Quarterly chunking** | Splits the 5-year window into ~20 quarters per manufacturer (vs ~60 monthly). Reduces API calls by 3× and avoids the 10,000-record hard cap per query. |
| **Manual URL construction** | `requests.params` percent-encodes `:` and `[` which breaks Lucene query syntax. The URL is built by hand using `.replace(" ", "+")` to preserve the search operators. |
| **PAGE_LIMIT = 100** | Conservative page size to stay well under rate limits on shared cloud IPs. |
| **SLEEP_SEC = 2.5** | Keeps request rate below the 40 req/min openFDA limit (24 req/min effective). |
| **Exponential back-off** | On 403 (rate limited), sleeps 60 seconds before retry. Other errors use `min(2^attempt, 60)` seconds. |
| **Idempotent file writes** | Skips a quarter if the JSONL file already exists and is non-empty. Safe to re-run without re-fetching. |
| **Audit fields per record** | Each record is enriched with `_manufacturer_key`, `_chunk_id`, `_page_num`, `_ingest_ts` before writing. |

**Output files:**
```
/Volumes/bd_demo_kam/bd_fda_maude/raw_data/
  becton_dickinson/
    maude_2021Q1.jsonl
    maude_2021Q2.jsonl
    ...
    maude_2026Q1.jsonl
  omnicell/
    maude_2021Q1.jsonl
    ...
```

---

### Step 2 — Volume to Bronze (`02_volume_to_bronze.py`)

Reads all JSONL files from the UC Volume using Spark and writes a flattened Bronze Delta table.

**Actions:**
- `spark.read.json("/Volumes/.../raw_data/*/*.jsonl")` — reads all manufacturers in one pass
- Flattens nested `device[0]` and `patient[0]` structs
- Preserves nested arrays (`device`, `mdr_text`, `patient`) as JSON strings for Silver to explode later
- Casts `medical_specialty_description` to string (openFDA returns it inconsistently as string or array)
- Computes `event_year` and `event_month` from the raw `date_received` string for partitioning
- **Idempotent MERGE** — `CREATE TABLE IF NOT EXISTS ... AS SELECT * WHERE 1=0` followed by `MERGE INTO ... WHEN NOT MATCHED THEN INSERT *` on `report_number`, preventing duplicates on re-runs

**Output table:** `bd_demo_kam.bd_fda_maude.maude_events_bronze`

---

### Step 3 — Transform Silver (`03_transform_silver.py`)

Reads the Bronze table and produces three normalised Silver tables, one entity type per table.

#### `maude_events_silver` — one row per MDR report
- Deduplicates on `report_number` (keeps most recent ingestion)
- Parses raw `yyyyMMdd` date strings to proper `DateType` columns
- Derives boolean flag columns: `is_adverse_event`, `is_product_problem`, `is_implant`
- Computes `report_lag_days` = `datediff(date_received, date_of_event)`
- Partitioned by `_manufacturer_key`, `event_year`

#### `maude_devices_silver` — one row per device within a report
- Parses the `device_raw` JSON string using a typed schema with `from_json`
- Explodes the device array with `explode_outer` (preserves reports with no device records)
- Extracts `openfda` sub-fields: `device_class`, `device_name`, `medical_specialty`, `regulation_number`
- Deduplicates on `(report_number, device_sequence_no)`
- Partitioned by `_manufacturer_key`

#### `maude_narratives_silver` — one row per narrative text block
- Parses `mdr_text_raw` JSON using a typed schema
- Explodes narrative text blocks with `explode_outer`
- Filters out null and empty narrative texts
- Partitioned by `_manufacturer_key`

---

### Step 4 — Transform Gold (`03_transform_gold_v2.py`)

Produces five business-ready aggregation tables from Silver, each answering a specific analytical question.

#### `gold_event_summary`
Monthly event counts grouped by manufacturer, year, month, and event type. Includes adverse event count, product problem count, and average report lag days.

#### `gold_product_risk`
Adverse event rate by brand/device, computed as `adverse_events / total_reports * 100`. Assigns a **risk tier** (High ≥ 50%, Medium ≥ 20%, Low < 20%). Shows first and last report date per product.

#### `gold_outcome_breakdown`
Patient outcome distribution per manufacturer and year. Decodes the numeric outcome codes from the FDA standard:

| Code | Label |
|------|-------|
| 1 | Death |
| 2 | Life Threatening |
| 3 | Hospitalization |
| 4 | Disability |
| 5 | Congenital Anomaly |
| 6 | Required Intervention |
| 7 | Other |

Uses `from_json` + `explode_outer` on the `patient_outcome` array.

#### `gold_manufacturer_comparison`
Side-by-side annual KPIs for Becton Dickinson vs Omnicell: total reports, deaths, injuries, malfunctions, adverse event rate %, product problem rate %, distinct products, and average report lag.

#### `gold_narrative_flagged`
Full-text keyword scan of all narrative records. Filters for reports containing high-risk terms such as `death`, `fatal`, `sepsis`, `recall`, `failure`, etc. Adds a `matched_keywords` column listing every keyword found in each narrative.

**Design note:** To avoid an `AMBIGUOUS_REFERENCE` error on `date_received` (present in both `maude_events_silver` and `maude_narratives_silver`), both tables are projected to only the required columns before joining.

---

### Step 5 — Genie Setup (`05_genie_setup.py`)

Applies AI-generated documentation and access controls to all pipeline tables.

**Actions:**
- Iterates over all Bronze, Silver, and Gold tables
- Calls `AI_GENERATE_COLUMN_COMMENT(table, column)` for every column in each table — surfaces schema context inside Genie Space
- Calls `AI_GENERATE_TABLE_COMMENT(table)` for each table
- Grants `SELECT` on all Silver and Gold tables to `account users`, enabling Genie Space to query them

**Genie Space configuration:**
Name: `FDA MAUDE — BD & Omnicell Safety Analysis`
Tables added: all 5 Gold tables

---

## Tables Reference

### Bronze
| Table | Rows (approx.) | Description |
|-------|----------------|-------------|
| `maude_events_bronze` | ~60,000 | Raw FDA records, flattened, one row per report |

### Silver
| Table | Rows (approx.) | Description |
|-------|----------------|-------------|
| `maude_events_silver` | ~60,000 | Cleaned reports, parsed dates, computed flags |
| `maude_devices_silver` | ~80,000 | One row per device per report |
| `maude_narratives_silver` | ~90,000 | One row per narrative text block |

### Gold
| Table | Description |
|-------|-------------|
| `gold_event_summary` | Monthly report counts by manufacturer + event type |
| `gold_product_risk` | Adverse event rate + risk tier by brand/device |
| `gold_outcome_breakdown` | Patient outcome distribution per manufacturer/year |
| `gold_manufacturer_comparison` | BD vs Omnicell annual side-by-side KPIs |
| `gold_narrative_flagged` | Reports with high-risk keyword matches |

---

## Key Technical Decisions

### Why quarterly chunks instead of monthly?
The openFDA API enforces a hard cap of 10,000 records per query (`skip + limit ≤ 10,000`). Using quarterly windows (20 per manufacturer) rather than monthly (60) reduces API calls by 3× while keeping each window well under the cap. The `SLEEP_SEC = 2.5` rate limiter stays well under the 40 req/min openFDA limit.

### Why manual URL construction?
The Python `requests` library's `params=` argument percent-encodes special characters (`:` → `%3A`, `[` → `%5B`). The openFDA API uses Lucene query syntax which requires these characters to be literal. The URL is constructed manually with `manufacturer.replace(" ", "+")` to encode spaces only.

### Why MERGE instead of overwrite for Bronze?
The Bronze layer uses an idempotent `MERGE INTO ... WHEN NOT MATCHED THEN INSERT *` on `report_number`. This means the Bronze table can be updated incrementally without re-processing the entire history, and re-running the pipeline after a partial failure is safe.

### Why separate Silver tables instead of one wide table?
FDA MAUDE records are deeply nested — each report can have multiple devices and multiple narrative text blocks. Exploding these arrays in a single table would multiply row counts unpredictably. Separating into three Silver tables (events, devices, narratives) keeps each table at a predictable granularity and simplifies downstream Gold queries.

### Why `cast("string")` for `medical_specialty_description`?
The openFDA API returns `medical_specialty_description` as an array in some responses and as a plain string in others. Casting to string after Spark schema inference avoids a `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE` error.

---

## Running the Pipeline

### Full run (from scratch)
```bash
databricks jobs run-now 161110291783312
```

### Monitoring
```bash
databricks jobs list-runs --job-id 161110291783312
databricks jobs get-run <RUN_ID>
```

### Re-running individual steps
Each notebook is idempotent:
- **Pull**: skips quarters already on disk (file exists + non-empty)
- **Bronze**: `MERGE INTO` deduplicates on `report_number`
- **Silver/Gold**: `mode("overwrite")` — always rebuilds from current Bronze

### Regenerating the architecture diagram
```bash
cd /Users/koushik.mandala/bd_fda_maude
python3 pipeline_arch.py
```
Requires `pip install diagrams graphviz`.

---

## Workspace Paths

| Asset | Path |
|-------|------|
| Notebooks | `/Users/koushik.mandala@databricks.com/bd_fda_maude/` |
| Volume | `/Volumes/bd_demo_kam/bd_fda_maude/raw_data/` |
| Catalog | `bd_demo_kam` |
| Schema | `bd_demo_kam.bd_fda_maude` |
| Job | ID `161110291783312` |

---

## Genie Space — Sample Questions

Once the Genie Space is created with the five Gold tables, analysts can ask questions like:

- "How many adverse events did Becton Dickinson report each year?"
- "Compare total reports between BD and Omnicell by year"
- "Which BD products have the highest adverse event rate?"
- "Show death outcomes trend for both manufacturers"
- "List all reports with recall in the narrative text"
- "What is the average report lag in days for each manufacturer?"
- "Which months had the highest malfunction reports for BD?"
- "Show product problem rate by year for Omnicell"
- "Top 10 BD devices by total adverse events"
- "How many unique device brands does each manufacturer have?"
