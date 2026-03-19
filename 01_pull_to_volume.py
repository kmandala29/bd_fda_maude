# Databricks notebook source
# MAGIC %md
# MAGIC # bd_fda_maude — 01 Pull to Volume
# MAGIC
# MAGIC Pulls FDA MAUDE adverse event data from openFDA API for:
# MAGIC - **Becton Dickinson** and **Omnicell** — last 5 years
# MAGIC
# MAGIC Saves one JSONL file per calendar quarter per manufacturer to UC Volume:
# MAGIC ```
# MAGIC /Volumes/bd_demo_kam/bd_fda_maude/raw_data/
# MAGIC   becton_dickinson/maude_2021Q1.jsonl
# MAGIC   becton_dickinson/maude_2021Q2.jsonl
# MAGIC   ...
# MAGIC   omnicell/maude_2021Q1.jsonl
# MAGIC   ...
# MAGIC ```
# MAGIC Each line in a JSONL file is one raw FDA MAUDE event record (with audit fields).
# MAGIC ~20 chunks per manufacturer (quarterly) vs ~60 (monthly) — 3× faster pull.

# COMMAND ----------

import json
import logging
import os
import time
import requests
from datetime import date, datetime, timezone

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

# ── Config ────────────────────────────────────────────────────────────────────

CATALOG     = "bd_demo_kam"
SCHEMA      = "bd_fda_maude"
VOLUME      = "raw_data"
VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
BASE_URL    = "https://api.fda.gov/device/event.json"

PAGE_LIMIT = 100    # conservative page size to avoid cloud-IP rate limits
SLEEP_SEC  = 2.5   # well under 40 req/min; extra buffer for shared IPs

END_DATE   = date.today()
START_DATE = date(END_DATE.year - 5, END_DATE.month, END_DATE.day)

MANUFACTURERS = [
    ("becton dickinson", "becton_dickinson"),
    ("omnicell",         "omnicell"),
]

print(f"Volume path : {VOLUME_PATH}")
print(f"Date range  : {START_DATE} → {END_DATE}")
print(f"Manufacturers: {[m[1] for m in MANUFACTURERS]}")

# COMMAND ----------

# ── Helpers ───────────────────────────────────────────────────────────────────

def quarter_windows(start: date, end: date):
    """Yield (window_start, window_end, chunk_id) for every calendar quarter.
    Q1=Jan-Mar, Q2=Apr-Jun, Q3=Jul-Sep, Q4=Oct-Dec.
    chunk_id format: '2021Q1', '2021Q2', etc.
    ~20 chunks per manufacturer vs ~60 monthly — 3× faster pull.
    """
    QUARTER_STARTS = {1: (1, 1), 2: (4, 1), 3: (7, 1), 4: (10, 1)}
    QUARTER_ENDS   = {1: (3, 31), 2: (6, 30), 3: (9, 30), 4: (12, 31)}

    # Find starting quarter
    q = (start.month - 1) // 3 + 1
    y = start.year

    while True:
        qm_start, qd_start = QUARTER_STARTS[q]
        qm_end,   qd_end   = QUARTER_ENDS[q]
        w_start = date(y, qm_start, qd_start)
        w_end   = date(y, qm_end,   qd_end)

        if w_start > end:
            break

        w_start  = max(w_start, start)
        w_end    = min(w_end, end)
        chunk_id = f"{y:04d}Q{q}"
        yield w_start, w_end, chunk_id

        q += 1
        if q > 4:
            q, y = 1, y + 1


def build_url(manufacturer: str, date_from: str, date_to: str,
              skip: int, limit: int) -> str:
    """
    Manually build openFDA URL — spaces become + so Lucene syntax ( : [ ] )
    is preserved. Do NOT use requests.params (it percent-encodes : and [ ]).
    No quotes around manufacturer name to avoid encoding issues with ".
    """
    mfr_encoded = manufacturer.replace(" ", "+")
    search = (
        f"device.manufacturer_d_name:{mfr_encoded}"
        f"+AND+date_received:[{date_from}+TO+{date_to}]"
    )
    url = f"{BASE_URL}?search={search}&limit={limit}&skip={skip}"
    return url


def fetch(url: str, max_retries: int = 5) -> dict:
    """HTTP GET with exponential back-off. Returns {} on 404/no-results."""
    for attempt in range(1, max_retries + 1):
        try:
            resp = requests.get(
                url,
                headers={"User-Agent": "Mozilla/5.0 (compatible; bd-maude/1.0)"},
                timeout=30,
            )
            if resp.status_code == 404:
                try:
                    body = resp.json()
                    if body.get("error", {}).get("code") == "NOT_FOUND":
                        return {}
                except Exception:
                    pass
                return {}
            resp.raise_for_status()
            return resp.json()
        except requests.HTTPError as e:
            code = e.response.status_code
            # 403 = rate limited / IP throttled — back off hard
            wait = 60 if code == 403 else min(2 ** attempt, 60)
            log.warning("HTTP %s attempt %d/%d url=%s — retry in %ds",
                        code, attempt, max_retries, url[:80], wait)
            if attempt == max_retries:
                raise
            time.sleep(wait)
        except Exception as exc:
            wait = min(2 ** attempt, 60)
            log.warning("Error attempt %d/%d: %s — retry in %ds", attempt, max_retries, exc, wait)
            if attempt == max_retries:
                raise
            time.sleep(wait)
    return {}

# COMMAND ----------

# ── Main pull loop ─────────────────────────────────────────────────────────────

summary = []

for mfr_query, mfr_key in MANUFACTURERS:
    print(f"\n{'='*60}")
    print(f"  {mfr_query.title()}  ({mfr_key})")
    print(f"{'='*60}")

    mfr_dir = f"{VOLUME_PATH}/{mfr_key}"
    os.makedirs(mfr_dir, exist_ok=True)

    mfr_records = 0
    mfr_files   = 0

    for w_start, w_end, chunk_id in quarter_windows(START_DATE, END_DATE):
        label    = f"{mfr_key}/{chunk_id}"
        out_file = f"{mfr_dir}/maude_{chunk_id}.jsonl"

        # ── Idempotent: skip months already on disk ────────────────────────────
        if os.path.exists(out_file) and os.path.getsize(out_file) > 0:
            lines = sum(1 for _ in open(out_file))
            print(f"  {label}: already exists ({lines:,} records) — skipping")
            mfr_records += lines
            mfr_files   += 1
            continue

        # ── Probe total for this month ─────────────────────────────────────────
        probe_url = build_url(mfr_query,
                              w_start.strftime("%Y%m%d"),
                              w_end.strftime("%Y%m%d"),
                              skip=0, limit=1)
        print(f"  DEBUG url: {probe_url}")
        probe = fetch(probe_url)
        total = (probe.get("meta") or {}).get("results", {}).get("total", 0)
        time.sleep(SLEEP_SEC)

        if total == 0:
            print(f"  {label}: 0 records")
            continue

        if total > 9000:
            print(f"  WARNING {label}: {total:,} records — near 10K cap!")

        # ── Paginate and write JSONL ───────────────────────────────────────────
        chunk_count = 0
        ingest_ts   = datetime.now(timezone.utc).isoformat()
        page_num    = 0

        with open(out_file, "w") as fout:
            for skip in range(0, min(total, 9001), PAGE_LIMIT):
                page_data = fetch(
                    build_url(mfr_query,
                              w_start.strftime("%Y%m%d"),
                              w_end.strftime("%Y%m%d"),
                              skip=skip, limit=PAGE_LIMIT)
                )
                records = page_data.get("results", [])
                if not records:
                    break

                page_num += 1
                for rec in records:
                    rec["_manufacturer_key"] = mfr_key
                    rec["_chunk_id"]         = chunk_id
                    rec["_page_num"]         = page_num
                    rec["_ingest_ts"]        = ingest_ts
                    fout.write(json.dumps(rec) + "\n")

                chunk_count += len(records)
                time.sleep(SLEEP_SEC)

        mfr_records += chunk_count
        mfr_files   += 1
        print(f"  {label}: {chunk_count:,} records → {out_file}")

    summary.append({
        "manufacturer": mfr_key,
        "files":        mfr_files,
        "records":      mfr_records,
    })
    print(f"\n  [{mfr_key}] {mfr_files} files | {mfr_records:,} records")

# COMMAND ----------

# ── Summary ───────────────────────────────────────────────────────────────────

print(f"\n{'Manufacturer':<25} {'Files':>8} {'Records':>12}")
print("-" * 47)
for s in summary:
    print(f"  {s['manufacturer']:<23} {s['files']:>8} {s['records']:>12,}")

print(f"\nAll raw files stored in: {VOLUME_PATH}")
print("Next step → run 02_volume_to_bronze")
