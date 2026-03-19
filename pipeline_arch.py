"""
bd_fda_maude — Pipeline Architecture Diagram (matplotlib)
Run: python3 pipeline_arch.py
Requires: pip install matplotlib pillow
Output: bd_fda_maude_architecture.png
"""

import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch
from matplotlib.offsetbox import OffsetImage, AnnotationBbox
from PIL import Image
import numpy as np
import os

ICONS = "/Users/koushik.mandala/bd_fda_maude/icons"

# ── Databricks brand colors ───────────────────────────────────────────────────
DB_RED    = "#FF3621"
DB_DARK   = "#1B1C1D"
DB_BLUE   = "#1976D2"

C_EXT     = "#FFF3E0"   # external / FDA
C_WF      = "#E3F2FD"   # workflow
C_UC      = "#F1F8E9"   # unity catalog
C_VOL     = "#DCEDC8"   # volume (bright green)
C_BRONZE  = "#FFF8E1"   # bronze
C_SILVER  = "#ECEFF1"   # silver
C_GOLD    = "#FFFDE7"   # gold
C_GENIE   = "#F3E5F5"   # genie

BORDER_EXT    = "#EF6C00"
BORDER_WF     = "#1565C0"
BORDER_UC     = "#33691E"
BORDER_VOL    = "#558B2F"
BORDER_BRONZE = "#BF360C"
BORDER_SILVER = "#455A64"
BORDER_GOLD   = "#F57F17"
BORDER_GENIE  = "#6A1B9A"


def load_icon(name, zoom=0.10):
    path = os.path.join(ICONS, f"{name}.png")
    img  = Image.open(path).convert("RGBA")
    return OffsetImage(np.array(img), zoom=zoom)


def add_icon(ax, name, xy, zoom=0.10):
    ab = AnnotationBbox(load_icon(name, zoom), xy,
                        frameon=False, box_alignment=(0.5, 0.5))
    ax.add_artist(ab)


def box(ax, x, y, w, h, fc, ec, lw=1.5, radius=0.015, alpha=1.0):
    rect = FancyBboxPatch((x, y), w, h,
                          boxstyle=f"round,pad=0,rounding_size={radius}",
                          facecolor=fc, edgecolor=ec, linewidth=lw, alpha=alpha,
                          zorder=2)
    ax.add_patch(rect)


def label(ax, x, y, text, size=7, color=DB_DARK, ha="center", va="center",
          weight="normal", wrap=False):
    ax.text(x, y, text, fontsize=size, color=color, ha=ha, va=va,
            fontweight=weight, zorder=5,
            multialignment="center")


def arrow(ax, x0, y0, x1, y1, color="#555555", lw=1.5, label_text="",
          label_size=6, style="->"):
    ax.annotate("", xy=(x1, y1), xytext=(x0, y0),
                arrowprops=dict(arrowstyle=style, color=color, lw=lw),
                zorder=4)
    if label_text:
        mx, my = (x0 + x1) / 2, (y0 + y1) / 2
        ax.text(mx + 0.005, my, label_text, fontsize=label_size,
                color=color, ha="left", va="center", zorder=5,
                style="italic")


# ── Canvas ────────────────────────────────────────────────────────────────────
fig, ax = plt.subplots(figsize=(22, 13))
ax.set_xlim(0, 1)
ax.set_ylim(0, 1)
ax.axis("off")
fig.patch.set_facecolor("white")

# ── Title ─────────────────────────────────────────────────────────────────────
ax.text(0.5, 0.975,
        "bd_fda_maude  —  FDA MAUDE Adverse Event Pipeline",
        fontsize=16, fontweight="bold", color=DB_DARK,
        ha="center", va="top", zorder=10)
ax.text(0.5, 0.952,
        "Databricks Medallion Architecture  |  Catalog: bd_demo_kam  |  Schema: bd_fda_maude  |  Job: 161110291783312",
        fontsize=9, color="#555555", ha="center", va="top", zorder=10)

# ══════════════════════════════════════════════════════════════════════════════
# ROW LAYOUT  (y coordinates, reading top → bottom)
# ══════════════════════════════════════════════════════════════════════════════
#
#  [openFDA API]  →  [UC Volume]  →  [Bronze]  →  [Silver ×3]  →  [Gold ×5]  →  [Genie]  →  [Analyst]
#
#  Databricks Workflow cluster spans the top, notebooks show task sequence

TOP     = 0.92
WF_TOP  = 0.87   # workflow cluster top
WF_BOT  = 0.72   # workflow cluster bottom
UC_TOP  = 0.67   # unity catalog cluster top
UC_BOT  = 0.03

# X columns (centers)
X_FDA    = 0.055
X_VOL    = 0.175
X_BRZ    = 0.310
X_SIL    = 0.450
X_GOLD   = 0.620
X_GENIE  = 0.810
X_USER   = 0.945

# ── Databricks Workspace outer border ─────────────────────────────────────────
box(ax, 0.09, 0.02, 0.89, 0.88, "#F8FBFF", BORDER_WF, lw=2.5, radius=0.02, alpha=0.4)
label(ax, 0.535, 0.91, "Databricks Workspace  —  bd_demo_kam",
      size=10, weight="bold", color=BORDER_WF)

# ── Databricks Workflow cluster ────────────────────────────────────────────────
box(ax, 0.10, WF_BOT - 0.01, 0.87, WF_TOP - WF_BOT + 0.01,
    C_WF, BORDER_WF, lw=2, radius=0.015)
label(ax, 0.535, WF_TOP - 0.012,
      "Databricks Workflow  (Job 161110291783312)  —  Serverless Compute",
      size=9, weight="bold", color=BORDER_WF)

# Notebook nodes inside workflow (evenly spaced)
NB_LABELS = [
    "00_setup\nSchema + Volume",
    "01_pull_to_volume\nQuarterly API pull",
    "02_volume_to_bronze\nSpark → Bronze",
    "03_transform_silver\nClean + Explode",
    "03_transform_gold_v2\n5 Gold tables",
    "05_genie_setup\nAI comments + grants",
]
NB_XS = [0.155, 0.295, 0.435, 0.565, 0.695, 0.825]
NB_Y  = (WF_TOP + WF_BOT) / 2 - 0.005

for i, (nx, nl) in enumerate(zip(NB_XS, NB_LABELS)):
    box(ax, nx - 0.055, NB_Y - 0.042, 0.100, 0.072,
        "white", DB_RED, lw=1.5, radius=0.01)
    add_icon(ax, "notebook", (nx, NB_Y + 0.010), zoom=0.068)
    label(ax, nx, NB_Y - 0.022, nl, size=6.5, color=DB_DARK)
    if i < len(NB_XS) - 1:
        arrow(ax, nx + 0.048, NB_Y, NB_XS[i+1] - 0.052, NB_Y,
              color=DB_RED, lw=1.4)

# ── Unity Catalog outer cluster ────────────────────────────────────────────────
box(ax, 0.10, UC_BOT, 0.77, UC_TOP - UC_BOT,
    C_UC, BORDER_UC, lw=2, radius=0.015)
label(ax, 0.485, UC_TOP - 0.014,
      "Unity Catalog  —  bd_demo_kam.bd_fda_maude",
      size=9, weight="bold", color=BORDER_UC)

DATA_TOP = UC_TOP - 0.03
DATA_BOT = UC_BOT + 0.03
DATA_H   = DATA_TOP - DATA_BOT

# ── UC Volume ─────────────────────────────────────────────────────────────────
VOL_W = 0.115
box(ax, X_VOL - VOL_W/2, DATA_BOT, VOL_W, DATA_H, C_VOL, BORDER_VOL, lw=1.8, radius=0.012)
label(ax, X_VOL, DATA_TOP - 0.016, "UC Volume\n/raw_data",
      size=8, weight="bold", color=BORDER_VOL)
add_icon(ax, "volume", (X_VOL, DATA_BOT + DATA_H * 0.62), zoom=0.085)
label(ax, X_VOL, DATA_BOT + DATA_H * 0.34,
      "becton_dickinson/\n  maude_2021Q1…2026Q1.jsonl\nomnicell/\n  maude_2021Q1…2026Q1.jsonl\n\n21 BD + 9 Omnicell files",
      size=6, color=DB_DARK)

# ── Bronze ────────────────────────────────────────────────────────────────────
BRZ_W = 0.115
box(ax, X_BRZ - BRZ_W/2, DATA_BOT, BRZ_W, DATA_H, C_BRONZE, BORDER_BRONZE, lw=1.8, radius=0.012)
label(ax, X_BRZ, DATA_TOP - 0.016, "Bronze  (raw)",
      size=8, weight="bold", color=BORDER_BRONZE)
add_icon(ax, "bronze", (X_BRZ, DATA_BOT + DATA_H * 0.62), zoom=0.085)
label(ax, X_BRZ, DATA_BOT + DATA_H * 0.34,
      "maude_events_bronze\n\nAll raw fields\n+ audit cols\n\nMERGE on\nreport_number",
      size=6.5, color=DB_DARK)

# ── Silver (3 tables) ─────────────────────────────────────────────────────────
SIL_W  = 0.135
SIL_IH = DATA_H / 3 - 0.012
SIL_LABELS = [
    ("maude_events_silver",     "1 row / MDR report\nDates parsed, flags,\nreport_lag_days"),
    ("maude_devices_silver",    "1 row / device\nin report\nExploded device_raw"),
    ("maude_narratives_silver", "1 row / narrative\ntext block\nExploded mdr_text_raw"),
]
box(ax, X_SIL - SIL_W/2, DATA_BOT, SIL_W, DATA_H, C_SILVER, BORDER_SILVER, lw=1.8, radius=0.012)
label(ax, X_SIL, DATA_TOP - 0.016, "Silver  (cleaned & exploded)",
      size=8, weight="bold", color=BORDER_SILVER)

for i, (sname, sdesc) in enumerate(SIL_LABELS):
    sy = DATA_BOT + DATA_H - (i + 1) * (DATA_H / 3) + 0.007
    box(ax, X_SIL - SIL_W/2 + 0.008, sy, SIL_W - 0.016, SIL_IH,
        "white", BORDER_SILVER, lw=1.2, radius=0.008)
    add_icon(ax, "silver", (X_SIL - SIL_W/2 + 0.028, sy + SIL_IH * 0.55), zoom=0.055)
    label(ax, X_SIL + 0.012, sy + SIL_IH * 0.68, sname,
          size=6, weight="bold", color=BORDER_SILVER)
    label(ax, X_SIL + 0.012, sy + SIL_IH * 0.30, sdesc,
          size=5.8, color=DB_DARK)

# ── Gold (5 tables) ───────────────────────────────────────────────────────────
GOLD_W  = 0.165
GOLD_IH = DATA_H / 5 - 0.010
GOLD_LABELS = [
    ("gold_event_summary",           "Monthly counts\nby mfr + type"),
    ("gold_product_risk",            "Adverse event rate\n+ risk tier by brand"),
    ("gold_outcome_breakdown",       "Patient outcome\ndist. per mfr/yr"),
    ("gold_manufacturer_comparison", "BD vs Omnicell\nannual KPIs"),
    ("gold_narrative_flagged",       "High-risk keyword\nscan on narratives"),
]
box(ax, X_GOLD - GOLD_W/2, DATA_BOT, GOLD_W, DATA_H, C_GOLD, BORDER_GOLD, lw=1.8, radius=0.012)
label(ax, X_GOLD, DATA_TOP - 0.016, "Gold  (business-ready aggregations)",
      size=8, weight="bold", color=BORDER_GOLD)

for i, (gname, gdesc) in enumerate(GOLD_LABELS):
    gy = DATA_BOT + DATA_H - (i + 1) * (DATA_H / 5) + 0.006
    box(ax, X_GOLD - GOLD_W/2 + 0.008, gy, GOLD_W - 0.016, GOLD_IH,
        "white", BORDER_GOLD, lw=1.2, radius=0.008)
    add_icon(ax, "gold", (X_GOLD - GOLD_W/2 + 0.030, gy + GOLD_IH * 0.55), zoom=0.048)
    label(ax, X_GOLD + 0.005, gy + GOLD_IH * 0.68, gname,
          size=6, weight="bold", color=BORDER_GOLD)
    label(ax, X_GOLD + 0.005, gy + GOLD_IH * 0.28, gdesc,
          size=5.8, color=DB_DARK)

# ── openFDA (external, outside workspace) ────────────────────────────────────
EXT_MID = (DATA_TOP + DATA_BOT) / 2
box(ax, X_FDA - 0.048, EXT_MID - 0.12, 0.088, 0.24, C_EXT, BORDER_EXT, lw=2, radius=0.012)
label(ax, X_FDA, EXT_MID + 0.090, "External", size=8, weight="bold", color=BORDER_EXT)
add_icon(ax, "openfda", (X_FDA, EXT_MID + 0.025), zoom=0.082)
label(ax, X_FDA, EXT_MID - 0.050,
      "openFDA API\napi.fda.gov\n/device/event.json\n\nBD + Omnicell\nlast 5 years",
      size=6.5, color=DB_DARK)

# ── Genie Space ───────────────────────────────────────────────────────────────
GENIE_MID = (DATA_TOP + DATA_BOT) / 2
box(ax, X_GENIE - 0.065, GENIE_MID - 0.12, 0.120, 0.24, C_GENIE, BORDER_GENIE, lw=2, radius=0.012)
label(ax, X_GENIE, GENIE_MID + 0.090, "Genie Space", size=8, weight="bold", color=BORDER_GENIE)
add_icon(ax, "genie", (X_GENIE, GENIE_MID + 0.025), zoom=0.090)
label(ax, X_GENIE, GENIE_MID - 0.047,
      "FDA MAUDE\nBD & Omnicell\nSafety Analysis\n\nNatural Language\nQueries",
      size=6.5, color=DB_DARK)

# ── Analyst ───────────────────────────────────────────────────────────────────
USER_MID = (DATA_TOP + DATA_BOT) / 2
add_icon(ax, "user", (X_USER, USER_MID + 0.020), zoom=0.090)
label(ax, X_USER, USER_MID - 0.075, "BD Analyst\n/ Data Team",
      size=7.5, weight="bold", color=DB_DARK)

# ══════════════════════════════════════════════════════════════════════════════
# DATA FLOW ARROWS
# ══════════════════════════════════════════════════════════════════════════════
MID_Y = (DATA_TOP + DATA_BOT) / 2

# FDA → Volume
arrow(ax, X_FDA + 0.042, MID_Y, X_VOL - VOL_W/2 - 0.005, MID_Y,
      color=BORDER_EXT, lw=2.0, label_text="HTTPS GET\nquarterly chunks")

# Volume → Bronze
arrow(ax, X_VOL + VOL_W/2 + 0.005, MID_Y, X_BRZ - BRZ_W/2 - 0.005, MID_Y,
      color=BORDER_BRONZE, lw=2.0, label_text="spark.read.json\n/*/*.jsonl")

# Bronze → Silver (3 arrows, fan out)
SIL_TARGETS = [
    DATA_BOT + DATA_H - 0.5 * (DATA_H / 3),
    DATA_BOT + DATA_H - 1.5 * (DATA_H / 3),
    DATA_BOT + DATA_H - 2.5 * (DATA_H / 3),
]
for i, sy in enumerate(SIL_TARGETS):
    lbl = "" if i != 1 else "from_json\nexplode_outer"
    arrow(ax, X_BRZ + BRZ_W/2 + 0.005, MID_Y, X_SIL - SIL_W/2 - 0.005, sy,
          color=BORDER_SILVER, lw=1.5, label_text=lbl)

# Silver events → Gold (all 5, fan from events_silver row)
SIL_EV_Y = SIL_TARGETS[0]
GOLD_TARGETS = [
    DATA_BOT + DATA_H - 0.5  * (DATA_H / 5),
    DATA_BOT + DATA_H - 1.5  * (DATA_H / 5),
    DATA_BOT + DATA_H - 2.5  * (DATA_H / 5),
    DATA_BOT + DATA_H - 3.5  * (DATA_H / 5),
    DATA_BOT + DATA_H - 4.5  * (DATA_H / 5),
]
for i, gy in enumerate(GOLD_TARGETS):
    lbl = "" if i != 2 else "groupBy\nagg"
    arrow(ax, X_SIL + SIL_W/2 + 0.005, SIL_EV_Y, X_GOLD - GOLD_W/2 - 0.005, gy,
          color=BORDER_GOLD, lw=1.3, label_text=lbl)

# Silver narratives → Gold narrative_flagged (last gold row)
SIL_NAR_Y = SIL_TARGETS[2]
GOLD_NARR_Y = GOLD_TARGETS[4]
arrow(ax, X_SIL + SIL_W/2 + 0.005, SIL_NAR_Y,
      X_GOLD - GOLD_W/2 - 0.005, GOLD_NARR_Y,
      color=BORDER_GOLD, lw=1.3, label_text="join on\nreport_number")

# Gold → Genie (all 5 arrows)
for gy in GOLD_TARGETS:
    arrow(ax, X_GOLD + GOLD_W/2 + 0.005, gy,
          X_GENIE - 0.063, GENIE_MID,
          color=BORDER_GENIE, lw=1.3, style="-|>")

# Genie → Analyst
arrow(ax, X_GENIE + 0.058, GENIE_MID, X_USER - 0.025, USER_MID,
      color=BORDER_GENIE, lw=2.0, label_text="Natural language\nqueries")

# Workflow connect arrows (thin dashed) showing which notebook writes which layer
# These are shown as small "step" indicators below workflow cluster
for nx, layer_x in zip(NB_XS[1:], [X_VOL, X_BRZ, X_SIL, X_GOLD, X_GENIE]):
    ax.annotate("", xy=(layer_x, UC_TOP + 0.005),
                xytext=(nx, WF_BOT - 0.01),
                arrowprops=dict(arrowstyle="-|>", color="#aaaaaa",
                                lw=0.8, linestyle="dashed"),
                zorder=1)

# ── Legend ────────────────────────────────────────────────────────────────────
legend_items = [
    (C_BRONZE, BORDER_BRONZE, "Bronze — raw ingestion"),
    (C_SILVER, BORDER_SILVER, "Silver — cleaned & exploded"),
    (C_GOLD,   BORDER_GOLD,   "Gold   — business aggregations"),
    (C_GENIE,  BORDER_GENIE,  "Genie  — natural language analytics"),
]
for i, (fc, ec, lbl) in enumerate(legend_items):
    lx = 0.895 + 0.000
    ly = 0.60  - i * 0.040
    box(ax, lx, ly - 0.010, 0.014, 0.020, fc, ec, lw=1.2, radius=0.003)
    label(ax, lx + 0.022, ly + 0.000, lbl, size=7, ha="left", color=DB_DARK)

label(ax, 0.895 + 0.007, 0.640, "Layer Legend",
      size=7.5, weight="bold", ha="left", color=DB_DARK)

plt.tight_layout(pad=0.3)
plt.savefig("/Users/koushik.mandala/bd_fda_maude/bd_fda_maude_architecture.png",
            dpi=150, bbox_inches="tight", facecolor="white")
plt.close()
print("Architecture diagram generated: bd_fda_maude_architecture.png")
