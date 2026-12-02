"""The list of Clean Energy Regulator (CER) files this project ingests.

Single source of truth: the landing script, the Glue job, the tests and the
reconciliation all read this list. Add a file here and every stage picks it up.

Source: CER "Small-scale installation postcode data" (monthly), CC BY 4.0
https://cer.gov.au/markets/reports-and-data/small-scale-installation-postcode-data

Each file is WIDE: one row per postcode, one column per month, e.g.
    Small Unit Installation Postcode, Historic Total ... (2001 - 2010),
    Jan 2011 - Installation Quantity, ..., Sep 2026 - Installation Quantity,
    Total Installation Quantity
"""

from __future__ import annotations

import re

CER_BASE_URL = "https://cer.gov.au/document/"

# dataset = our name (also the S3 folder and the raw table name)
# technology / measure = what the numbers mean once we unpivot them
DATASETS = [
    {"dataset": "solar_pv_installations", "technology": "solar_pv", "measure": "installations",
     "slug": "sgu-solar-installations-2011-to-present-and-totals"},
    {"dataset": "solar_pv_capacity", "technology": "solar_pv", "measure": "capacity",
     "slug": "sgu-solar-capacity-2011-to-present-and-totals"},
    {"dataset": "battery_installations", "technology": "battery", "measure": "installations",
     "slug": "sgu-battery-installations-2011-to-present-and-totals"},
    {"dataset": "battery_capacity", "technology": "battery", "measure": "capacity",
     "slug": "sgu-battery-capacity-2011-to-present-and-totals"},
    {"dataset": "solar_water_heater_installations", "technology": "solar_water_heater", "measure": "installations",
     "slug": "swh-solar-installations-2011-to-present-and-totals"},
    {"dataset": "heat_pump_installations", "technology": "air_source_heat_pump", "measure": "installations",
     "slug": "swh-air-source-heat-pump-installations-2011-to-present-and-totals"},
    {"dataset": "wind_installations", "technology": "small_wind", "measure": "installations",
     "slug": "sgu-wind-installations-2011-to-present-and-totals"},
    {"dataset": "wind_capacity", "technology": "small_wind", "measure": "capacity",
     "slug": "sgu-wind-capacity-2011-to-present-and-totals"},
    {"dataset": "hydro_installations", "technology": "small_hydro", "measure": "installations",
     "slug": "sgu-hydro-installations-2011-to-present-and-totals"},
    {"dataset": "hydro_capacity", "technology": "small_hydro", "measure": "capacity",
     "slug": "sgu-hydro-capacity-2011-to-present-and-totals"},
]

DATASET_NAMES = [d["dataset"] for d in DATASETS]
TECHNOLOGIES = sorted({d["technology"] for d in DATASETS})
BY_NAME = {d["dataset"]: d for d in DATASETS}


# ---------------------------------------------------------------------------
# Header parsing (plain Python, shared by landing, Glue and tests)
# ---------------------------------------------------------------------------

MONTHS = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"]
_MONTH_RE = re.compile(r"^(" + "|".join(MONTHS) + r")\s+(\d{4})\b(.*)$")


def normalise(name: str) -> str:
    """'Jan 2011 - Rated Power Output in kW' and the crawler's
    'jan_2011___rated_power_output_in_kw' both become 'jan 2011 rated power output in kw'."""
    return re.sub(r"[^a-z0-9]+", " ", str(name).lower()).strip()


def unit_from(text: str) -> str | None:
    words = normalise(text).split()
    if "kwh" in words:
        return "kWh"
    if "kw" in words:
        return "kW"
    if "quantity" in words:
        return "count"
    return None


def classify_column(name: str) -> dict:
    """What is this column? postcode / historic / total / month (with year, month, unit) / other."""
    norm = normalise(name)
    if "postcode" in norm:
        return {"kind": "postcode"}
    if norm.startswith("historic"):
        return {"kind": "historic"}
    if norm.startswith("total"):
        return {"kind": "total"}
    match = _MONTH_RE.match(norm)
    if match:
        return {
            "kind": "month",
            "year": int(match.group(2)),
            "month": MONTHS.index(match.group(1)) + 1,
            "unit": unit_from(match.group(3)),
        }
    return {"kind": "other"}


def parse_header(columns) -> dict:
    """Map a whole header: which column is the postcode, which are months, etc."""
    parsed = {"postcode": None, "historic": None, "total": None, "months": []}
    for col in columns:
        info = classify_column(col)
        if info["kind"] == "month":
            parsed["months"].append({"column": col, **{k: info[k] for k in ("year", "month", "unit")}})
        elif info["kind"] in ("postcode", "historic", "total") and parsed[info["kind"]] is None:
            parsed[info["kind"]] = col
    if parsed["postcode"] is None:
        raise ValueError("No postcode column found in header")
    if not parsed["months"]:
        raise ValueError("No month columns (e.g. 'Jan 2011 - Installation Quantity') found in header")
    parsed["months"].sort(key=lambda m: (m["year"], m["month"]))
    return parsed
