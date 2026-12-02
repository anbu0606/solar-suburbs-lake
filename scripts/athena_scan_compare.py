"""Stage 3 evidence: ask the SAME question of the raw CSV and of the cleansed Parquet,
check both give the same answer, and print how many bytes Athena scanned for each
(Athena bills per byte scanned).

Question: how many rooftop solar systems were installed in Australia in 2024?
  A) raw CSV: add up the 12 "<Mon> 2024" columns (the column names come from the
     crawler, so we look them up in the Glue catalog instead of guessing them)
  B) cleansed Parquet: SUM(value) WHERE dataset = ... AND year = 2024

    python scripts/athena_scan_compare.py [--year 2024]
"""

import argparse
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "glue")]

from pipeline_checks.athena import run_query  # noqa: E402
from solar_datasets import classify_column  # noqa: E402


def human(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


def raw_sql(year: int) -> str:
    import boto3

    table = boto3.client("glue").get_table(DatabaseName="solar_raw", Name="solar_pv_installations")["Table"]
    columns = [c["Name"] for c in table["StorageDescriptor"]["Columns"]]
    months = [c for c in columns if classify_column(c).get("year") == year]
    if len(months) != 12:
        raise SystemExit(f"Expected 12 month columns for {year} in the raw table, found {len(months)}")
    # cast to text, drop thousands separators ("1,234"), then to a number
    summed = " + ".join(f"coalesce(try_cast(replace(cast(\"{c}\" AS varchar), ',', '') AS double), 0)" for c in months)
    latest = "(SELECT max(load_date) FROM solar_raw.solar_pv_installations)"
    return f"SELECT sum({summed}) AS installs FROM solar_raw.solar_pv_installations WHERE load_date = {latest}"


def cleansed_sql(year: int) -> str:
    return (
        "SELECT sum(value) AS installs FROM solar_cleansed.installations_monthly "
        f"WHERE dataset = 'solar_pv_installations' AND year = {int(year)}"
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--year", type=int, default=2024)
    args = parser.parse_args()

    lines = [f"Athena scan comparison, {datetime.now():%Y-%m-%d %H:%M}: rooftop solar systems installed in {args.year}"]
    results = {}
    for label, sql in (("A raw CSV (wide)", raw_sql(args.year)), ("B cleansed Parquet (partition + column pruning)", cleansed_sql(args.year))):
        r = run_query(sql)
        answer = float(r.rows[0]["installs"] or 0)
        results[label] = (answer, r.bytes_scanned)
        lines.append(f"{label}: answer {answer:,.0f}, scanned {r.bytes_scanned:,} bytes ({human(r.bytes_scanned)}), "
                     f"{r.elapsed_ms} ms, query id {r.query_id}")
    (a_ans, a_bytes), (b_ans, b_bytes) = results.values()
    lines.append("Same answer: " + ("YES" if abs(a_ans - b_ans) < 0.5 else f"NO ({a_ans} vs {b_ans}): investigate"))
    if a_bytes:
        lines.append(f"Reduction: {100 * (1 - b_bytes / a_bytes):.1f}% less data scanned")
    text = "\n".join(lines)
    print(text)
    out = ROOT / "evidence" / "athena_scan_compare.txt"
    out.parent.mkdir(exist_ok=True)
    out.write_text(text + "\n")


if __name__ == "__main__":
    main()
