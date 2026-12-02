"""Stage 2: land the Clean Energy Regulator (CER) postcode files in the S3 raw layer.

For each dataset in glue/solar_datasets.py:
  1. Get the CSV: download it from cer.gov.au (default) or take it from a local
     folder (--source-dir data), e.g. if you downloaded the files in a browser.
  2. Check it really is the CSV we expect (a postcode column + month columns).
  3. Measure it for the manifest: rows, month columns, first/last month, and the
     regulator's OWN totals (the "Total ..." column minus the 2001-2010 "Historic"
     column). Reconciliation later proves our cleansed data adds up to exactly that.
  4. Upload the file as published (the raw layer never edits data). One exception:
     a file that is not UTF-8 (CER published one in Windows-1252) is re-encoded to
     UTF-8, because Glue's CSV reader only understands UTF-8. The characters stay the
     same; the manifest records the original encoding and the original file's sha256.
       raw/cer/<dataset>/load_date=YYYY-MM-DD/<slug>.csv     <- crawled
       raw/_manifests/load_date=YYYY-MM-DD/<dataset>.json    <- counts + totals

Dry run (no AWS):  python -m ingest.land_raw --source-dir data --local-out out
Real run:          python -m ingest.land_raw --bucket <lake-bucket>
Only some files:   python -m ingest.land_raw --bucket <lake> --datasets solar_pv_installations,solar_pv_capacity
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import io
import json
import sys
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "glue"))
from solar_datasets import BY_NAME, CER_BASE_URL, DATASET_NAMES, parse_header  # noqa: E402

RAW_PREFIX = "raw/cer"
MANIFEST_PREFIX = "raw/_manifests"
USER_AGENT = "solar-suburbs-lake/1.0 (learning project; contact via GitHub)"


def decode_csv(payload: bytes) -> str:
    """Most CER files are UTF-8, but at least one is Windows-1252 (a non-breaking
    space, byte 0xA0, in its header). Try UTF-8 first, then fall back."""
    for encoding in ("utf-8-sig", "cp1252", "latin-1"):
        try:
            return payload.decode(encoding)
        except UnicodeDecodeError:
            continue
    raise ValueError("Could not decode the CSV")  # unreachable: latin-1 accepts any byte


def to_utf8(payload: bytes) -> tuple[bytes, str]:
    """Return (bytes to store, original encoding). UTF-8 files come back unchanged."""
    try:
        payload.decode("utf-8")
        return payload, "utf-8"
    except UnicodeDecodeError:
        return decode_csv(payload).encode("utf-8"), "cp1252"


def _number(text: str) -> float | None:
    text = (text or "").strip().replace(",", "")
    if text == "":
        return None
    try:
        return float(text)
    except ValueError:
        return None


def fetch(slug: str, source_dir: Path | None = None, timeout: int = 60) -> bytes:
    """Return the CSV bytes, from a local folder if given, else from cer.gov.au."""
    if source_dir:
        candidates = [source_dir / f"{slug}.csv"] + sorted(source_dir.glob(f"*{slug}*.csv"))
        for path in candidates:
            if path.exists():
                return path.read_bytes()
        raise FileNotFoundError(f"{slug}.csv not found in {source_dir}")
    request = urllib.request.Request(CER_BASE_URL + slug, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310 (fixed https host)
        return response.read()


def profile(payload: bytes) -> dict:
    """Read the wide CSV once and measure it. Raises if it isn't the expected file."""
    text = decode_csv(payload)
    if text.lstrip().startswith("<"):
        raise ValueError("Got an HTML page, not a CSV. Download the file manually into data/ and use --source-dir")
    reader = csv.reader(io.StringIO(text))
    header = next(reader)
    parsed = parse_header(header)
    index = {name: i for i, name in enumerate(header)}
    month_idx = [index[m["column"]] for m in parsed["months"]]
    total_idx = index.get(parsed["total"]) if parsed["total"] else None
    hist_idx = index.get(parsed["historic"]) if parsed["historic"] else None

    rows = cells = 0
    monthly_sum = published_total = 0.0
    for record in reader:
        if not record or not record[index[parsed["postcode"]]].strip():
            continue
        rows += 1
        for i in month_idx:
            text = record[i].strip() if i < len(record) else ""
            if text:
                cells += 1  # every published (non-empty) cell must reach cleansed or rejected
                monthly_sum += _number(text) or 0.0
        if total_idx is not None and total_idx < len(record):
            published_total += (_number(record[total_idx]) or 0.0) - (
                (_number(record[hist_idx]) or 0.0) if hist_idx is not None else 0.0
            )
    first, last = parsed["months"][0], parsed["months"][-1]
    return {
        "rows": rows,
        "month_columns": len(month_idx),
        "non_empty_cells": cells,
        "first_month": f"{first['year']}-{first['month']:02d}",
        "last_month": f"{last['year']}-{last['month']:02d}",
        "unit": last["unit"],
        "sum_of_month_cells": round(monthly_sum, 3),
        # The regulator's own figure: Total column minus the 2001-2010 Historic column.
        "published_monthly_total": round(published_total, 3) if total_idx is not None else None,
        "header_columns": len(header),
    }


def land(
    load_date: str | None = None,
    bucket: str | None = None,
    local_out: str | Path | None = None,
    source_dir: str | Path | None = None,
    datasets: list[str] | None = None,
    s3_client=None,
    fetcher=fetch,
) -> dict:
    """Land the chosen datasets. Returns {dataset: manifest} (Airflow passes it on via XCom)."""
    load_date = load_date or dt.date.today().isoformat()
    dt.date.fromisoformat(load_date)
    names = datasets or DATASET_NAMES
    unknown = sorted(set(names) - set(DATASET_NAMES))
    if unknown:
        raise ValueError(f"Unknown dataset(s): {unknown}. Known: {DATASET_NAMES}")
    if not bucket and not local_out:
        raise ValueError("Give --bucket (upload to S3) and/or --local-out (dry run)")
    if bucket and s3_client is None:
        import boto3

        s3_client = boto3.client("s3")

    results = {}
    for name in names:
        spec = BY_NAME[name]
        source = fetcher(spec["slug"], Path(source_dir) if source_dir else None)
        payload, source_encoding = to_utf8(source)
        manifest = {
            "dataset": name,
            "technology": spec["technology"],
            "measure": spec["measure"],
            "source": CER_BASE_URL + spec["slug"],
            "licence": "CC BY 4.0, Clean Energy Regulator",
            "load_date": load_date,
            "sha256": hashlib.sha256(payload).hexdigest(),
            "source_sha256": hashlib.sha256(source).hexdigest(),
            "source_encoding": source_encoding,
            "bytes": len(payload),
            "landed_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
            **profile(payload),
        }
        keys = {
            "csv": f"{RAW_PREFIX}/{name}/load_date={load_date}/{spec['slug']}.csv",
            "manifest": f"{MANIFEST_PREFIX}/load_date={load_date}/{name}.json",
        }
        body = json.dumps(manifest, indent=2).encode("utf-8")
        if local_out:
            for key, data in ((keys["csv"], payload), (keys["manifest"], body)):
                target = Path(local_out) / key
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(data)
        if bucket:
            s3_client.put_object(Bucket=bucket, Key=keys["csv"], Body=payload, ContentType="text/csv")
            s3_client.put_object(Bucket=bucket, Key=keys["manifest"], Body=body, ContentType="application/json")
        manifest["s3_keys"] = keys
        results[name] = manifest
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bucket", help="Lake bucket name (terraform output lake_bucket)")
    parser.add_argument("--local-out", help="Also write everything to this local folder")
    parser.add_argument("--source-dir", help="Read the CSVs from this folder instead of downloading")
    parser.add_argument("--load-date", help="YYYY-MM-DD, defaults to today")
    parser.add_argument("--datasets", help="Comma-separated subset, e.g. solar_pv_installations,battery_installations")
    args = parser.parse_args()
    chosen = [d.strip() for d in args.datasets.split(",")] if args.datasets else None
    results = land(args.load_date, args.bucket, args.local_out, args.source_dir, chosen)
    for name, m in results.items():
        print(f"{name:34} rows={m['rows']:>5} months={m['first_month']}..{m['last_month']} "
              f"monthly_total={m['published_monthly_total']} {m['unit']}")


if __name__ == "__main__":
    main()
