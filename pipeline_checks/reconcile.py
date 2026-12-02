"""Stage 5: reconciliation and data-quality checks. Fails loudly.

For every dataset landed in this load, prove nothing was lost or invented:

    manifest rows (postcodes in the CER file)  == raw rows in Athena          (crawler saw it all)
    manifest non-empty cells                    == cleansed cells + rejected   (Glue lost nothing)
    sum of cleansed values                      == CER's own published total   (numbers are right)

Then across the whole lake: no NULL keys, no duplicate (dataset, postcode, year, month),
reject rate under 1%, and the curated mart adds up to the cleansed installations.

Every run publishes CloudWatch metric SolarSuburbsLake/DataQualityFailures
(0 = all good). A CloudWatch alarm (alerting.tf) emails you when it is >= 1.
Then we raise, so the Airflow task goes red too.

CLI (no Airflow needed):
    python -m pipeline_checks.reconcile --load-date 2026-10-25
"""

from __future__ import annotations

import argparse
import json
import os
import re

from pipeline_checks.athena import run_query

RAW_DB = "solar_raw"
CLEANSED = "solar_cleansed.installations_monthly"
REJECTED = "solar_cleansed.installations_rejected"
MART = "solar_curated.mart_state_monthly"
METRIC_NAMESPACE = "SolarSuburbsLake"
METRIC_NAME = "DataQualityFailures"
_SAFE = re.compile(r"^[a-z0-9_]+$")


class DataQualityError(Exception):
    pass


def _date(value: str) -> str:
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        raise ValueError(f"bad load_date {value!r}")
    return value


def _name(value: str) -> str:
    if not _SAFE.match(value):
        raise ValueError(f"bad dataset name {value!r}")
    return value


def dataset_queries(load_date: str, dataset: str) -> dict[str, str]:
    d, ds = _date(load_date), _name(dataset)
    return {
        "raw_rows": f"SELECT count(*) AS n FROM {RAW_DB}.{ds} WHERE load_date = '{d}'",
        "cleansed": (
            f"SELECT count(*) AS n, coalesce(sum(value), 0) AS total FROM {CLEANSED} "
            f"WHERE dataset = '{ds}' AND source_load_date = '{d}'"
        ),
        "rejected": f"SELECT count(*) AS n FROM {REJECTED} WHERE source_load_date = '{d}' AND dataset = '{ds}'",
    }


GLOBAL_QUERIES = {
    "null_keys": (
        f"SELECT count(*) AS n FROM {CLEANSED} "
        "WHERE postcode IS NULL OR state IS NULL OR month IS NULL OR value IS NULL"
    ),
    "duplicate_keys": (
        f"SELECT count(*) AS n FROM (SELECT dataset, postcode, year, month FROM {CLEANSED} "
        "GROUP BY dataset, postcode, year, month HAVING count(*) > 1)"
    ),
    "cleansed_installations": f"SELECT coalesce(sum(value), 0) AS n FROM {CLEANSED} WHERE measure = 'installations'",
    "mart_installations": f"SELECT coalesce(sum(installations), 0) AS n FROM {MART}",
}


def evaluate_dataset(name: str, manifest: dict, counts: dict, max_reject_ratio: float = 0.01) -> list[str]:
    """Pure logic (unit-tested): human-readable failures for one dataset."""
    failures = []
    if counts["raw_rows"] != manifest["rows"]:
        failures.append(f"{name}: raw rows in Athena ({counts['raw_rows']}) != postcodes landed ({manifest['rows']})")
    expected = manifest["non_empty_cells"]
    got = counts["cleansed_cells"] + counts["rejected_cells"]
    if got != expected:
        failures.append(f"{name}: cleansed ({counts['cleansed_cells']}) + rejected ({counts['rejected_cells']}) != published cells ({expected})")
    if expected and counts["rejected_cells"] / expected > max_reject_ratio:
        failures.append(f"{name}: reject rate {counts['rejected_cells'] / expected:.2%} above {max_reject_ratio:.0%}")
    published = manifest.get("published_monthly_total")
    if published is not None:
        tolerance = max(0.01, abs(published) * 1e-6)  # capacity values have 3 decimals
        if abs(counts["cleansed_total"] - published) > tolerance:
            failures.append(f"{name}: our total ({counts['cleansed_total']:.3f}) != CER published total ({published:.3f})")
    return failures


def evaluate_global(g: dict) -> list[str]:
    failures = []
    if g["null_keys"]:
        failures.append(f"{g['null_keys']} cleansed rows have a NULL key or value")
    if g["duplicate_keys"]:
        failures.append(f"{g['duplicate_keys']} (dataset, postcode, year, month) keys appear more than once")
    if abs(g["mart_installations"] - g["cleansed_installations"]) > 0.5:
        failures.append(f"curated mart installations ({g['mart_installations']:.0f}) != cleansed ({g['cleansed_installations']:.0f}): dbt dropped rows")
    return failures


def _athena_row(sql: str) -> dict:
    result = run_query(sql)
    return result.rows[0] if result.rows else {}


def collect(load_date: str, manifests: dict, query=_athena_row) -> tuple[dict, dict]:
    per_dataset = {}
    for name in manifests:
        q = dataset_queries(load_date, name)
        cleansed = query(q["cleansed"])
        per_dataset[name] = {
            "raw_rows": int(query(q["raw_rows"]).get("n") or 0),
            "cleansed_cells": int(cleansed.get("n") or 0),
            "cleansed_total": float(cleansed.get("total") or 0),
            "rejected_cells": int(query(q["rejected"]).get("n") or 0),
        }
    glob = {k: float(query(sql).get("n") or 0) for k, sql in GLOBAL_QUERIES.items()}
    return per_dataset, glob


def publish_metric(failures: int, cloudwatch=None) -> None:
    if cloudwatch is None:
        import boto3

        cloudwatch = boto3.client("cloudwatch")
    cloudwatch.put_metric_data(
        Namespace=METRIC_NAMESPACE,
        MetricData=[{"MetricName": METRIC_NAME, "Dimensions": [{"Name": "Pipeline", "Value": "solar-suburbs"}],
                     "Value": failures, "Unit": "Count"}],
    )


def read_manifests(load_date: str, bucket: str | None = None, s3=None) -> dict:
    if s3 is None:
        import boto3

        s3 = boto3.client("s3")
    bucket = bucket or os.environ["LAKE_BUCKET"]
    prefix = f"raw/_manifests/load_date={_date(load_date)}/"
    manifests = {}
    for obj in s3.list_objects_v2(Bucket=bucket, Prefix=prefix).get("Contents", []):
        data = json.loads(s3.get_object(Bucket=bucket, Key=obj["Key"])["Body"].read())
        manifests[data["dataset"]] = data
    if not manifests:
        raise DataQualityError(f"No manifests under s3://{bucket}/{prefix}: was anything landed for this date?")
    return manifests


def run(load_date: str, manifests: dict | None = None, max_reject_ratio: float = 0.01, query=_athena_row, cloudwatch=None) -> dict:
    manifests = manifests or read_manifests(load_date)
    per_dataset, glob = collect(load_date, manifests, query=query)
    failures = []
    for name, counts in per_dataset.items():
        failures += evaluate_dataset(name, manifests[name], counts, max_reject_ratio)
    failures += evaluate_global(glob)
    publish_metric(len(failures), cloudwatch)
    report = {"load_date": load_date, "datasets": per_dataset, "global": glob, "failures": failures, "passed": not failures}
    print(json.dumps(report, indent=2))
    if failures:
        raise DataQualityError("; ".join(failures))
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="Reconcile one CER load across raw, cleansed and curated")
    parser.add_argument("--load-date", required=True)
    parser.add_argument("--max-reject-ratio", type=float, default=0.01)
    args = parser.parse_args()
    run(args.load_date, max_reject_ratio=args.max_reject_ratio)


if __name__ == "__main__":
    main()
