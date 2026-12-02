"""Make the crawled raw tables read CER's quoted numbers correctly.

Why this exists: CER writes numbers of 1,000 or more as quoted text with a
comma, e.g. "4,462". The Glue crawler keeps creating the raw tables with
LazySimpleSerDe, which ignores quotes, so "4,462" becomes two columns and every
later value in that row shifts by one (raw Athena said 319,451 solar systems in
2024 instead of the true 319,181). The custom classifier's OpenCSVSerDe setting
was not picked up, so we set the reader explicitly after each crawl:

  * SerDe -> OpenCSVSerde (understands quotes)
  * every column -> string (OpenCSVSerde reads text; "4,462" isn't a valid bigint)
  * the same for every partition (each load_date partition has its own copy)
  * any load_date folder in S3 that the crawler did NOT register as a partition is
    added here, with columns read from that file's own header. (Found on 1 Dec: after
    we change a table's SerDe, the crawler sees the next month's file as "a different
    schema" and silently skips its partition, so Glue and Athena never saw it.)
  * the table's column list follows the newest file, so new month columns show up.

The Glue job is unaffected: it casts everything to string and parses numbers itself.

Run after every crawl (the Airflow DAG does this automatically):
    python -m ingest.raw_serde                    # all raw tables
    python -m ingest.raw_serde solar_pv_installations
"""

from __future__ import annotations

import copy
import csv
import io
import re
import sys

DATABASE = "solar_raw"
OPEN_CSV = {
    "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
    "Parameters": {"separatorChar": ",", "quoteChar": '"', "escapeChar": "\\"},
}
# Keys that get_table returns but update_table refuses.
TABLE_INPUT_KEYS = ["Name", "Description", "Owner", "Retention", "StorageDescriptor", "PartitionKeys",
                    "TableType", "Parameters", "TargetTable", "ViewOriginalText", "ViewExpandedText"]
PARTITION_INPUT_KEYS = ["Values", "StorageDescriptor", "Parameters", "LastAccessTime"]


def fixed_descriptor(sd: dict) -> dict:
    out = copy.deepcopy(sd)
    out["SerdeInfo"] = {**out.get("SerdeInfo", {}), **copy.deepcopy(OPEN_CSV)}
    out["SerdeInfo"].pop("Name", None)
    out["Columns"] = [{**c, "Type": "string"} for c in out.get("Columns", [])]
    out.setdefault("Parameters", {})["skip.header.line.count"] = "1"
    return out


def already_fixed(sd: dict) -> bool:
    return sd.get("SerdeInfo", {}).get("SerializationLibrary") == OPEN_CSV["SerializationLibrary"] and all(
        c.get("Type") == "string" for c in sd.get("Columns", [])
    )


RAW_PREFIX = "raw/cer"


def column_name(header: str) -> str:
    """Crawler-style name: 'Jan 2011 - Installation Quantity' -> 'jan_2011___installation_quantity'."""
    return re.sub(r"[^a-z0-9]", "_", header.strip().lower())


def header_columns(text: str) -> list[dict]:
    header = next(csv.reader(io.StringIO(text)))
    return [{"Name": column_name(h), "Type": "string"} for h in header]


def read_header(s3, bucket: str, prefix: str) -> list[dict] | None:
    """Columns from the first CSV under prefix (only the first 64 KB is downloaded)."""
    objects = s3.list_objects_v2(Bucket=bucket, Prefix=prefix).get("Contents", [])
    keys = [o["Key"] for o in objects if o["Key"].endswith(".csv")]
    if not keys:
        return None
    body = s3.get_object(Bucket=bucket, Key=keys[0], Range="bytes=0-65535")["Body"].read()
    for encoding in ("utf-8-sig", "cp1252"):
        try:
            return header_columns(body.decode(encoding))
        except UnicodeDecodeError:
            continue
    return header_columns(body.decode("latin-1"))


def add_missing_partitions(glue, s3, bucket: str, name: str, database: str = DATABASE) -> dict:
    """Register every load_date folder in S3 that the catalog doesn't know about yet."""
    known = {tuple(p["Values"]) for page in glue.get_paginator("get_partitions").paginate(
        DatabaseName=database, TableName=name) for p in page["Partitions"]}
    root = f"{RAW_PREFIX}/{name}/"
    folders = [cp["Prefix"] for page in s3.get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix=root, Delimiter="/") for cp in page.get("CommonPrefixes", [])]
    dates = sorted(f[len(root):].strip("/").split("=", 1)[1] for f in folders if "load_date=" in f)
    if not dates:
        return {"partitions_added": [], "table_columns": None}

    table = glue.get_table(DatabaseName=database, Name=name)["Table"]
    base = fixed_descriptor(table["StorageDescriptor"])
    added, entries = [], []
    for d in dates:
        if (d,) in known:
            continue
        cols = read_header(s3, bucket, f"{root}load_date={d}/")
        if not cols:
            continue
        part_sd = {**copy.deepcopy(base), "Columns": cols, "Location": f"s3://{bucket}/{root}load_date={d}/"}
        entries.append({"Values": [d], "StorageDescriptor": part_sd})
        added.append(d)
    for i in range(0, len(entries), 100):
        glue.batch_create_partition(DatabaseName=database, TableName=name, PartitionInputList=entries[i:i + 100])

    # The table's own column list follows the newest file (new month columns appear).
    newest = read_header(s3, bucket, f"{root}load_date={dates[-1]}/")
    if newest and newest != base.get("Columns"):
        table_input = {k: copy.deepcopy(table[k]) for k in TABLE_INPUT_KEYS if k in table}
        table_input["StorageDescriptor"] = {**base, "Columns": newest}
        table_input.setdefault("Parameters", {})["skip.header.line.count"] = "1"
        glue.update_table(DatabaseName=database, TableInput=table_input)
    return {"partitions_added": added, "table_columns": len(newest) if newest else None}


def fix_table(glue, name: str, database: str = DATABASE) -> dict:
    table = glue.get_table(DatabaseName=database, Name=name)["Table"]
    changed_table = not already_fixed(table["StorageDescriptor"])
    if changed_table:
        table_input = {k: copy.deepcopy(table[k]) for k in TABLE_INPUT_KEYS if k in table}
        table_input["StorageDescriptor"] = fixed_descriptor(table["StorageDescriptor"])
        table_input.setdefault("Parameters", {})["skip.header.line.count"] = "1"
        glue.update_table(DatabaseName=database, TableInput=table_input)

    entries = []
    for page in glue.get_paginator("get_partitions").paginate(DatabaseName=database, TableName=name):
        for part in page["Partitions"]:
            if already_fixed(part["StorageDescriptor"]):
                continue
            part_input = {k: copy.deepcopy(part[k]) for k in PARTITION_INPUT_KEYS if k in part}
            part_input["StorageDescriptor"] = fixed_descriptor(part["StorageDescriptor"])
            entries.append({"PartitionValueList": part["Values"], "PartitionInput": part_input})
    for i in range(0, len(entries), 100):  # API limit: 100 partitions per call
        glue.batch_update_partition(DatabaseName=database, TableName=name, Entries=entries[i:i + 100])
    return {"table": name, "table_updated": changed_table, "partitions_updated": len(entries)}


def fix_all(glue=None, tables: list[str] | None = None, database: str = DATABASE,
            s3=None, bucket: str | None = None) -> list[dict]:
    import os

    if glue is None:
        import boto3

        glue = boto3.client("glue")
    bucket = bucket or os.environ.get("LAKE_BUCKET")
    if bucket and s3 is None:
        import boto3

        s3 = boto3.client("s3")
    if not tables:
        tables = [t["Name"] for page in glue.get_paginator("get_tables").paginate(DatabaseName=database)
                  for t in page["TableList"]]
    results = []
    for name in tables:
        result = fix_table(glue, name, database)
        if bucket:
            result.update(add_missing_partitions(glue, s3, bucket, name, database))
        results.append(result)
    return results


def main() -> None:
    # Set LAKE_BUCKET (terraform output lake_bucket) to also add missing partitions.
    for result in fix_all(tables=sys.argv[1:] or None):
        print(f"{result['table']:34} table_updated={result['table_updated']} "
              f"partitions_updated={result['partitions_updated']} partitions_added={result.get('partitions_added')}")


if __name__ == "__main__":
    main()
