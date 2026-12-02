"""PyTest for the PySpark unpivot and cleansing rules (stage 3). Local Spark, no AWS."""

import csv
import io
import re
from pathlib import Path

from pyspark.sql import functions as F

import solar_transforms as t
from solar_datasets import BY_NAME
from tests.sample_files import BATTERY_INSTALLS, SOLAR_CAPACITY, SOLAR_INSTALLS


def raw_df(spark, text, load_date="2026-10-25", crawler_style=False):
    """Build a DataFrame like the crawler's table: all strings + a load_date partition column."""
    rows = list(csv.reader(io.StringIO(text)))
    header = rows[0]
    if crawler_style:
        header = [h.lower() for h in header]
    data = [r + [load_date] for r in rows[1:]]
    return spark.createDataFrame(data, header + ["load_date"])


def collect(df):
    return {(r["postcode"], r["year"], r["month"]): r for r in df.collect()}


def test_unpivot_makes_one_row_per_postcode_month(spark):
    long_df = t.to_long(raw_df(spark, SOLAR_INSTALLS), BY_NAME["solar_pv_installations"])
    assert long_df.count() == 4 * 3  # 4 postcodes x 3 month columns
    assert {(r.year, r.month) for r in long_df.select("year", "month").distinct().collect()} == {(2011, 1), (2011, 2), (2024, 1)}


def test_blank_cells_are_dropped_not_rejected(spark):
    long_df = t.to_long(raw_df(spark, BATTERY_INSTALLS), BY_NAME["battery_installations"])
    assert long_df.count() == 5  # 6 cells, one blank


def test_postcode_leading_zero_restored_and_state(spark):
    df = spark.createDataFrame([("800",), ("800.0",), ("2600",), ("2601",), ("2000",), ("0",), ("3000",), ("7000",)], ["p"])
    out = df.select(t.clean_postcode(F.col("p")).alias("pc")).select("pc", t.postcode_to_state(F.col("pc")).alias("st")).collect()
    assert [(r.pc, r.st) for r in out] == [
        ("0800", "NT"), ("0800", "NT"), ("2600", "ACT"), ("2601", "ACT"),
        ("2000", "NSW"), ("0000", "UNKNOWN"), ("3000", "VIC"), ("7000", "TAS"),
    ]


def test_build_cleansed_values_and_units(spark):
    cleansed, rejected = t.build_cleansed(
        raw_df(spark, SOLAR_CAPACITY, crawler_style=True), BY_NAME["solar_pv_capacity"], 2026, "2026-10-25 00:00:00"
    )
    rows = collect(cleansed)
    assert rejected.count() == 0
    assert rows[("3000", 2011, 2)]["value"] == 13.2
    assert rows[("0800", 2011, 1)]["unit"] == "kW" and rows[("0800", 2011, 1)]["state"] == "NT"
    assert cleansed.columns == t.OUTPUT_COLUMNS
    assert dict(cleansed.dtypes) == t.CLEANSED_TYPES


def test_bad_cells_are_rejected_with_reasons(spark):
    text = (
        "Small unit postcode,Jul 2025 - Installation Quantity,Aug 2025 - Installation Quantity\n"
        "4000,2,abc\n"
        "TOTAL,5,5\n"
        "5000,-1,1.5\n"
    )
    cleansed, rejected = t.build_cleansed(raw_df(spark, text), BY_NAME["battery_installations"], 2026, "2026-10-25 00:00:00")
    reasons = sorted((r.postcode, r.reject_reason) for r in rejected.collect())
    assert reasons == [
        ("4000", "not_a_number"),
        ("5000", "fractional_count"),
        ("5000", "negative_value"),
        ("TOTAL", "invalid_postcode"),
        ("TOTAL", "invalid_postcode"),
    ]
    assert cleansed.count() == 1
    assert rejected.columns[-2:] == ["source_load_date", "dataset"]  # partition columns last


def test_newest_load_wins_on_revisions(spark):
    old = raw_df(spark, "Small unit postcode,Jul 2025 - Installation Quantity\n4000,2\n", load_date="2026-09-20")
    new = raw_df(spark, "Small unit postcode,Jul 2025 - Installation Quantity\n4000,3\n", load_date="2026-10-25")
    cleansed, _ = t.build_cleansed(old.unionByName(new), BY_NAME["battery_installations"], 2026, "2026-10-25 00:00:00")
    out = cleansed.collect()
    assert len(out) == 1 and out[0]["value"] == 3.0 and out[0]["source_load_date"] == "2026-10-25"


def test_cleansed_total_matches_published_total(spark):
    """The same check reconciliation runs in AWS: our sum == CER's Total - Historic."""
    from ingest.land_raw import profile

    cleansed, _ = t.build_cleansed(raw_df(spark, SOLAR_INSTALLS), BY_NAME["solar_pv_installations"], 2026, "2026-10-25 00:00:00")
    assert cleansed.agg(F.sum("value")).first()[0] == profile(SOLAR_INSTALLS.encode())["published_monthly_total"]


def test_terraform_table_matches_spark_output():
    """The cleansed table is defined twice (Spark + Terraform). Keep them in sync."""
    tf = (Path(__file__).resolve().parents[1] / "infra/terraform/glue_catalog.tf").read_text()
    block = tf.split("cleansed_columns = [", 1)[1].split("\n  ]", 1)[0]
    tf_cols = re.findall(r'name = "([a-z0-9_]+)", type = "([a-z]+)"', block)
    partitions = ["dataset", "year"]
    assert [n for n, _ in tf_cols] + partitions == t.OUTPUT_COLUMNS
    for name, tf_type in tf_cols:
        assert t.CLEANSED_TYPES[name] == tf_type, name


def test_terraform_dataset_list_matches_python():
    from solar_datasets import DATASET_NAMES

    tf = (Path(__file__).resolve().parents[1] / "infra/terraform/s3.tf").read_text()
    block = tf.split("datasets = [", 1)[1].split("]", 1)[0]
    assert re.findall(r'"([a-z_]+)"', block) == DATASET_NAMES


def test_non_breaking_spaces_and_bad_bytes_are_ignored(spark):
    text = "Small unit postcode,Jul 2025 - Installation Quantity\n\u00a0800\ufffd,5\u00a0\n4000, 2 \n"
    cleansed, rejected = t.build_cleansed(raw_df(spark, text), BY_NAME["battery_installations"], 2026, "2026-12-01 00:00:00")
    assert rejected.count() == 0
    assert sorted((r.postcode, r.value) for r in cleansed.collect()) == [("0800", 5.0), ("4000", 2.0)]
