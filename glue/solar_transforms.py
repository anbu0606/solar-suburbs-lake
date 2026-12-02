"""Stage 3: the cleansing rules, written as plain PySpark functions (testable locally).

The CER files are WIDE (one column per month). Analysts and SQL want LONG data
(one row per postcode per month). So the heart of this job is an UNPIVOT:

    postcode | Jan 2011 | Feb 2011 | ...            postcode | year | month | value
    2000     |    3     |    5     |        ==>     2000     | 2011 |   1   |   3
                                                    2000     | 2011 |   2   |   5

Pipeline per dataset:  to_long -> clean_and_type -> split_valid_rejected -> (union) -> deduplicate -> add_audit
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from solar_datasets import parse_header

STATES = ["NSW", "VIC", "QLD", "SA", "WA", "TAS", "NT", "ACT", "UNKNOWN"]
MIN_YEAR = 2011  # we ingest the "2011 to present" files

# Final schema of the cleansed table (must match infra/terraform/glue_catalog.tf; a test checks).
OUTPUT_COLUMNS = [
    "postcode",
    "state",
    "technology",
    "measure",
    "unit",
    "month",
    "value",
    "source_load_date",
    "ingested_at",
    "dataset",  # partition 1
    "year",  # partition 2
]
REJECTED_COLUMNS = [
    "postcode", "state", "technology", "measure", "unit", "year", "month", "value_text",
    "reject_reason", "ingested_at", "source_load_date", "dataset",
]


def to_long(raw: DataFrame, spec: dict) -> DataFrame:
    """Unpivot one wide CER file: every month column becomes its own row.

    explode(array(struct(...), struct(...), ...)) is the classic Spark unpivot:
    build one small struct per month column, put them in an array, explode it.
    """
    header = parse_header([c for c in raw.columns if c != "load_date"])
    months = F.array(
        *[
            F.struct(
                F.lit(m["year"]).alias("year"),
                F.lit(m["month"]).alias("month"),
                F.lit(m["unit"]).alias("unit"),
                F.col(f"`{m['column']}`").cast("string").alias("value_text"),
            )
            for m in header["months"]
        ]
    )
    load_date = F.col("load_date").cast("string") if "load_date" in raw.columns else F.lit(None).cast("string")
    return (
        raw.select(
            F.col(f"`{header['postcode']}`").cast("string").alias("postcode_raw"),
            load_date.alias("source_load_date"),
            F.explode(months).alias("m"),
        )
        .select(
            F.lit(spec["dataset"]).alias("dataset"),
            F.lit(spec["technology"]).alias("technology"),
            F.lit(spec["measure"]).alias("measure"),
            "postcode_raw",
            "source_load_date",
            F.col("m.year").alias("year"),
            F.col("m.month").alias("month"),
            F.col("m.unit").alias("unit"),
            strip_blanks(F.col("m.value_text")).alias("value_text"),
        )
        # An empty cell = "not published in this file" (e.g. months before batteries
        # were reported, or columns another load added). Drop it; it is not a value.
        .filter(F.col("value_text").isNotNull() & (F.col("value_text") != ""))
    )


# Whitespace, non-breaking spaces (U+00A0) and the replacement character (U+FFFD,
# what Spark shows for a Windows-1252 byte it can't read as UTF-8).
_BLANKS = r"[\s\x{00A0}\x{FFFD}]+"


def strip_blanks(col: Column) -> Column:
    return F.regexp_replace(col, _BLANKS, "")


def clean_postcode(col: Column) -> Column:
    """'800' / '800.0' / ' 0800 ' -> '0800'. The crawler may read postcodes as numbers
    and drop the leading zero (NT and ACT postcodes start with 0)."""
    text = F.regexp_replace(strip_blanks(col), r"\.0+$", "")
    return F.when(text.rlike(r"^\d{1,4}$"), F.lpad(text, 4, "0")).otherwise(text)


def postcode_to_state(col: Column) -> Column:
    """Australia Post postcode ranges -> state. ACT ranges sit inside NSW's, so ACT goes first.
    CER uses 0000 for 'postcode unknown': kept, labelled UNKNOWN (dropping it would break totals)."""
    p = F.when(col.rlike(r"^\d{4}$"), col.cast("int"))
    return (
        F.when(p.between(200, 299) | p.between(2600, 2618) | p.between(2900, 2920), "ACT")
        .when(p.between(800, 999), "NT")
        .when(p.between(1000, 2999), "NSW")
        .when(p.between(3000, 3999) | p.between(8000, 8999), "VIC")
        .when(p.between(4000, 4999) | p.between(9000, 9999), "QLD")
        .when(p.between(5000, 5999), "SA")
        .when(p.between(6000, 6999), "WA")
        .when(p.between(7000, 7999), "TAS")
        .otherwise("UNKNOWN")
    )


def _safe_double(col: Column) -> Column:
    cleaned = F.regexp_replace(col, ",", "")
    return F.when(cleaned.rlike(r"^-?\d+(\.\d+)?$"), cleaned.cast("double"))


def clean_and_type(long_df: DataFrame) -> DataFrame:
    out = long_df.withColumn("postcode", clean_postcode(F.col("postcode_raw")))
    out = out.withColumn("state", postcode_to_state(F.col("postcode")))
    out = out.withColumn("value", _safe_double(F.col("value_text")))
    return out.drop("postcode_raw")


def split_valid_rejected(df: DataFrame, max_year: int) -> tuple[DataFrame, DataFrame]:
    """Hard rules. Failing rows go to the rejected table with a reason (nothing vanishes)."""
    rules = [
        (~F.col("postcode").rlike(r"^\d{4}$") | F.col("postcode").isNull(), "invalid_postcode"),
        (F.col("year").isNull() | (F.col("year") < MIN_YEAR) | (F.col("year") > max_year), "invalid_year"),
        (F.col("value").isNull(), "not_a_number"),
        (F.col("value") < 0, "negative_value"),
        ((F.col("measure") == "installations") & (F.col("value") != F.floor(F.col("value"))), "fractional_count"),
    ]
    reasons = F.concat_ws(",", *[F.when(cond, F.lit(label)) for cond, label in rules])
    tagged = df.withColumn("reject_reason", reasons)
    valid = tagged.filter(F.col("reject_reason") == "").drop("reject_reason")
    rejected = tagged.filter(F.col("reject_reason") != "")
    return valid, rejected


def deduplicate(df: DataFrame) -> DataFrame:
    """One value per dataset + postcode + month. CER re-publishes (and sometimes revises)
    every month in each release, so the newest load wins."""
    key = ["dataset", "postcode", "year", "month"]
    newest_first = Window.partitionBy(*key).orderBy(F.col("source_load_date").desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(newest_first)).filter("_rn = 1").drop("_rn")


def build_cleansed(raw: DataFrame, spec: dict, max_year: int, ingested_at: str) -> tuple[DataFrame, DataFrame]:
    """The whole stage for one dataset: returns (cleansed rows, rejected rows)."""
    typed = clean_and_type(to_long(raw, spec))
    valid, rejected = split_valid_rejected(typed, max_year=max_year)
    stamp = F.to_timestamp(F.lit(ingested_at))
    cleansed = deduplicate(valid).withColumn("ingested_at", stamp).select(*OUTPUT_COLUMNS)
    rejected_out = rejected.withColumn("ingested_at", stamp).select(*REJECTED_COLUMNS)
    return cleansed, rejected_out


CLEANSED_TYPES = {
    "postcode": "string", "state": "string", "technology": "string", "measure": "string",
    "unit": "string", "month": "int", "value": "double", "source_load_date": "string",
    "ingested_at": "timestamp", "dataset": "string", "year": "int",
}
