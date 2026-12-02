"""Stage 3: AWS Glue job (Glue 5.0 = Spark 3.5, Python 3.11).

For every dataset in solar_datasets.DATASETS:
  raw CSV table (solar_raw.<dataset>, made by the crawler)
    -> unpivot + clean with solar_transforms.build_cleansed
    -> cleansed/installations_monthly/dataset=<d>/year=YYYY/*.parquet
    -> cleansed/installations_rejected/source_load_date=.../dataset=<d>/  (bad cells + reason)

Incremental loads: job bookmarks are ON. Each dataset has its own bookmark
(transformation_ctx = "raw_<dataset>"), so Glue only reads files it hasn't read
before. Land just the battery files and only battery data is processed.
The bookmark moves forward only at job.commit(), so a failed run is retried in full.

Overwrite strategy: dynamic partition overwrite on (dataset, year): only the
partitions present in this batch are replaced. Solar rows are never touched by a
battery-only run. Re-running gives the same result (idempotent).
"""

import sys
from datetime import datetime, timezone

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

import solar_transforms as t  # shipped with --extra-py-files
from solar_datasets import DATASETS

args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME", "raw_database", "cleansed_path", "rejected_path", "force_fail"],
)

sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MILLIS")
logger = glue_context.get_logger()

job = Job(glue_context)
job.init(args["JOB_NAME"], args)

if args["force_fail"].lower() == "true":
    # Used in stage 5 to prove the EventBridge -> SNS alert works.
    raise RuntimeError("force_fail=true: deliberate failure to test alerting")

now = datetime.now(timezone.utc)
ingested_at = now.strftime("%Y-%m-%d %H:%M:%S")


def process(spec: dict) -> None:
    name = spec["dataset"]
    try:
        source = glue_context.create_dynamic_frame.from_catalog(
            database=args["raw_database"],
            table_name=name,
            transformation_ctx=f"raw_{name}",  # one bookmark per dataset
        )
    except Exception as exc:  # table not crawled yet (file never landed)
        logger.warn(f"SOLAR {name}: no raw table yet, skipping ({exc})")
        return

    # The crawler may guess different types per load; cast every "choice" to string
    # and let our own rules do the typing.
    raw_df = source.resolveChoice(choice="cast:string").toDF()
    postcodes = raw_df.count()
    if postcodes == 0:
        logger.info(f"SOLAR {name}: nothing new since the last bookmark")
        return

    cleansed, rejected = t.build_cleansed(raw_df, spec, max_year=now.year, ingested_at=ingested_at)
    cleansed, rejected = cleansed.cache(), rejected.cache()
    n_clean, n_rej = cleansed.count(), rejected.count()
    logger.info(f"SOLAR {name}: postcodes={postcodes} cleansed_cells={n_clean} rejected_cells={n_rej}")

    # repartition by the partition columns = one file per (dataset, year): no "tiny files".
    (
        cleansed.repartition("dataset", "year")
        .write.mode("overwrite")
        .partitionBy("dataset", "year")
        .option("compression", "snappy")
        .parquet(args["cleansed_path"])
    )
    if n_rej:
        (
            rejected.coalesce(1)
            .write.mode("overwrite")  # dynamic: only this load + dataset folder is replaced
            .partitionBy("source_load_date", "dataset")
            .parquet(args["rejected_path"])
        )
    cleansed.unpersist()
    rejected.unpersist()


for dataset_spec in DATASETS:
    process(dataset_spec)

job.commit()  # moves every bookmark forward, only after all writes succeeded
