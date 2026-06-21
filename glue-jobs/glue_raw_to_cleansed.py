"""
AWS Glue PySpark job: Raw zone → Cleansed zone transformation.
Reads partitioned Parquet from S3 raw, applies cleansing, writes cleansed Parquet.
Uses Glue bookmarks for incremental processing — only unprocessed partitions are read.
"""

import sys
import logging
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from pyspark.context import SparkContext
from pyspark.sql.functions import (
    col, trim, upper, lower, when, lit, to_date, current_timestamp,
    regexp_replace, sha2, concat_ws, coalesce
)
from pyspark.sql.types import DecimalType, IntegerType

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

args = getResolvedOptions(sys.argv, [
    "JOB_NAME",
    "source_database",
    "source_table",
    "target_bucket",
    "target_prefix",
    "partition_date",
])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)


def read_raw_with_bookmark(database: str, table: str) -> DynamicFrame:
    """Read from Glue Data Catalog using job bookmarks for incremental load."""
    return glueContext.create_dynamic_frame.from_catalog(
        database=database,
        table_name=table,
        transformation_ctx="read_raw",
        additional_options={
            "jobBookmarkKeys": ["partition_date"],
            "jobBookmarkKeysSortOrder": "asc",
        },
    )


def cleanse_patient_events(df):
    """Apply domain-specific cleansing for healthcare patient event data."""
    return (
        df
        .withColumn("patient_id", trim(regexp_replace(col("patient_id"), "[^A-Za-z0-9-]", "")))
        .withColumn("facility_id", upper(trim(col("facility_id"))))
        .withColumn("event_type", upper(trim(col("event_type"))))
        .withColumn("diagnosis_code", upper(trim(col("diagnosis_code"))))
        .withColumn("procedure_code", upper(trim(col("procedure_code"))))
        .withColumn(
            "billed_amount",
            when(col("billed_amount") < 0, lit(None))
            .otherwise(col("billed_amount").cast(DecimalType(18, 2)))
        )
        .withColumn(
            "paid_amount",
            when(col("paid_amount") < 0, lit(None))
            .otherwise(col("paid_amount").cast(DecimalType(18, 2)))
        )
        .withColumn("event_date", to_date(col("event_date"), "yyyy-MM-dd"))
        .withColumn("age_at_event",
            when((col("age_at_event") < 0) | (col("age_at_event") > 130), lit(None))
            .otherwise(col("age_at_event").cast(IntegerType()))
        )
        .withColumn("gender",
            when(col("gender").isin("M", "F", "O", "U"), col("gender"))
            .otherwise(lit("U"))
        )
        .withColumn("_record_hash",
            sha2(concat_ws("||", col("patient_id"), col("event_type"), col("event_date").cast("string")), 256)
        )
        .withColumn("_cleansed_at", current_timestamp())
        .filter(col("patient_id").isNotNull())
        .filter(col("event_date").isNotNull())
        .dropDuplicates(["patient_id", "event_type", "event_date", "facility_id"])
    )


def write_cleansed(df, target_bucket: str, target_prefix: str, partition_date: str):
    target_path = f"s3://{target_bucket}/{target_prefix}/partition_date={partition_date}"

    logger.info("Writing cleansed data to %s", target_path)
    record_count = df.count()

    (
        df.write
        .mode("overwrite")
        .parquet(target_path)
    )

    logger.info("Wrote %d cleansed records to %s", record_count, target_path)
    return record_count


# ── MAIN ──────────────────────────────────────────────────────────────────────

raw_dyf = read_raw_with_bookmark(args["source_database"], args["source_table"])
raw_df = raw_dyf.toDF()

if raw_df.rdd.isEmpty():
    logger.info("No new data found by bookmark. Exiting.")
    job.commit()
    sys.exit(0)

cleansed_df = cleanse_patient_events(raw_df)

record_count = write_cleansed(
    cleansed_df,
    args["target_bucket"],
    args["target_prefix"],
    args["partition_date"],
)

logger.info("Job complete. Processed %d records.", record_count)
job.commit()
