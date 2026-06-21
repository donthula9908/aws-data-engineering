"""
AWS Lambda: Trigger Glue ETL job on S3 PutObject event.
Parses the S3 event, extracts partition date from the key, and starts the Glue job
with appropriate parameters. Prevents duplicate runs for the same partition.
"""

import json
import os
import re
import logging
import boto3
from datetime import datetime
from urllib.parse import unquote_plus

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

glue_client = boto3.client("glue", region_name=os.environ["AWS_REGION"])
ssm_client = boto3.client("ssm", region_name=os.environ["AWS_REGION"])
sns_client = boto3.client("sns", region_name=os.environ["AWS_REGION"])

GLUE_JOB_NAME   = os.environ["GLUE_JOB_NAME"]
TARGET_BUCKET    = os.environ["TARGET_BUCKET"]
TARGET_PREFIX    = os.environ["TARGET_PREFIX"]
SNS_ALERT_ARN    = os.environ.get("SNS_ALERT_ARN", "")
LOCK_PARAM_BASE  = os.environ.get("SSM_LOCK_PATH", "/glue-locks")


def extract_partition_date(s3_key: str) -> str | None:
    """Extract date from S3 key pattern: .../year=2024/month=11/day=15/..."""
    match = re.search(r"year=(\d{4})/month=(\d{2})/day=(\d{2})", s3_key)
    if match:
        return f"{match.group(1)}-{match.group(2)}-{match.group(3)}"

    match = re.search(r"partition_date=(\d{4}-\d{2}-\d{2})", s3_key)
    return match.group(1) if match else None


def is_job_running_for_partition(partition_date: str) -> bool:
    """Use SSM Parameter Store as a distributed lock to avoid duplicate Glue runs."""
    param_name = f"{LOCK_PARAM_BASE}/{GLUE_JOB_NAME}/{partition_date}"
    try:
        ssm_client.get_parameter(Name=param_name)
        return True
    except ssm_client.exceptions.ParameterNotFound:
        return False


def acquire_lock(partition_date: str) -> None:
    param_name = f"{LOCK_PARAM_BASE}/{GLUE_JOB_NAME}/{partition_date}"
    ssm_client.put_parameter(
        Name=param_name,
        Value=datetime.utcnow().isoformat(),
        Type="String",
        Overwrite=False,
    )


def release_lock(partition_date: str) -> None:
    param_name = f"{LOCK_PARAM_BASE}/{GLUE_JOB_NAME}/{partition_date}"
    try:
        ssm_client.delete_parameter(Name=param_name)
    except Exception:
        pass


def start_glue_job(partition_date: str, s3_key: str) -> str:
    response = glue_client.start_job_run(
        JobName=GLUE_JOB_NAME,
        Arguments={
            "--partition_date":   partition_date,
            "--source_s3_key":    s3_key,
            "--target_bucket":    TARGET_BUCKET,
            "--target_prefix":    TARGET_PREFIX,
            "--job-bookmark-option": "job-bookmark-enable",
        },
        Timeout=120,
        NumberOfWorkers=10,
        WorkerType="G.1X",
    )
    return response["JobRunId"]


def send_alert(subject: str, message: str) -> None:
    if not SNS_ALERT_ARN:
        return
    sns_client.publish(TopicArn=SNS_ALERT_ARN, Subject=subject, Message=message)


def handler(event, context):
    logger.info("Received S3 event: %s", json.dumps(event))

    for record in event.get("Records", []):
        bucket  = record["s3"]["bucket"]["name"]
        key     = unquote_plus(record["s3"]["object"]["key"])
        size    = record["s3"]["object"].get("size", 0)

        logger.info("Processing s3://%s/%s (size=%d)", bucket, key, size)

        if size == 0:
            logger.info("Skipping empty file: %s", key)
            continue

        partition_date = extract_partition_date(key)
        if not partition_date:
            logger.warning("Could not extract partition date from key: %s", key)
            continue

        if is_job_running_for_partition(partition_date):
            logger.info("Glue job already running for partition %s — skipping", partition_date)
            continue

        try:
            acquire_lock(partition_date)
            run_id = start_glue_job(partition_date, key)
            logger.info("Started Glue job %s, run_id=%s for partition %s",
                        GLUE_JOB_NAME, run_id, partition_date)
        except Exception as exc:
            release_lock(partition_date)
            send_alert(
                f"Glue trigger failure — {partition_date}",
                f"Failed to start {GLUE_JOB_NAME} for partition {partition_date}.\nError: {exc}\nKey: s3://{bucket}/{key}",
            )
            raise

    return {"statusCode": 200, "body": "Triggers processed"}
