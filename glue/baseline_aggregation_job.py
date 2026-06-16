"""
baseline_aggregation_job.py
============================
AWS Glue (PySpark) ETL job: computes daily per-user behavioral baselines
from raw transaction events landed in S3 by Kinesis Firehose, and writes
them to the risk_features DynamoDB table for the score API's warm path.

INPUT:
  s3://riskpulse-raw-{account}-{region}/raw/year=YYYY/month=MM/day=DD/*.json
  (Firehose-delivered JSON records, one per line, matching the ingest
  Lambda's record shape: user_id, amount, device_id, merchant_id, timestamp)

OUTPUT:
  1. s3://riskpulse-features-{account}-{region}/baselines/run_date=YYYY-MM-DD/
     (Parquet, partitioned by run_date -- the durable offline feature store)
  2. DynamoDB table risk_features:
     PK: user_id (string)
     Attributes: avg_txn_amount, typical_device_count, txn_count_30d,
                  run_date, expires_at (TTL)

COMPUTED FEATURES (per user, over a rolling 30-day window ending run_date):
  - avg_txn_amount       : mean transaction amount
  - typical_device_count : distinct devices seen
  - txn_count_30d        : total transaction count

This mirrors compute_user_features / compute_item_features in SignalFlow's
batch pipeline, adapted for fraud baselines instead of recsys features.

GLUE JOB PARAMETERS (set via --arguments in CDK / Glue job definition):
  --run_date        YYYY-MM-DD (defaults to current date if absent)
  --raw_bucket       s3 bucket containing raw Firehose output
  --features_bucket  s3 bucket for the offline Parquet feature store
  --dynamodb_table   risk_features table name
  --aws_region       AWS region
"""

import sys
from datetime import datetime, timedelta

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F


def main():
    args = getResolvedOptions(sys.argv, [
        "JOB_NAME", "run_date", "raw_bucket", "features_bucket",
        "dynamodb_table", "aws_region",
    ])

    sc = SparkContext()
    glue_context = GlueContext(sc)
    spark = glue_context.spark_session
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    run_date = args.get("run_date") or datetime.utcnow().strftime("%Y-%m-%d")
    run_date_dt = datetime.strptime(run_date, "%Y-%m-%d")
    window_start = run_date_dt - timedelta(days=30)

    raw_bucket = args["raw_bucket"]
    features_bucket = args["features_bucket"]
    dynamodb_table = args["dynamodb_table"]
    aws_region = args["aws_region"]

    print(f"Computing baselines for run_date={run_date}, "
          f"window=[{window_start.date()}, {run_date_dt.date()}]")

    # --- Read raw transaction events for the 30-day window ---
    # Firehose lays out objects as raw/year=YYYY/month=MM/day=DD/*.json
    # We read the whole raw/ prefix and filter by timestamp -- acceptable
    # for a daily batch job at this data volume; a production job would
    # use partition pruning via the Glue Data Catalog.
    raw_path = f"s3://{raw_bucket}/raw/"
    df = spark.read.json(raw_path)

    window_start_ts = int(window_start.timestamp())
    run_date_end_ts = int((run_date_dt + timedelta(days=1)).timestamp())

    df = df.filter(
        (F.col("timestamp") >= window_start_ts) &
        (F.col("timestamp") < run_date_end_ts)
    )

    # --- Aggregate per user ---
    baselines = df.groupBy("user_id").agg(
        F.avg("amount").alias("avg_txn_amount"),
        F.countDistinct("device_id").alias("typical_device_count"),
        F.count("*").alias("txn_count_30d"),
    )

    baselines = baselines.withColumn("run_date", F.lit(run_date))

    # --- Write durable offline store (Parquet, partitioned by run_date) ---
    out_path = f"s3://{features_bucket}/baselines/run_date={run_date}/"
    baselines.write.mode("overwrite").parquet(out_path)
    print(f"Wrote baseline Parquet partition to {out_path}")

    # --- Write to DynamoDB risk_features table for the score API hot path ---
    # Using the EMR/Glue DynamoDB connector via boto3 batch writes for
    # portability (avoids requiring the Glue DynamoDB export connector setup).
    expires_at = int((run_date_dt + timedelta(days=37)).timestamp())  # 7-day buffer past next run

    def write_partition(rows):
        import boto3
        ddb = boto3.resource("dynamodb", region_name=aws_region)
        table = ddb.Table(dynamodb_table)
        with table.batch_writer(overwrite_by_pkeys=["user_id"]) as batch:
            for row in rows:
                batch.put_item(Item={
                    "user_id": str(row["user_id"]),
                    "avg_txn_amount": str(round(row["avg_txn_amount"], 2)),
                    "typical_device_count": int(row["typical_device_count"]),
                    "txn_count_30d": int(row["txn_count_30d"]),
                    "run_date": run_date,
                    "expires_at": expires_at,
                })

    baselines.foreachPartition(write_partition)

    print(f"Baseline aggregation complete for {baselines.count()} users")

    job.commit()


if __name__ == "__main__":
    main()
