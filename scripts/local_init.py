#!/usr/bin/env python3
"""
local_init.py
=============
Create the RiskPulse DynamoDB tables in DynamoDB Local (docker-compose) so the
offline demo and any local handler runs have somewhere to read/write.

Creates:
  riskpulse-risk-features  (PK: user_id)
  riskpulse-wal            (PK: lsn) + status-timestamp-index GSI

Idempotent: skips tables that already exist.

Prerequisites:
  docker compose up -d
  pip install boto3

Run:
  python3 scripts/local_init.py
"""

import os
import sys

DDB_ENDPOINT = os.environ.get("DDB_ENDPOINT", "http://localhost:8000")
REGION = os.environ.get("AWS_REGION", "us-east-1")
os.environ.setdefault("AWS_ACCESS_KEY_ID", "local")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "local")


def main():
    try:
        import boto3
        from botocore.exceptions import ClientError
    except ImportError as e:
        sys.exit(f"Missing dependency: {e}. Run: pip install boto3")

    ddb = boto3.client("dynamodb", region_name=REGION, endpoint_url=DDB_ENDPOINT)
    existing = set(ddb.list_tables().get("TableNames", []))

    def create(name, **kwargs):
        if name in existing:
            print(f"  {name}: already exists, skipping")
            return
        ddb.create_table(TableName=name, BillingMode="PAY_PER_REQUEST", **kwargs)
        print(f"  {name}: created")

    create(
        "riskpulse-risk-features",
        AttributeDefinitions=[{"AttributeName": "user_id", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "user_id", "KeyType": "HASH"}],
    )

    create(
        "riskpulse-wal",
        AttributeDefinitions=[
            {"AttributeName": "lsn", "AttributeType": "S"},
            {"AttributeName": "status", "AttributeType": "S"},
            {"AttributeName": "timestamp", "AttributeType": "S"},
        ],
        KeySchema=[{"AttributeName": "lsn", "KeyType": "HASH"}],
        GlobalSecondaryIndexes=[{
            "IndexName": "status-timestamp-index",
            "KeySchema": [
                {"AttributeName": "status", "KeyType": "HASH"},
                {"AttributeName": "timestamp", "KeyType": "RANGE"},
            ],
            "Projection": {"ProjectionType": "ALL"},
        }],
    )

    print("Local tables ready.")


if __name__ == "__main__":
    main()
