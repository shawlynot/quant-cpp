"""Week 1 smoke test: write one object to the raw bucket as the collector.

Proves the scheduler can run a task, reach SeaweedFS over the compose
network, and sign requests with the collector's key. S3 access is currently
open, so the key is not checked. Trigger it by hand from the UI; it has no
schedule.
"""

import json
import os
from datetime import UTC, datetime

import boto3
from airflow.sdk import dag, task


@dag(
    schedule=None,
    start_date=datetime(2026, 11, 1, tzinfo=UTC),
    catchup=False,
    tags=["smoke"],
)
def raw_smoke() -> None:
    @task
    def write_marker() -> str:
        s3 = boto3.client(
            "s3",
            endpoint_url=os.environ["S3_ENDPOINT_URL"],
            aws_access_key_id=os.environ["COLLECTOR_S3_ACCESS_KEY"],
            aws_secret_access_key=os.environ["COLLECTOR_S3_SECRET_KEY"],
            region_name="us-east-1",
        )
        now = datetime.now(UTC)
        key = f"smoke/{now:%Y-%m-%d}/marker-{now:%H%M%S}.json"
        body = json.dumps({"written_at": now.isoformat(), "by": "raw_smoke"}).encode()
        s3.put_object(Bucket="raw", Key=key, Body=body, ContentType="application/json")
        return f"s3://raw/{key}"

    write_marker()


raw_smoke()
