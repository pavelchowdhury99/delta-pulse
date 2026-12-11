import argparse
import os
import random
import time
from datetime import UTC, datetime

import boto3
import pyarrow as pa
from deltalake import write_deltalake


def ensure_bucket(bucket_name: str, endpoint: str, key: str, secret: str) -> None:
    s3 = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=key,
        aws_secret_access_key=secret,
        region_name="us-east-1",
    )
    existing = [b["Name"] for b in s3.list_buckets().get("Buckets", [])]
    if bucket_name not in existing:
        s3.create_bucket(Bucket=bucket_name)
        print(f"Created bucket: {bucket_name}")


# Demo-only fallback credentials for the local MinIO; override via env vars.
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--uri", default="s3://lakehouse/events")
    parser.add_argument("--batches", type=int, default=25)
    parser.add_argument("--delay", type=float, default=0.5)
    args = parser.parse_args()

    storage_options = {
        "AWS_ENDPOINT_URL": os.getenv("AWS_ENDPOINT_URL", "http://localhost:9000"),
        "AWS_ACCESS_KEY_ID": os.getenv("AWS_ACCESS_KEY_ID", "minioadmin"),
        "AWS_SECRET_ACCESS_KEY": os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin"),
        "AWS_REGION": "us-east-1",
        "AWS_ALLOW_HTTP": "true",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    }

    ensure_bucket(
        "lakehouse",
        storage_options["AWS_ENDPOINT_URL"],
        storage_options["AWS_ACCESS_KEY_ID"],
        storage_options["AWS_SECRET_ACCESS_KEY"],
    )

    regions = ["ap-south-1", "us-east-1"]
    print(f"Streaming {args.batches} micro-batches to {args.uri}...")

    for i in range(args.batches):
        region = random.choice(regions)
        batch_data = pa.table(
            {
                "event_id": [f"evt-{i}-{j}" for j in range(500)],
                "region": [region] * 500,
                "amount": [round(random.uniform(10.0, 500.0), 2) for _ in range(500)],
                "ts": [datetime.now(UTC).isoformat()] * 500,
            }
        )
        write_deltalake(
            args.uri,
            batch_data,
            mode="append",
            partition_by=["region"],
            storage_options=storage_options,
        )
        print(f"  Committed micro-batch {i + 1}/{args.batches} (region={region})")
        time.sleep(args.delay)

    print("Done streaming micro-batches!")


if __name__ == "__main__":
    main()
