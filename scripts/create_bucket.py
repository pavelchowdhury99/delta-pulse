import argparse
import os
import time

import boto3
from botocore.exceptions import BotoCoreError, ClientError


# Demo-only fallback credentials for the local MinIO; override via env vars.
def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bucket", default="lakehouse")
    p.add_argument("--retries", type=int, default=30)
    a = p.parse_args()

    s3 = boto3.client(
        "s3",
        endpoint_url=os.environ.get("AWS_ENDPOINT_URL", "http://localhost:9000"),
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "minioadmin"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "minioadmin"),
        region_name="us-east-1",
    )
    for _ in range(a.retries):
        try:
            names = [b["Name"] for b in s3.list_buckets().get("Buckets", [])]
            if a.bucket in names:
                print(f"Bucket exists: {a.bucket}")
            else:
                s3.create_bucket(Bucket=a.bucket)
                print(f"Created bucket: {a.bucket}")
            return
        except (BotoCoreError, ClientError):
            time.sleep(1)  # MinIO may still be starting
    raise SystemExit(f"Could not reach MinIO to create bucket {a.bucket}")


if __name__ == "__main__":
    main()
