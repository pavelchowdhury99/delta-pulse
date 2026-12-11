import logging
from urllib.parse import urlparse

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger("delta_pulse.discovery")


class S3PrefixDiscoverer:
    def __init__(self, watch_prefixes: list[str], storage_options: dict[str, str]):
        self.watch_prefixes = watch_prefixes
        self.s3 = boto3.client(
            "s3",
            endpoint_url=storage_options.get("AWS_ENDPOINT_URL"),
            aws_access_key_id=storage_options.get("AWS_ACCESS_KEY_ID"),
            aws_secret_access_key=storage_options.get("AWS_SECRET_ACCESS_KEY"),
            region_name=storage_options.get("AWS_REGION", "us-east-1"),
        )

    def _is_delta_table(self, bucket: str, table_prefix: str) -> bool:
        """Checks if a prefix contains at least one entry inside _delta_log/."""
        log_prefix = f"{table_prefix.rstrip('/')}/_delta_log/"
        try:
            resp = self.s3.list_objects_v2(Bucket=bucket, Prefix=log_prefix, MaxKeys=1)
            return resp.get("KeyCount", 0) > 0
        except ClientError as e:
            logger.debug(f"Error checking {bucket}/{log_prefix}: {e}")
            return False

    def discover(self) -> dict[str, str]:
        """
        Scans configured S3 watch_prefixes (e.g. 's3://lakehouse/') for Delta tables.
        Returns a mapping of {table_name: table_uri}.
        """
        discovered: dict[str, str] = {}

        for raw_uri in self.watch_prefixes:
            parsed = urlparse(raw_uri.rstrip("/") + "/")
            bucket = parsed.netloc
            base_prefix = parsed.path.lstrip("/")

            try:
                paginator = self.s3.get_paginator("list_objects_v2")
                pages = paginator.paginate(
                    Bucket=bucket, Prefix=base_prefix, Delimiter="/"
                )

                for page in pages:
                    for cp in page.get("CommonPrefixes", []):
                        candidate_prefix = cp[
                            "Prefix"
                        ]  # e.g. "events/" or "raw/orders/"
                        if self._is_delta_table(bucket, candidate_prefix):
                            clean_prefix = candidate_prefix.rstrip("/")
                            table_name = clean_prefix.split("/")[-1]
                            table_uri = f"s3://{bucket}/{clean_prefix}"
                            discovered[table_name] = table_uri
            except ClientError as e:
                logger.warning(f"Discovery failed for {raw_uri}: {e}")

        return discovered
