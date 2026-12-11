import io
import json
import logging
import time
from urllib.parse import urlparse

import boto3
import pyarrow.parquet as pq
from botocore.exceptions import ClientError

from delta_pulse.state_store import StateStore, TableCheckpointState
from delta_pulse.tracker import FileMeta, PartitionTracker

logger = logging.getLogger("delta_pulse.tailer")


class DeltaLogTailer:
    def __init__(
        self,
        table_name: str,
        table_uri: str,
        storage_options: dict[str, str],
        tracker: PartitionTracker,
        state_store: StateStore | None = None,
    ):
        self.table_name = table_name
        self.table_uri = table_uri.rstrip("/")
        self.tracker = tracker
        self.state_store = state_store
        self.last_version: int = -1
        # Tracks active files so state can be serialized cleanly across restarts
        self._active_files: dict[str, dict] = {}

        parsed = urlparse(self.table_uri)
        self.bucket = parsed.netloc
        self.prefix = parsed.path.lstrip("/")

        self.s3 = boto3.client(
            "s3",
            endpoint_url=storage_options.get("AWS_ENDPOINT_URL"),
            aws_access_key_id=storage_options.get("AWS_ACCESS_KEY_ID"),
            aws_secret_access_key=storage_options.get("AWS_SECRET_ACCESS_KEY"),
            region_name=storage_options.get("AWS_REGION", "us-east-1"),
        )

    def _get_object_bytes(self, key: str) -> bytes | None:
        try:
            resp = self.s3.get_object(Bucket=self.bucket, Key=key)
            return resp["Body"].read()
        except ClientError as e:
            if e.response["Error"]["Code"] in ("NoSuchKey", "404"):
                return None
            raise

    def _record_add(
        self,
        path: str,
        size_bytes: int,
        partition_values: dict[str, str],
        event_ts: float | None = None,
    ) -> None:
        ts = event_ts if event_ts is not None else time.time()
        self._active_files[path] = {
            "size_bytes": size_bytes,
            "partition_values": partition_values,
            "last_write_ts": ts,
        }
        self.tracker.on_add(
            FileMeta(
                path=path, size_bytes=size_bytes, partition_values=partition_values
            ),
            event_ts=ts,
        )

    def _record_remove(self, path: str, partition_values: dict[str, str]) -> None:
        self._active_files.pop(path, None)
        self.tracker.on_remove(path=path, partition_values=partition_values)

    def _persist(self) -> None:
        if self.state_store:
            self.state_store.save(
                self.table_name,
                TableCheckpointState(
                    last_version=self.last_version,
                    active_files=self._active_files,
                ),
            )

    def bootstrap(self) -> None:
        """Restore from persisted StateStore if available; otherwise hydrate from _last_checkpoint."""
        if self.state_store:
            saved = self.state_store.load(self.table_name)
            if saved and saved.last_version >= 0:
                self.last_version = saved.last_version
                for path, meta in saved.active_files.items():
                    self._record_add(
                        path=path,
                        size_bytes=meta["size_bytes"],
                        partition_values=meta.get("partition_values") or {},
                        event_ts=meta.get("last_write_ts", 0.0),
                    )
                restored_version = self.last_version
                logger.info(
                    f"[{self.table_name}] Restored from saved state (no rescan): "
                    f"v{restored_version}, {len(self._active_files)} active files"
                )
                caught_up = self.poll()
                logger.info(
                    f"[{self.table_name}] Caught up {caught_up} new commit(s) since saved state: "
                    f"v{restored_version} -> v{self.last_version}"
                )
                return
            logger.info(
                f"[{self.table_name}] No saved state found, rebuilding from the Delta log"
            )

        # Fallback: Hydrate from Delta Lake's _last_checkpoint
        ckpt_key = f"{self.prefix}/_delta_log/_last_checkpoint"
        raw_ckpt = self._get_object_bytes(ckpt_key)
        if raw_ckpt:
            ckpt_meta = json.loads(raw_ckpt.decode("utf-8"))
            version = ckpt_meta["version"]
            parquet_key = f"{self.prefix}/_delta_log/{version:020d}.checkpoint.parquet"
            pq_bytes = self._get_object_bytes(parquet_key)
            if pq_bytes:
                table = pq.read_table(io.BytesIO(pq_bytes))
                for row in table.to_pylist():
                    add = row.get("add")
                    if add and add.get("path"):
                        self._record_add(
                            path=add["path"],
                            size_bytes=add["size"],
                            partition_values=add.get("partitionValues") or {},
                            event_ts=0.0,
                        )
                self.last_version = version
                self._persist()
                logger.info(
                    f"[{self.table_name}] Rescanned from Delta checkpoint v{version} "
                    f"({len(self._active_files)} active files)"
                )
        else:
            logger.info(
                f"[{self.table_name}] No Delta checkpoint, replaying log from v0"
            )

        replayed = self.poll()
        logger.info(
            f"[{self.table_name}] Bootstrap complete: replayed {replayed} commit(s), "
            f"now at v{self.last_version}, {len(self._active_files)} active files"
        )

    def poll(self) -> int:
        """Reads newly committed _delta_log JSON files sequentially and persists state."""
        processed = 0
        while True:
            next_version = self.last_version + 1
            log_key = f"{self.prefix}/_delta_log/{next_version:020d}.json"
            raw = self._get_object_bytes(log_key)
            if raw is None:
                break

            for line in raw.decode("utf-8").splitlines():
                if not line.strip():
                    continue
                action = json.loads(line)
                if "add" in action:
                    add = action["add"]
                    self._record_add(
                        path=add["path"],
                        size_bytes=add["size"],
                        partition_values=add.get("partitionValues") or {},
                    )
                elif "remove" in action:
                    rem = action["remove"]
                    self._record_remove(
                        path=rem["path"],
                        partition_values=rem.get("partitionValues") or {},
                    )

            self.last_version = next_version
            processed += 1

        if processed > 0:
            self._persist()

        return processed
