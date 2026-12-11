import json
import logging
import os
import sqlite3
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from urllib.parse import urlparse

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger("delta_pulse.state_store")


@dataclass
class TableCheckpointState:
    last_version: int = -1
    # Maps file_path -> {"size_bytes": int, "partition_values": dict, "last_write_ts": float}
    active_files: dict[str, dict] = field(default_factory=dict)


class StateStore(ABC):
    @abstractmethod
    def load(self, table_name: str) -> TableCheckpointState | None:
        pass

    @abstractmethod
    def save(self, table_name: str, state: TableCheckpointState) -> None:
        pass


class S3StateStore(StateStore):
    """Stores per-table JSON state checkpoints directly in S3/MinIO."""

    def __init__(self, state_uri: str, storage_options: dict[str, str]):
        parsed = urlparse(state_uri.rstrip("/"))
        self.bucket = parsed.netloc
        self.prefix = parsed.path.lstrip("/")
        self.s3 = boto3.client(
            "s3",
            endpoint_url=storage_options.get("AWS_ENDPOINT_URL"),
            aws_access_key_id=storage_options.get("AWS_ACCESS_KEY_ID"),
            aws_secret_access_key=storage_options.get("AWS_SECRET_ACCESS_KEY"),
            region_name=storage_options.get("AWS_REGION", "us-east-1"),
        )

    def _key(self, table_name: str) -> str:
        base = f"{self.prefix}/" if self.prefix else ""
        return f"{base}{table_name}.state.json"

    def load(self, table_name: str) -> TableCheckpointState | None:
        try:
            resp = self.s3.get_object(Bucket=self.bucket, Key=self._key(table_name))
            raw = json.loads(resp["Body"].read().decode("utf-8"))
            return TableCheckpointState(
                last_version=raw.get("last_version", -1),
                active_files=raw.get("active_files", {}),
            )
        except ClientError as e:
            if e.response["Error"]["Code"] in ("NoSuchKey", "404"):
                logger.info(
                    f"[{table_name}] No saved state at s3://{self.bucket}/{self._key(table_name)}"
                )
                return None
            logger.warning(f"Failed to load S3 state for {table_name}: {e}")
            return None

    def save(self, table_name: str, state: TableCheckpointState) -> None:
        payload = json.dumps(
            {
                "last_version": state.last_version,
                "active_files": state.active_files,
            }
        ).encode("utf-8")
        self.s3.put_object(
            Bucket=self.bucket,
            Key=self._key(table_name),
            Body=payload,
            ContentType="application/json",
        )


class SQLiteStateStore(StateStore):
    """Stores per-table state checkpoints in a local SQLite database."""

    def __init__(self, db_path: str = "/tmp/delta_pulse_state.db"):
        os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
        self.db_path = db_path
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS table_checkpoints (
                    table_name TEXT PRIMARY KEY,
                    last_version INTEGER NOT NULL,
                    active_files_json TEXT NOT NULL
                )
                """
            )

    def load(self, table_name: str) -> TableCheckpointState | None:
        with sqlite3.connect(self.db_path) as conn:
            row = conn.execute(
                "SELECT last_version, active_files_json FROM table_checkpoints WHERE table_name = ?",
                (table_name,),
            ).fetchone()
        if not row:
            return None
        return TableCheckpointState(
            last_version=row[0],
            active_files=json.loads(row[1]),
        )

    def save(self, table_name: str, state: TableCheckpointState) -> None:
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO table_checkpoints (table_name, last_version, active_files_json)
                VALUES (?, ?, ?)
                ON CONFLICT(table_name) DO UPDATE SET
                    last_version = excluded.last_version,
                    active_files_json = excluded.active_files_json
                """,
                (table_name, state.last_version, json.dumps(state.active_files)),
            )
