import logging
import time

from deltalake import DeltaTable
from deltalake.exceptions import CommitFailedError

logger = logging.getLogger("delta_pulse.executor")


class DeltaRsExecutor:
    def __init__(
        self,
        table_uri: str,
        storage_options: dict[str, str],
        max_concurrent_tasks: int = 2,
    ):
        self.table_uri = table_uri
        self.storage_options = storage_options
        self.max_concurrent_tasks = max_concurrent_tasks

    def compact_partition(
        self, partition_dict: dict[str, str], target_size_bytes: int
    ) -> tuple[bool, float, dict]:
        start = time.perf_counter()
        filters: list[tuple[str, str, str]] = [
            (col, "=", str(val)) for col, val in partition_dict.items()
        ]
        try:
            dt = DeltaTable(self.table_uri, storage_options=self.storage_options)
            metrics = dt.optimize.compact(
                partition_filters=filters if filters else None,
                target_size=target_size_bytes,
                max_concurrent_tasks=self.max_concurrent_tasks,
            )
            duration = time.perf_counter() - start
            logger.info(
                f"Compacted {self.table_uri} partition={partition_dict} "
                f"in {duration:.2f}s | metrics={metrics}"
            )
            return True, duration, metrics
        except CommitFailedError as occ_err:
            duration = time.perf_counter() - start
            logger.warning(
                f"OCC conflict on {self.table_uri} partition={partition_dict}: {occ_err}"
            )
            return False, duration, {"error": "occ_conflict"}
        except Exception as exc:
            duration = time.perf_counter() - start
            logger.exception(
                f"Compaction failed on {self.table_uri} partition={partition_dict}"
            )
            return False, duration, {"error": str(exc)}

    def vacuum(self, retention_hours: int = 168) -> list[str]:
        dt = DeltaTable(self.table_uri, storage_options=self.storage_options)
        deleted = dt.vacuum(
            retention_hours=retention_hours,
            enforce_retention_duration=False,
            dry_run=False,
        )
        if deleted:
            logger.info(f"Vacuumed {len(deleted)} obsolete files from {self.table_uri}")
        return deleted
