import math
import time
from dataclasses import dataclass, field


@dataclass
class FileMeta:
    path: str
    size_bytes: int
    partition_values: dict[str, str]


@dataclass
class PartitionState:
    key: tuple[tuple[str, str], ...]
    partition_dict: dict[str, str]
    files: dict[str, int] = field(default_factory=dict)  # path -> size_bytes
    last_write_ts: float = 0.0
    consecutive_failures: int = 0
    quarantine_until_ts: float = 0.0

    def small_files(self, threshold_bytes: int) -> list[tuple[str, int]]:
        return [(p, s) for p, s in self.files.items() if s < threshold_bytes]


class PartitionTracker:
    def __init__(
        self,
        small_file_threshold_mb: int,
        target_file_size_mb: int,
        min_small_files: int,
        cooldown_seconds: int,
    ):
        self.threshold_bytes = small_file_threshold_mb * 1024 * 1024
        self.target_bytes = target_file_size_mb * 1024 * 1024
        self.min_small_files = min_small_files
        self.cooldown_seconds = cooldown_seconds
        self.partitions: dict[tuple[tuple[str, str], ...], PartitionState] = {}

    def _make_key(
        self, partition_values: dict[str, str]
    ) -> tuple[tuple[str, str], ...]:
        return tuple(sorted((k, str(v)) for k, v in partition_values.items()))

    def on_add(self, meta: FileMeta, event_ts: float | None = None) -> None:
        key = self._make_key(meta.partition_values)
        if key not in self.partitions:
            self.partitions[key] = PartitionState(
                key=key, partition_dict=meta.partition_values
            )
        state = self.partitions[key]
        state.files[meta.path] = meta.size_bytes
        state.last_write_ts = event_ts or time.time()

    def on_remove(self, path: str, partition_values: dict[str, str]) -> None:
        key = self._make_key(partition_values)
        if key in self.partitions:
            self.partitions[key].files.pop(path, None)

    def get_candidates(self) -> list[tuple[PartitionState, int, str]]:
        """Returns (PartitionState, adaptive_target_bytes, reason)."""
        now = time.time()
        candidates = []

        for state in self.partitions.values():
            if now < state.quarantine_until_ts:
                continue

            small = state.small_files(self.threshold_bytes)
            count = len(small)
            if count < self.min_small_files:
                continue

            idle_seconds = now - state.last_write_ts
            is_warm = idle_seconds >= self.cooldown_seconds
            is_hot_overflow = count >= (self.min_small_files * 3)

            if not (is_warm or is_hot_overflow):
                continue

            total_small_bytes = sum(s for _, s in small)
            # Adaptive target size: avoid leaving a tiny remainder file
            ideal_chunks = max(1, round(total_small_bytes / self.target_bytes))
            adaptive_target = max(
                self.threshold_bytes,
                min(self.target_bytes * 2, math.ceil(total_small_bytes / ideal_chunks)),
            )
            reason = "warm_cooldown" if is_warm else "hot_high_watermark"
            candidates.append((state, adaptive_target, reason))

        # Prioritize partitions with the highest small-file count
        candidates.sort(
            key=lambda x: len(x[0].small_files(self.threshold_bytes)), reverse=True
        )
        return candidates

    def record_success(self, key: tuple[tuple[str, str], ...]) -> None:
        if key in self.partitions:
            self.partitions[key].consecutive_failures = 0

    def record_failure(self, key: tuple[tuple[str, str], ...]) -> None:
        if key in self.partitions:
            st = self.partitions[key]
            st.consecutive_failures += 1
            if st.consecutive_failures >= 3:
                backoff = min(3600, 30 * (2 ** (st.consecutive_failures - 3)))
                st.quarantine_until_ts = time.time() + backoff
