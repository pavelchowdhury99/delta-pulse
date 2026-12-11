import asyncio
import importlib.metadata
import logging
import os
import time
from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI, HTTPException
from prometheus_client import Counter, Gauge, Histogram, make_asgi_app

from delta_pulse.config import AppConfig, TableConfig
from delta_pulse.delta_executor import DeltaRsExecutor
from delta_pulse.delta_tailer import DeltaLogTailer
from delta_pulse.discovery import S3PrefixDiscoverer
from delta_pulse.state_store import S3StateStore, SQLiteStateStore
from delta_pulse.tracker import PartitionTracker

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("delta_pulse.control_plane")

try:
    VERSION = importlib.metadata.version("delta-pulse")
except importlib.metadata.PackageNotFoundError:
    VERSION = "unknown"

SMALL_FILES_GAUGE = Gauge(
    "deltapulse_small_files_detected",
    "Current count of small files per table",
    ["table"],
)
OPTIMIZE_JOBS_TOTAL = Counter(
    "deltapulse_optimize_jobs_total",
    "Total compaction jobs executed",
    ["table", "status"],
)
OPTIMIZE_DURATION = Histogram(
    "deltapulse_optimize_duration_seconds", "Compaction duration in seconds", ["table"]
)
ESTIMATED_SAVINGS_USD = Counter(
    "deltapulse_estimated_savings_usd_total",
    "Estimated S3 API + compute savings in USD",
    ["table"],
)
DISCOVERED_TABLES_GAUGE = Gauge(
    "deltapulse_monitored_tables_total", "Total number of tables currently tracked"
)


class ControlPlane:
    def __init__(self, cfg: AppConfig):
        self.cfg = cfg
        self.table_configs: dict[str, TableConfig] = {}
        self.paused: dict[str, bool] = {}
        self.trackers: dict[str, PartitionTracker] = {}
        self.tailers: dict[str, DeltaLogTailer] = {}
        self.executors: dict[str, DeltaRsExecutor] = {}
        self.stats: dict[str, dict] = {}
        self.last_discovery_ts: float = 0.0

        self.discoverer = (
            S3PrefixDiscoverer(cfg.watch_prefixes, cfg.storage_options)
            if cfg.watch_prefixes
            else None
        )

        # State store must exist before tables are registered
        if cfg.state.backend == "sqlite":
            self.state_store = SQLiteStateStore(cfg.state.sqlite_path)
        else:
            self.state_store = S3StateStore(cfg.state.s3_uri, cfg.storage_options)

        # Register any explicitly configured tables first
        for tbl in cfg.tables:
            self.register_table(tbl, bootstrap=False)

    def register_table(self, tbl: TableConfig, bootstrap: bool = True) -> bool:
        """Dynamically registers a new table if not already tracked."""
        if tbl.name in self.table_configs:
            return False

        self.table_configs[tbl.name] = tbl
        self.paused[tbl.name] = False
        tracker = PartitionTracker(
            small_file_threshold_mb=tbl.small_file_threshold_mb,
            target_file_size_mb=tbl.target_file_size_mb,
            min_small_files=tbl.min_small_files,
            cooldown_seconds=tbl.cooldown_seconds,
        )
        tailer = DeltaLogTailer(
            table_name=tbl.name,
            table_uri=tbl.uri,
            storage_options=self.cfg.storage_options,
            tracker=tracker,
            state_store=self.state_store,
        )
        executor = DeltaRsExecutor(
            tbl.uri, self.cfg.storage_options, self.cfg.max_concurrent_tasks
        )

        self.trackers[tbl.name] = tracker
        self.tailers[tbl.name] = tailer
        self.executors[tbl.name] = executor
        self.stats[tbl.name] = {
            "uri": tbl.uri,
            "compactions": 0,
            "files_removed": 0,
            "last_version": -1,
        }

        if bootstrap:
            try:
                tailer.bootstrap()
                self.stats[tbl.name]["last_version"] = tailer.last_version
            except Exception as e:  # noqa: BLE001 - one bad table must not stop the control plane
                logger.warning(f"Bootstrap skipped for {tbl.name}: {e}")

        DISCOVERED_TABLES_GAUGE.set(len(self.table_configs))
        logger.info(
            f"Registered Delta table '{tbl.name}' ({tbl.uri}) "
            f"[source={'discovered' if bootstrap else 'configured/startup'}, "
            f"small<{tbl.small_file_threshold_mb}MB, target={tbl.target_file_size_mb}MB, "
            f"min_small_files={tbl.min_small_files}, cooldown={tbl.cooldown_seconds}s]"
        )
        return True

    def run_discovery(self) -> None:
        if not self.discoverer:
            return

        found = self.discoverer.discover()
        new = [n for n in found if n not in self.table_configs]
        if new:
            logger.info(
                f"Discovery scan of {self.cfg.watch_prefixes}: {len(found)} Delta table(s), "
                f"new: {', '.join(new)}"
            )
        else:
            logger.debug(f"Discovery scan: {len(found)} table(s), none new")
        policy = self.cfg.default_table_policy
        for name, uri in found.items():
            if name not in self.table_configs:
                new_tbl = TableConfig(
                    name=name,
                    uri=uri,
                    small_file_threshold_mb=policy.small_file_threshold_mb,
                    target_file_size_mb=policy.target_file_size_mb,
                    min_small_files=policy.min_small_files,
                    cooldown_seconds=policy.cooldown_seconds,
                    vacuum_retention_hours=policy.vacuum_retention_hours,
                )
                self.register_table(new_tbl, bootstrap=True)

        self.last_discovery_ts = time.time()

    def bootstrap_all(self) -> None:
        logger.info(
            f"Delta-Pulse v{VERSION} starting | poll={self.cfg.poll_interval_seconds}s "
            f"discovery={self.cfg.discovery_interval_seconds}s max_concurrent={self.cfg.max_concurrent_tasks} "
            f"state={self.cfg.state.backend} watch={self.cfg.watch_prefixes or 'none'} "
            f"endpoint={self.cfg.storage_options.get('AWS_ENDPOINT_URL')}"
        )
        self.run_discovery()
        for name, tailer in self.tailers.items():
            if self.stats[name]["last_version"] == -1:
                try:
                    tailer.bootstrap()
                    self.stats[name]["last_version"] = tailer.last_version
                except Exception as e:  # noqa: BLE001 - one bad table must not stop the control plane
                    logger.warning(f"Bootstrap skipped for {name}: {e}")
        logger.info(
            "Bootstrap finished: "
            + (
                ", ".join(f"{n}@v{s['last_version']}" for n, s in self.stats.items())
                or "no tables yet"
            )
        )

    async def run_loop(self) -> None:
        while True:
            # Periodically scan watch_prefixes for newly created Delta tables
            if self.discoverer and (
                time.time() - self.last_discovery_ts
                >= self.cfg.discovery_interval_seconds
            ):
                await asyncio.to_thread(self.run_discovery)

            for name in list(self.table_configs.keys()):
                tailer = self.tailers[name]
                tracker = self.trackers[name]
                executor = self.executors[name]

                try:
                    tailer.poll()
                    self.stats[name]["last_version"] = tailer.last_version
                except Exception as e:  # noqa: BLE001 - one bad table must not stop the control loop
                    logger.debug(f"Waiting for table {name} to appear: {e}")
                    continue

                total_small = sum(
                    len(p.small_files(tracker.threshold_bytes))
                    for p in tracker.partitions.values()
                )
                SMALL_FILES_GAUGE.labels(table=name).set(total_small)

                if self.paused.get(name):
                    continue

                candidates = tracker.get_candidates()
                for state, adaptive_target, reason in candidates[:2]:
                    small_before = len(state.small_files(tracker.threshold_bytes))
                    logger.info(
                        f"[{name}] Triggering compaction on partition={state.partition_dict} "
                        f"(small_files={small_before}, reason={reason})"
                    )
                    ok, duration, _metrics = await asyncio.to_thread(
                        executor.compact_partition,
                        state.partition_dict,
                        adaptive_target,
                    )
                    OPTIMIZE_DURATION.labels(table=name).observe(duration)

                    logger.info(
                        f"[{name}] Compaction {'succeeded' if ok else 'FAILED'} on "
                        f"partition={state.partition_dict} in {duration:.2f}s "
                        f"(small_files_before={small_before})"
                    )
                    if ok:
                        tracker.record_success(state.key)
                        OPTIMIZE_JOBS_TOTAL.labels(table=name, status="success").inc()
                        self.stats[name]["compactions"] += 1
                        self.stats[name]["files_removed"] += small_before
                        ESTIMATED_SAVINGS_USD.labels(table=name).inc(0.02)
                        tailer.poll()
                    else:
                        tracker.record_failure(state.key)
                        OPTIMIZE_JOBS_TOTAL.labels(table=name, status="failed").inc()

            await asyncio.sleep(self.cfg.poll_interval_seconds)


config_path = os.getenv("DELTA_PULSE_CONFIG", "/etc/delta-pulse/config.yaml")
app_config = AppConfig.load(config_path)
plane = ControlPlane(app_config)


@asynccontextmanager
async def lifespan(app: FastAPI):
    plane.bootstrap_all()
    task = asyncio.create_task(plane.run_loop())
    yield
    task.cancel()


app = FastAPI(title="Delta-Pulse Control Plane", lifespan=lifespan)
app.mount("/metrics", make_asgi_app())


@app.get("/healthz")
def healthz():
    return {"status": "ok"}


@app.get("/tables")
def list_tables():
    out = {}
    for name, tracker in plane.trackers.items():
        out[name] = {
            "uri": plane.stats[name]["uri"],
            "paused": plane.paused[name],
            "last_processed_version": plane.stats[name]["last_version"],
            "compactions_completed": plane.stats[name]["compactions"],
            "partitions": {
                str(st.partition_dict): {
                    "total_files": len(st.files),
                    "small_files": len(st.small_files(tracker.threshold_bytes)),
                    "quarantined": st.quarantine_until_ts > time.time(),
                }
                for st in tracker.partitions.values()
            },
        }
    return out


@app.post("/tables/{name}/pause")
def pause_table(name: str):
    if name not in plane.paused:
        raise HTTPException(status_code=404, detail="Table not found")
    plane.paused[name] = True
    return {"table": name, "paused": True}


@app.post("/tables/{name}/resume")
def resume_table(name: str):
    if name not in plane.paused:
        raise HTTPException(status_code=404, detail="Table not found")
    plane.paused[name] = False
    return {"table": name, "paused": False}


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8080)
