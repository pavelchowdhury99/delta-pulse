# ⚡ Delta-Pulse

**Zero-JVM, Event-Driven Small-File Compaction & Lakehouse Maintenance Control Plane for Kubernetes.**

[![Quality & Manifest Checks](https://img.shields.io/github/actions/workflow/status/pavelchowdhury99/delta-pulse/quality-checks.yml?style=for-the-badge&logo=githubactions&logoColor=white&label=Quality%20%26%20Manifest%20Checks)](https://github.com/pavelchowdhury99/delta-pulse/actions/workflows/quality-checks.yml)
![Python 3.11+](https://img.shields.io/badge/Python-3.11+-blue.svg?style=for-the-badge&logo=python&logoColor=white)
![Engine: delta-rs](https://img.shields.io/badge/Engine-delta--rs%20(Rust)-orange.svg?style=for-the-badge&logo=python&logoColor=white)
![Kubernetes](https://img.shields.io/badge/Deployment-Kubernetes%20%7C%20KinD-326CE5.svg?style=for-the-badge&logo=python&logoColor=white)
![Ruff](https://img.shields.io/badge/Code%20Style-Ruff-D7FF64?style=for-the-badge&logo=ruff&logoColor=black)
<!-- ![License: Apache 2.0](https://img.shields.io/badge/License-Apache%202.0-green.svg) -->

![Delta-Pulse crash-recovery demo: live logs on top, seed, kill and redeploy below](docs/assets/demo.gif)

---

## 🚀 Why Delta-Pulse?

High-throughput streaming writers (Apache Spark Structured Streaming, Apache Flink, Kafka Connect, CDC pipelines) write frequent micro-batches to object storage, generating thousands of tiny Parquet files (`< 32 MB`). This creates the classic **Small File Problem**:

* **Slow Queries:** Downstream engines (DuckDB, Trino, Polars, Spark) spend more time on S3 `LIST`/`HEAD`/`GET` metadata overhead than scanning actual data.
* **Heavy Spark CronJobs:** Spinning up dedicated JVM Spark clusters just to run scheduled `OPTIMIZE` jobs introduces cold-start delays, high compute costs, and over-provisioned memory footprints.
* **Inline Compaction Bottlenecks:** Running compaction synchronously inside streaming writers stalls micro-batch latency.

**Delta-Pulse** solves this by decoupling table maintenance from heavy compute clusters. It tails transaction logs incrementally (`O(Δ commits)` with zero full-bucket `LIST` scans), tracks partition temperature, and executes bin-packing compaction in-process using native **Rust (`delta-rs`)** inside a lightweight Kubernetes pod.

---

## ✨ Key Capabilities (Implemented in MVP)

* **Zero-JVM Rust Execution (`delta-rs`):** Compacts fragmented partitions in `< 1s` cold-start time inside a single lightweight container (`100m` CPU, `256Mi–1Gi` RAM by default).
* **Incremental Log Tailing & Checkpoint Hydration:** Bootstraps from Delta Lake's `_last_checkpoint` Parquet file and sequentially tails `_delta_log/*.json`—avoiding expensive full-bucket object listings.
* **S3 Prefix Auto-Discovery (`discovery.py`):** Automatically detects newly created Delta tables under configured bucket prefixes (`watch_prefixes`) using shallow delimiter scans and applies default compaction policies on the fly.
* **Hot vs. Warm Partition Tiering (`tracker.py`):**
  * **Warm Partitions:** Debounces compaction until writes settle (`cooldown_seconds`), minimizing Optimistic Concurrency Control (OCC) conflicts.
  * **Hot Overflow Guard:** Automatically triggers light compaction if an active 24/7 partition crosses `3x` the small-file threshold.
  * **Adaptive Target Sizing:** Calculates ideal chunk counts so partitions split evenly without leaving tiny remainder files.
  * **Dead-Letter Quarantine:** Places repeatedly failing partitions into exponential backoff so healthy partitions are never blocked.
* **Crash-Resilient State Persistence (`state_store.py`):** Persists `last_version` and active file metadata to **S3/MinIO** or **SQLite**, allowing pods to resume instantly after restarts: they restore the saved snapshot and replay only the commits written while they were down, with no table rescan.
* **Control Plane API & Prometheus Telemetry (`main.py`):** Exposes `/tables`, `/tables/{name}/pause`, `/tables/{name}/resume`, and `/metrics` on port `:8080`.

---

## 🏗️ System Architecture

```mermaid
flowchart TB
    Writers["Streaming Writers<br/>Spark / Flink / CDC"] -->|Micro-batches| Storage[("Object Storage<br/>S3 / MinIO<br/>_delta_log/*.json")]

    subgraph K8sPod["Kubernetes Pod: Delta-Pulse Daemon"]
        direction TB
        Discovery["S3 Prefix Auto-Discovery<br/>discovery.py"] --> Tailer["Incremental Log Tailer<br/>_delta_log + Checkpoint Hydration"]
        Tailer <--> StateStore[("State Store<br/>S3 JSON / SQLite")]
        Tailer --> Tracker["Partition Fragmentation &<br/>Temperature Tracker<br/>Hot vs. Warm + Quarantine"]
        Tracker --> Selector["Priority Candidate Selector &<br/>Adaptive Target Sizing"]
        Selector --> Executor["Native Rust Executor<br/>delta-rs bin-packing"]
        Selector -.-> API["FastAPI Control API &<br/>Prometheus Metrics :8080"]
    end

    Storage -->|"1. Shallow Prefix Scan &<br/>Sequential JSON Tail"| Discovery
    Executor -->|"2. Atomic Delta Commit<br/>128MB+ Parquet Files"| Storage
```

---

## 🔄 Compaction & Partition Lifecycle Flow

```mermaid
sequenceDiagram
    autonumber
    participant S3 as Object Storage (S3/MinIO)
    participant Tailer as DeltaLogTailer
    participant Tracker as PartitionTracker
    participant Exec as DeltaRsExecutor (Rust)

    loop Every poll_interval_seconds
        Tailer->>S3: GET _delta_log/{last_version + 1}.json
        S3-->>Tailer: Commit actions (add / remove)
        Tailer->>Tracker: Update partition file sizes & last_write_ts
        Tailer->>S3: Persist checkpoint state (last_version + active_files)
    end

    Tracker->>Tracker: Evaluate Warm (cooldown elapsed) or Hot Overflow (3x threshold)
    alt Candidate Partition Eligible
        Tracker->>Exec: Trigger compact_partition(filters, adaptive_target_bytes)
        Exec->>S3: Read small Parquet files & write consolidated 128MB+ file
        Exec->>S3: Atomic _delta_log commit (add new, remove old)
        alt Commit Succeeded
            Exec-->>Tracker: Record success & reset failure count
        else OCC Conflict / Error
            Exec-->>Tracker: Record failure (quarantine after 3 consecutive failures)
        end
    end
```

---

## 📂 Repository Structure

```text
delta-pulse/
├── pyproject.toml               # Dependencies (deltalake, pyarrow, fastapi, boto3, prometheus-client)
├── Dockerfile                   # Slim Python 3.11 image (BuildKit pip cache)
├── Makefile                     # KinD cluster, build, seed, logs, crash-recovery demo & teardown
├── config.yaml                  # Sample local configuration (credentials come from env vars)
├── delta_pulse/
│   ├── config.py                # Pydantic config models, default table policies, env credentials
│   ├── discovery.py             # S3 prefix auto-discovery for new Delta tables
│   ├── state_store.py           # S3 & SQLite checkpoint persistence across pod restarts
│   ├── tracker.py               # Partition fragmentation, hot/warm tiering & quarantine
│   ├── delta_tailer.py          # Incremental _delta_log JSON & checkpoint.parquet tailer
│   ├── delta_executor.py        # Native Rust (delta-rs) compaction & vacuum engine
│   └── main.py                  # Async control loop, FastAPI endpoints & Prometheus metrics
├── scripts/
│   ├── seed_table.py            # Micro-batch streaming simulator for local demos
│   └── create_bucket.py         # Idempotent bucket creation (run by `make up`)
├── k8s/
│   ├── kind-config.yaml         # Single-node KinD cluster
│   ├── minio.yaml               # In-cluster MinIO + demo credentials Secret
│   └── delta-pulse.yaml         # ConfigMap, Deployment (strategy: Recreate) & Service
├── docs/assets/                 # demo.tape (VHS) + demo-session.sh / demo-narrator.sh (tmux layout, live status bar)
└── .github/workflows/           # CI: ruff, manifests, Docker build + import smoke test
```

---

## ⚡ Quickstart: Local KinD Demo

Run the entire stack locally using **Docker**, **KinD**, and **Make**. All `kubectl` commands use an isolated `./.kubeconfig` so your global Kubernetes config stays untouched.

### Prerequisites
* Docker
* KinD (`kind`)
* `kubectl`

### 1. Spin Up the Cluster, Build & Deploy
```bash
make up
```
Creates a single-node KinD cluster (`delta-pulse-demo`) and builds the image in parallel, loads both the image and MinIO into the cluster, deploys MinIO, creates the `lakehouse` bucket, then deploys Delta-Pulse into the `data-platform` namespace.

`make up` is **idempotent and incremental**: an existing cluster is reused, and the image is rebuilt/reloaded only when the `Dockerfile`, `pyproject.toml` or any `.py` file changes. A repeat run takes seconds; the first run takes a few minutes (cluster creation and image loading).

### 2. Stream Micro-Batches into MinIO
```bash
make seed
```
Simulates 24 rapid streaming micro-batch commits (`~50 KB` Parquet files) into `s3://lakehouse/events`.

### 3. Watch Live Logs
```bash
make logs
```
Shows the startup banner (version and settings), whether each table was restored from saved state or rescanned, and every compaction with its duration. Once a partition cools down (`cooldown_seconds: 10`), Delta-Pulse triggers `delta-rs` compaction.

### 4. Test S3 Auto-Discovery on a Brand-New Table
```bash
make seed-new-table
```
Creates a brand-new `s3://lakehouse/orders` table on the fly. Within `discovery_interval_seconds`, Delta-Pulse discovers `orders`, registers it with the default policy, and compacts its partitions without a restart.

### 5. Test Crash Recovery
```bash
make crash-recovery-test
```
Deletes the Delta-Pulse deployment, writes new batches while it is down, redeploys, and prints how it recovers:

```text
[events] Restored from saved state (no rescan): v31, 3 active files
[events] Caught up 5 new commit(s) since saved state: v31 -> v36
```

Prefer to drive it yourself? Run `make force-kill-delta-pulse`, write data with `make seed` / `make seed-new-table`, then `make redeploy-delta-pulse`.

### 6. Inspect Control Plane API, Metrics & MinIO UI
In a separate terminal, forward ports `8080` (Delta-Pulse) and `9000/9001` (MinIO):
```bash
make port-forward
```
* **Check live partition status:** `make status` (or visit `http://localhost:8080/tables`)
* **Check Prometheus metrics:** `make metrics` (or visit `http://localhost:8080/metrics`)
* **Browse Parquet files in MinIO Console:** Open `http://localhost:9001`. The demo credentials are in the `minio-credentials` Secret in `k8s/minio.yaml` (local KinD only).

### 7. Tear Down
```bash
make down
```

Run `make help` to list every target.

### Record the demo
`docs/assets/demo.tape` is a [VHS](https://github.com/charmbracelet/vhs) script. It builds a tmux layout (`demo-session.sh`) with live Delta-Pulse logs on top and a shell at the bottom, where the seed / kill / redeploy steps are typed. A narrator (`demo-narrator.sh`) keeps the status bar in step with the real cluster state (running, control plane down, recovered, back to normal). Needs `vhs` and `tmux`. With the cluster up, run from the repo root:
```bash
vhs docs/assets/demo.tape   # writes docs/assets/demo.gif (~3.5 min real time, ~70 s played back)
```
The demo uses shortened seeds (`make seed SEED_BATCHES=12`, `make seed-new-table ORDERS_BATCHES=8`); the defaults are 24 and 15 batches.

---

## 🔬 How It Works

### Catching up with commits
`DeltaLogTailer.poll()` reads `_delta_log/<next_version>.json` one version at a time (a plain `GET`, never a bucket `LIST`) and applies each `add`/`remove` to the partition tracker. It stops at the first missing version and saves `last_version` plus the active file map to the state store. After a restart, Delta-Pulse restores that snapshot and replays only the newer commits.

### Which files get compacted
Delta-Pulse decides **when** to compact a partition; `delta-rs` decides **which files** to rewrite.

* A partition is eligible when it has at least `min_small_files` files under `small_file_threshold_mb`, and it is either idle for `cooldown_seconds` (warm) or has `3x min_small_files` small files (hot overflow). Up to two partitions are compacted per loop, most fragmented first.
* `optimize.compact` runs against the table's **latest version** and bin-packs **all** eligible files in the partition into files near the target size in one commit. It does not take just "the last N" files. Large files are left alone.
* `delta-rs` judges eligibility by the `target_size` Delta-Pulse passes in, not by `small_file_threshold_mb`, so a file between the two thresholds can still be rewritten.
* If a concurrent writer wins the commit, compaction fails with an OCC conflict, the failure is counted, and repeated failures quarantine the partition with exponential backoff.

### Known limitations
* If old `_delta_log` JSON files have been cleaned up past the saved version, the tailer sees "no new commits" and never catches up. A fallback that rebuilds from the latest checkpoint is on the roadmap.
* Each poll costs one S3 `GET` per table, even when nothing changed.

---

## ⚙️ Configuration

| Key | Default | Meaning |
|---|---|---|
| `poll_interval_seconds` | `5` | How often each table's log is polled |
| `discovery_interval_seconds` | `15` | How often `watch_prefixes` are scanned for new tables |
| `max_concurrent_tasks` | `2` | Parallel bin rewrites inside one compaction |
| `watch_prefixes` | `[]` | S3 prefixes scanned for Delta tables; empty disables discovery |
| `default_table_policy.*` | see `config.py` | `small_file_threshold_mb`, `target_file_size_mb`, `min_small_files`, `cooldown_seconds`, `vacuum_retention_hours` |
| `tables[]` | `[]` | Explicit per-table overrides (`name`, `uri`, policy fields) |
| `state.backend` | `s3` | `s3` or `sqlite` checkpoint storage (`state.s3_uri` / `state.sqlite_path`) |
| `storage_options.*` | | Passed to `boto3` and `delta-rs` (endpoint, region, `AWS_ALLOW_HTTP`, ...) |

Set `DELTA_PULSE_CONFIG` to point at the config file (default `/etc/delta-pulse/config.yaml`).

### Credentials
Credentials are **not** read from the config file. Delta-Pulse takes `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from the environment, which on Kubernetes come from a Secret (`secretKeyRef`). The `minio-credentials` Secret in `k8s/minio.yaml` holds **throwaway demo values for the local KinD cluster only**; in a real environment create that Secret out of band (or use workload identity) and never commit it. `./.kubeconfig` is generated locally, contains cluster client keys, and is git-ignored.

---

## 🛠️ Development

Formatting and linting use [Ruff](https://docs.astral.sh/ruff/), pinned to the same version as the repo's pre-commit hook and CI:
```bash
uvx ruff@0.17.6 format .
uvx ruff@0.17.6 check --fix .
```
CI (`.github/workflows/quality-checks.yml`) runs Ruff, a syntax check, Kubernetes manifest validation (`kubeconform`), a Dockerfile lint, a Docker build with an import smoke test, and a Makefile dry run.

---

## 🧩 Extending Delta-Pulse

Delta-Pulse is designed with clean separation between **discovery**, **log tailing**, **state tracking**, and **execution**, making it straightforward to extend.

```mermaid
flowchart LR
    subgraph DiscoveryLayer ["Discovery Layer"]
        D1["S3PrefixDiscoverer<br/>(Delta & Iceberg)"]
    end

    subgraph AdapterLayer ["Table Format Adapters"]
        T1["DeltaLogTailer<br/>(_delta_log)"]
        T2["IcebergMetadataTailer<br/>(metadata.json)"]
    end

    subgraph CoreEngine ["Core Control Plane"]
        Core["PartitionTracker &<br/>Priority Scheduler"]
    end

    subgraph ExecutorLayer ["Execution Backends"]
        E1["DeltaRsExecutor<br/>(Rust)"]
        E2["PyIcebergExecutor<br/>(Arrow)"]
        E3["SparkConnectExecutor<br/>(Fallback > 2GB)"]
    end

    D1 --> T1 & T2
    T1 & T2 -->|FileMeta| Core
    Core --> E1 & E2 & E3
```

### 1. Adding Other Table Formats (e.g., Apache Iceberg or Apache Hudi)
To add **Apache Iceberg** support:
1. **Create an Iceberg Tailer (`delta_pulse/iceberg_tailer.py`):**
   * Use `pyiceberg.catalog` (or read `version-hint.text` / `*.metadata.json` directly from object storage) to track `current-snapshot-id`.
   * Parse manifest lists and manifest files (`added_files_count`, `deleted_files_count`) and emit `FileMeta(path, size_bytes, partition_values)` directly into the existing `PartitionTracker`.
2. **Create an Iceberg Executor (`delta_pulse/iceberg_executor.py`):**
   * Use `pyiceberg` + `pyarrow` to read small data files for the target partition, write consolidated `128 MB+` Parquet files, and commit an atomic `overwrite` / `replace_files` transaction.
3. **Update `discovery.py`:**
   * Check for a `metadata/` folder containing `*.metadata.json` alongside `_delta_log/` and tag discovered tables with `format: "delta" | "iceberg"`.

### 2. Adding Other Cloud Storage Backends (AWS S3, Azure ADLS Gen2, GCS)
Because `deltalake` (`delta-rs`) natively supports AWS S3, Azure Blob/ADLS Gen2, and Google Cloud Storage via `storage_options`, extending storage requires minimal changes:

1. **Abstract Object Store Reads (`delta_pulse/storage.py`):**
   * Replace direct `boto3` calls in `delta_tailer.py`, `discovery.py`, and `state_store.py` with `obstore` or `fsspec` (`s3fs`, `adlfs`, `gcsfs`) so `get_bytes()`, `put_bytes()`, and `list_prefixes()` work identically across `s3://`, `abfss://`, and `gs://` URIs.
2. **Configure Cloud Multi-Writer Locking:**
   * **AWS S3:** Pass `AWS_S3_LOCKING_PROVIDER: "dynamodb"` and `DELTA_DYNAMO_TABLE_NAME` in `storage_options`.
   * **Azure ADLS Gen2:** Pass `AZURE_STORAGE_ACCOUNT_NAME` and Workload Identity credentials (`AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_FEDERATED_TOKEN_FILE`)—ADLS supports atomic conditional puts natively.
   * **Google Cloud Storage:** Configure GKE Workload Identity—GCS supports conditional generation-match commits natively.

---

## 🗺️ Roadmap & Next Steps

* **Standalone Python Package & CLI (`pip install delta-pulse`):**
  * Package `delta_pulse` for PyPI distribution with entry points defined in `[project.scripts]` (`delta-pulse = "delta_pulse.cli:app"`).
  * Build a **Typer + Rich** CLI supporting:
    * `delta-pulse plan --config config.yaml` — Dry-run scan showing fragmented partitions, current small-file counts, and estimated savings without modifying data.
    * `delta-pulse start --config config.yaml` — Run the daemon locally or inside any container orchestrator.
    * `delta-pulse compact --uri s3://... --partition region=ap-south-1` — One-off targeted compaction from the command line.
* **Log-Gap Recovery:** If the next `_delta_log` version has been cleaned up, detect the gap and rebuild from the latest checkpoint with a warning.
* **Apache Iceberg Support:** Add `IcebergMetadataTailer` and `PyIcebergExecutor` alongside Delta Lake.
* **Multi-Cloud Storage Abstraction:** Migrate metadata I/O from `boto3` to `obstore`/`fsspec` for native `gs://` and `abfss://` support.
* **Automated Lifecycle Maintenance:** Schedule periodic `VACUUM` / snapshot expiration, orphan file cleanup, and Delta checkpoint generation.
* **Hybrid Spark Connect Escalation:** Route oversized partitions (`> 2 GB`) or `Z-ORDER BY` workloads to an ephemeral Spark cluster while keeping fast-path bin-packing in Rust.
* **DuckDB Benchmark Suite:** Add `make benchmark` to automatically measure query scan latency and S3 API call reductions before and after compaction.

<!-- sync check: 2026-12-29 #1 -->
