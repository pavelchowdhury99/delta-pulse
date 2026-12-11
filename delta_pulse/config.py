import os

import yaml
from pydantic import BaseModel, Field

CREDENTIAL_ENV_VARS = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY")


class DefaultTablePolicy(BaseModel):
    small_file_threshold_mb: int = 32
    target_file_size_mb: int = 128
    min_small_files: int = 5
    cooldown_seconds: int = 15
    vacuum_retention_hours: int = 168


class TableConfig(DefaultTablePolicy):
    name: str
    uri: str
    partition_columns: list[str] = Field(default_factory=list)


class StateConfig(BaseModel):
    backend: str = "s3"  # "s3" or "sqlite"
    s3_uri: str = "s3://lakehouse/_deltapulse_state/"
    sqlite_path: str = "/tmp/delta_pulse_state.db"


class AppConfig(BaseModel):
    poll_interval_seconds: int = 5
    discovery_interval_seconds: int = 15
    max_concurrent_tasks: int = 2
    storage_options: dict[str, str] = Field(default_factory=dict)
    watch_prefixes: list[str] = Field(default_factory=list)
    default_table_policy: DefaultTablePolicy = Field(default_factory=DefaultTablePolicy)
    tables: list[TableConfig] = Field(default_factory=list)
    state: StateConfig = Field(default_factory=StateConfig)

    @classmethod
    def load(cls, path: str) -> "AppConfig":
        with open(path, "r") as f:
            raw = yaml.safe_load(f)
        cfg = cls(**raw)
        # Credentials come from the environment (e.g. a Kubernetes Secret), never
        # from the config file, so they don't end up in a ConfigMap or in git.
        for key in CREDENTIAL_ENV_VARS:
            if os.environ.get(key):
                cfg.storage_options[key] = os.environ[key]
        return cfg
