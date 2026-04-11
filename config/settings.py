"""Central configuration for AIReadyData.

All secrets are loaded from environment variables. Create a `.env` file by
copying `.env.example` at the repo root.
"""
from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path
from typing import Optional

try:
    from pydantic_settings import BaseSettings, SettingsConfigDict  # type: ignore
    _HAS_PYDANTIC_SETTINGS = True
except ImportError:  # pragma: no cover - fallback path
    _HAS_PYDANTIC_SETTINGS = False

    class SettingsConfigDict(dict):  # type: ignore
        pass

    class BaseSettings:  # minimal stand-in for pydantic BaseSettings
        """Fallback BaseSettings: env-var overrides, no validation."""

        def __init__(self, **overrides):
            # Load env-file if present
            env_path = Path(__file__).resolve().parent.parent / ".env"
            if env_path.exists():
                for line in env_path.read_text().splitlines():
                    line = line.strip()
                    if not line or line.startswith("#") or "=" not in line:
                        continue
                    k, v = line.split("=", 1)
                    os.environ.setdefault(k.strip(), v.strip())
            # Populate attributes from class defaults, env, then overrides
            for attr, default in type(self).__dict__.items():
                if attr.startswith("_") or callable(default):
                    continue
                env_key = attr.upper()
                val = os.environ.get(env_key, default)
                if isinstance(default, bool):
                    val = str(val).lower() in ("1", "true", "yes", "on")
                elif isinstance(default, int) and val is not None:
                    try:
                        val = int(val)
                    except (TypeError, ValueError):
                        val = default
                elif isinstance(default, float) and val is not None:
                    try:
                        val = float(val)
                    except (TypeError, ValueError):
                        val = default
                setattr(self, attr, val)
            for k, v in overrides.items():
                setattr(self, k, v)


REPO_ROOT = Path(__file__).resolve().parent.parent
DATA_ROOT = REPO_ROOT / "data"
MANIFESTS_DIR = REPO_ROOT / "config" / "manifests"
ONELAKE_LOCAL = DATA_ROOT / "onelake"


class Settings(BaseSettings):
    """Runtime settings.  All values can be overridden via environment."""

    # --- Oracle ---
    oracle_host: Optional[str] = None
    oracle_port: int = 1521
    oracle_service: Optional[str] = None
    oracle_user: Optional[str] = None
    oracle_password: Optional[str] = None
    oracle_wallet_location: Optional[str] = None

    # --- Postgres ---
    pg_dsn: Optional[str] = "postgresql://aireadydata:aireadydata@localhost:5432/aireadydata"

    # --- Azure / Fabric ---
    azure_tenant_id: Optional[str] = None
    azure_client_id: Optional[str] = None
    azure_client_secret: Optional[str] = None
    onelake_account_name: Optional[str] = None
    onelake_workspace_id: Optional[str] = None
    onelake_lakehouse_id: Optional[str] = None

    # --- Purview ---
    purview_endpoint: Optional[str] = None

    # --- Event Hubs (CDC) ---
    event_hub_conn_str: Optional[str] = None
    event_hub_name: str = "aireadydata-cdc"

    # --- Runtime ---
    local_mode: bool = True
    onelake_local_root: str = str(ONELAKE_LOCAL)
    state_db_url: str = f"sqlite:///{REPO_ROOT / 'data' / 'state.db'}"
    backend_host: str = "0.0.0.0"
    backend_port: int = 8000
    cors_origins: str = "*"

    # DQ thresholds
    dq_pass_threshold: float = 95.0
    reconciliation_tolerance_pct: float = 0.01

    if _HAS_PYDANTIC_SETTINGS:
        model_config = SettingsConfigDict(
            env_file=str(REPO_ROOT / ".env"),
            env_file_encoding="utf-8",
            extra="ignore",
        )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return a cached Settings singleton."""
    return Settings()


def ensure_runtime_dirs() -> None:
    """Create data/runtime folders if they don't already exist."""
    for d in (DATA_ROOT, MANIFESTS_DIR, ONELAKE_LOCAL):
        d.mkdir(parents=True, exist_ok=True)
