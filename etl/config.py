"""Config file loading utilities (pure Python, no Airflow)."""

from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml

DEFAULT_CONFIG_DIR = Path(os.environ.get("GOAML_CONFIG_DIR", "/opt/airflow/config"))


@lru_cache(maxsize=8)
def load_yaml(relative_path: str, config_dir: str | None = None) -> dict[str, Any]:
    base = Path(config_dir) if config_dir else DEFAULT_CONFIG_DIR
    path = base / relative_path
    with path.open("r", encoding="utf-8") as fh:
        return yaml.safe_load(fh) or {}


def get_ctr_threshold(config_dir: str | None = None) -> float:
    """Return the CTR threshold. Env var CTR_THRESHOLD wins over YAML."""
    env = os.environ.get("CTR_THRESHOLD")
    if env:
        return float(env)
    rules = load_yaml("business_rules.yml", config_dir=config_dir)
    return float(rules["ctr"]["threshold_nad"])
