"""Configuration loading for the Falcon data warehouse."""

from __future__ import annotations

import yaml


def load_config(path: str = "config.yaml") -> dict:
    """Load a YAML config file and return it as a plain dictionary."""
    with open(path, "r", encoding="utf-8") as handle:
        return yaml.safe_load(handle)
