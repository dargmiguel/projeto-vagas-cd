"""Load collection settings shared by job-source adapters."""

from pathlib import Path
from typing import Any

import yaml


def load_collection_config() -> dict[str, Any]:
    config_path = Path(__file__).resolve().parents[1] / "silver" / "config" / "silver_config.yaml"
    with config_path.open(encoding="utf-8") as config_file:
        return yaml.safe_load(config_file).get("collection", {})
