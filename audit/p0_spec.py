"""Phase 0 — freeze the phase contracts as JSON Schema.

The Pydantic models in :mod:`audit.models` are the source of truth.  This
phase writes their JSON Schema to ``schema/*.json`` and fails if the checked-in
files drift from the models.

Run::

    python -m audit.p0_spec            # verify (exit 1 on drift)
    python -m audit.p0_spec --write    # regenerate schema/*.json
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict

from . import SCHEMA_VERSION, config
from .models import SCHEMAS


def build_schemas() -> Dict[str, Dict[str, Any]]:
    """Return ``{filename: json_schema}`` for every phase contract."""
    return {
        filename: model.model_json_schema()
        for filename, model in SCHEMAS.items()
    }


def schema_path(filename: str) -> Path:
    return config.SCHEMA_DIR / filename


def write_schemas(directory: Path | None = None) -> list[Path]:
    directory = Path(directory or config.SCHEMA_DIR)
    directory.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []
    for filename, schema in build_schemas().items():
        path = directory / filename
        path.write_text(
            json.dumps(schema, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        written.append(path)
    return written


def load_schema(filename: str, directory: Path | None = None) -> Dict[str, Any]:
    directory = Path(directory or config.SCHEMA_DIR)
    return json.loads((directory / filename).read_text(encoding="utf-8"))


def diff_schemas(directory: Path | None = None) -> list[str]:
    """Return filenames whose checked-in schema differs from the models."""
    directory = Path(directory or config.SCHEMA_DIR)
    drift: list[str] = []
    for filename, expected in build_schemas().items():
        path = directory / filename
        if not path.exists():
            drift.append(f"{filename}: missing")
            continue
        actual = json.loads(path.read_text(encoding="utf-8"))
        if actual != expected:
            drift.append(f"{filename}: differs")
    return drift


def check(directory: Path | None = None) -> bool:
    drift = diff_schemas(directory)
    if drift:
        print("P0 FAIL — schema drift:")
        for item in drift:
            print(f"  - {item}")
        print("Run: python -m audit.p0_spec --write")
        return False
    print(f"P0 PASS — {len(SCHEMAS)} schemas match models (v{SCHEMA_VERSION})")
    return True


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Audit phase 0 schema check")
    parser.add_argument("--write", action="store_true", help="regenerate schema files")
    args = parser.parse_args(argv)
    if args.write:
        for path in write_schemas():
            print(f"wrote {path}")
        return 0
    return 0 if check() else 1


if __name__ == "__main__":
    sys.exit(main())
