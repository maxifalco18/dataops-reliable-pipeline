"""Incremental extraction from CSV drops: only files that are new or have changed.

Progress is tracked per file and not by event time. A time watermark would skip
rows that arrive late, or that share a timestamp with rows already loaded.
"""

from __future__ import annotations

import csv
import hashlib
import io
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path

from .retry import retry


@dataclass(frozen=True)
class SourceFile:
    name: str
    checksum: str
    rows: list[dict[str, str]]


@retry(attempts=3, base_delay=0.5)
def _read_bytes(path: Path) -> bytes:
    return path.read_bytes()


def extract(input_dir: Path, processed: Mapping[str, str]) -> Iterator[SourceFile]:
    """Yield the files whose checksum is not in ``processed`` (file name -> checksum)."""
    if not input_dir.exists():
        raise FileNotFoundError(f"input directory not found: {input_dir}")
    for path in sorted(input_dir.glob("*.csv")):
        content = _read_bytes(path)
        checksum = hashlib.sha256(content).hexdigest()
        if processed.get(path.name) == checksum:
            continue
        text = io.StringIO(content.decode("utf-8"), newline="")
        yield SourceFile(path.name, checksum, list(csv.DictReader(text)))
