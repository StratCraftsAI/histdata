"""Parse histdata.com ASCII CSV files into structured rows."""

from __future__ import annotations

import csv
import io
import zipfile
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path


@dataclass(slots=True)
class OHLCVRow:
    timestamp: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float


def parse_ascii_m1(content: str) -> list[OHLCVRow]:
    """Parse Generic ASCII M1 format: DateTime;OPEN;HIGH;LOW;CLOSE;Volume"""
    rows: list[OHLCVRow] = []
    reader = csv.reader(io.StringIO(content), delimiter=";")
    for line in reader:
        if len(line) < 6:
            continue
        dt_str = line[0].strip()
        try:
            ts = datetime.strptime(dt_str, "%Y%m%d %H%M%S")
        except ValueError:
            continue
        rows.append(OHLCVRow(
            timestamp=ts,
            open=float(line[1]),
            high=float(line[2]),
            low=float(line[3]),
            close=float(line[4]),
            volume=float(line[5]),
        ))
    return rows


def parse_zip(zip_path: Path, *, timeframe: str = "M1") -> list[OHLCVRow]:
    """Extract and parse all CSV files from a histdata ZIP."""
    all_rows: list[OHLCVRow] = []
    with zipfile.ZipFile(zip_path) as zf:
        for name in sorted(zf.namelist()):
            if not name.lower().endswith(".csv"):
                continue
            content = zf.read(name).decode("utf-8", errors="replace")
            if timeframe == "M1":
                all_rows.extend(parse_ascii_m1(content))
    all_rows.sort(key=lambda r: r.timestamp)
    return all_rows
