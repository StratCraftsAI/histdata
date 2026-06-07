"""Convert parsed OHLCV rows to Parquet files."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .parser import OHLCVRow

SCHEMA = pa.schema([
    ("timestamp", pa.timestamp("ms")),
    ("open", pa.float64()),
    ("high", pa.float64()),
    ("low", pa.float64()),
    ("close", pa.float64()),
    ("volume", pa.float64()),
])


def rows_to_table(rows: list[OHLCVRow]) -> pa.Table:
    return pa.table(
        {
            "timestamp": [r.timestamp for r in rows],
            "open": [r.open for r in rows],
            "high": [r.high for r in rows],
            "low": [r.low for r in rows],
            "close": [r.close for r in rows],
            "volume": [r.volume for r in rows],
        },
        schema=SCHEMA,
    )


def write_parquet(rows: list[OHLCVRow], output_path: Path) -> Path:
    """Write OHLCV rows to a Parquet file. Returns the output path."""
    table = rows_to_table(rows)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, output_path, compression="zstd")
    return output_path
