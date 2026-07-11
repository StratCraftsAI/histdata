"""Post-download OHLC data cleaner.

Removes known corruption classes from histdata.com parquet output so
downstream consumers (StratCraft, pandas, DuckDB) never see bad bars.

Detection rules are ported from StratCraft's StreamingOhlcValidator
(TICKET_1126 F2) for the forex asset class:

  1. nonpositive / non-finite price (O/H/L/C <= 0 or NaN/Inf)
  2. intra-bar incoherence (high < max(open, close) or low > min(open, close))
  3. intra-bar range (high/low >= 5 — impossible for forex)
  4. scale shift (close/prev_valid_close >= 5 or <= 1/5, within 7-day gap)
  5. revert spike (bar deviates from both neighbours, neighbours agree)

Plus an explicit directive for the UDXUSD DJIA foreign-instrument block
(2010-11-14 .. 2018-12-15) which is undetectable by in-band rules when
it sits at the head of the series.

All flagged bars are DELETED (not replaced). The histdata package has
no independent reference source; replacement is the downstream consumer's
responsibility if needed.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

from .parser import OHLCVRow

SCALE_SHIFT_MIN_RATIO = 5
INTER_BAR_JUMP_THRESHOLD = 0.2
JUMP_GATE_MAX_GAP_SECONDS_MULTIPLE = 3
SCALE_SHIFT_MAX_GAP_SECONDS = 7 * 86_400

FOREIGN_INSTRUMENT_BLOCKS: list[dict[str, object]] = [
    {
        "symbol": "UDXUSD",
        "a": 1_289_692_800,  # 2010-11-14 00:00:00 UTC
        "b": 1_544_918_399,  # 2018-12-15 23:59:59 UTC
        "evidence": "segment matches DJIA point levels, not dollar-index",
    },
]


@dataclass(slots=True)
class CleanResult:
    symbol: str
    rows_before: int
    rows_after: int
    removed_nonpositive: int = 0
    removed_intrabar_incoherent: int = 0
    removed_intrabar_range: int = 0
    removed_scale_shift: int = 0
    removed_revert_spike: int = 0
    removed_foreign_block: int = 0

    @property
    def total_removed(self) -> int:
        return self.rows_before - self.rows_after


def _is_finite_positive(v: float) -> bool:
    return math.isfinite(v) and v > 0


def _ts_epoch(row: OHLCVRow) -> int:
    ts = row.timestamp
    if isinstance(ts, (int, float)):
        return int(ts)
    return int(ts.timestamp())


def clean_rows(
    rows: list[OHLCVRow],
    symbol: str,
    interval_seconds: int = 60,
) -> tuple[list[OHLCVRow], CleanResult]:
    """Remove corrupt bars from a sorted list of OHLCV rows.

    Returns (cleaned_rows, report). The input list is not mutated.
    """
    result = CleanResult(symbol=symbol, rows_before=len(rows), rows_after=0)
    if not rows:
        return [], result

    foreign_blocks = [
        b for b in FOREIGN_INSTRUMENT_BLOCKS if b["symbol"] == symbol.upper()
    ]

    max_gap = JUMP_GATE_MAX_GAP_SECONDS_MULTIPLE * interval_seconds
    scale_gap = max(max_gap, SCALE_SHIFT_MAX_GAP_SECONDS)

    # Pass 1: mark bars for removal (index -> True).
    remove = [False] * len(rows)

    for i, r in enumerate(rows):
        ts = _ts_epoch(r)
        for blk in foreign_blocks:
            if blk["a"] <= ts <= blk["b"]:  # type: ignore[operator]
                remove[i] = True
                result.removed_foreign_block += 1
                break
        if remove[i]:
            continue

        if not all(_is_finite_positive(v) for v in (r.open, r.high, r.low, r.close)):
            remove[i] = True
            result.removed_nonpositive += 1
            continue

        if r.high < max(r.open, r.close) or r.low > min(r.open, r.close):
            remove[i] = True
            result.removed_intrabar_incoherent += 1
            continue

        if r.low > 0 and r.high / r.low >= SCALE_SHIFT_MIN_RATIO:
            remove[i] = True
            result.removed_intrabar_range += 1
            continue

    # Pass 2: inter-bar rules using a last-valid-bar baseline.
    # We need the full list to do revert-spike lookahead, so we iterate
    # indices and skip already-removed bars for baseline tracking only.
    prev_valid_idx: int | None = None

    for i, r in enumerate(rows):
        if remove[i]:
            continue

        if prev_valid_idx is not None:
            prev = rows[prev_valid_idx]
            ts = _ts_epoch(r)
            prev_ts = _ts_epoch(prev)
            delta = ts - prev_ts

            ratio = r.close / prev.close if prev.close != 0 else float("inf")

            # Scale shift (wide gap window).
            if delta <= scale_gap and (
                ratio >= SCALE_SHIFT_MIN_RATIO or ratio <= 1.0 / SCALE_SHIFT_MIN_RATIO
            ):
                remove[i] = True
                result.removed_scale_shift += 1
                continue

            # Revert spike (lookahead to next non-removed bar).
            gap_ok = delta <= max_gap
            jump = abs(ratio - 1)
            if gap_ok and jump > INTER_BAR_JUMP_THRESHOLD:
                next_idx = _find_next_valid(rows, remove, i + 1)
                if next_idx is not None:
                    nxt = rows[next_idx]
                    next_delta = _ts_epoch(nxt) - ts
                    next_gap_ok = next_delta <= max_gap
                    if (
                        next_gap_ok
                        and all(_is_finite_positive(v) for v in (nxt.open, nxt.high, nxt.low, nxt.close))
                        and abs(nxt.close / r.close - 1) > INTER_BAR_JUMP_THRESHOLD
                        and abs(nxt.close / prev.close - 1) <= INTER_BAR_JUMP_THRESHOLD
                    ):
                        remove[i] = True
                        result.removed_revert_spike += 1
                        continue

        prev_valid_idx = i

    cleaned = [r for i, r in enumerate(rows) if not remove[i]]
    result.rows_after = len(cleaned)
    return cleaned, result


def _find_next_valid(
    rows: list[OHLCVRow], remove: list[bool], start: int
) -> int | None:
    for i in range(start, len(rows)):
        if not remove[i]:
            return i
    return None
