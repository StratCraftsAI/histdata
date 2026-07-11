"""Tests for histdata_supplementary.cleaner."""

from __future__ import annotations

from datetime import datetime, timedelta

import pytest

from histdata_supplementary.cleaner import (
    FOREIGN_INSTRUMENT_BLOCKS,
    INTER_BAR_JUMP_THRESHOLD,
    SCALE_SHIFT_MIN_RATIO,
    clean_rows,
)
from histdata_supplementary.parser import OHLCVRow


def _bar(
    ts: datetime,
    o: float = 1.0,
    h: float | None = None,
    l: float | None = None,
    c: float = 1.0,
    v: float = 100.0,
) -> OHLCVRow:
    if h is None:
        h = max(o, c) * 1.001
    if l is None:
        l = min(o, c) * 0.999
    return OHLCVRow(timestamp=ts, open=o, high=h, low=l, close=c, volume=v)


T0 = datetime(2023, 1, 2, 17, 0)


def _ts(minutes: int) -> datetime:
    return T0 + timedelta(minutes=minutes)


class TestNonpositive:
    def test_zero_price_removed(self) -> None:
        rows = [_bar(_ts(0)), _bar(_ts(1), o=0.0, h=0.0, l=0.0, c=0.0), _bar(_ts(2))]
        cleaned, r = clean_rows(rows, "EURUSD")
        assert len(cleaned) == 2
        assert r.removed_nonpositive == 1

    def test_negative_price_removed(self) -> None:
        rows = [_bar(_ts(0)), _bar(_ts(1), o=-1.5, h=1.01, l=-1.6, c=-1.5), _bar(_ts(2))]
        cleaned, r = clean_rows(rows, "EURUSD")
        assert len(cleaned) == 2
        assert r.removed_nonpositive == 1

    def test_nan_price_removed(self) -> None:
        rows = [_bar(_ts(0)), _bar(_ts(1), h=float("nan")), _bar(_ts(2))]
        cleaned, r = clean_rows(rows, "EURUSD")
        assert len(cleaned) == 2
        assert r.removed_nonpositive == 1

    def test_inf_price_removed(self) -> None:
        rows = [_bar(_ts(0)), _bar(_ts(1), l=float("inf")), _bar(_ts(2))]
        cleaned, r = clean_rows(rows, "EURUSD")
        assert len(cleaned) == 2
        assert r.removed_nonpositive == 1


class TestIntraBarIncoherent:
    def test_high_below_open_close(self) -> None:
        rows = [
            _bar(_ts(0)),
            OHLCVRow(timestamp=_ts(1), open=1.05, high=1.01, low=0.99, close=1.04, volume=100),
            _bar(_ts(2)),
        ]
        cleaned, r = clean_rows(rows, "EURUSD")
        assert len(cleaned) == 2
        assert r.removed_intrabar_incoherent == 1

    def test_low_above_open_close(self) -> None:
        rows = [
            _bar(_ts(0)),
            OHLCVRow(timestamp=_ts(1), open=0.95, high=1.01, low=0.99, close=0.96, volume=100),
            _bar(_ts(2)),
        ]
        cleaned, r = clean_rows(rows, "EURUSD")
        assert len(cleaned) == 2
        assert r.removed_intrabar_incoherent == 1


class TestIntraBarRange:
    def test_200x_range_removed(self) -> None:
        rows = [
            _bar(_ts(0)),
            OHLCVRow(timestamp=_ts(1), open=105.0, high=135.21, low=0.6747, close=105.0, volume=100),
            _bar(_ts(2)),
        ]
        cleaned, r = clean_rows(rows, "EURUSD")
        assert len(cleaned) == 2
        assert r.removed_intrabar_range == 1

    def test_4x_range_kept(self) -> None:
        rows = [
            _bar(_ts(0), c=2.0),
            OHLCVRow(timestamp=_ts(1), open=2.0, high=3.9, low=1.0, close=2.0, volume=100),
            _bar(_ts(2), c=2.0),
        ]
        cleaned, r = clean_rows(rows, "EURUSD")
        assert len(cleaned) == 3
        assert r.removed_intrabar_range == 0


class TestScaleShift:
    def test_5x_jump_removed(self) -> None:
        rows = [
            _bar(_ts(0), c=1.0),
            _bar(_ts(1), o=5.0, c=5.0),
        ]
        cleaned, r = clean_rows(rows, "EURUSD")
        assert len(cleaned) == 1
        assert r.removed_scale_shift == 1

    def test_reciprocal_5x_removed(self) -> None:
        rows = [
            _bar(_ts(0), o=5.0, c=5.0),
            _bar(_ts(1), c=1.0),
        ]
        cleaned, r = clean_rows(rows, "EURUSD")
        assert len(cleaned) == 1
        assert r.removed_scale_shift == 1

    def test_beyond_7_day_gap_kept(self) -> None:
        rows = [
            _bar(T0, c=1.0),
            _bar(T0 + timedelta(days=8), o=5.0, c=5.0),
        ]
        cleaned, r = clean_rows(rows, "EURUSD")
        assert len(cleaned) == 2
        assert r.removed_scale_shift == 0


class TestRevertSpike:
    def test_spike_caught_as_scale_shift(self) -> None:
        rows = [
            _bar(_ts(0), c=1.0),
            _bar(_ts(1), o=1965.0, c=1965.0),
            _bar(_ts(2), c=1.0),
        ]
        cleaned, r = clean_rows(rows, "EURUSD")
        assert len(cleaned) == 2
        assert r.removed_scale_shift == 1

    def test_spike_below_scale_but_above_jump(self) -> None:
        rows = [
            _bar(_ts(0), c=1.0),
            _bar(_ts(1), o=1.5, c=1.5),
            _bar(_ts(2), c=1.0),
        ]
        cleaned, r = clean_rows(rows, "EURUSD")
        assert len(cleaned) == 2
        assert r.removed_revert_spike == 1


class TestForeignInstrumentBlock:
    def test_udxusd_djia_block_removed(self) -> None:
        blk = FOREIGN_INSTRUMENT_BLOCKS[0]
        mid = (blk["a"] + blk["b"]) // 2  # type: ignore[operator]
        rows = [
            _bar(datetime.fromtimestamp(mid), o=15000, c=15000),
        ]
        cleaned, r = clean_rows(rows, "UDXUSD")
        assert len(cleaned) == 0
        assert r.removed_foreign_block == 1

    def test_udxusd_real_data_kept(self) -> None:
        after = FOREIGN_INSTRUMENT_BLOCKS[0]["b"] + 86400  # type: ignore[operator]
        rows = [
            _bar(datetime.fromtimestamp(after), o=90.0, c=90.0),
            _bar(datetime.fromtimestamp(after + 60), o=90.0, c=90.1),
        ]
        cleaned, r = clean_rows(rows, "UDXUSD")
        assert len(cleaned) == 2
        assert r.removed_foreign_block == 0


class TestCleanData:
    def test_clean_data_passes_through(self) -> None:
        rows = [_bar(_ts(i), c=1.0 + i * 0.001) for i in range(100)]
        cleaned, r = clean_rows(rows, "EURUSD")
        assert len(cleaned) == 100
        assert r.total_removed == 0

    def test_non_udxusd_ignores_foreign_block(self) -> None:
        blk = FOREIGN_INSTRUMENT_BLOCKS[0]
        mid = (blk["a"] + blk["b"]) // 2  # type: ignore[operator]
        rows = [_bar(datetime.fromtimestamp(mid), c=1.0)]
        cleaned, r = clean_rows(rows, "EURUSD")
        assert len(cleaned) == 1
        assert r.removed_foreign_block == 0


class TestLastValidBaseline:
    def test_baseline_skips_removed_bars(self) -> None:
        rows = [
            _bar(_ts(0), c=1.0),
            _bar(_ts(1), o=-1.0, h=-0.5, l=-1.5, c=-1.0),  # removed (nonpositive)
            _bar(_ts(2), c=1.001),  # should compare against bar 0, not bar 1
        ]
        cleaned, r = clean_rows(rows, "EURUSD")
        assert len(cleaned) == 2
        assert r.removed_nonpositive == 1
        assert r.removed_scale_shift == 0
