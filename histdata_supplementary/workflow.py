"""Reusable HistData M1 acquisition workflow and embedding protocol."""

from __future__ import annotations

import calendar
import json
import os
import re
import shutil
import signal
import sys
import tempfile
import time
import zipfile
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal

import requests
from bs4 import BeautifulSoup
from filelock import FileLock, Timeout

from .cleaner import CleanResult, clean_rows
from .downloader import download_month, download_year
from .parser import OHLCVRow, parse_ascii_m1

PROTOCOL_VERSION = 1
M1_INTERVAL = "1m"
M1_TIMEFRAME = "M1"
M1_ARCHIVE_BASE_URL = (
    "https://www.histdata.com/download-free-forex-historical-data/"
    "?/ascii/1-minute-bar-quotes"
)
SOURCE_TIMEZONE = timezone(timedelta(hours=-5))
MINIMUM_ARCHIVE_BYTES = 100
SYMBOL_PATTERN = re.compile(r"^[A-Z0-9]{3,16}$")
ARCHIVE_LOCK_POLL_SECONDS = 0.05


class WorkflowError(RuntimeError):
    """A typed provider-workflow failure safe for an embedding adapter."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class ArchiveAvailability:
    annual_years: frozenset[int]
    monthly_years: dict[int, frozenset[int]]


@dataclass(frozen=True)
class ArchiveEvent:
    action: Literal["downloaded", "reused"]
    archive: str
    completed: int
    total: int


@dataclass(frozen=True)
class DownloadWorkflowRequest:
    symbol: str
    start_date: str
    end_date: str
    archive_root: Path
    interval: str = M1_INTERVAL
    clean: bool = True
    force_refresh: bool = False


@dataclass(frozen=True)
class WorkflowRow:
    timestamp: int
    open: float
    high: float
    low: float
    close: float
    volume: float


@dataclass(frozen=True)
class WorkflowQualityReport:
    source_rows: int
    rows_after_cleaning: int
    duplicates_removed: int
    output_rows: int
    cleaning: CleanResult


@dataclass(frozen=True)
class DownloadWorkflowResult:
    rows: tuple[WorkflowRow, ...]
    archive_events: tuple[ArchiveEvent, ...]
    requested_start_date: str
    requested_end_date: str
    quality_report: WorkflowQualityReport


def resolve_m1_archives(session: requests.Session, symbol: str) -> ArchiveAvailability:
    """Discover the exact annual and monthly M1 archives published for a symbol."""
    normalized = symbol.strip().upper()
    try:
        response = session.get(f"{M1_ARCHIVE_BASE_URL}/{normalized.lower()}", timeout=30)
        response.raise_for_status()
        document = BeautifulSoup(response.text, "html.parser")
    except WorkflowError:
        raise
    except Exception as error:
        raise WorkflowError(
            "availability_failed",
            f"HistData M1 availability discovery failed for {normalized}.",
        ) from error
    marker = f"/{normalized.lower()}/"
    annual_years: set[int] = set()
    monthly_years: dict[int, set[int]] = {}
    for link in document.select(".page-content a[href]"):
        href = str(link.get("href", ""))
        if "1-minute-bar-quotes" not in href or marker not in href:
            continue
        parts = href.split(marker, 1)[1].strip("/").split("/")
        if len(parts) == 1 and parts[0].isdigit():
            annual_years.add(int(parts[0]))
        elif len(parts) == 2 and all(part.isdigit() for part in parts):
            year, month = int(parts[0]), int(parts[1])
            if 1 <= month <= 12:
                monthly_years.setdefault(year, set()).add(month)
    if not annual_years and not monthly_years:
        raise WorkflowError(
            "availability_empty",
            f"HistData published no M1 availability for {normalized}.",
        )
    return ArchiveAvailability(
        annual_years=frozenset(annual_years),
        monthly_years={year: frozenset(months) for year, months in monthly_years.items()},
    )


def resolve_m1_range(
    session: requests.Session,
    symbol: str,
    *,
    now: datetime | None = None,
) -> tuple[str, str]:
    availability = resolve_m1_archives(session, symbol)
    years = sorted(availability.annual_years | set(availability.monthly_years))
    first_year, last_year = years[0], years[-1]
    first_month = (
        1
        if first_year in availability.annual_years
        else min(availability.monthly_years[first_year])
    )
    last_month = (
        max(availability.monthly_years[last_year])
        if last_year in availability.monthly_years
        else 12
    )
    last_day = calendar.monthrange(last_year, last_month)[1]
    start = datetime(first_year, first_month, 1, tzinfo=timezone.utc)
    published_end = datetime(
        last_year, last_month, last_day, 23, 59, 59, 999000, tzinfo=timezone.utc
    )
    observed_at = now or datetime.now(timezone.utc)
    end = min(published_end, observed_at.astimezone(timezone.utc))
    return (_format_utc(start), _format_utc(end))


def _format_utc(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace(
        "+00:00", "Z"
    ).replace(".000Z", "Z")


def _parse_date(value: str, field: str) -> date:
    try:
        return date.fromisoformat(value)
    except (TypeError, ValueError) as error:
        raise WorkflowError("invalid_request", f"Invalid {field}: {value}.") from error


def _parse_valid_archive(
    path: Path,
    symbol: str,
    year: int,
    month: int | None,
) -> tuple[OHLCVRow, ...] | None:
    try:
        if not path.is_file() or path.stat().st_size < MINIMUM_ARCHIVE_BYTES:
            return None
        with zipfile.ZipFile(path) as archive:
            if archive.testzip() is not None:
                return None
            csv_names = sorted(
                name for name in archive.namelist() if name.lower().endswith(".csv")
            )
            expected_tokens = (symbol.upper(), M1_TIMEFRAME)
            if not csv_names or any(
                not all(token in Path(name).name.upper() for token in expected_tokens)
                for name in csv_names
            ):
                return None
            rows: list[OHLCVRow] = []
            for name in csv_names:
                content = archive.read(name).decode("utf-8", errors="strict")
                nonempty_lines = sum(bool(line.strip()) for line in content.splitlines())
                parsed = parse_ascii_m1(content)
                if not parsed or len(parsed) != nonempty_lines:
                    return None
                if any(
                    row.timestamp.year != year
                    or (month is not None and row.timestamp.month != month)
                    for row in parsed
                ):
                    return None
                rows.extend(parsed)
            rows.sort(key=lambda row: row.timestamp)
            return tuple(rows)
    except (OSError, UnicodeError, ValueError, zipfile.BadZipFile):
        return None


def _valid_archive(path: Path, symbol: str, year: int, month: int | None) -> bool:
    return _parse_valid_archive(path, symbol, year, month) is not None


def _should_refresh_month(path: Path, year: int, month: int, now: datetime) -> bool:
    return (
        year == now.year
        and month == now.month
        and (
            not path.exists()
            or datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).date() < now.date()
        )
    )


@contextmanager
def _archive_lock(
    target: Path,
    should_cancel: Callable[[], bool] | None,
):
    """Hold one OS-backed lock for this canonical archive target."""
    lock = FileLock(f"{target.resolve()}.lock")
    while True:
        _raise_if_cancelled(should_cancel)
        try:
            lock.acquire(timeout=0)
            break
        except Timeout:
            time.sleep(ARCHIVE_LOCK_POLL_SECONDS)
    try:
        yield
    finally:
        lock.release()


def _acquire_archive(
    target: Path,
    download: Any,
    *,
    symbol: str,
    year: int,
    month: int | None,
) -> tuple[Literal["downloaded", "reused"], tuple[OHLCVRow, ...]]:
    temporary_directory = Path(
        tempfile.mkdtemp(prefix=f".{target.name}.partial-", dir=target.parent)
    )
    try:
        try:
            result = download(temporary_directory)
        except WorkflowError:
            raise
        except Exception as error:
            raise WorkflowError(
                "archive_acquisition_failed",
                f"HistData acquisition failed for {target.name}.",
            ) from error
        if result is None:
            raise WorkflowError(
                "archive_acquisition_failed",
                f"HistData acquisition failed for {target.name}.",
            )
        result_path = Path(result)
        parsed_rows = _parse_valid_archive(result_path, symbol, year, month)
        if parsed_rows is None:
            raise WorkflowError(
                "archive_invalid",
                f"HistData returned an invalid archive for {target.name}.",
            )
        os.replace(result_path, target)
        return "downloaded", parsed_rows
    finally:
        shutil.rmtree(temporary_directory, ignore_errors=True)


def _selected_archives(
    availability: ArchiveAvailability,
    source_start: datetime,
    source_end: datetime,
    now: datetime,
) -> list[tuple[int, int | None]]:
    selected: list[tuple[int, int | None]] = []
    for year in range(source_start.year, source_end.year + 1):
        if year < now.year and year in availability.annual_years:
            selected.append((year, None))
            continue
        first_month = source_start.month if year == source_start.year else 1
        last_month = source_end.month if year == source_end.year else 12
        for month in range(first_month, last_month + 1):
            if month in availability.monthly_years.get(year, frozenset()):
                selected.append((year, month))
    return selected


def run_download_workflow(
    request: DownloadWorkflowRequest,
    *,
    session: requests.Session | None = None,
    now: datetime | None = None,
    on_archive_event: Callable[[ArchiveEvent], None] | None = None,
    should_cancel: Callable[[], bool] | None = None,
) -> DownloadWorkflowResult:
    """Acquire, validate, reuse, parse, normalize, and bound one M1 request."""
    if request.interval != M1_INTERVAL:
        raise WorkflowError(
            "unsupported_interval",
            f"HistData workflow requires {M1_INTERVAL}; received {request.interval}.",
        )
    symbol = request.symbol.strip().upper()
    if not SYMBOL_PATTERN.fullmatch(symbol):
        raise WorkflowError("invalid_request", "HistData symbol syntax is invalid.")
    start_day = _parse_date(request.start_date, "startDate")
    end_day = _parse_date(request.end_date, "endDate")
    if end_day < start_day:
        raise WorkflowError("invalid_request", "HistData endDate precedes startDate.")
    start = datetime.combine(start_day, datetime.min.time(), timezone.utc)
    end = datetime.combine(end_day + timedelta(days=1), datetime.min.time(), timezone.utc)
    source_start = start.astimezone(SOURCE_TIMEZONE)
    source_end = end.astimezone(SOURCE_TIMEZONE)
    current = now or datetime.now(timezone.utc)
    active_session = session or requests.Session()
    _raise_if_cancelled(should_cancel)
    availability = resolve_m1_archives(active_session, symbol)
    directory = request.archive_root / symbol / M1_TIMEFRAME
    directory.mkdir(parents=True, exist_ok=True)
    source_rows: list[OHLCVRow] = []
    events: list[ArchiveEvent] = []
    selected_archives = _selected_archives(availability, source_start, source_end, current)
    total_archives = len(selected_archives)
    for completed, (year, month) in enumerate(selected_archives, start=1):
        _raise_if_cancelled(should_cancel)
        download: Callable[[Path], Path | None]
        if month is None:
            target = directory / f"{symbol}_{year}_{M1_TIMEFRAME}.zip"
            def download_annual(output: Path, archive_year: int = year) -> Path | None:
                return download_year(
                    symbol,
                    archive_year,
                    output,
                    timeframe=M1_TIMEFRAME,
                    session=active_session,
                )

            download = download_annual
            refresh = False
        else:
            target = directory / f"{symbol}_{year}{month:02d}_{M1_TIMEFRAME}.zip"
            selected_month: int = month
            def download_monthly(
                output: Path,
                archive_year: int = year,
                archive_month: int = selected_month,
            ) -> Path | None:
                return download_month(
                    symbol,
                    archive_year,
                    archive_month,
                    output,
                    timeframe=M1_TIMEFRAME,
                    session=active_session,
                )

            download = download_monthly
        with _archive_lock(target, should_cancel):
            _raise_if_cancelled(should_cancel)
            legacy_target = request.archive_root / target.name
            target_rows = _parse_valid_archive(target, symbol, year, month)
            legacy_rows = (
                None
                if target_rows is not None
                else _parse_valid_archive(legacy_target, symbol, year, month)
            )
            existing_path = target if target_rows is not None else legacy_target
            existing_rows = target_rows if target_rows is not None else legacy_rows
            refresh = (
                month is not None
                and _should_refresh_month(existing_path, year, month, current)
            )
            if existing_rows is not None and not refresh and not request.force_refresh:
                action: Literal["downloaded", "reused"] = "reused"
                parsed_rows = existing_rows
            else:
                action, parsed_rows = _acquire_archive(
                    target,
                    download,
                    symbol=symbol,
                    year=year,
                    month=month,
                )
        _raise_if_cancelled(should_cancel)
        source_rows.extend(parsed_rows)
        event = ArchiveEvent(action, target.name, completed, total_archives)
        events.append(event)
        if on_archive_event is not None:
            on_archive_event(event)

    _raise_if_cancelled(should_cancel)
    for row in source_rows:
        row.timestamp = row.timestamp.replace(tzinfo=SOURCE_TIMEZONE)
    _raise_if_cancelled(should_cancel)
    if request.clean:
        cleaned_rows, clean_result = clean_rows(source_rows, symbol, interval_seconds=60)
    else:
        cleaned_rows = source_rows
        clean_result = CleanResult(
            symbol=symbol,
            rows_before=len(source_rows),
            rows_after=len(source_rows),
        )
    _raise_if_cancelled(should_cancel)
    rows_by_timestamp: dict[int, OHLCVRow] = {}
    for row in cleaned_rows:
        rows_by_timestamp[int(row.timestamp.timestamp())] = row
    deduplicated_rows = [rows_by_timestamp[key] for key in sorted(rows_by_timestamp)]
    duplicates_removed = len(cleaned_rows) - len(deduplicated_rows)
    bounded_rows: list[WorkflowRow] = []
    for row in deduplicated_rows:
        _raise_if_cancelled(should_cancel)
        timestamp = row.timestamp.astimezone(timezone.utc)
        if start <= timestamp < end:
            bounded_rows.append(WorkflowRow(
                timestamp=int(timestamp.timestamp()),
                open=row.open,
                high=row.high,
                low=row.low,
                close=row.close,
                volume=row.volume,
            ))
    bounded_rows.sort(key=lambda row: row.timestamp)
    _raise_if_cancelled(should_cancel)
    return DownloadWorkflowResult(
        tuple(bounded_rows),
        tuple(events),
        request.start_date,
        request.end_date,
        WorkflowQualityReport(
            source_rows=len(source_rows),
            rows_after_cleaning=len(cleaned_rows),
            duplicates_removed=duplicates_removed,
            output_rows=len(bounded_rows),
            cleaning=clean_result,
        ),
    )


def _raise_if_cancelled(should_cancel: Callable[[], bool] | None) -> None:
    if should_cancel is not None and should_cancel():
        raise WorkflowError("cancelled", "HistData workflow was cancelled.")


def _required_string(payload: dict[str, Any], field: str) -> str:
    value = payload.get(field)
    if not isinstance(value, str) or not value:
        raise WorkflowError("invalid_request", f"HistData workflow requires {field}.")
    return value


def _success_download(result: DownloadWorkflowResult) -> dict[str, Any]:
    source_bounds = {
        "firstTimestamp": result.rows[0].timestamp if result.rows else None,
        "lastTimestamp": result.rows[-1].timestamp if result.rows else None,
    }
    return {
        "version": PROTOCOL_VERSION,
        "outcome": "success",
        "requestedBounds": {
            "startDate": result.requested_start_date,
            "endDate": result.requested_end_date,
        },
        "sourceBounds": source_bounds,
        "qualityReport": {
            "sourceRows": result.quality_report.source_rows,
            "rowsAfterCleaning": result.quality_report.rows_after_cleaning,
            "duplicatesRemoved": result.quality_report.duplicates_removed,
            "outputRows": result.quality_report.output_rows,
            "cleaning": {
                "nonpositive": result.quality_report.cleaning.removed_nonpositive,
                "intrabarIncoherent": (
                    result.quality_report.cleaning.removed_intrabar_incoherent
                ),
                "intrabarRange": result.quality_report.cleaning.removed_intrabar_range,
                "scaleShift": result.quality_report.cleaning.removed_scale_shift,
                "revertSpike": result.quality_report.cleaning.removed_revert_spike,
                "foreignBlock": result.quality_report.cleaning.removed_foreign_block,
            },
        },
        "archiveEvents": [
            {
                "action": event.action,
                "archive": event.archive,
                "completed": event.completed,
                "total": event.total,
            }
            for event in result.archive_events
        ],
        "rows": [
            {
                "timestamp": row.timestamp,
                "open": row.open,
                "high": row.high,
                "low": row.low,
                "close": row.close,
                "volume": row.volume,
            }
            for row in result.rows
        ],
    }


def execute_protocol_request(
    payload: object,
    *,
    session: requests.Session | None = None,
    now: datetime | None = None,
    on_archive_event: Callable[[ArchiveEvent], None] | None = None,
    should_cancel: Callable[[], bool] | None = None,
) -> dict[str, Any]:
    """Execute one versioned JSON request and always return a typed envelope."""
    try:
        if not isinstance(payload, dict) or payload.get("version") != PROTOCOL_VERSION:
            raise WorkflowError(
                "invalid_request",
                "Unsupported HistData workflow protocol version.",
            )
        action = payload.get("action")
        symbol = _required_string(payload, "symbol")
        interval = _required_string(payload, "interval")
        active_session = session or requests.Session()
        if action == "range":
            if interval != M1_INTERVAL:
                raise WorkflowError(
                    "unsupported_interval",
                    f"HistData workflow requires {M1_INTERVAL}; received {interval}.",
                )
            start_time, end_time = resolve_m1_range(active_session, symbol, now=now)
            return {
                "version": PROTOCOL_VERSION,
                "outcome": "success",
                "startTime": start_time,
                "endTime": end_time,
            }
        if action == "download":
            force_refresh = payload.get("forceRefresh", False)
            if not isinstance(force_refresh, bool):
                raise WorkflowError("invalid_request", "forceRefresh must be a boolean.")
            result = run_download_workflow(
                DownloadWorkflowRequest(
                    symbol=symbol,
                    interval=interval,
                    start_date=_required_string(payload, "startDate"),
                    end_date=_required_string(payload, "endDate"),
                    archive_root=Path(_required_string(payload, "archiveRoot")),
                    force_refresh=force_refresh,
                ),
                session=active_session,
                now=now,
                on_archive_event=on_archive_event,
                should_cancel=should_cancel,
            )
            return _success_download(result)
        raise WorkflowError("invalid_request", "Unsupported HistData workflow action.")
    except WorkflowError as error:
        return {
            "version": PROTOCOL_VERSION,
            "outcome": "error",
            "error": {"code": error.code, "message": str(error)},
        }
    except Exception:  # noqa: BLE001 - protocol boundary must redact unexpected failures.
        return {
            "version": PROTOCOL_VERSION,
            "outcome": "error",
            "error": {
                "code": "provider_failure",
                "message": "HistData workflow failed unexpectedly.",
            },
        }


def main() -> int:
    try:
        payload = json.load(sys.stdin)
    except (json.JSONDecodeError, UnicodeDecodeError):
        payload = None
    def emit_archive_event(event: ArchiveEvent) -> None:
        print(json.dumps({
            "version": PROTOCOL_VERSION,
            "outcome": "progress",
            "archiveEvent": {
                "action": event.action,
                "archive": event.archive,
                "completed": event.completed,
                "total": event.total,
            },
        }, separators=(",", ":")), flush=True)

    previous_sigterm = signal.getsignal(signal.SIGTERM)

    def cancel_on_sigterm(_signum: int, _frame: object) -> None:
        raise WorkflowError("cancelled", "HistData workflow was cancelled.")

    signal.signal(signal.SIGTERM, cancel_on_sigterm)
    try:
        result = execute_protocol_request(payload, on_archive_event=emit_archive_event)
    finally:
        signal.signal(signal.SIGTERM, previous_sigterm)
    print(json.dumps(result, separators=(",", ":")))
    return 0 if result.get("outcome") == "success" else 1


if __name__ == "__main__":
    raise SystemExit(main())
