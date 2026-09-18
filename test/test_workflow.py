from __future__ import annotations

import io
import json
import multiprocessing
import os
import signal
import time
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import pytest

from histdata_supplementary import cli, workflow
from histdata_supplementary.parser import OHLCVRow


def archive_bytes(*timestamps: str) -> bytes:
    payload = "\n".join(
        f"{timestamp};1.1000;1.2000;1.0000;1.1500;10" for timestamp in timestamps
    )
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("DAT_ASCII_EURUSD_M1.csv", payload)
    return buffer.getvalue()


def archive_rows_bytes(*rows: str) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("DAT_ASCII_EURUSD_M1.csv", "\n".join(rows))
    return buffer.getvalue()


def archive_with_members(members: dict[str, str]) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for name, content in members.items():
            archive.writestr(name, content)
    return buffer.getvalue()


class Response:
    def __init__(self, text: str, content: bytes = b"", status_code: int = 200):
        self.text = text
        self.content = content
        self.status_code = status_code

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class Session:
    def __init__(self, links: list[str]):
        self.links = links

    def get(self, _url: str, **_kwargs: object) -> Response:
        anchors = "".join(f'<a href="{link}">archive</a>' for link in self.links)
        return Response(f'<div class="page-content">{anchors}</div>')


def request(root: Path, start: str = "2000-01-01", end: str = "2000-01-01"):
    return workflow.DownloadWorkflowRequest(
        symbol="EURUSD",
        start_date=start,
        end_date=end,
        archive_root=root,
    )


def annual_link(year: int) -> str:
    return (
        "/download-free-forex-historical-data/?/ascii/1-minute-bar-quotes/"
        f"eurusd/{year}"
    )


def monthly_link(year: int, month: int) -> str:
    return f"{annual_link(year)}/{month}"


def install_download(monkeypatch: pytest.MonkeyPatch, payloads: dict[int, bytes], calls: list[int]):
    def download_year(pair: str, year: int, output_dir: Path, **_kwargs: object) -> Path | None:
        calls.append(year)
        payload = payloads.get(year)
        if payload is None:
            return None
        output_dir.mkdir(parents=True, exist_ok=True)
        target = output_dir / f"{pair}_{year}_M1.zip"
        target.write_bytes(payload)
        return target

    monkeypatch.setattr(workflow, "download_year", download_year)


def install_month_download(
    monkeypatch: pytest.MonkeyPatch,
    payload: bytes,
    calls: list[tuple[int, int]],
) -> None:
    def download_month(
        pair: str,
        year: int,
        month: int,
        output_dir: Path,
        **_kwargs: object,
    ) -> Path:
        calls.append((year, month))
        output_dir.mkdir(parents=True, exist_ok=True)
        target = output_dir / f"{pair}_{year}{month:02d}_M1.zip"
        target.write_bytes(payload)
        return target

    monkeypatch.setattr(workflow, "download_month", download_month)


def test_discovers_only_symbol_specific_published_m1_archives(tmp_path: Path) -> None:
    session = Session([
        annual_link(1999),
        annual_link(2000),
        "/download-free-forex-historical-data/?/ascii/tick-data-quotes/eurusd/2001",
        "/download-free-forex-historical-data/?/ascii/1-minute-bar-quotes/gbpusd/2002",
        annual_link(2026) + "/8",
    ])

    availability = workflow.resolve_m1_archives(session, "EURUSD")

    assert availability.annual_years == frozenset({1999, 2000})
    assert availability.monthly_years == {2026: frozenset({8})}


def test_empty_published_inventory_is_a_typed_failure() -> None:
    with pytest.raises(workflow.WorkflowError) as raised:
        workflow.resolve_m1_archives(Session([]), "EURUSD")
    assert raised.value.code == "availability_empty"


def test_selects_preceding_source_archive_and_returns_exact_utc_rows(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[int] = []
    install_download(monkeypatch, {
        1999: archive_bytes("19991231 185900", "19991231 190000"),
        2000: archive_bytes("20000101 185900", "20000101 190000"),
    }, calls)

    result = workflow.run_download_workflow(
        request(tmp_path),
        session=Session([annual_link(1999), annual_link(2000)]),
        now=datetime(2026, 9, 11, tzinfo=timezone.utc),
    )

    assert calls == [1999, 2000]
    assert [row.timestamp for row in result.rows] == [946684800, 946771140]
    assert result.archive_events == (
        workflow.ArchiveEvent("downloaded", "EURUSD_1999_M1.zip", 1, 2),
        workflow.ArchiveEvent("downloaded", "EURUSD_2000_M1.zip", 2, 2),
    )


def test_reuses_valid_archive_and_replaces_corrupt_archive_atomically(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    directory = tmp_path / "EURUSD" / "M1"
    directory.mkdir(parents=True)
    valid = directory / "EURUSD_1999_M1.zip"
    valid.write_bytes(archive_bytes("19991231 190000"))
    corrupt = directory / "EURUSD_2000_M1.zip"
    corrupt.write_bytes(b"interrupted")
    calls: list[int] = []
    install_download(monkeypatch, {2000: archive_bytes("20000101 190000")}, calls)

    result = workflow.run_download_workflow(
        request(tmp_path),
        session=Session([annual_link(1999), annual_link(2000)]),
        now=datetime(2026, 9, 11, tzinfo=timezone.utc),
    )

    assert calls == [2000]
    assert zipfile.ZipFile(corrupt).testzip() is None
    assert not list(directory.glob("*.partial*"))
    assert [event.action for event in result.archive_events] == ["reused", "downloaded"]


def test_force_refresh_downloads_and_replaces_a_valid_archive(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    directory = tmp_path / "EURUSD" / "M1"
    directory.mkdir(parents=True)
    target = directory / "EURUSD_2000_M1.zip"
    original = archive_bytes("20000101 000000")
    replacement = archive_bytes("20000102 000000")
    target.write_bytes(original)
    calls: list[int] = []
    install_download(monkeypatch, {2000: replacement}, calls)

    result = workflow.run_download_workflow(
        workflow.DownloadWorkflowRequest(
            symbol="EURUSD",
            start_date="2000-01-01",
            end_date="2000-01-02",
            archive_root=tmp_path,
            force_refresh=True,
        ),
        session=Session([annual_link(2000)]),
        now=datetime(2026, 9, 11, tzinfo=timezone.utc),
    )

    assert calls == [2000]
    assert target.read_bytes() == replacement
    assert result.archive_events == (
        workflow.ArchiveEvent("downloaded", target.name, 1, 1),
    )


def test_deduplicates_overlapping_archives_with_later_archive_precedence(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    directory = tmp_path / "EURUSD" / "M1"
    directory.mkdir(parents=True)
    (directory / "EURUSD_2000_M1.zip").write_bytes(archive_rows_bytes(
        "20000101 000000;1.1000;1.2000;1.0000;1.1500;10",
    ))
    (directory / "EURUSD_200001_M1.zip").write_bytes(archive_rows_bytes(
        "20000101 000000;1.3000;1.4000;1.2000;1.3500;20",
    ))
    monkeypatch.setattr(
        workflow,
        "_selected_archives",
        lambda *_args, **_kwargs: [(2000, None), (2000, 1)],
    )

    result = workflow.run_download_workflow(
        request(tmp_path),
        session=Session([annual_link(2000), monthly_link(2000, 1)]),
        now=datetime(2026, 9, 11, tzinfo=timezone.utc),
    )

    assert [(row.timestamp, row.close, row.volume) for row in result.rows] == [
        (946702800, 1.35, 20.0),
    ]
    assert result.quality_report.duplicates_removed == 1


def test_protocol_reports_cleaning_and_deduplication_quality_counts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    install_download(monkeypatch, {2000: archive_rows_bytes(
        "20000101 000000;1.1000;1.2000;1.0000;1.1500;10",
        "20000101 000100;0.0000;0.0000;0.0000;0.0000;10",
    )}, [])

    result = workflow.execute_protocol_request({
        "version": 1,
        "action": "download",
        "symbol": "EURUSD",
        "interval": "1m",
        "startDate": "2000-01-01",
        "endDate": "2000-01-01",
        "archiveRoot": str(tmp_path),
    }, session=Session([annual_link(2000)]), now=datetime(2026, 9, 11, tzinfo=timezone.utc))

    assert result["qualityReport"] == {
        "sourceRows": 2,
        "rowsAfterCleaning": 1,
        "duplicatesRemoved": 0,
        "outputRows": 1,
        "cleaning": {
            "nonpositive": 1,
            "intrabarIncoherent": 0,
            "intrabarRange": 0,
            "scaleShift": 0,
            "revertSpike": 0,
            "foreignBlock": 0,
        },
    }


def test_two_processes_acquire_one_missing_archive_once(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    context = multiprocessing.get_context("fork")
    calls = tmp_path / "download-calls"

    def download_year(pair: str, year: int, output_dir: Path, **_kwargs: object) -> Path:
        with calls.open("a", encoding="utf-8") as stream:
            stream.write(f"{os.getpid()}\n")
        time.sleep(0.2)
        output_dir.mkdir(parents=True, exist_ok=True)
        target = output_dir / f"{pair}_{year}_M1.zip"
        target.write_bytes(archive_bytes("20000101 000000"))
        return target

    monkeypatch.setattr(workflow, "download_year", download_year)

    def run() -> None:
        workflow.run_download_workflow(
            request(tmp_path),
            session=Session([annual_link(2000)]),
            now=datetime(2026, 9, 11, tzinfo=timezone.utc),
        )

    processes = [context.Process(target=run) for _ in range(2)]
    for process in processes:
        process.start()
    for process in processes:
        process.join(5)

    assert [process.exitcode for process in processes] == [0, 0]
    assert calls.read_text(encoding="utf-8").splitlines().__len__() == 1


def test_reuses_legacy_flat_archive_without_redownload(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    legacy = tmp_path / "EURUSD_2000_M1.zip"
    legacy.write_bytes(archive_bytes("20000101 000000"))
    calls: list[int] = []
    install_download(monkeypatch, {}, calls)

    result = workflow.run_download_workflow(
        request(tmp_path),
        session=Session([annual_link(2000)]),
        now=datetime(2026, 9, 11, tzinfo=timezone.utc),
    )

    assert calls == []
    assert result.archive_events == (
        workflow.ArchiveEvent("reused", "EURUSD_2000_M1.zip", 1, 1),
    )


def test_failed_acquisition_preserves_existing_artifact_and_returns_typed_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    directory = tmp_path / "EURUSD" / "M1"
    directory.mkdir(parents=True)
    corrupt = directory / "EURUSD_2000_M1.zip"
    corrupt.write_bytes(b"keep-for-diagnostics")
    install_download(monkeypatch, {}, [])

    with pytest.raises(workflow.WorkflowError) as raised:
        workflow.run_download_workflow(
            request(tmp_path),
            session=Session([annual_link(2000)]),
            now=datetime(2026, 9, 11, tzinfo=timezone.utc),
        )

    assert raised.value.code == "archive_acquisition_failed"
    assert corrupt.read_bytes() == b"keep-for-diagnostics"


def test_acquisition_exception_and_semantic_corruption_have_distinct_codes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def raises(*_args: object, **_kwargs: object) -> None:
        raise RuntimeError("raw provider response")

    monkeypatch.setattr(workflow, "download_year", raises)
    with pytest.raises(workflow.WorkflowError) as acquisition:
        workflow.run_download_workflow(
            request(tmp_path),
            session=Session([annual_link(2000)]),
            now=datetime(2026, 9, 11, tzinfo=timezone.utc),
        )
    assert acquisition.value.code == "archive_acquisition_failed"
    assert "raw provider response" not in str(acquisition.value)

    def invalid(pair: str, year: int, output: Path, **_kwargs: object) -> Path:
        output.mkdir(parents=True, exist_ok=True)
        target = output / f"{pair}_{year}_M1.zip"
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as archive:
            archive.writestr("DAT_ASCII_GBPUSD_T.csv", "x" * 200)
        target.write_bytes(buffer.getvalue())
        return target

    monkeypatch.setattr(workflow, "download_year", invalid)
    with pytest.raises(workflow.WorkflowError) as corrupted:
        workflow.run_download_workflow(
            request(tmp_path),
            session=Session([annual_link(2000)]),
            now=datetime(2026, 9, 11, tzinfo=timezone.utc),
        )
    assert corrupted.value.code == "archive_invalid"


def test_wrong_symbol_or_unparseable_archive_is_not_reused(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    directory = tmp_path / "EURUSD" / "M1"
    directory.mkdir(parents=True)
    target = directory / "EURUSD_2000_M1.zip"
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("DAT_ASCII_GBPUSD_T.csv", "x" * 200)
    target.write_bytes(buffer.getvalue())
    calls: list[int] = []
    install_download(monkeypatch, {2000: archive_bytes("20000101 000000")}, calls)

    result = workflow.run_download_workflow(
        request(tmp_path),
        session=Session([annual_link(2000)]),
        now=datetime(2026, 9, 11, tzinfo=timezone.utc),
    )

    assert calls == [2000]
    assert result.archive_events[0].action == "downloaded"


def test_archive_validation_rejects_bad_schema_and_unreadable_zip(tmp_path: Path) -> None:
    bad_schema = tmp_path / "EURUSD_2000_M1.zip"
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("DAT_ASCII_EURUSD_M1.csv", "not;a;complete;row" * 20)
    bad_schema.write_bytes(buffer.getvalue())
    assert not workflow._valid_archive(bad_schema, "EURUSD", 2000, None)

    unreadable = tmp_path / "EURUSD_2001_M1.zip"
    unreadable.write_bytes(b"x" * 200)
    assert not workflow._valid_archive(unreadable, "EURUSD", 2001, None)


@pytest.mark.parametrize(
    "payload",
    [
        archive_with_members({
            "DAT_ASCII_EURUSD_M1.csv": "20000101 000000;1;2;1;1.5;10",
            "DAT_ASCII_GBPUSD_M1.csv": "20000101 000100;1;2;1;1.5;10",
        }),
        archive_with_members({
            "DAT_ASCII_EURUSD_M1.csv": (
                "20000101 000000;1;2;1;1.5;10\n"
                "malformed;later;row;that;must;fail"
            ),
        }),
    ],
)
def test_full_archive_semantics_reject_cross_symbol_or_later_corruption(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    payload: bytes,
) -> None:
    calls: list[int] = []
    install_download(monkeypatch, {2000: payload}, calls)

    with pytest.raises(workflow.WorkflowError) as raised:
        workflow.run_download_workflow(
            request(tmp_path),
            session=Session([annual_link(2000)]),
            now=datetime(2026, 9, 11, tzinfo=timezone.utc),
        )

    assert raised.value.code == "archive_invalid"
    assert calls == [2000]
    assert not (tmp_path / "EURUSD" / "M1" / "EURUSD_2000_M1.zip").exists()


def test_rejects_path_like_symbol_before_touching_archive_root(tmp_path: Path) -> None:
    with pytest.raises(workflow.WorkflowError) as raised:
        workflow.run_download_workflow(
            workflow.DownloadWorkflowRequest(
                symbol="../../escape",
                start_date="2000-01-01",
                end_date="2000-01-01",
                archive_root=tmp_path,
            ),
            session=Session([annual_link(2000)]),
        )

    assert raised.value.code == "invalid_request"
    assert not (tmp_path.parent / "ESCAPE").exists()


def test_current_month_online_range_is_clamped_to_observation_time() -> None:
    now = datetime(2026, 9, 11, 12, 34, 56, 789000, tzinfo=timezone.utc)

    assert workflow.resolve_m1_range(
        Session([monthly_link(2026, 9)]), "EURUSD", now=now
    ) == (
        "2026-09-01T00:00:00Z",
        "2026-09-11T12:34:56.789Z",
    )


def test_emits_archive_checkpoint_before_cooperative_cancellation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[int] = []
    install_download(monkeypatch, {
        1999: archive_bytes("19991231 190000"),
        2000: archive_bytes("20000101 190000"),
    }, calls)
    events: list[workflow.ArchiveEvent] = []

    with pytest.raises(workflow.WorkflowError) as raised:
        workflow.run_download_workflow(
            request(tmp_path),
            session=Session([annual_link(1999), annual_link(2000)]),
            now=datetime(2026, 9, 11, tzinfo=timezone.utc),
            on_archive_event=events.append,
            should_cancel=lambda: len(events) == 1,
        )

    assert raised.value.code == "cancelled"
    assert calls == [1999]
    assert events == [workflow.ArchiveEvent(
        "downloaded", "EURUSD_1999_M1.zip", 1, 2
    )]


def test_current_month_refreshes_stale_archive_and_reuses_fresh_archive(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime(2026, 9, 11, 12, tzinfo=timezone.utc)
    directory = tmp_path / "EURUSD" / "M1"
    directory.mkdir(parents=True)
    target = directory / "EURUSD_202609_M1.zip"
    target.write_bytes(archive_bytes("20260901 000000"))
    stale = datetime(2026, 9, 10, tzinfo=timezone.utc).timestamp()
    os.utime(target, (stale, stale))
    calls: list[tuple[int, int]] = []
    install_month_download(
        monkeypatch,
        archive_bytes("20260901 000000"),
        calls,
    )
    item = request(tmp_path, "2026-09-01", "2026-09-01")

    refreshed = workflow.run_download_workflow(
        item,
        session=Session([monthly_link(2026, 9)]),
        now=now,
    )
    fresh = now.timestamp()
    os.utime(target, (fresh, fresh))
    reused = workflow.run_download_workflow(
        item,
        session=Session([monthly_link(2026, 9)]),
        now=now,
    )

    assert calls == [(2026, 9)]
    assert refreshed.archive_events[0].action == "downloaded"
    assert reused.archive_events[0].action == "reused"


def test_current_month_reuses_fresh_legacy_flat_archive(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime(2026, 9, 11, 12, tzinfo=timezone.utc)
    legacy = tmp_path / "EURUSD_202609_M1.zip"
    legacy.write_bytes(archive_bytes("20260901 000000"))
    os.utime(legacy, (now.timestamp(), now.timestamp()))
    calls: list[tuple[int, int]] = []
    install_month_download(monkeypatch, archive_bytes("20260901 000000"), calls)

    result = workflow.run_download_workflow(
        request(tmp_path, "2026-09-01", "2026-09-01"),
        session=Session([monthly_link(2026, 9)]),
        now=now,
    )

    assert calls == []
    assert result.archive_events == (
        workflow.ArchiveEvent("reused", legacy.name, 1, 1),
    )


@pytest.mark.parametrize(
    ("item", "code"),
    [
        (workflow.DownloadWorkflowRequest("EURUSD", "bad", "2000-01-01", Path(".")),
         "invalid_request"),
        (workflow.DownloadWorkflowRequest("EURUSD", "2000-01-02", "2000-01-01", Path(".")),
         "invalid_request"),
        (workflow.DownloadWorkflowRequest(
            "EURUSD", "2000-01-01", "2000-01-01", Path("."), interval="tick"
        ), "unsupported_interval"),
    ],
)
def test_rejects_invalid_bounded_requests_before_acquisition(
    item: workflow.DownloadWorkflowRequest,
    code: str,
) -> None:
    with pytest.raises(workflow.WorkflowError) as raised:
        workflow.run_download_workflow(item, session=Session([annual_link(2000)]))
    assert raised.value.code == code


def test_honors_cancellation_after_archive_parse_and_after_cleaning(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[int] = []
    install_download(monkeypatch, {2000: archive_bytes("20000101 000000")}, calls)
    cancelled = False
    original_parse = workflow._parse_valid_archive

    def parse_then_cancel(*args: object, **kwargs: object):
        nonlocal cancelled
        rows = original_parse(*args, **kwargs)
        if rows is not None:
            cancelled = True
        return rows

    monkeypatch.setattr(workflow, "_parse_valid_archive", parse_then_cancel)
    with pytest.raises(workflow.WorkflowError) as parsed:
        workflow.run_download_workflow(
            request(tmp_path),
            session=Session([annual_link(2000)]),
            now=datetime(2026, 9, 11, tzinfo=timezone.utc),
            should_cancel=lambda: cancelled,
        )
    assert parsed.value.code == "cancelled"

    monkeypatch.setattr(workflow, "_parse_valid_archive", original_parse)
    cancelled = False

    def clean_then_cancel(rows: list[OHLCVRow], *_args: object, **_kwargs: object):
        nonlocal cancelled
        cancelled = True
        return rows, object()

    monkeypatch.setattr(workflow, "clean_rows", clean_then_cancel)
    with pytest.raises(workflow.WorkflowError) as cleaned:
        workflow.run_download_workflow(
            request(tmp_path),
            session=Session([annual_link(2000)]),
            now=datetime(2026, 9, 11, tzinfo=timezone.utc),
            should_cancel=lambda: cancelled,
        )
    assert cleaned.value.code == "cancelled"

    with pytest.raises(workflow.WorkflowError) as preflight:
        workflow.run_download_workflow(
            request(tmp_path),
            session=Session([annual_link(2000)]),
            should_cancel=lambda: True,
        )
    assert preflight.value.code == "cancelled"


def test_protocol_classifies_discovery_failure_without_exposing_raw_details() -> None:
    class FailingSession:
        def get(self, _url: str, **_kwargs: object) -> Response:
            raise RuntimeError("secret-path-or-provider-body")

    result = workflow.execute_protocol_request({
        "version": 1,
        "action": "range",
        "symbol": "EURUSD",
        "interval": "1m",
    }, session=FailingSession())

    assert result["outcome"] == "error"
    assert result["error"]["code"] == "availability_failed"
    assert "secret-path-or-provider-body" not in result["error"]["message"]


def test_protocol_exposes_range_rows_archive_events_and_typed_failures(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[int] = []
    install_download(monkeypatch, {2000: archive_bytes("20000101 000000")}, calls)
    session = Session([annual_link(2000)])

    range_result = workflow.execute_protocol_request(
        {"version": 1, "action": "range", "symbol": "EURUSD", "interval": "1m"},
        session=session,
        now=datetime(2026, 9, 11, tzinfo=timezone.utc),
    )
    download_result = workflow.execute_protocol_request({
        "version": 1,
        "action": "download",
        "symbol": "EURUSD",
        "interval": "1m",
        "startDate": "2000-01-01",
        "endDate": "2000-01-01",
        "archiveRoot": str(tmp_path),
    }, session=session, now=datetime(2026, 9, 11, tzinfo=timezone.utc))

    assert range_result == {
        "version": 1,
        "outcome": "success",
        "startTime": "2000-01-01T00:00:00Z",
        "endTime": "2000-12-31T23:59:59.999Z",
    }
    assert download_result["outcome"] == "success"
    assert download_result["archiveEvents"] == [
        {
            "action": "downloaded",
            "archive": "EURUSD_2000_M1.zip",
            "completed": 1,
            "total": 1,
        }
    ]
    assert download_result["requestedBounds"] == {
        "startDate": "2000-01-01",
        "endDate": "2000-01-01",
    }
    assert download_result["sourceBounds"] == {
        "firstTimestamp": 946702800,
        "lastTimestamp": 946702800,
    }
    assert download_result["rows"] == [{
        "timestamp": 946702800,
        "open": 1.1,
        "high": 1.2,
        "low": 1.0,
        "close": 1.15,
        "volume": 10.0,
    }]

    failure = workflow.execute_protocol_request({"version": 2, "action": "range"})
    assert failure == {
        "version": 1,
        "outcome": "error",
        "error": {
            "code": "invalid_request",
            "message": "Unsupported HistData workflow protocol version.",
        },
    }


def test_protocol_rejects_missing_fields_actions_and_redacts_unexpected_failures(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    missing = workflow.execute_protocol_request({
        "version": 1, "action": "download", "symbol": "EURUSD", "interval": "1m"
    })
    action = workflow.execute_protocol_request({
        "version": 1, "action": "unknown", "symbol": "EURUSD", "interval": "1m"
    })
    interval = workflow.execute_protocol_request({
        "version": 1, "action": "range", "symbol": "EURUSD", "interval": "tick"
    })
    monkeypatch.setattr(workflow, "resolve_m1_range", lambda *_args, **_kwargs: 1 / 0)
    unexpected = workflow.execute_protocol_request({
        "version": 1, "action": "range", "symbol": "EURUSD", "interval": "1m"
    })

    assert missing["error"]["code"] == "invalid_request"
    assert action["error"]["code"] == "invalid_request"
    assert interval["error"]["code"] == "unsupported_interval"
    assert unexpected["error"] == {
        "code": "provider_failure",
        "message": "HistData workflow failed unexpectedly.",
    }


def test_module_protocol_writes_one_machine_readable_result(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(
        workflow,
        "execute_protocol_request",
        lambda payload, **_kwargs: {"version": 1, "outcome": "success", "echo": payload},
    )
    monkeypatch.setattr("sys.stdin", io.StringIO('{"version":1,"action":"range"}'))

    assert workflow.main() == 0
    assert json.loads(capsys.readouterr().out) == {
        "version": 1,
        "outcome": "success",
        "echo": {"version": 1, "action": "range"},
    }


def test_module_protocol_flushes_archive_checkpoint_before_terminal_result(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    event = workflow.ArchiveEvent("downloaded", "EURUSD_2000_M1.zip", 1, 1)

    def execute(_payload: object, *, on_archive_event=None, **_kwargs: object):
        on_archive_event(event)
        return {"version": 1, "outcome": "success", "rows": []}

    monkeypatch.setattr(workflow, "execute_protocol_request", execute)
    monkeypatch.setattr("sys.stdin", io.StringIO('{"version":1,"action":"download"}'))

    assert workflow.main() == 0
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert lines == [
        {
            "version": 1,
            "outcome": "progress",
            "archiveEvent": {
                "action": "downloaded",
                "archive": "EURUSD_2000_M1.zip",
                "completed": 1,
                "total": 1,
            },
        },
        {"version": 1, "outcome": "success", "rows": []},
    ]


def test_module_protocol_rejects_malformed_json(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr("sys.stdin", io.StringIO("not-json"))
    assert workflow.main() == 1
    assert json.loads(capsys.readouterr().out)["error"]["code"] == "invalid_request"


def test_module_protocol_emits_typed_cancellation_on_sigterm(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def cancel(*_args: object, **_kwargs: object) -> workflow.DownloadWorkflowResult:
        signal.raise_signal(signal.SIGTERM)
        raise AssertionError("SIGTERM handler did not interrupt the workflow")

    monkeypatch.setattr(workflow, "run_download_workflow", cancel)
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps({
        "version": 1,
        "action": "download",
        "symbol": "EURUSD",
        "interval": "1m",
        "startDate": "2000-01-01",
        "endDate": "2000-01-01",
        "archiveRoot": ".",
    })))

    assert workflow.main() == 1
    assert json.loads(capsys.readouterr().out)["error"]["code"] == "cancelled"


@pytest.mark.parametrize("stage", ["availability", "download"])
def test_sigterm_cancellation_is_not_reclassified_by_provider_boundaries(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    stage: str,
) -> None:
    if stage == "availability":
        session = Session([annual_link(2000)])
        monkeypatch.setattr(
            session,
            "get",
            lambda *_args, **_kwargs: signal.raise_signal(signal.SIGTERM),
        )
    else:
        session = Session([annual_link(2000)])
        monkeypatch.setattr(
            workflow,
            "download_year",
            lambda *_args, **_kwargs: signal.raise_signal(signal.SIGTERM),
        )
    previous = signal.getsignal(signal.SIGTERM)

    def cancel_on_sigterm(_signum: int, _frame: object) -> None:
        raise workflow.WorkflowError("cancelled", "HistData workflow was cancelled.")

    signal.signal(signal.SIGTERM, cancel_on_sigterm)
    try:
        with pytest.raises(workflow.WorkflowError) as raised:
            workflow.run_download_workflow(
                request(tmp_path),
                session=session,
                now=datetime(2026, 9, 11, tzinfo=timezone.utc),
            )
    finally:
        signal.signal(signal.SIGTERM, previous)

    assert raised.value.code == "cancelled"


def test_public_cli_delegates_download_orchestration_to_workflow(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    requests: list[workflow.DownloadWorkflowRequest] = []

    def run(item: workflow.DownloadWorkflowRequest) -> workflow.DownloadWorkflowResult:
        requests.append(item)
        return workflow.DownloadWorkflowResult((
            workflow.WorkflowRow(946684800, 1.1, 1.2, 1.0, 1.15, 10.0),
        ), (), "2000-01-01", "2000-12-31", workflow.WorkflowQualityReport(
            source_rows=1,
            rows_after_cleaning=1,
            duplicates_removed=0,
            output_rows=1,
            cleaning=workflow.CleanResult("EURUSD", 1, 1),
        ))

    writes: list[tuple[list[OHLCVRow], Path]] = []
    monkeypatch.setattr(cli, "run_download_workflow", run)
    monkeypatch.setattr(cli, "write_parquet", lambda rows, target: writes.append((rows, target)))

    assert cli.main([
        "--pairs", "EURUSD",
        "--year-start", "2000",
        "--year-end", "2000",
        "--zip-dir", str(tmp_path / "archives"),
        "--output-dir", str(tmp_path / "output"),
        "--no-clean",
    ]) == 0

    assert requests == [workflow.DownloadWorkflowRequest(
        symbol="EURUSD",
        start_date="2000-01-01",
        end_date="2000-12-31",
        archive_root=tmp_path / "archives",
        clean=False,
    )]
    assert writes[0][1] == tmp_path / "output" / "EURUSD_M1.parquet"
    assert writes[0][0][0].timestamp == datetime(2000, 1, 1, tzinfo=timezone.utc)


def test_public_cli_preserves_tick_downloader_and_nested_skip_mode(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tick_calls: list[tuple[str, str]] = []
    monkeypatch.setattr(
        cli,
        "download_pair",
        lambda pair, _start, _end, _root, *, timeframe, **_kwargs: (
            tick_calls.append((pair, timeframe)) or []
        ),
    )
    monkeypatch.setattr(cli, "parse_zip", lambda *_args, **_kwargs: [])
    assert cli.main([
        "--pairs", "EURUSD", "--timeframe", "tick", "--zip-dir", str(tmp_path)
    ]) == 0
    assert tick_calls == [("EURUSD", "tick")]

    nested = tmp_path / "EURUSD" / "M1"
    nested.mkdir(parents=True)
    (nested / "EURUSD_2000_M1.zip").write_bytes(b"fixture")
    (tmp_path / "EURUSD_2000_M1.zip").write_bytes(b"legacy-duplicate")
    parsed: list[Path] = []
    monkeypatch.setattr(
        cli,
        "parse_zip",
        lambda path, **_kwargs: parsed.append(path) or [],
    )
    assert cli.main([
        "--pairs", "EURUSD", "--timeframe", "M1", "--skip-download",
        "--zip-dir", str(tmp_path),
    ]) == 0
    assert parsed == [nested / "EURUSD_2000_M1.zip"]
