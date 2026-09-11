"""CLI entry point: download histdata.com data and convert to Parquet."""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path

import requests

from .cleaner import clean_rows
from .converter import write_parquet
from .downloader import download_pair
from .pairs import ALL_PAIRS, FOREX_PAIRS
from .parser import OHLCVRow, parse_zip
from .workflow import DownloadWorkflowRequest, run_download_workflow

logger = logging.getLogger(__name__)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="histdata",
        description="Download histdata.com Forex data and convert to Parquet",
    )
    p.add_argument("--pairs", nargs="+", default=None,
                   help=f"Currency pairs to download (default: major forex). "
                        f"Use 'all' for all {len(ALL_PAIRS)} pairs.")
    p.add_argument("--year-start", type=int, default=2020)
    p.add_argument("--year-end", type=int, default=2025)
    p.add_argument("--timeframe", choices=["M1", "tick"], default="M1")
    p.add_argument("--output-dir", type=Path, default=Path("./output"))
    p.add_argument("--zip-dir", type=Path, default=Path("./downloads"))
    p.add_argument("--skip-download", action="store_true",
                   help="Skip download, only convert existing ZIPs")
    p.add_argument("--no-clean", action="store_true",
                   help="Skip post-download data cleaning (not recommended)")
    p.add_argument("-v", "--verbose", action="store_true")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    if args.pairs and args.pairs[0].lower() == "all":
        pairs = ALL_PAIRS
    elif args.pairs:
        pairs = [p.upper() for p in args.pairs]
    else:
        pairs = FOREX_PAIRS

    total_downloaded = 0
    total_converted = 0
    session = requests.Session()

    for pair in pairs:
        if not args.skip_download and args.timeframe == "M1":
            result = run_download_workflow(
                DownloadWorkflowRequest(
                    symbol=pair,
                    start_date=f"{args.year_start:04d}-01-01",
                    end_date=f"{args.year_end:04d}-12-31",
                    archive_root=args.zip_dir,
                    clean=not args.no_clean,
                )
            )
            total_downloaded += sum(
                event.action == "downloaded" for event in result.archive_events
            )
            all_rows = [
                OHLCVRow(
                    timestamp=datetime.fromtimestamp(row.timestamp, timezone.utc),
                    open=row.open,
                    high=row.high,
                    low=row.low,
                    close=row.close,
                    volume=row.volume,
                )
                for row in result.rows
            ]
        else:
            if not args.skip_download:
                downloaded = download_pair(
                    pair,
                    args.year_start,
                    args.year_end,
                    args.zip_dir,
                    timeframe=args.timeframe,
                    session=session,
                )
                total_downloaded += len(downloaded)
            zip_files_by_name = {
                path.name: path
                for path in args.zip_dir.glob(f"{pair}_*_{args.timeframe}.zip")
            }
            zip_files_by_name.update({
                path.name: path
                for path in (args.zip_dir / pair / args.timeframe).glob(
                    f"{pair}_*_{args.timeframe}.zip"
                )
            })
            zip_files = [zip_files_by_name[name] for name in sorted(zip_files_by_name)]
            all_rows = []
            for zip_path in zip_files:
                rows = parse_zip(zip_path, timeframe=args.timeframe)
                all_rows.extend(rows)
                logger.debug("%s: %d rows from %s", pair, len(rows), zip_path.name)

        if all_rows:
            if args.skip_download and not args.no_clean and args.timeframe == "M1":
                cleaned, report = clean_rows(all_rows, pair, interval_seconds=60)
                if report.total_removed > 0:
                    logger.info(
                        "Cleaned %s: removed %d/%d bars "
                        "(nonpositive=%d incoherent=%d range=%d scale_shift=%d "
                        "revert_spike=%d foreign_block=%d)",
                        pair, report.total_removed, report.rows_before,
                        report.removed_nonpositive, report.removed_intrabar_incoherent,
                        report.removed_intrabar_range, report.removed_scale_shift,
                        report.removed_revert_spike, report.removed_foreign_block,
                    )
                all_rows = cleaned

            parquet_path = args.output_dir / f"{pair}_{args.timeframe}.parquet"
            write_parquet(all_rows, parquet_path)
            total_converted += 1
            logger.info("Wrote %s: %d rows", parquet_path.name, len(all_rows))

    logger.info("Done. Downloaded %d ZIPs, wrote %d Parquet files.", total_downloaded, total_converted)
    return 0


if __name__ == "__main__":
    sys.exit(main())
