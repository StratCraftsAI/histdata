"""Download ZIP files from histdata.com.

Two-step process: GET the page to extract a security token, then POST to get the ZIP.

histdata.com URL rules:
- Past years (before current): yearly URL, no month segment → one ZIP per year
- Current year: monthly URL with month segment → one ZIP per month
"""

from __future__ import annotations

import logging
import time
from datetime import datetime
from pathlib import Path

import requests
from bs4 import BeautifulSoup

logger = logging.getLogger(__name__)

BASE_URL = "https://www.histdata.com/download-free-forex-historical-data"
DOWNLOAD_URL = "https://www.histdata.com/get.php"

THROTTLE_SECONDS = 2.0


def _extract_token(html: str) -> str | None:
    soup = BeautifulSoup(html, "html.parser")
    token_input = soup.find("input", {"id": "tk"})
    if token_input and token_input.get("value"):
        return token_input["value"]
    return None


def _build_headers(referer: str) -> dict[str, str]:
    return {
        "User-Agent": (
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
        ),
        "Host": "www.histdata.com",
        "Origin": "https://www.histdata.com",
        "Referer": referer,
    }


def download_year(
    pair: str,
    year: int,
    output_dir: Path,
    *,
    timeframe: str = "M1",
    session: requests.Session | None = None,
) -> Path | None:
    """Download a full year of data (past years only). Returns path to saved ZIP."""
    sess = session or requests.Session()
    tf_slug = "1-minute-bar-quotes" if timeframe == "M1" else "tick-data-quotes"
    page_url = f"{BASE_URL}/?/ascii/{tf_slug}/{pair.lower()}/{year}"
    headers = _build_headers(page_url)

    resp = sess.get(page_url, headers=headers, timeout=30)
    if resp.status_code != 200:
        logger.warning("GET %s -> %d", page_url, resp.status_code)
        return None

    token = _extract_token(resp.text)
    if not token:
        logger.warning("No token found for %s %d (yearly)", pair, year)
        return None

    post_data = {
        "tk": token,
        "date": str(year),
        "datemonth": str(year),
        "platform": "ASCII",
        "timeframe": timeframe,
        "fxpair": pair.upper(),
    }
    time.sleep(THROTTLE_SECONDS)

    resp = sess.post(DOWNLOAD_URL, data=post_data, headers=headers, timeout=120)
    if resp.status_code != 200 or len(resp.content) < 100:
        logger.warning("POST failed for %s %d (yearly): status=%d size=%d",
                       pair, year, resp.status_code, len(resp.content))
        return None

    output_dir.mkdir(parents=True, exist_ok=True)
    zip_path = output_dir / f"{pair.upper()}_{year}_{timeframe}.zip"
    zip_path.write_bytes(resp.content)
    logger.info("Saved %s (%d bytes)", zip_path.name, len(resp.content))
    return zip_path


def download_month(
    pair: str,
    year: int,
    month: int,
    output_dir: Path,
    *,
    timeframe: str = "M1",
    session: requests.Session | None = None,
) -> Path | None:
    """Download one month of data (current year). Returns path to saved ZIP."""
    sess = session or requests.Session()
    tf_slug = "1-minute-bar-quotes" if timeframe == "M1" else "tick-data-quotes"
    page_url = f"{BASE_URL}/?/ascii/{tf_slug}/{pair.lower()}/{year}/{month}"
    headers = _build_headers(page_url)

    resp = sess.get(page_url, headers=headers, timeout=30)
    if resp.status_code != 200:
        logger.warning("GET %s -> %d", page_url, resp.status_code)
        return None

    token = _extract_token(resp.text)
    if not token:
        logger.warning("No token found for %s %d-%02d", pair, year, month)
        return None

    post_data = {
        "tk": token,
        "date": str(year),
        "datemonth": f"{year}{month:02d}",
        "platform": "ASCII",
        "timeframe": timeframe,
        "fxpair": pair.upper(),
    }
    time.sleep(THROTTLE_SECONDS)

    resp = sess.post(DOWNLOAD_URL, data=post_data, headers=headers, timeout=60)
    if resp.status_code != 200 or len(resp.content) < 100:
        logger.warning("POST failed for %s %d-%02d: status=%d size=%d",
                       pair, year, month, resp.status_code, len(resp.content))
        return None

    output_dir.mkdir(parents=True, exist_ok=True)
    zip_path = output_dir / f"{pair.upper()}_{year}{month:02d}_{timeframe}.zip"
    zip_path.write_bytes(resp.content)
    logger.info("Saved %s (%d bytes)", zip_path.name, len(resp.content))
    return zip_path


def download_pair(
    pair: str,
    year_start: int,
    year_end: int,
    output_dir: Path,
    *,
    timeframe: str = "M1",
    session: requests.Session | None = None,
) -> list[Path]:
    """Download all available data for a pair across a year range.

    Past years → yearly download; current year → monthly download.
    """
    sess = session or requests.Session()
    current_year = datetime.now().year
    downloaded: list[Path] = []

    for year in range(year_start, year_end + 1):
        if year < current_year:
            result = download_year(pair, year, output_dir, timeframe=timeframe, session=sess)
            if result:
                downloaded.append(result)
        else:
            for month in range(1, 13):
                result = download_month(pair, year, month, output_dir,
                                        timeframe=timeframe, session=sess)
                if result:
                    downloaded.append(result)

    return downloaded
