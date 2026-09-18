<p align="center">
  <h1 align="center">histdata</h1>
  <p align="center">
    <strong>Forex Historical Data Downloader and Parquet Converter</strong>
  </p>
  <p align="center">
    Python 3.10+ | histdata.com | 66 Currency Pairs | Apache Parquet Output
  </p>
</p>

<p align="center">
  <a href="https://github.com/StratCraftsAI/histdata/actions/workflows/ci.yml"><img src="https://github.com/StratCraftsAI/histdata/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <img src="https://img.shields.io/badge/Python-3.10%2B-blue.svg" alt="Python 3.10+">
  <img src="https://img.shields.io/badge/Format-Apache%20Parquet-blue.svg" alt="Parquet">
  <img src="https://img.shields.io/badge/Compression-zstd-blue.svg" alt="zstd">
  <img src="https://img.shields.io/badge/License-MIT-green.svg" alt="MIT License">
  <img src="https://img.shields.io/badge/Pairs-66-orange.svg" alt="66 Pairs">
  <a href="https://github.com/wilsonfreitas/awesome-quant"><img src="https://awesome.re/mentioned-badge.svg" alt="Mentioned in Awesome"></a>
</p>

<p align="center">
  <a href="#features">Features</a> |
  <a href="#quick-start">Quick Start</a> |
  <a href="#usage">Usage</a> |
  <a href="#data-format">Data Format</a> |
  <a href="#supported-pairs">Pairs</a> |
  <a href="#documentation">Docs</a> |
  <a href="#community">Community</a>
</p>

---

## Why histdata?

**histdata** is a simple Python ETL tool that downloads free Forex historical data from [histdata.com](https://www.histdata.com/) and converts it to **Apache Parquet** format with **zstd compression**. It is designed for quantitative researchers and trading system developers who need clean, columnar market data without manual download steps.

> *"One command to download 20+ years of 1-minute Forex data across 66 pairs, ready for pandas, Polars, or any Arrow-compatible tool."*

---

## Features

- **66 Currency Pairs** - Forex majors, crosses, commodities (WTI, Brent), and indices (S&P 500, Nikkei, DAX, etc.)
- **Automatic Download** - Two-step token extraction (GET page + POST download) with polite 2-second throttle
- **Smart Year Handling** - Past years download as single yearly ZIPs; current year downloads month-by-month
- **Parquet Output** - Apache Parquet with zstd compression, ready for pandas/Polars/DuckDB/Spark
- **Typed Schema** - `timestamp[ms], open, high, low, close, volume` (all float64)
- **CLI Tool** - Install once, run from anywhere via the `histdata` command
- **Zero Heavy Dependencies** - Only `requests`, `beautifulsoup4`, and `pyarrow`

---

## Quick Start

### Installation

```bash
pip install git+https://github.com/StratCraftsAI/histdata.git
```

Or install from source:

```bash
git clone https://github.com/StratCraftsAI/histdata.git
cd histdata
pip install -e .
```

### Requirements

- **Python**: 3.10+
- **Dependencies**: `requests`, `beautifulsoup4`, `pyarrow` (installed automatically)

### First Run

```bash
# Download EURUSD 2020-2025 and convert to Parquet
histdata --pairs EURUSD --year-start 2020 --year-end 2025
```

---

## Usage

### Download Specific Pairs

```bash
# Single pair
histdata --pairs EURUSD --year-start 2020 --year-end 2025

# Multiple pairs
histdata --pairs EURUSD GBPUSD USDJPY --year-start 2015 --year-end 2025

# All 23 major Forex pairs (default)
histdata --year-start 2020 --year-end 2025

# All 66 pairs (Forex + Commodities + Indices)
histdata --pairs all --year-start 2020 --year-end 2025
```

### Convert Existing ZIPs

```bash
# Skip download, only convert previously downloaded ZIPs
histdata --skip-download --zip-dir ./downloads
```

### Options

| Option | Default | Description |
|--------|---------|-------------|
| `--pairs` | Major Forex (23) | Currency pairs to download. Use `all` for all 66 |
| `--year-start` | 2020 | First year to download |
| `--year-end` | 2025 | Last year to download |
| `--timeframe` | M1 | Timeframe: `M1` (1-minute bars) or `tick` |
| `--output-dir` | `./output` | Directory for Parquet output |
| `--zip-dir` | `./downloads` | Directory for downloaded ZIPs |
| `--skip-download` | off | Skip download, convert existing ZIPs only |
| `-v, --verbose` | off | Enable debug logging |

### Python API

```python
from histdata_supplementary.downloader import download_pair
from histdata_supplementary.parser import parse_zip
from histdata_supplementary.converter import write_parquet

import requests
from pathlib import Path

session = requests.Session()

# Download EURUSD 2023
zips = download_pair("EURUSD", 2023, 2023, Path("./downloads"), session=session)

# Parse and convert
for zip_path in zips:
    rows = parse_zip(zip_path)
    write_parquet(rows, Path(f"./output/EURUSD_M1.parquet"))
```

### Embedded workflow

Applications that need the complete provider workflow can invoke the installed,
versioned module instead of reconstructing archive discovery and download loops:

```bash
printf '%s' '{"version":1,"action":"download","symbol":"EURUSD","interval":"1m","startDate":"2020-01-01","endDate":"2020-12-31","archiveRoot":"./downloads"}' \
  | python -m histdata_supplementary.workflow
```

The module reads one JSON request from standard input and writes newline-delimited
JSON envelopes to standard output. A download emits one ordered `progress`
envelope after each archive is durably downloaded or reused; its `archiveEvent`
contains `action`, `archive`, `completed`, and `total`. Exactly one terminal
`success` or `error` envelope follows all progress envelopes. The `range` action
accepts `version`, `action`, `symbol`, and `interval`. The `download` action
additionally requires `startDate`, `endDate`, and `archiveRoot`. Success results
contain the requested date bounds, actual first and last returned timestamps,
selected archive actions, and canonical UTC OHLCV rows; failures contain a
stable error code and message.

The workflow owns HistData M1 publication discovery, exact-window archive
selection, ZIP validation, atomic acquisition, durable archive reuse, parsing,
cleaning, and EST-to-UTC normalization. An embedding application initiates
cancellation by terminating the owned workflow process with `SIGTERM`; the
module converts that signal into the typed `cancelled` terminal error when the
output pipe remains available. Callable integrations can pass `should_cancel`
to `run_download_workflow`. Embedding applications retain ownership of product
admission, task identity, cancellation state, and final data persistence.

### Read Output with pandas

```python
import pandas as pd

df = pd.read_parquet("output/EURUSD_M1.parquet")
print(df.head())
#              timestamp     open     high      low    close  volume
# 0 2023-01-02 17:00:00  1.07045  1.07048  1.07045  1.07048     0.0
# 1 2023-01-02 17:01:00  1.07045  1.07050  1.07044  1.07050     0.0
```

---

## Data Format

### Source

- **Provider**: [histdata.com](https://www.histdata.com/) (free registration, no API key)
- **Format**: Generic ASCII CSV, semicolon-delimited
- **Layout**: `DateTime;OPEN;HIGH;LOW;CLOSE;Volume`
- **Timestamps**: EST (Eastern Standard Time, no DST adjustment)
- **Timestamp format**: `YYYYMMDD HHMMSS`
- **Past years**: One ZIP per year
- **Current year**: One ZIP per month

### Output

- **Format**: Apache Parquet
- **Compression**: zstd
- **Schema**:

| Column | Type | Description |
|--------|------|-------------|
| `timestamp` | `timestamp[ms]` | Bar open time (EST) |
| `open` | `float64` | Open price |
| `high` | `float64` | High price |
| `low` | `float64` | Low price |
| `close` | `float64` | Close price |
| `volume` | `float64` | Tick volume |

---

## Supported Pairs

### Forex (23 pairs)

| Majors | Crosses | JPY Crosses |
|--------|---------|-------------|
| EURUSD | EURAUD | AUDJPY |
| GBPUSD | EURCAD | CADJPY |
| USDJPY | EURCHF | CHFJPY |
| USDCHF | EURGBP | EURJPY |
| USDCAD | EURNZD | GBPJPY |
| AUDUSD | GBPAUD | NZDJPY |
| NZDUSD | GBPCAD | |
| | GBPCHF | |
| | GBPNZD | |
| | AUDNZD | |

### Commodities (2 pairs)

| Pair | Description |
|------|-------------|
| BCOUSD | Brent Crude Oil |
| WTIUSD | WTI Crude Oil |

### Indices (9 pairs)

| Pair | Description |
|------|-------------|
| AUXAUD | ASX 200 |
| FRXEUR | CAC 40 |
| GRXEUR | DAX 30 |
| HKXHKD | Hang Seng |
| JPXJPY | Nikkei 225 |
| NSXUSD | NASDAQ 100 |
| SPXUSD | S&P 500 |
| UDXUSD | US Dollar Index |
| UKXGBP | FTSE 100 |

---

## Project Structure

```
histdata/
├── histdata_supplementary/
│   ├── __init__.py
│   ├── cli.py            # CLI entry point
│   ├── converter.py      # OHLCVRow -> PyArrow Table -> Parquet (zstd)
│   ├── downloader.py     # GET token + POST download ZIP (2s throttle)
│   ├── pairs.py          # 66 currency pair constants
│   └── parser.py         # Unzip -> parse ASCII CSV -> OHLCVRow
├── pyproject.toml
├── LICENSE
├── README.md
├── CONTRIBUTING.md
├── CODE_OF_CONDUCT.md
├── SECURITY.md
└── SUPPORT.md
```

---

## Pipeline

```
histdata.com  ──(GET page)──>  Extract Token
                                    │
                              (POST download)
                                    │
                                    v
                                  ZIP file
                                    │
                              (unzip + parse CSV)
                                    │
                                    v
                              list[OHLCVRow]
                                    │
                              (PyArrow conversion)
                                    │
                                    v
                            Parquet (zstd compressed)
```

---

## FAQ

### Do I need an API key?

No. histdata.com provides free data without registration or API keys.

### How long does a full download take?

Approximately 2 seconds per ZIP file (polite throttle). Downloading all 66 pairs for 5 years takes roughly 10-15 minutes.

### Can I use this data with StratCraft?

Yes. The Parquet output follows the standard OHLCV schema and can be loaded directly into [StratCraft](https://github.com/StratCraftsAI/StratCraft) as a data source.

### What timezone are the timestamps in?

All timestamps are in EST (Eastern Standard Time, UTC-5). histdata.com does not apply DST adjustment.

### Does it support tick data?

Pass `--timeframe tick` to download tick-level data instead of 1-minute bars. Tick data parsing uses the same pipeline.

---

## Documentation

- [CONTRIBUTING.md](CONTRIBUTING.md) for contribution guidelines
- [SECURITY.md](SECURITY.md) for vulnerability disclosure
- [SUPPORT.md](SUPPORT.md) for bug reports and questions
- [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) for community standards

---

## Community

- Support: [SUPPORT.md](SUPPORT.md)
- Contributing: [CONTRIBUTING.md](CONTRIBUTING.md)
- Security: [SECURITY.md](SECURITY.md)
- Code of Conduct: [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md)

---

## Contact

For questions or collaboration: nonagonal.portal@gmail.com

---

## Contributing

This project is maintained by **StratCraftsAI**.

- **Issues & Discussions**: Welcome for bug reports, data quality questions, and feature ideas
- **Pull Requests**: Bug fixes welcome (see [CONTRIBUTING.md](CONTRIBUTING.md))
- Feature PRs require prior discussion in Issues

---

## License

MIT License - See [LICENSE](LICENSE) file.

---

<p align="center">
  <sub>Built for quantitative researchers who need clean Forex data without the hassle</sub>
</p>
