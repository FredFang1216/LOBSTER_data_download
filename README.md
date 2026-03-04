# LOBSTER Download Tools

CLI tools for downloading [LOBSTER](https://lobsterdata.com/) limit order book data and fetching S&P 500 constituent lists from [WRDS](https://wrds-www.wharton.upenn.edu/).

## Prerequisites

- Python 3.12+
- A [LOBSTER](https://lobsterdata.com/) account (for `lobster_download.py` and `batch_download.sh`)
- A [WRDS](https://wrds-www.wharton.upenn.edu/) account (for `get_sp500.py`)

## Installation

```bash
# Install base dependencies (LOBSTER downloader)
uv sync

# Include WRDS support (for get_sp500.py)
uv sync --extra wrds
```

## Configuration

Set your LOBSTER credentials via environment variables (or pass `--email` / `--password` flags):

```bash
export LOBSTER_EMAIL="your@email.com"
export LOBSTER_PASSWORD="your_password"
```

For WRDS, credentials are prompted on first run and cached in `~/.pgpass`.

## Usage

### `lobster_download.py` — Download LOBSTER data

```bash
# Request single-ticker data, wait for processing, then download:
python lobster_download.py request --tickers AAPL MSFT \
    --start-date 2024-01-02 --end-date 2024-01-05 --level 10

# Bulk request with minute-level snapshots:
python lobster_download.py bulk --tickers AAPL MSFT GOOGL \
    --start-date 2024-01-02 --end-date 2024-01-31 \
    --level 10 --interval 60

# Bulk request from a ticker file:
python lobster_download.py bulk --tickers-file tickers.txt \
    --start-date 2024-01-02 --end-date 2024-01-31 \
    --level 10 --interval 60

# List archive contents:
python lobster_download.py list

# Download everything from archive:
python lobster_download.py download --out-dir ./lobster_data

# Download specific tickers:
python lobster_download.py download --tickers AAPL --out-dir ./lobster_data

# Check processing status:
python lobster_download.py status
```

### `batch_download.sh` — Batch download pipeline

Submits bulk requests for all tickers in a file, polls until processing completes, then downloads with parallel workers.

```bash
# Use defaults (reads sp500_tickers.csv):
bash batch_download.sh

# Custom date range:
bash batch_download.sh 2024-01-02 2024-12-31

# Custom date range and output directory:
bash batch_download.sh 2024-01-02 2024-12-31 /path/to/output
```

Environment overrides: `TICKERS_FILE`, `START_DATE`, `END_DATE`, `OUT_DIR`, `LEVEL`, `INTERVAL`, `SUBMIT_BATCH`, `WORKERS`, `POLL_SEC`, `POLL_TIMEOUT`. See the script header for details.

### `get_sp500.py` — Fetch S&P 500 constituents from WRDS

Retrieves daily S&P 500 constituent lists from CRSP via WRDS with point-in-time ticker matching.

```bash
# Install with WRDS support
uv sync --extra wrds

# Edit START_DATE / END_DATE in the script, then run:
python get_sp500.py
```

Outputs `sp500_daily_constituents.csv` with columns: `date`, `permno`, `ticker`, `comnam`, `latest_ticker`, `latest_comnam`.

## File Structure

```
lobster_download.py    # LOBSTER data downloader (requests-based)
batch_download.sh      # Batch download pipeline with parallel workers
get_sp500.py           # S&P 500 constituent fetcher (WRDS/CRSP)
pyproject.toml         # Project metadata and dependencies
```

## License

MIT
