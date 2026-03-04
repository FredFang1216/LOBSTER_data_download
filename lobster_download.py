#!/usr/bin/env python3
"""
LOBSTER Data Downloader (requests-based, no Selenium needed)

Workflow:
  1. Login at https://data.lobsterdata.com/login.php
  2. Submit data requests:
     - "request" → single-ticker via addtask.php
     - "bulk"    → multi-ticker via requestBulkData.php (supports interval/snapshots)
  3. Poll processing status via mydata_contents.php
  4. Download finished .7z files from archive / mydata

Usage examples:

  # Request new data (single-ticker mode):
  python lobster_download.py request --tickers AAPL MSFT \
      --start-date 2024-01-02 --end-date 2024-01-05 --level 10 \
      --out-dir ./lobster_data

  # Bulk request with minute-level snapshots (interval=60):
  python lobster_download.py bulk --tickers AAPL MSFT GOOGL \
      --start-date 2024-01-02 --end-date 2024-01-31 \
      --level 10 --interval 60 --out-dir ./lobster_data

  # Bulk request from a file of tickers:
  python lobster_download.py bulk --tickers-file tickers.txt \
      --start-date 2024-01-02 --end-date 2024-01-31 \
      --level 10 --interval 60 --out-dir ./lobster_data

  # List what's in the archive:
  python lobster_download.py list

  # Download everything from archive:
  python lobster_download.py download --out-dir ./lobster_data

  # Download only specific tickers from archive:
  python lobster_download.py download --tickers AAPL --out-dir ./lobster_data

  # Check processing status:
  python lobster_download.py status
"""

import argparse
import io
import os
import re
import sys
import time
from dataclasses import dataclass
from typing import List, Optional

import requests

# ── URLs ──────────────────────────────────────────────────────────────────────
BASE = "https://data.lobsterdata.com"
LOGIN_PAGE = f"{BASE}/SignIn.php"
LOGIN_POST = f"{BASE}/login.php"
REQUEST_PAGE = f"{BASE}/requestdata.php"
ADD_TASK = f"{BASE}/addtask.php"
BULK_REQUEST = f"{BASE}/requestBulkData.php"
MYDATA_PAGE = f"{BASE}/mydata.php"
MYDATA_CONTENTS = f"{BASE}/mydata_contents.php"
ARCHIVE_PAGE = f"{BASE}/data_archive.php"

POLL_INTERVAL = 15          # seconds between status checks
POLL_TIMEOUT = 7200         # max seconds to wait for processing (2 hours)
CHUNK_SIZE = 1024 * 1024    # 1 MiB download chunks


# ── Data classes ──────────────────────────────────────────────────────────────

@dataclass
class ArchiveItem:
    ticker: str
    name: str
    start_date: str
    end_date: str
    level: str
    size_mb: str
    download_url: str
    item_id: str

    @property
    def filename(self) -> str:
        url_path = self.download_url.split("file=")[-1].split("&")[0]
        return os.path.basename(url_path)


@dataclass
class ProcessingJob:
    ticker: str
    name: str
    start_date: str
    end_date: str
    level: str
    progress: str
    cancel_url: str


# ── Session management ────────────────────────────────────────────────────────

def create_session() -> requests.Session:
    s = requests.Session()
    s.headers.update({
        "User-Agent": (
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
        ),
    })
    return s


def login(session: requests.Session, email: str, password: str) -> str:
    """Login and return the user_id extracted from the session."""
    session.get(LOGIN_PAGE, timeout=30)
    r = session.post(LOGIN_POST, data={
        "login": email,
        "pwd": password,
        "sign in": "sign in",
    }, allow_redirects=True, timeout=30)

    if "SignIn" in r.url:
        raise RuntimeError("Login failed — still on sign-in page. Check credentials.")

    user_id_match = re.search(r'mydata_contents\.php\?user_id=(\d+)', r.text)
    if not user_id_match:
        r2 = session.get(MYDATA_PAGE, timeout=30)
        user_id_match = re.search(r'mydata_contents\.php\?user_id=(\d+)', r2.text)

    user_id = user_id_match.group(1) if user_id_match else "unknown"
    print(f"[login] Logged in as {email} (user_id={user_id})")
    return user_id


# ── Request data ──────────────────────────────────────────────────────────────

def submit_request(
    session: requests.Session,
    ticker: str,
    start_date: str,
    end_date: str,
    level: int = 10,
    preopen: int = 0,
) -> bool:
    """Submit a single data request. Returns True on success."""
    payload = {
        "stock1": ticker,
        "startdate1": start_date,
        "enddate1": end_date,
        "level1": str(level),
        "preopen1": str(preopen),
    }
    r = session.post(ADD_TASK, data=payload, allow_redirects=True, timeout=30)
    if r.status_code < 400:
        print(f"[request] Submitted: {ticker} {start_date}→{end_date} level={level}")
        return True
    print(f"[request] FAILED ({r.status_code}): {ticker} {start_date}→{end_date}")
    return False


def submit_bulk_request(
    session: requests.Session,
    tickers: List[str],
    start_date: str,
    end_date: str,
    level: int = 10,
    interval: int = 60,
    tickers_file: Optional[str] = None,
    project_tag: str = "",
) -> bool:
    """
    Submit a bulk data request via requestBulkData.php.
    Uploads a ticker list (one per line) as a file, with date range, level, and
    snapshot interval.  interval=60 → minute-level snapshots; interval=0 → no snapshots.
    """
    if tickers_file and os.path.isfile(tickers_file):
        with open(tickers_file, "rb") as f:
            file_content = f.read()
        fname = os.path.basename(tickers_file)
    else:
        file_content = "\n".join(t.strip().upper() for t in tickers).encode("utf-8")
        fname = "tickers.csv"

    r = session.post(
        BULK_REQUEST,
        data={
            "startDate": start_date,
            "endDate": end_date,
            "level": str(level),
            "interval": str(interval),
            "projectTag": project_tag,
        },
        files={
            "symbolList": (fname, io.BytesIO(file_content), "text/csv"),
        },
        allow_redirects=True,
        timeout=30,
    )

    if r.status_code < 400:
        tickers_str = ", ".join(tickers) if len(tickers) <= 10 else f"{len(tickers)} tickers"
        print(f"[bulk] Submitted: {tickers_str} {start_date}→{end_date} level={level} interval={interval}s")
        return True
    print(f"[bulk] FAILED ({r.status_code})")
    return False


# ── Polling / status ──────────────────────────────────────────────────────────

def _strip_tags(s: str) -> str:
    return re.sub(r'<[^>]+>', '', s).strip()


def get_processing_jobs(session: requests.Session, user_id: str) -> List[ProcessingJob]:
    """Return list of currently processing jobs."""
    r = session.get(f"{MYDATA_CONTENTS}?user_id={user_id}", timeout=30)
    jobs: List[ProcessingJob] = []

    proc_match = re.search(
        r'<h3>processing\.</h3>\s*<table[^>]*>(.*?)</table>',
        r.text, re.DOTALL | re.IGNORECASE,
    )
    if not proc_match:
        return jobs

    rows = re.findall(r'<tr>(.*?)</tr>', proc_match.group(1), re.DOTALL | re.IGNORECASE)
    for row in rows:
        tds = re.findall(r'<td[^>]*>(.*?)</td>', row, re.DOTALL | re.IGNORECASE)
        if len(tds) >= 6:
            cancel_match = re.search(r"href='([^']+)'", tds[6] if len(tds) > 6 else "")
            jobs.append(ProcessingJob(
                ticker=_strip_tags(tds[0]),
                name=_strip_tags(tds[1]),
                start_date=_strip_tags(tds[2]),
                end_date=_strip_tags(tds[3]),
                level=_strip_tags(tds[4]),
                progress=_strip_tags(tds[5]),
                cancel_url=cancel_match.group(1) if cancel_match else "",
            ))
    return jobs


def get_finished_downloads(session: requests.Session, user_id: str) -> List[ArchiveItem]:
    """Return list of finished (downloadable) items from mydata_contents."""
    r = session.get(f"{MYDATA_CONTENTS}?user_id={user_id}", timeout=30)
    return _parse_download_links(r.text)


def _parse_download_links(page_html: str) -> List[ArchiveItem]:
    """Parse download links from HTML (works for both mydata_contents and archive)."""
    items: List[ArchiveItem] = []
    rows = re.findall(r'<tr>(.*?)</tr>', page_html, re.DOTALL | re.IGNORECASE)
    for row in rows:
        links = re.findall(r"href='([^']*download\.php[^']*)'", row)
        if not links:
            continue
        url = links[0]
        tds = re.findall(r'<td[^>]*>(.*?)</td>', row, re.DOTALL | re.IGNORECASE)
        if len(tds) < 5:
            continue

        id_match = re.search(r'id=(\d+)', url)
        items.append(ArchiveItem(
            ticker=_strip_tags(tds[0]),
            name=_strip_tags(tds[1]),
            start_date=_strip_tags(tds[2]),
            end_date=_strip_tags(tds[3]),
            level=_strip_tags(tds[4]),
            size_mb=_strip_tags(tds[5]) if len(tds) > 5 else "",
            download_url=url,
            item_id=id_match.group(1) if id_match else "",
        ))
    return items


def wait_for_processing(
    session: requests.Session,
    user_id: str,
    timeout: int = POLL_TIMEOUT,
    poll_interval: int = POLL_INTERVAL,
) -> bool:
    """Block until all processing jobs are done. Returns True if all completed."""
    start = time.time()
    while time.time() - start < timeout:
        jobs = get_processing_jobs(session, user_id)
        if not jobs:
            print("[poll] All processing jobs completed.")
            return True
        for j in jobs:
            print(f"[poll] {j.ticker} {j.start_date}→{j.end_date}: {j.progress}")
        print(f"[poll] Waiting {poll_interval}s ...")
        time.sleep(poll_interval)

    print("[poll] WARNING: Timed out waiting for processing to complete.")
    return False


# ── Archive listing ───────────────────────────────────────────────────────────

def get_archive_items(session: requests.Session) -> List[ArchiveItem]:
    """Get all items from the archive page."""
    r = session.get(ARCHIVE_PAGE, timeout=30)
    return _parse_download_links(r.text)


# ── Download ──────────────────────────────────────────────────────────────────

def download_file(
    session: requests.Session,
    item: ArchiveItem,
    out_dir: str,
) -> Optional[str]:
    """Download a single .7z file. Returns the saved path or None on failure."""
    filename = item.filename
    if not filename or filename == "download.php":
        filename = f"{item.ticker}_{item.start_date}_{item.end_date}_{item.level}.7z"
    if filename == "no_trading_in_period.html":
        print(f"[download] SKIP (no trading): {item.ticker} {item.start_date}→{item.end_date}")
        return None
    out_path = os.path.join(out_dir, filename)

    if os.path.exists(out_path) and os.path.getsize(out_path) > 100:
        print(f"[download] SKIP (exists): {filename}")
        return out_path

    url = item.download_url
    if not url.startswith("http"):
        url = BASE + "/" + url.lstrip("/")

    temp_path = out_path + ".part"
    try:
        with session.get(url, stream=True, timeout=(30, 600)) as r:
            r.raise_for_status()
            ct = r.headers.get("Content-Type", "")
            first_chunk = None
            downloaded = 0
            with open(temp_path, "wb") as f:
                for chunk in r.iter_content(chunk_size=CHUNK_SIZE):
                    if chunk:
                        if first_chunk is None:
                            first_chunk = chunk
                        f.write(chunk)
                        downloaded += len(chunk)

            # Validate: reject tiny responses or non-7z content
            if downloaded < 100 and first_chunk:
                text = first_chunk.decode("utf-8", errors="ignore")
                if "not found" in text.lower() or "error" in text.lower():
                    print(f"[download] SKIP (server: {text.strip()}): {filename}")
                    os.remove(temp_path)
                    return None

            if first_chunk and not first_chunk[:2] == b"7z" and "octet" not in ct:
                print(f"[download] SKIP (not a 7z file): {filename}")
                os.remove(temp_path)
                return None

            mb = downloaded / (1024 * 1024)
            print(f"[download] OK: {filename} ({mb:.1f} MB)")

        os.replace(temp_path, out_path)
        return out_path
    except Exception as e:
        print(f"[download] ERROR: {filename}: {e}")
        if os.path.exists(temp_path):
            os.remove(temp_path)
        return None


def download_items(
    session: requests.Session,
    items: List[ArchiveItem],
    out_dir: str,
    ticker_filter: Optional[List[str]] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
) -> int:
    """Download multiple items. Returns count of successfully downloaded files."""
    os.makedirs(out_dir, exist_ok=True)
    if ticker_filter:
        upper = {t.upper() for t in ticker_filter}
        items = [it for it in items if it.ticker.upper() in upper]
    if start_date:
        items = [it for it in items if it.start_date >= start_date]
    if end_date:
        items = [it for it in items if it.end_date <= end_date]

    if not items:
        print("[download] No items match the filter.")
        return 0

    print(f"[download] {len(items)} file(s) to download → {os.path.abspath(out_dir)}")
    ok = 0
    for i, item in enumerate(items, 1):
        print(f"[download] ({i}/{len(items)}) {item.ticker} {item.start_date}→{item.end_date}")
        if download_file(session, item, out_dir):
            ok += 1
    return ok


# ── CLI ───────────────────────────────────────────────────────────────────────

def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="LOBSTER Data Downloader",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("--email", default=os.environ.get("LOBSTER_EMAIL"),
                   help="LOBSTER account email (or set LOBSTER_EMAIL env var)")
    p.add_argument("--password", default=os.environ.get("LOBSTER_PASSWORD"),
                   help="LOBSTER account password (or set LOBSTER_PASSWORD env var)")

    sub = p.add_subparsers(dest="command", required=True)

    # ── list ──
    sub.add_parser("list", help="List archive items")

    # ── download ──
    dl = sub.add_parser("download", help="Download files from archive")
    dl.add_argument("--tickers", nargs="*", help="Filter by ticker(s)")
    dl.add_argument("--start-date", help="Only download items with start_date >= this (YYYY-MM-DD)")
    dl.add_argument("--end-date", help="Only download items with end_date <= this (YYYY-MM-DD)")
    dl.add_argument("--out-dir", default="./lobster_data")

    # ── request ──
    rq = sub.add_parser("request", help="Submit data request, wait, then download")
    rq.add_argument("--tickers", nargs="+", required=True, help="Ticker(s) to request")
    rq.add_argument("--start-date", required=True, help="YYYY-MM-DD")
    rq.add_argument("--end-date", required=True, help="YYYY-MM-DD")
    rq.add_argument("--level", type=int, default=10)
    rq.add_argument("--preopen", type=int, default=0, choices=[0, 1])
    rq.add_argument("--out-dir", default="./lobster_data")
    rq.add_argument("--no-wait", action="store_true", help="Submit but don't wait/download")
    rq.add_argument("--no-download", action="store_true", help="Wait but don't download")

    # ── bulk ──
    bk = sub.add_parser("bulk", help="Bulk request with minute-level snapshots, wait, then download")
    bk.add_argument("--tickers", nargs="+", help="Ticker(s) to request")
    bk.add_argument("--tickers-file", help="Text/CSV file with one ticker per line (alternative to --tickers)")
    bk.add_argument("--start-date", required=True, help="YYYY-MM-DD")
    bk.add_argument("--end-date", required=True, help="YYYY-MM-DD")
    bk.add_argument("--level", type=int, default=10, help="Order book level 1-10 (default: 10)")
    bk.add_argument("--interval", type=int, default=60, help="Snapshot interval in seconds (default: 60 = minute-level)")
    bk.add_argument("--project-tag", default="", help="Optional project tag")
    bk.add_argument("--out-dir", default="./lobster_data")
    bk.add_argument("--no-wait", action="store_true", help="Submit but don't wait/download")
    bk.add_argument("--no-download", action="store_true", help="Wait but don't download")

    # ── status ──
    sub.add_parser("status", help="Show processing status")

    return p


def cmd_list(session: requests.Session):
    items = get_archive_items(session)
    if not items:
        print("Archive is empty.")
        return

    print(f"{'Ticker':<8} {'Start':>12} {'End':>12} {'Lvl':>4} {'MB':>8}  {'Filename'}")
    print("-" * 72)
    for it in items:
        print(f"{it.ticker:<8} {it.start_date:>12} {it.end_date:>12} {it.level:>4} {it.size_mb:>8}  {it.filename}")
    print(f"\nTotal: {len(items)} item(s)")


def cmd_download(session: requests.Session, args):
    items = get_archive_items(session)
    n = download_items(session, items, args.out_dir, ticker_filter=args.tickers,
                        start_date=args.start_date, end_date=args.end_date)
    print(f"\nDone. {n} file(s) downloaded to {os.path.abspath(args.out_dir)}")


def cmd_request(session: requests.Session, user_id: str, args):
    for ticker in args.tickers:
        submit_request(session, ticker, args.start_date, args.end_date,
                        level=args.level, preopen=args.preopen)
        time.sleep(1)

    if args.no_wait:
        print("[request] Submitted. Use 'status' to check progress.")
        return

    print("[request] Waiting for processing to complete ...")
    wait_for_processing(session, user_id)

    if args.no_download:
        print("[request] Processing done. Use 'download' to fetch files.")
        return

    items = get_archive_items(session)
    tickers_upper = {t.upper() for t in args.tickers}
    matched = [it for it in items
                if it.ticker.upper() in tickers_upper
                and it.start_date == args.start_date
                and it.end_date == args.end_date]
    n = download_items(session, matched, args.out_dir)
    print(f"\nDone. {n} file(s) downloaded to {os.path.abspath(args.out_dir)}")


def cmd_bulk(session: requests.Session, user_id: str, args):
    tickers = args.tickers or []
    if args.tickers_file:
        with open(args.tickers_file) as f:
            tickers = [line.strip() for line in f if line.strip()]
    if not tickers:
        print("ERROR: provide --tickers or --tickers-file")
        sys.exit(1)

    submit_bulk_request(
        session, tickers, args.start_date, args.end_date,
        level=args.level, interval=args.interval,
        tickers_file=args.tickers_file, project_tag=args.project_tag,
    )

    if args.no_wait:
        print("[bulk] Submitted. Use 'status' to check progress.")
        return

    print("[bulk] Waiting for processing to complete ...")
    wait_for_processing(session, user_id)

    if args.no_download:
        print("[bulk] Processing done. Use 'download' to fetch files.")
        return

    items = get_finished_downloads(session, user_id)
    tickers_upper = {t.upper() for t in tickers}
    matched = [it for it in items if it.ticker.upper() in tickers_upper]
    if not matched:
        items = get_archive_items(session)
        matched = [it for it in items
                    if it.ticker.upper() in tickers_upper
                    and it.start_date == args.start_date
                    and it.end_date == args.end_date]
    n = download_items(session, matched, args.out_dir)
    print(f"\nDone. {n} file(s) downloaded to {os.path.abspath(args.out_dir)}")


def cmd_status(session: requests.Session, user_id: str):
    jobs = get_processing_jobs(session, user_id)
    if not jobs:
        print("No jobs currently processing.")
    else:
        print(f"{'Ticker':<8} {'Start':>12} {'End':>12} {'Lvl':>4}  {'Progress'}")
        print("-" * 56)
        for j in jobs:
            print(f"{j.ticker:<8} {j.start_date:>12} {j.end_date:>12} {j.level:>4}  {j.progress}")

    finished = get_finished_downloads(session, user_id)
    if finished:
        print(f"\n{len(finished)} finished item(s) ready to download.")


def main():
    # Unbuffered stdout so progress shows in non-TTY (e.g. backgrounded shell)
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(line_buffering=True)

    parser = build_parser()
    args = parser.parse_args()

    if not args.email or not args.password:
        parser.error(
            "LOBSTER credentials required. Provide --email and --password, "
            "or set LOBSTER_EMAIL and LOBSTER_PASSWORD environment variables."
        )

    session = create_session()
    user_id = login(session, args.email, args.password)

    if args.command == "list":
        cmd_list(session)
    elif args.command == "download":
        cmd_download(session, args)
    elif args.command == "request":
        cmd_request(session, user_id, args)
    elif args.command == "bulk":
        cmd_bulk(session, user_id, args)
    elif args.command == "status":
        cmd_status(session, user_id)


if __name__ == "__main__":
    main()
