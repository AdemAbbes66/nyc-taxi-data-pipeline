"""
download_data.py
----------------
Downloads NYC TLC Yellow Taxi monthly Parquet files from the official
public bucket and stores them in /data/raw.

Usage:
    python scripts/download_data.py --months 2024-01 2024-02 2024-03
    python scripts/download_data.py --months 2024-01 --out data/raw
"""

import argparse
import logging
import sys
from pathlib import Path
from urllib.request import urlretrieve
from urllib.error import HTTPError, URLError

BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
FILENAME_TEMPLATE = "yellow_tripdata_{month}.parquet"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
)
log = logging.getLogger("download_data")


def _progress(block_num: int, block_size: int, total_size: int) -> None:
    downloaded = block_num * block_size
    if total_size > 0:
        pct = min(100, downloaded * 100 // total_size)
        sys.stdout.write(f"\r  downloaded {pct:3d}%   ")
        sys.stdout.flush()


def download_month(month: str, out_dir: Path) -> Path:
    """Download one monthly file. `month` must be 'YYYY-MM'."""
    filename = FILENAME_TEMPLATE.format(month=month)
    url = f"{BASE_URL}/{filename}"
    dest = out_dir / filename

    if dest.exists():
        log.info("skipping %s, already exists", filename)
        return dest

    log.info("downloading %s", url)
    try:
        urlretrieve(url, dest, reporthook=_progress)
        sys.stdout.write("\n")
    except (HTTPError, URLError) as exc:
        log.error("failed to download %s: %s", url, exc)
        if dest.exists():
            dest.unlink()
        raise

    size_mb = dest.stat().st_size / 1024 / 1024
    log.info("saved %s (%.1f MB)", dest, size_mb)
    return dest


def main() -> int:
    parser = argparse.ArgumentParser(description="Download NYC TLC Yellow Taxi data.")
    parser.add_argument(
        "--months",
        nargs="+",
        required=True,
        help="One or more months, format YYYY-MM (e.g. 2024-01 2024-02)",
    )
    parser.add_argument(
        "--out",
        default="data/raw",
        help="Output directory (default: data/raw)",
    )
    args = parser.parse_args()

    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)

    failures: list[str] = []
    for month in args.months:
        try:
            download_month(month, out_dir)
        except Exception:  # noqa: BLE001
            failures.append(month)

    if failures:
        log.error("failed months: %s", failures)
        return 1
    log.info("done. all months downloaded to %s", out_dir.resolve())
    return 0


if __name__ == "__main__":
    sys.exit(main())
