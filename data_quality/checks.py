"""
checks.py
---------
Lightweight data quality framework. Each check returns a CheckResult and
the script exits with code 1 if any required check fails.

Usage:
    python data_quality/checks.py --layer silver --path data/silver
    python data_quality/checks.py --layer gold   --path data/gold
"""

from __future__ import annotations

import argparse
import logging
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Iterable

import pandas as pd

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
)
log = logging.getLogger("data_quality")


# ---------------------------------------------------------------------------
# Tiny check framework
# ---------------------------------------------------------------------------
@dataclass
class CheckResult:
    name: str
    passed: bool
    message: str
    severity: str = "error"  # 'error' or 'warning'


def expect_row_count_above(df: pd.DataFrame, threshold: int, name: str) -> CheckResult:
    n = len(df)
    return CheckResult(
        name=name,
        passed=n > threshold,
        message=f"row count is {n:,}, threshold {threshold:,}",
    )


def expect_no_nulls(df: pd.DataFrame, column: str) -> CheckResult:
    n_null = df[column].isna().sum()
    return CheckResult(
        name=f"no_nulls.{column}",
        passed=n_null == 0,
        message=f"{n_null:,} nulls in {column}",
    )


def expect_column_in_range(
    df: pd.DataFrame, column: str, min_val: float, max_val: float
) -> CheckResult:
    out = df[(df[column] < min_val) | (df[column] > max_val)]
    return CheckResult(
        name=f"range.{column}",
        passed=len(out) == 0,
        message=f"{len(out):,} rows outside [{min_val}, {max_val}] for {column}",
    )


def expect_column_positive(df: pd.DataFrame, column: str) -> CheckResult:
    out = df[df[column] <= 0]
    return CheckResult(
        name=f"positive.{column}",
        passed=len(out) == 0,
        message=f"{len(out):,} non-positive values in {column}",
    )


def expect_no_duplicates(df: pd.DataFrame, columns: list[str]) -> CheckResult:
    dups = df.duplicated(subset=columns).sum()
    return CheckResult(
        name=f"no_duplicates.{'+'.join(columns)}",
        passed=dups == 0,
        message=f"{dups:,} duplicate rows on {columns}",
    )


# ---------------------------------------------------------------------------
# Check suites
# ---------------------------------------------------------------------------
def silver_checks(df: pd.DataFrame) -> Iterable[CheckResult]:
    yield expect_row_count_above(df, threshold=100_000, name="silver_min_volume")
    yield expect_no_nulls(df, "pickup_datetime")
    yield expect_no_nulls(df, "dropoff_datetime")
    yield expect_column_positive(df, "fare_amount")
    yield expect_column_positive(df, "trip_distance")
    yield expect_column_in_range(df, "passenger_count", 1, 8)
    yield expect_no_duplicates(
        df, ["vendor_id", "pickup_datetime", "dropoff_datetime", "fare_amount"]
    )


def gold_checks(gold_dir: Path) -> Iterable[CheckResult]:
    daily = pd.read_parquet(gold_dir / "daily_revenue")
    peaks = pd.read_parquet(gold_dir / "peak_hours")
    vendors = pd.read_parquet(gold_dir / "vendor_performance")
    payments = pd.read_parquet(gold_dir / "payment_analysis")

    yield expect_row_count_above(daily, 0, "daily_revenue_non_empty")
    yield expect_column_positive(daily, "total_revenue")
    yield CheckResult(
        name="peak_hours_24_buckets",
        passed=peaks["hour"].nunique() == 24,
        message=f"peak_hours has {peaks['hour'].nunique()} distinct hours",
    )
    yield expect_row_count_above(vendors, 0, "vendor_performance_non_empty")
    yield expect_row_count_above(payments, 0, "payment_analysis_non_empty")


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------
def run_checks(checks: Iterable[CheckResult]) -> int:
    failed = 0
    for r in checks:
        symbol = "PASS" if r.passed else "FAIL"
        log_fn = log.info if r.passed else log.error
        log_fn("[%s] %-40s  %s", symbol, r.name, r.message)
        if not r.passed and r.severity == "error":
            failed += 1
    log.info("summary: %d failed", failed)
    return failed


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--layer", choices=["silver", "gold"], required=True)
    parser.add_argument("--path", required=False)
    args = parser.parse_args()

    if args.layer == "silver":
        path = Path(args.path or "data/silver")
        log.info("loading silver from %s", path)
        df = pd.read_parquet(path)
        failed = run_checks(silver_checks(df))
    else:
        path = Path(args.path or "data/gold")
        log.info("loading gold from %s", path)
        failed = run_checks(gold_checks(path))

    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
