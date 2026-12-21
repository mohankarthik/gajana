"""CLI entry point for the monthly Amazon.in reclassifier plugin."""

from __future__ import annotations

import argparse
import datetime
import logging
import os
import sys
from typing import Any

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger("amazon_reclassifier")

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__))))

from plugins.amazon_reclassifier.classifier import (  # noqa: E402
    DEFAULT_CACHE_PATH,
    AmazonItemClassifier,
)
from plugins.amazon_reclassifier.reclassifier import (  # noqa: E402
    AmazonReclassifier,
    ReclassReport,
)


def _previous_month(today: datetime.date | None = None) -> str:
    ref = today or datetime.date.today()
    first = ref.replace(day=1)
    prev = first - datetime.timedelta(days=1)
    return prev.strftime("%Y-%m")


def _print_report(report: ReclassReport) -> None:
    print(f"\n=== Amazon Reclassifier Report ({report.month}) ===")
    if report.skipped_before_min_month:
        print("Status: skipped (before min-month).")
        return
    if report.already_posted:
        print("Status: already posted (strict no-op).")
        return
    print(f"Active Gmail items: {report.item_count}")
    if report.gmail_totals:
        print("\nGmail totals by category:")
        for cat, amt in sorted(report.gmail_totals.items()):
            print(f"  {cat:<24} ₹{amt:>10,.2f}")
    if report.matched_cc_orders:
        print("\nExcluded CC-matched orders:")
        for oid, cat, amt in report.matched_cc_orders:
            print(f"  {oid} -> {cat} (₹{amt:,.2f})")
    if report.cc_already_booked:
        print("\nUnmatched CC already booked outside Household:")
        for cat, amt in sorted(report.cc_already_booked.items()):
            print(f"  {cat:<24} ₹{amt:>10,.2f}")
    if report.journal_rows:
        label = "Proposed" if report.dry_run else "Posted"
        print(f"\n{label} zero-sum Cash Transactions rows:")
        for row in report.journal_rows:
            print(
                f"  {row[0]} | {row[4]:<20} | DR={row[2]:>10} | CR={row[3]:>10} | {row[5]}"
            )
    else:
        print("\nNo residual reclassification needed.")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Post idempotent monthly zero-sum Amazon.in reclass journal to Cash Transactions."
    )
    parser.add_argument(
        "--month",
        type=str,
        default=None,
        help="Target completed month YYYY-MM (default: previous calendar month).",
    )
    parser.add_argument(
        "--min-month",
        type=str,
        default=None,
        help="Earliest YYYY-MM month allowed to run; earlier months exit as a no-op.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Compute and print proposed breakdown/journal without writing.",
    )
    parser.add_argument(
        "--csv-db-path",
        type=str,
        default=None,
        help="Use local CSVDataSource root instead of Google Sheets.",
    )
    parser.add_argument(
        "--gmail-fixture",
        type=str,
        default=None,
        help="Path to JSON fixture of Gmail messages (offline mode).",
    )
    parser.add_argument(
        "--no-llm",
        action="store_true",
        help="Disable host LLM gateway fallback for ambiguous items.",
    )
    parser.add_argument(
        "--cache-path",
        type=str,
        default=DEFAULT_CACHE_PATH,
        help="Path to persistent item classification cache JSON.",
    )
    args = parser.parse_args()

    ym = args.month or _previous_month()
    ds: Any
    if args.csv_db_path:
        from src.csv_data_source import CSVDataSource

        ds = CSVDataSource(args.csv_db_path)
    else:
        from src.google_data_source import GoogleDataSource

        ds = GoogleDataSource()

    classifier = AmazonItemClassifier(
        cache_path=args.cache_path,
        enable_llm=not args.no_llm,
    )
    reclassifier = AmazonReclassifier(
        ds,
        classifier=classifier,
        fixture_path=args.gmail_fixture,
    )
    report = reclassifier.run(ym, dry_run=args.dry_run, min_month=args.min_month)
    _print_report(report)


if __name__ == "__main__":
    main()
