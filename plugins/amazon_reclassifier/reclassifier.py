"""Monthly zero-sum Amazon.in reclassification journal posted to Cash Transactions."""

from __future__ import annotations

import datetime
import logging
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any, Optional

from plugins.amazon_reclassifier.classifier import AmazonItemClassifier
from plugins.amazon_reclassifier.gmail_orders import (
    AmazonItem,
    build_gmail_service,
    collect_monthly_items,
    fetch_amazon_messages,
    load_emails_from_fixture,
    month_bounds,
)
from src.addon_tracker import is_reimbursable_addon_row
from src.constants import DEFAULT_CATEGORY
from src.transaction_processor import TransactionProcessor
from src.utils import is_card_bill_payment_or_cashback

logger = logging.getLogger(__name__)

MARKER_PREFIX = "auto:amazon-reclass"
SOURCE_CATEGORY = "Expense:Household"
ORDER_MATCH_AMOUNT_TOL = 15.0
ORDER_MATCH_DATE_DAYS = 5


@dataclass
class ReclassReport:
    """Summary of one monthly Amazon reclassification run."""

    month: str
    already_posted: bool = False
    dry_run: bool = False
    item_count: int = 0
    gmail_totals: dict[str, float] = field(default_factory=dict)
    matched_cc_orders: list[tuple[str, str, float]] = field(default_factory=list)
    cc_already_booked: dict[str, float] = field(default_factory=dict)
    net_moves: dict[str, float] = field(default_factory=dict)
    journal_rows: list[list[Any]] = field(default_factory=list)
    rows_written: int = 0


def _existing_month_marker(cash_rows: list[list[Any]], ym: str) -> bool:
    needle = f"{MARKER_PREFIX}:{ym}:"
    for row in cash_rows:
        if len(row) >= 6 and needle in str(row[5]):
            return True
    return False


def _is_amazon_cc_row(txn: dict[Any, Any]) -> bool:
    desc_low = str(txn.get("description") or "").lower()
    if "amazon" not in desc_low and "amzn" not in desc_low:
        return False
    if "amazon pay credit car" in desc_low:
        return False
    amt = float(txn.get("amount", 0.0) or 0.0)
    if amt > 0 and is_card_bill_payment_or_cashback(desc_low, amt):
        return False
    cat_low = str(txn.get("category") or "").strip().lower()
    if cat_low.startswith("transfer") or cat_low == "reversal":
        return False
    if is_reimbursable_addon_row(txn):
        return False
    return True


class AmazonReclassifier:
    """Appends an idempotent monthly zero-sum journal moving Amazon spend from Household."""

    def __init__(
        self,
        data_source: Any,
        classifier: Optional[AmazonItemClassifier] = None,
        gmail_service: Any = None,
        fixture_path: Optional[str] = None,
    ) -> None:
        self.ds = data_source
        self.classifier = (
            classifier if classifier is not None else AmazonItemClassifier()
        )
        self.gmail_service = gmail_service
        self.fixture_path = fixture_path

    def _load_messages(self, ym: str) -> list[dict[str, Any]]:
        if self.fixture_path:
            return load_emails_from_fixture(self.fixture_path)
        svc = self.gmail_service
        if svc is None:
            svc = build_gmail_service()
        if svc is None:
            raise RuntimeError("Gmail service unavailable for Amazon reclassifier.")
        return fetch_amazon_messages(svc, ym)

    def _exclude_already_booked_orders(
        self,
        items: list[AmazonItem],
        cc_window_txns: list[dict[Any, Any]],
        ym: str,
    ) -> tuple[list[AmazonItem], list[tuple[str, str, float]], dict[str, float]]:
        """Two-step double-count guard:
        1. Greedily match non-Household CC debits across the ±5d window to Gmail
           orders by total (±₹15, ±5d) so manually reclassified orders (including
           cross-month charges like Nov 30 -> Dec 2) are dropped.
        2. Net unmatched non-Household Amazon CC spend strictly within ``ym``.
        """
        non_hh_cc = [
            t
            for t in cc_window_txns
            if str(t.get("category") or "").strip()
            not in ("", DEFAULT_CATEGORY, SOURCE_CATEGORY)
        ]

        # Build order totals from active items.
        order_groups: dict[str, list[AmazonItem]] = defaultdict(list)
        for it in items:
            order_groups[it.order_id].append(it)
        order_meta: dict[str, tuple[Any, tuple[float, ...]]] = {}
        for oid, grp in order_groups.items():
            sum_lines = round(sum(i.line_total for i in grp), 2)
            printed_total = next(
                (i.order_total for i in grp if i.order_total is not None), None
            )
            cand_totals: tuple[float, ...] = (
                (sum_lines, printed_total)
                if printed_total is not None and printed_total != sum_lines
                else (sum_lines,)
            )
            order_meta[oid] = (grp[0].order_date, cand_totals)

        matched_orders: set[str] = set()
        matched_log: list[tuple[str, str, float]] = []
        unmatched_cc: list[dict[Any, Any]] = []

        for txn in non_hh_cc:
            amt = float(txn.get("amount", 0.0) or 0.0)
            cat = str(txn.get("category") or "").strip()
            if amt >= 0:
                unmatched_cc.append(txn)
                continue
            cc_mag = abs(amt)
            cc_date = txn["date"].date()
            best_oid: Optional[str] = None
            best_score: Optional[tuple[float, int]] = None
            for oid, (ord_date, cand_totals) in order_meta.items():
                if oid in matched_orders or oid == "unknown":
                    continue
                diff_amt = min(abs(cc_mag - t) for t in cand_totals)
                diff_days = abs((cc_date - ord_date).days)
                if (
                    diff_amt <= ORDER_MATCH_AMOUNT_TOL
                    and diff_days <= ORDER_MATCH_DATE_DAYS
                ):
                    score = (diff_amt, diff_days)
                    if best_score is None or score < best_score:
                        best_score = score
                        best_oid = oid
            if best_oid is not None:
                matched_orders.add(best_oid)
                matched_log.append((best_oid, cat, round(cc_mag, 2)))
            else:
                unmatched_cc.append(txn)

        remaining_items = [it for it in items if it.order_id not in matched_orders]

        cc_by_cat_raw: dict[str, float] = defaultdict(float)
        for txn in unmatched_cc:
            if txn["date"].strftime("%Y-%m") != ym:
                continue
            cat = str(txn.get("category") or "").strip()
            cc_by_cat_raw[cat] += -float(txn.get("amount", 0.0) or 0.0)
        cc_already_booked = {
            cat: round(val, 2) for cat, val in cc_by_cat_raw.items() if val > 0
        }
        return remaining_items, matched_log, cc_already_booked

    @staticmethod
    def _triage_split_amazon_by_cat(
        cash_rows: list[list[Any]], ym: str
    ) -> dict[str, float]:
        """Collect Amazon spend already split out of Household via Slice 3 /split."""
        totals: dict[str, float] = defaultdict(float)
        for row in cash_rows:
            if len(row) < 6:
                continue
            rem = str(row[5])
            if "auto:triage-split:" not in rem or rem.endswith(":offset"):
                continue
            if not str(row[0]).strip().startswith(ym):
                continue
            if "amazon" not in str(row[1]).lower():
                continue
            cat = str(row[4]).strip()
            if not cat or cat == SOURCE_CATEGORY:
                continue
            raw_dr = str(row[2]).strip().replace(",", "").replace("₹", "")
            if not raw_dr:
                continue
            try:
                dr = float(raw_dr)
            except ValueError:
                continue
            if dr > 0:
                totals[cat] += dr
        return {k: round(v, 2) for k, v in totals.items()}

    def run(self, ym: str, *, dry_run: bool = False) -> ReclassReport:
        """Compute (and unless dry_run, append) the monthly Amazon reclass journal."""
        first_day, last_day = month_bounds(ym)
        month_end_iso = last_day.isoformat()
        report = ReclassReport(month=ym, dry_run=dry_run)

        existing_cash = self.ds.get_cash_log_data()
        if _existing_month_marker(existing_cash, ym):
            logger.info(
                f"Amazon reclassifier: {ym} already posted to Cash Transactions; skipping."
            )
            report.already_posted = True
            return report

        messages = self._load_messages(ym)
        items = collect_monthly_items(messages, ym)
        report.item_count = len(items)
        if not items:
            logger.info(f"Amazon reclassifier: no active Amazon items found for {ym}.")
            return report

        win_start = first_day - datetime.timedelta(days=ORDER_MATCH_DATE_DAYS)
        win_end = last_day + datetime.timedelta(days=ORDER_MATCH_DATE_DAYS)
        processor = TransactionProcessor(self.ds)
        cc_window_txns = [
            t
            for t in processor.get_old_transactions("cc")
            if win_start <= t["date"].date() <= win_end and _is_amazon_cc_row(t)
        ]

        remaining_items, matched_log, cc_already_booked = (
            self._exclude_already_booked_orders(items, cc_window_txns, ym)
        )
        for cat, amt in self._triage_split_amazon_by_cat(existing_cash, ym).items():
            cc_already_booked[cat] = round(cc_already_booked.get(cat, 0.0) + amt, 2)
        report.matched_cc_orders = matched_log
        report.cc_already_booked = cc_already_booked

        categories = self.classifier.classify_batch(remaining_items)
        gmail_totals: dict[str, float] = defaultdict(float)
        item_counts: dict[str, int] = defaultdict(int)
        for it, cat in zip(remaining_items, categories):
            gmail_totals[cat] += it.line_total
            item_counts[cat] += it.quantity
        report.gmail_totals = {k: round(v, 2) for k, v in sorted(gmail_totals.items())}

        net_moves: dict[str, float] = {}
        for cat, total in sorted(gmail_totals.items()):
            if cat == SOURCE_CATEGORY:
                continue
            residual = round(total - cc_already_booked.get(cat, 0.0), 2)
            if residual >= 1.0:
                net_moves[cat] = residual
        report.net_moves = net_moves

        if not net_moves:
            logger.info(
                f"Amazon reclassifier: nothing to move out of {SOURCE_CATEGORY} for {ym}."
            )
            return report

        rows: list[list[Any]] = []
        for cat, amt in sorted(net_moves.items()):
            rows.append(
                [
                    month_end_iso,
                    f"Amazon {ym} reclass: {cat} ({item_counts[cat]} items)",
                    f"{amt:.2f}",
                    "",
                    cat,
                    f"{MARKER_PREFIX}:{ym}:{cat}",
                ]
            )
        total_moved = round(sum(net_moves.values()), 2)
        rows.append(
            [
                month_end_iso,
                f"Amazon {ym} reclass offset (from Household)",
                "",
                f"{total_moved:.2f}",
                SOURCE_CATEGORY,
                f"{MARKER_PREFIX}:{ym}:offset",
            ]
        )

        sum_dr = sum(float(r[2]) for r in rows if r[2] != "")
        sum_cr = sum(float(r[3]) for r in rows if r[3] != "")
        assert (
            abs(sum_dr - sum_cr) < 1e-6
        ), f"Zero-sum violated: debit={sum_dr:.2f}, credit={sum_cr:.2f}"

        report.journal_rows = rows
        if dry_run:
            logger.info(
                f"Amazon reclassifier DRY RUN for {ym}: {len(rows)} journal row(s), "
                f"total moved ₹{total_moved:,.2f}."
            )
            return report

        self.ds.append_cash_rows(rows)
        report.rows_written = len(rows)
        logger.info(
            f"Amazon reclassifier: wrote {len(rows)} zero-sum row(s) for {ym} "
            f"(₹{total_moved:,.2f} moved from {SOURCE_CATEGORY})."
        )
        return report
