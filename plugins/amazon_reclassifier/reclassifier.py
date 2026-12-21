"""Monthly zero-sum Amazon.in reclassification journal posted to Cash Transactions."""

from __future__ import annotations

import datetime
import logging
import math
import re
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
from src.addon_tracker import _clean_remark_str as _clean_cell
from src.addon_tracker import is_reimbursable_addon_row
from src.constants import DEFAULT_CATEGORY
from src.google_data_source import GoogleDataSource, _normalize_date_str
from src.settings import CASH_TRANSACTIONS_SHEET_NAME, TRANSACTIONS_SHEET_ID
from src.transaction_processor import TransactionProcessor
from src.triage import parse_money
from src.utils import is_card_bill_payment_or_cashback

logger = logging.getLogger(__name__)

MARKER_PREFIX = "auto:amazon-reclass"
SOURCE_CATEGORY = "Expense:Household"
ORDER_MATCH_AMOUNT_TOL = 15.0
ORDER_MATCH_DATE_DAYS = 5
_STANDALONE_AMAZON_RE = re.compile(
    r"(?:gift\s*card|e-?gift|amazon\s+pay\s+in\s+grocery|amazon\.in\s*-\s*grocer)",
    re.IGNORECASE,
)
_FP_SHORT_RE = re.compile(r"^[0-9a-f]{8}$", re.IGNORECASE)
_AMAZON_MERCHANT_RE = re.compile(r"(?:amazon|amzn|\basspl)", re.IGNORECASE)


@dataclass
class ReclassReport:
    """Summary of one monthly Amazon reclassification run."""

    month: str
    already_posted: bool = False
    skipped_before_min_month: bool = False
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


def _safe_amount(val: Any) -> float:
    """Convert a ledger amount cell (including None/pd.NA/NaN) to float safely."""
    try:
        out = float(val)
    except (TypeError, ValueError):
        return 0.0
    return 0.0 if math.isnan(out) else out


def _is_amazon_ledger_row(txn: dict[Any, Any]) -> bool:
    desc_low = _clean_cell(txn.get("description")).lower()
    if not _AMAZON_MERCHANT_RE.search(desc_low):
        return False
    if "amazon pay credit car" in desc_low:
        return False
    amt = _safe_amount(txn.get("amount", 0.0))
    if amt > 0 and is_card_bill_payment_or_cashback(desc_low, amt):
        return False
    cat_low = _clean_cell(txn.get("category")).lower()
    if cat_low.startswith("transfer") or cat_low == "reversal":
        return False
    if is_reimbursable_addon_row(txn):
        return False
    return True


_is_amazon_cc_row = _is_amazon_ledger_row


def _is_standalone_amazon_txn(desc: Any) -> bool:
    return bool(_STANDALONE_AMAZON_RE.search(_clean_cell(desc)))


def _parse_triage_split_marker(remarks: str) -> Optional[tuple[str, str]]:
    """Return (group_prefix, suffix) for an ``auto:triage-split:...`` remark, else None."""
    needle = "auto:triage-split:"
    for raw_part in remarks.split(";"):
        part = raw_part.strip()
        pos = part.find(needle)
        if pos == -1:
            continue
        tail = part[pos + len(needle) :]
        pieces = tail.split(":")
        if len(pieces) < 2 or not pieces[0]:
            continue
        if len(pieces) >= 3 and _FP_SHORT_RE.match(pieces[1]):
            return f"{needle}{pieces[0]}:{pieces[1]}", ":".join(pieces[2:])
        return f"{needle}{pieces[0]}", ":".join(pieces[1:])
    return None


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

    def _partition_already_booked_orders(
        self,
        items: list[AmazonItem],
        ledger_window_txns: list[dict[Any, Any]],
        ym: str,
    ) -> tuple[
        list[AmazonItem],
        list[tuple[str, str, float]],
        dict[str, float],
        list[dict[Any, Any]],
    ]:
        """Two-step double-count guard across CC and Bank Amazon rows:
        1. Greedily match non-Household debits across the ±5d window to Gmail
           orders by total (±₹15, ±5d) so manually reclassified orders (including
           cross-month charges like Nov 30 -> Dec 2) are dropped.
        2. Collect unmatched non-Household Amazon spend strictly within ``ym``
           (keeping Uncategorized debits available for cross-category overflow).
        """
        non_hh_ledger = [
            t
            for t in ledger_window_txns
            if _clean_cell(t.get("category"))
            not in ("", DEFAULT_CATEGORY, SOURCE_CATEGORY)
        ]
        uncat_ledger = [
            t
            for t in ledger_window_txns
            if _clean_cell(t.get("category")) in ("", DEFAULT_CATEGORY)
        ]

        # Build order totals from active items.
        order_groups: dict[str, list[AmazonItem]] = defaultdict(list)
        for it in items:
            order_groups[it.order_id].append(it)
        order_meta: dict[
            str, tuple[datetime.date, float, Optional[float], tuple[float, ...], str]
        ] = {}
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
            bundle_id = next((i.bundle_id for i in grp if i.bundle_id), "")
            order_meta[oid] = (
                grp[0].order_date,
                sum_lines,
                printed_total,
                cand_totals,
                bundle_id,
            )

        matched_orders: set[str] = set()
        matched_log: list[tuple[str, str, float]] = []
        unmatched_non_hh: list[dict[Any, Any]] = []
        step1a_unmatched_debits: list[dict[Any, Any]] = []

        # Step 1a: Exact single-order match (±tol, -1d..+ORDER_MATCH_DATE_DAYS).
        for txn in non_hh_ledger:
            amt = _safe_amount(txn.get("amount", 0.0))
            cat = _clean_cell(txn.get("category"))
            if amt >= 0:
                unmatched_non_hh.append(txn)
                continue
            txn_mag = abs(amt)
            txn_date = txn["date"].date()
            best_oid: Optional[str] = None
            best_score: Optional[tuple[float, int]] = None
            for oid, (ord_date, _sl, _pt, cand_totals, _bid) in order_meta.items():
                if oid in matched_orders or oid == "unknown":
                    continue
                diff_amt = min(abs(txn_mag - t) for t in cand_totals)
                delta_days = (txn_date - ord_date).days
                if (
                    diff_amt <= ORDER_MATCH_AMOUNT_TOL
                    and -1 <= delta_days <= ORDER_MATCH_DATE_DAYS
                ):
                    score = (diff_amt, abs(delta_days))
                    if best_score is None or score < best_score:
                        best_score = score
                        best_oid = oid
            if best_oid is not None:
                matched_orders.add(best_oid)
                matched_log.append((best_oid, cat, round(txn_mag, 2)))
            else:
                step1a_unmatched_debits.append(txn)

        def _bundle_match_score(
            oids: list[str], txn_mag: float, txn_date: datetime.date
        ) -> Optional[tuple[float, int, int]]:
            if len(oids) < 2:
                return None
            deltas = [(txn_date - order_meta[o][0]).days for o in oids]
            if any(d < -1 or d > ORDER_MATCH_DATE_DAYS for d in deltas):
                return None
            max_days = max(abs(d) for d in deltas)
            sum_lines_raw = 0.0
            sum_printed_raw = 0.0
            for o in oids:
                _od, sl_o, pt_o, _co, _bo = order_meta[o]
                sum_lines_raw += sl_o
                sum_printed_raw += pt_o if pt_o is not None else sl_o
            sum_lines_b = round(sum_lines_raw, 2)
            sum_printed_b = round(sum_printed_raw, 2)
            cands = (
                (sum_lines_b, sum_printed_b)
                if sum_printed_b != sum_lines_b
                else (sum_lines_b,)
            )
            diff_amt = min(abs(txn_mag - t) for t in cands)
            if diff_amt <= ORDER_MATCH_AMOUNT_TOL:
                return (diff_amt, max_days, len(oids))
            return None

        # Step 1b: Full multi-order bundle match (email bundle_id first, then
        # full same-day groups of un-bundled items with no bundle_id).
        for txn in step1a_unmatched_debits:
            amt = _safe_amount(txn.get("amount", 0.0))
            cat = _clean_cell(txn.get("category"))
            txn_mag = abs(amt)
            txn_date = txn["date"].date()

            by_bundle: dict[str, list[str]] = defaultdict(list)
            by_unbundled_day: dict[datetime.date, list[str]] = defaultdict(list)
            for oid, (ord_date, _sl, _pt, _cands, bid) in order_meta.items():
                if oid in matched_orders or oid == "unknown":
                    continue
                if bid:
                    by_bundle[bid].append(oid)
                elif -1 <= (txn_date - ord_date).days <= ORDER_MATCH_DATE_DAYS:
                    by_unbundled_day[ord_date].append(oid)

            best_oids: Optional[list[str]] = None
            best_bscore: Optional[tuple[float, int, int]] = None
            for oids in by_bundle.values():
                sc = _bundle_match_score(oids, txn_mag, txn_date)
                if sc is not None and (best_bscore is None or sc < best_bscore):
                    best_bscore = sc
                    best_oids = sorted(oids)

            if best_oids is None:
                for day_oids in by_unbundled_day.values():
                    sc = _bundle_match_score(day_oids, txn_mag, txn_date)
                    if sc is not None and (best_bscore is None or sc < best_bscore):
                        best_bscore = sc
                        best_oids = sorted(day_oids)

            if best_oids is not None:
                matched_orders.update(best_oids)
                matched_log.append(("+".join(best_oids), cat, round(txn_mag, 2)))
            else:
                unmatched_non_hh.append(txn)

        remaining_items = [it for it in items if it.order_id not in matched_orders]

        by_cat_raw: dict[str, float] = defaultdict(float)
        for txn in unmatched_non_hh:
            if txn["date"].strftime("%Y-%m") != ym:
                continue
            cat = _clean_cell(txn.get("category"))
            by_cat_raw[cat] += -_safe_amount(txn.get("amount", 0.0))
        already_booked = {
            cat: round(val, 2) for cat, val in by_cat_raw.items() if val > 0
        }
        return (
            remaining_items,
            matched_log,
            already_booked,
            unmatched_non_hh + uncat_ledger,
        )

    def _exclude_already_booked_orders(
        self,
        items: list[AmazonItem],
        ledger_window_txns: list[dict[Any, Any]],
        ym: str,
    ) -> tuple[list[AmazonItem], list[tuple[str, str, float]], dict[str, float]]:
        remaining_items, matched_log, already_booked, _ = (
            self._partition_already_booked_orders(items, ledger_window_txns, ym)
        )
        return remaining_items, matched_log, already_booked

    @staticmethod
    def _compute_non_hh_overflow(
        unmatched_txns: list[dict[Any, Any]],
        ym: str,
        gmail_totals: dict[str, float],
        triage_by_cat: dict[str, float],
    ) -> float:
        """Compute unmatched retail non-Household Amazon spend in ``ym`` not already
        absorbed by same-category Gmail totals (excluding standalone gift/grocery rows).
        """
        retail_raw: dict[str, float] = defaultdict(float)
        standalone_raw: dict[str, float] = defaultdict(float)
        for txn in unmatched_txns:
            if txn["date"].strftime("%Y-%m") != ym:
                continue
            if _is_standalone_amazon_txn(txn.get("description")):
                cat = _clean_cell(txn.get("category"))
                standalone_raw[cat] += -_safe_amount(txn.get("amount", 0.0))
                continue
            cat = _clean_cell(txn.get("category")) or DEFAULT_CATEGORY
            retail_raw[cat] += -_safe_amount(txn.get("amount", 0.0))

        overflow = 0.0
        for cat in set(retail_raw) | set(triage_by_cat):
            combined = max(0.0, retail_raw.get(cat, 0.0)) + max(
                0.0, triage_by_cat.get(cat, 0.0)
            )
            if combined <= 0:
                continue
            if cat == DEFAULT_CATEGORY:
                overflow += combined
                continue
            standalone_pos = max(0.0, standalone_raw.get(cat, 0.0))
            avail = max(0.0, gmail_totals.get(cat, 0.0) - standalone_pos)
            overflow += max(0.0, combined - avail)
        return round(overflow, 2)

    def _append_cash_rows(self, rows: list[list[Any]]) -> None:
        if not rows:
            return
        # Call sheets_service directly on GoogleDataSource so @retry_on_gcp_error
        # cannot blindly retry a non-idempotent values().append() after commit.
        sheets_svc = getattr(self.ds, "sheets_service", None)
        if isinstance(self.ds, GoogleDataSource) and sheets_svc is not None:
            sheets_svc.spreadsheets().values().append(
                spreadsheetId=TRANSACTIONS_SHEET_ID,
                range=f"'{CASH_TRANSACTIONS_SHEET_NAME}'!B:G",
                valueInputOption="USER_ENTERED",
                insertDataOption="INSERT_ROWS",
                body={"values": rows},
            ).execute()
            return
        self.ds.append_cash_rows(rows)

    @staticmethod
    def _triage_split_amazon_by_cat(
        cash_rows: list[list[Any]], ym: str
    ) -> dict[str, float]:
        """Collect Amazon spend already split out of SOURCE_CATEGORY via Slice 3 /split."""
        groups: dict[str, list[tuple[str, list[Any]]]] = defaultdict(list)
        for row in cash_rows:
            if len(row) < 6:
                continue
            parsed = _parse_triage_split_marker(str(row[5]))
            if parsed is None:
                continue
            prefix, suffix = parsed
            groups[prefix].append((suffix, row))

        totals: dict[str, float] = defaultdict(float)
        month_prefix = f"{ym}-"
        for entries in groups.values():
            anchored_hh = False
            for suffix, row in entries:
                if suffix != "offset":
                    continue
                norm_dt = _normalize_date_str(str(row[0]).strip())
                if (
                    norm_dt.startswith(month_prefix)
                    and str(row[4]).strip() == SOURCE_CATEGORY
                ):
                    anchored_hh = True
                    break
            if not anchored_hh:
                continue
            for suffix, row in entries:
                if suffix == "offset":
                    continue
                norm_dt = _normalize_date_str(str(row[0]).strip())
                if not norm_dt.startswith(month_prefix):
                    continue
                desc_low = str(row[1]).lower()
                if not _AMAZON_MERCHANT_RE.search(desc_low):
                    continue
                cat = str(row[4]).strip()
                if not cat or cat == SOURCE_CATEGORY:
                    continue
                dr = parse_money(row[2])
                if dr > 0:
                    totals[cat] += dr
        return {k: round(v, 2) for k, v in totals.items()}

    def run(
        self,
        ym: str,
        *,
        dry_run: bool = False,
        min_month: Optional[str] = None,
    ) -> ReclassReport:
        """Compute (and unless dry_run, append) the monthly Amazon reclass journal."""
        first_day, last_day = month_bounds(ym)
        month_end_iso = last_day.isoformat()
        report = ReclassReport(month=ym, dry_run=dry_run)

        if min_month is not None:
            month_bounds(min_month)
            if ym < min_month:
                logger.info(
                    f"Amazon reclassifier: {ym} is before min-month {min_month}; skipping."
                )
                report.skipped_before_min_month = True
                return report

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
        ledger_window_txns = [
            t
            for sheet in ("cc", "bank")
            for t in processor.get_old_transactions(sheet)
            if win_start <= t["date"].date() <= win_end and _is_amazon_ledger_row(t)
        ]

        remaining_items, matched_log, cc_already_booked, unmatched_txns = (
            self._partition_already_booked_orders(items, ledger_window_txns, ym)
        )
        triage_by_cat = self._triage_split_amazon_by_cat(existing_cash, ym)
        for cat, amt in triage_by_cat.items():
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

        residuals: dict[str, float] = {}
        for cat, total in sorted(gmail_totals.items()):
            if cat == SOURCE_CATEGORY:
                continue
            residual = round(total - cc_already_booked.get(cat, 0.0), 2)
            if residual >= 1.0:
                residuals[cat] = residual

        overflow_non_hh = self._compute_non_hh_overflow(
            unmatched_txns, ym, gmail_totals, triage_by_cat
        )
        raw_total = round(sum(residuals.values()), 2)
        max_movable = max(0.0, round(raw_total - overflow_non_hh, 2))
        if max_movable < 1.0:
            net_moves: dict[str, float] = {}
        elif max_movable < raw_total:
            scale = max_movable / raw_total
            scaled = {cat: round(val * scale, 2) for cat, val in residuals.items()}
            diff = round(max_movable - sum(scaled.values()), 2)
            if diff:
                largest = max(scaled, key=lambda c: scaled[c])
                scaled[largest] = round(scaled[largest] + diff, 2)
            net_moves = {cat: val for cat, val in scaled.items() if val >= 1.0}
        else:
            net_moves = residuals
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
        if abs(sum_dr - sum_cr) >= 1e-6:
            raise RuntimeError(
                f"Zero-sum violated: debit={sum_dr:.2f}, credit={sum_cr:.2f}"
            )

        report.journal_rows = rows
        if dry_run:
            logger.info(
                f"Amazon reclassifier DRY RUN for {ym}: {len(rows)} journal row(s), "
                f"total moved ₹{total_moved:,.2f}."
            )
            return report

        self._append_cash_rows(rows)
        report.rows_written = len(rows)
        logger.info(
            f"Amazon reclassifier: wrote {len(rows)} zero-sum row(s) for {ym} "
            f"(₹{total_moved:,.2f} moved from {SOURCE_CATEGORY})."
        )
        return report
