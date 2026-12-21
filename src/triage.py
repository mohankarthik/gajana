"""Pending REVIEW triage state store, live row verification, and chat digests."""

from __future__ import annotations

import contextlib
import datetime
import fcntl
import hashlib
import json
import logging
import math
import os
import re
import tempfile
from pathlib import Path
from typing import Any, Hashable, Iterator, Mapping, Optional, Sequence

from src.addon_tracker import _clean_remark_str, _format_currency
from src.chat_client import ChatSocketClient, ChatSocketError
from src.constants import EXPECTED_SHEET_COLUMNS
from src.google_data_source import _normalize_date_str

logger = logging.getLogger(__name__)

DEFAULT_TRIAGE_STATE_PATH = os.path.join("data", "state", "pending_triage.json")
_DEFAULT_SETTINGS_PATH = os.path.join(
    os.path.dirname(__file__), "..", "plugins", "telegram_bot", "settings.json"
)
CHANNEL = "finance"


def _to_date_iso(val: Any) -> str:
    if isinstance(val, datetime.datetime):
        return val.date().isoformat()
    if isinstance(val, datetime.date):
        return val.isoformat()
    return _normalize_date_str(str(val or ""))


def parse_money(val: Any) -> float:
    """Parse formatted ledger money strings (stripping ₹, $, commas, parens, Cr/Dr)."""
    if val is None:
        return 0.0
    s = str(val).strip()
    if not s:
        return 0.0
    s = re.sub(r"^(?:rs\.?|inr)\s*", "", s, flags=re.IGNORECASE)
    s = s.replace(",", "").replace("₹", "").replace("$", "").strip()
    if s.startswith("(") and s.endswith(")"):
        s = "-" + s[1:-1].strip()
    if s.lower().endswith(" cr"):
        s = s[:-3].strip()
    elif s.lower().endswith(" dr"):
        s = "-" + s[:-3].strip()
    try:
        out = float(s)
    except ValueError:
        return 0.0
    return out if math.isfinite(out) else 0.0


_parse_money = parse_money


def is_triage_candidate(txn: Mapping[Hashable, Any]) -> bool:
    """True when a transaction carries a ``REVIEW:`` remark requiring human triage."""
    return "review:" in _clean_remark_str(txn.get("remarks")).lower()


def strip_review_remarks(remarks: Any) -> str:
    """Remove semicolon-separated ``REVIEW:`` segments while preserving addon/manual tags."""
    raw = _clean_remark_str(remarks)
    if not raw:
        return ""
    kept = [
        part.strip()
        for part in raw.split(";")
        if part.strip() and not part.strip().lower().startswith("review:")
    ]
    return "; ".join(kept)


def extract_review_reason(remarks: Any) -> str:
    """Extract the concise text after ``REVIEW:`` from remarks for alerts."""
    raw = _clean_remark_str(remarks)
    for part in raw.split(";"):
        p = part.strip()
        if p.lower().startswith("review:"):
            return p[len("review:") :].strip()
    return ""


def _safe_amount(val: Any) -> float:
    try:
        out = float(val)
    except (TypeError, ValueError):
        return 0.0
    return out if math.isfinite(out) else 0.0


def txn_fingerprint(
    sheet: str, txn: Mapping[Hashable, Any], occurrence: int = 1
) -> str:
    """Stable per-transaction fingerprint used to deduplicate triage alerts."""
    date_iso = _to_date_iso(txn.get("date"))
    amt = _safe_amount(txn.get("amount", 0.0))
    account = _clean_remark_str(txn.get("account")).lower()
    desc_norm = re.sub(r"\s+", " ", _clean_remark_str(txn.get("description")).lower())
    raw = f"{sheet}|{account}|{date_iso}|{amt:.2f}|{desc_norm}|{occurrence}"
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()[:16]


def find_verified_sheet_row(
    data_source: Any,
    item: Mapping[str, Any],
    *,
    rows_override: Optional[Sequence[Sequence[Any]]] = None,
) -> Optional[tuple[int, list[Any]]]:
    """Locate and live-verify a triage item's 0-based data row index in its ledger sheet."""
    sheet = str(item.get("sheet") or "").strip().lower()
    if sheet not in ("bank", "cc"):
        return None
    raw = (
        rows_override
        if rows_override is not None
        else data_source.get_transaction_log_data(sheet)
    )
    rows = raw[1:] if len(raw) > 1 else []
    date_col = EXPECTED_SHEET_COLUMNS.index("Date")
    desc_col = EXPECTED_SHEET_COLUMNS.index("Description")
    dr_col = EXPECTED_SHEET_COLUMNS.index("Debit")
    cr_col = EXPECTED_SHEET_COLUMNS.index("Credit")
    cat_col = EXPECTED_SHEET_COLUMNS.index("Category")
    rem_col = EXPECTED_SHEET_COLUMNS.index("Remarks")
    acct_col = EXPECTED_SHEET_COLUMNS.index("Account")

    want_date = _normalize_date_str(str(item.get("date") or ""))
    want_acct = str(item.get("account") or "").strip().lower()
    want_desc = str(item.get("description") or "").strip()
    want_amt = float(item.get("amount", 0.0) or 0.0)
    want_cat = str(item.get("category") or "").strip().lower()

    exact_matches: list[tuple[int, list[Any]]] = []
    for idx, row in enumerate(rows):
        if len(row) <= acct_col:
            continue
        r_date = _normalize_date_str(str(row[date_col]))
        r_desc = str(row[desc_col]).strip()
        r_amt = _parse_money(row[cr_col]) - _parse_money(row[dr_col])
        r_acct = str(row[acct_col]).strip().lower()
        if (
            r_date == want_date
            and r_acct == want_acct
            and r_desc == want_desc
            and abs(r_amt - want_amt) <= 0.01
        ):
            exact_matches.append((idx, list(row)))

    if not exact_matches:
        return None
    if len(exact_matches) == 1:
        return exact_matches[0]

    # Prefer rows still carrying REVIEW: and matching the originally alerted category.
    def _rank(pair: tuple[int, list[Any]]) -> tuple[int, int]:
        row = pair[1]
        rem = str(row[rem_col]).lower() if len(row) > rem_col else ""
        cat = str(row[cat_col]).strip().lower() if len(row) > cat_col else ""
        has_rev = 0 if "review:" in rem else 1
        cat_match = 0 if (want_cat and cat == want_cat) else 1
        return (has_rev, cat_match)

    exact_matches.sort(key=_rank)
    return exact_matches[0]


def format_triage_item_line(item: Mapping[str, Any]) -> str:
    """Format one open triage item concisely for chat."""
    tid = item["id"]
    sheet_tag = str(item.get("sheet", "")).upper()
    dt = str(item.get("date", ""))
    desc = str(item.get("description", "")).strip()[:48]
    amt = float(item.get("amount", 0.0) or 0.0)
    sign = "+" if amt > 0 else ""
    amt_str = f"{sign}{_format_currency(abs(amt))}"
    cat = str(item.get("category", "Uncategorized"))
    reason = str(item.get("reason") or "").strip()
    suffix = f" ({reason})" if reason else ""
    return f"#{tid} [{sheet_tag}] {dt} · {desc} · {amt_str} → {cat}{suffix}"


def format_triage_digest(items: Sequence[Mapping[str, Any]]) -> str:
    """Format a numbered digest of pending triage items with quick-reply syntax."""
    header = (
        f"Review triage needed ({len(items)} item{'s' if len(items) != 1 else ''}):"
    )
    lines = [header] + [format_triage_item_line(it) for it in items]
    lines.append(
        "Reply: /fix <id> <cat> | /split <id> <amt1> <cat1> <amt2> <cat2> ... | /ok <id> | /triage"
    )
    return "\n".join(lines)


class TriageStore:
    """flock-protected atomic JSON store for pending REVIEW triage items."""

    def __init__(self, state_path: str = DEFAULT_TRIAGE_STATE_PATH) -> None:
        self.state_path = state_path

    @contextlib.contextmanager
    def _locked(self) -> Iterator[None]:
        lock_path = Path(f"{self.state_path}.lock")
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        with open(lock_path, "a+", encoding="utf-8") as lock_file:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)

    def _read_unlocked(self) -> dict[str, Any]:
        default: dict[str, Any] = {
            "next_id": 1,
            "items": {},
            "seen_fingerprints": [],
        }
        if not os.path.exists(self.state_path):
            return default
        try:
            with open(self.state_path, "r", encoding="utf-8") as f:
                data = json.load(f)
            if not isinstance(data, dict):
                raise ValueError("triage state root is not a JSON object")
            data.setdefault("next_id", 1)
            data.setdefault("items", {})
            data.setdefault("seen_fingerprints", [])
            return data
        except (json.JSONDecodeError, OSError, ValueError) as e:
            raise RuntimeError(
                f"Refusing to overwrite corrupt/unreadable triage state {self.state_path}: {e}"
            ) from e

    def _write_unlocked(self, state: dict[str, Any]) -> None:
        state_dir = os.path.dirname(self.state_path) or "."
        os.makedirs(state_dir, exist_ok=True)
        fd, tmp_path = tempfile.mkstemp(prefix=".triage_", suffix=".tmp", dir=state_dir)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(state, f, indent=2, sort_keys=True, ensure_ascii=False)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, self.state_path)
        except Exception:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
            raise

    def register_candidates(
        self, added_by_type: Mapping[str, Sequence[Mapping[Hashable, Any]]]
    ) -> list[dict[str, Any]]:
        """Register unseen REVIEW rows with monotonic IDs; return all unalerted open items."""
        with self._locked():
            state = self._read_unlocked()
            seen: set[str] = set(state["seen_fingerprints"])
            items: dict[str, dict[str, Any]] = state["items"]
            next_id = int(state["next_id"])
            dirty = False

            for sheet in ("bank", "cc"):
                occ_counts: dict[str, int] = {}
                for txn in added_by_type.get(sheet, ()):
                    if not is_triage_candidate(txn):
                        continue
                    base_fp = txn_fingerprint(sheet, txn, occurrence=1)
                    occ = occ_counts.get(base_fp, 0) + 1
                    occ_counts[base_fp] = occ
                    fp = txn_fingerprint(sheet, txn, occurrence=occ)
                    if fp in seen:
                        continue
                    item_id = next_id
                    next_id += 1
                    items[str(item_id)] = {
                        "id": item_id,
                        "fingerprint": fp,
                        "sheet": sheet,
                        "date": _to_date_iso(txn.get("date")),
                        "description": _clean_remark_str(txn.get("description")),
                        "amount": round(_safe_amount(txn.get("amount", 0.0)), 2),
                        "category": _clean_remark_str(txn.get("category"))
                        or "Uncategorized",
                        "account": _clean_remark_str(txn.get("account")),
                        "remarks": _clean_remark_str(txn.get("remarks")),
                        "reason": extract_review_reason(txn.get("remarks")),
                        "status": "open",
                        "alerted": False,
                    }
                    seen.add(fp)
                    dirty = True

            if dirty:
                state["next_id"] = next_id
                state["seen_fingerprints"] = sorted(seen)
                self._write_unlocked(state)

            unalerted = [
                dict(it)
                for it in items.values()
                if it.get("status") == "open" and not it.get("alerted")
            ]
            unalerted.sort(key=lambda it: int(it["id"]))
            return unalerted

    def mark_alerted(self, item_ids: Sequence[int]) -> None:
        if not item_ids:
            return
        with self._locked():
            state = self._read_unlocked()
            changed = False
            for iid in item_ids:
                item = state["items"].get(str(iid))
                if item and not item.get("alerted"):
                    item["alerted"] = True
                    changed = True
            if changed:
                self._write_unlocked(state)

    def get_item(self, item_id: int) -> Optional[dict[str, Any]]:
        with self._locked():
            state = self._read_unlocked()
            raw = state["items"].get(str(item_id))
            return dict(raw) if isinstance(raw, dict) else None

    def list_open(self) -> list[dict[str, Any]]:
        with self._locked():
            state = self._read_unlocked()
            out = [
                dict(it) for it in state["items"].values() if it.get("status") == "open"
            ]
            out.sort(key=lambda it: int(it["id"]))
            return out

    def resolve(self, item_id: int, resolution: str) -> bool:
        with self._locked():
            state = self._read_unlocked()
            item = state["items"].get(str(item_id))
            if not isinstance(item, dict):
                return False
            item["status"] = "resolved"
            item["resolution"] = resolution
            self._write_unlocked(state)
            return True


def send_triage_digest(
    added_by_type: Mapping[str, Sequence[Mapping[Hashable, Any]]],
    *,
    state_path: str = DEFAULT_TRIAGE_STATE_PATH,
    settings_path: Optional[str] = None,
    chat_client: Optional[ChatSocketClient] = None,
) -> int:
    """Register new REVIEW rows and send one numbered digest to the finance chat channel.

    Returns the number of items alerted (0 if disabled, empty, already alerted, or bridge down).
    """
    store = TriageStore(state_path)
    pending = store.register_candidates(added_by_type)
    if not pending:
        return 0

    st_path = settings_path or _DEFAULT_SETTINGS_PATH
    if os.path.exists(st_path):
        try:
            with open(st_path, "r", encoding="utf-8") as f:
                st_data = json.load(f)
            if isinstance(st_data, dict) and st_data.get("enabled") is False:
                logger.info(
                    "Chat notifications disabled in settings; registered triage items without sending."
                )
                return 0
        except Exception as e:
            logger.warning(f"Could not read chat bot settings for triage digest: {e}")
            return 0

    msg = format_triage_digest(pending)
    client = chat_client if chat_client is not None else ChatSocketClient()
    try:
        client.send_message(CHANNEL, msg)
    except (ChatSocketError, OSError) as e:
        logger.warning(f"Failed to send triage digest: {e}")
        return 0

    store.mark_alerted([int(it["id"]) for it in pending])
    return len(pending)
