"""Unit tests for src/triage.py (store, fingerprints, row verification, digests)."""

from __future__ import annotations

import datetime
import json
from typing import Any

from src.chat_client import ChatGatewayUnavailableError
from src.csv_data_source import CSVDataSource
from src.triage import (
    TriageStore,
    extract_review_reason,
    find_verified_sheet_row,
    format_triage_digest,
    is_triage_candidate,
    send_triage_digest,
    strip_review_remarks,
    txn_fingerprint,
)


class _FakeChatClient:
    def __init__(self, error: Exception | None = None):
        self.sent: list[tuple[str, str]] = []
        self.error = error

    def send_message(self, channel: str, text: str, reply_to: Any = None) -> dict:
        if self.error is not None:
            raise self.error
        self.sent.append((channel, text))
        return {"ok": True}


def test_review_remark_helpers():
    assert is_triage_candidate({"remarks": "REVIEW: high-value spend"}) is True
    assert is_triage_candidate({"remarks": "addon:Partner; REVIEW: mixed"}) is True
    assert is_triage_candidate({"remarks": "auto-refund-match:2026-05-15"}) is False
    assert is_triage_candidate({"remarks": float("nan")}) is False

    assert strip_review_remarks("REVIEW: bad") == ""
    assert strip_review_remarks("addon:Partner; REVIEW: high-value") == "addon:Partner"
    assert (
        strip_review_remarks("manual note; REVIEW: a; addon-repay:Mom")
        == "manual note; addon-repay:Mom"
    )
    assert strip_review_remarks(None) == ""
    assert extract_review_reason("addon:Partner; REVIEW: mixed-category") == (
        "mixed-category"
    )
    assert extract_review_reason("no flag here") == ""


def test_triage_store_monotonic_ids_and_dedup(tmp_path):
    state_path = str(tmp_path / "pending_triage.json")
    store = TriageStore(state_path)

    dup_txn = {
        "date": datetime.datetime(2026, 8, 1),
        "description": "GYFTR VIA SMARTBUY",
        "amount": -20000.0,
        "category": "Expense:Household",
        "account": "cc-hdfc-infiniametal",
        "remarks": "REVIEW: high-value spend — verify category",
    }
    assert txn_fingerprint("cc", dup_txn, 1) != txn_fingerprint("cc", dup_txn, 2)

    # Two identical rows in same batch get distinct monotonic IDs.
    first = store.register_candidates(
        {"bank": [], "cc": [dict(dup_txn), dict(dup_txn)]}
    )
    assert [it["id"] for it in first] == [1, 2]

    # Re-registering the same batch yields the still-unalerted items without new IDs.
    second = store.register_candidates(
        {"bank": [], "cc": [dict(dup_txn), dict(dup_txn)]}
    )
    assert [it["id"] for it in second] == [1, 2]

    store.mark_alerted([1, 2])
    assert store.register_candidates({"bank": [], "cc": [dict(dup_txn)]}) == []

    # Resolving item 1 never reuses ID 1 for a new item.
    assert store.resolve(1, "ok:Expense:Household") is True
    assert store.resolve(999, "ok:X") is False
    assert [it["id"] for it in store.list_open()] == [2]

    new_txn = dict(dup_txn, description="HOLIDAY INN EXPRESS", amount=-91000.0)
    third = store.register_candidates({"bank": [], "cc": [new_txn]})
    assert [it["id"] for it in third] == [3]


def test_find_verified_sheet_row_exact_and_disambiguation(tmp_path):
    ds = CSVDataSource(str(tmp_path))
    ds.write_transactions_to_log(
        "cc",
        [
            [
                "2026-08-01",
                "GYFTR VIA SMARTBUY",
                "20000.00",
                "",
                "Expense:Household",
                "",
                "cc-hdfc-infiniametal",
            ],
            [
                "2026-08-01",
                "GYFTR VIA SMARTBUY",
                "20000.00",
                "",
                "Expense:Household",
                "REVIEW: high-value spend",
                "cc-hdfc-infiniametal",
            ],
        ],
    )
    item = {
        "sheet": "cc",
        "date": "2026-08-01",
        "description": "GYFTR VIA SMARTBUY",
        "amount": -20000.0,
        "category": "Expense:Household",
        "account": "cc-hdfc-infiniametal",
    }
    found = find_verified_sheet_row(ds, item)
    assert found is not None
    assert found[0] == 1  # picks row still carrying REVIEW:

    # Mismatched amount must return None.
    assert find_verified_sheet_row(ds, dict(item, amount=-999.0)) is None
    assert find_verified_sheet_row(ds, dict(item, sheet="invalid")) is None


def test_send_triage_digest_idempotent_disabled_and_retry(tmp_path):
    state_path = str(tmp_path / "triage.json")
    settings_path = tmp_path / "settings.json"
    settings_path.write_text(json.dumps({"enabled": False}))

    added = {
        "bank": [
            {
                "date": datetime.date(2026, 8, 5),
                "description": "UPI-P VYDEHI",
                "amount": 42000.0,
                "category": "Reversal",
                "account": "bank-hdfc-karti",
                "remarks": "REVIEW: high-value credit — verify category",
            }
        ],
        "cc": [],
    }

    # Disabled toggle skips sending, but still registers candidates for /triage.
    client_off = _FakeChatClient()
    assert (
        send_triage_digest(
            added,
            state_path=state_path,
            settings_path=str(settings_path),
            chat_client=client_off,  # type: ignore[arg-type]
        )
        == 0
    )
    assert client_off.sent == []
    assert len(TriageStore(state_path).list_open()) == 1

    # Bridge down leaves item unalerted for retry.
    settings_path.write_text(json.dumps({"enabled": True}))
    client_down = _FakeChatClient(error=ChatGatewayUnavailableError("down"))
    assert (
        send_triage_digest(
            added,
            state_path=state_path,
            settings_path=str(settings_path),
            chat_client=client_down,  # type: ignore[arg-type]
        )
        == 0
    )

    # Next run succeeds once.
    client_ok = _FakeChatClient()
    assert (
        send_triage_digest(
            added,
            state_path=state_path,
            settings_path=str(settings_path),
            chat_client=client_ok,  # type: ignore[arg-type]
        )
        == 1
    )
    assert len(client_ok.sent) == 1
    ch, text = client_ok.sent[0]
    assert ch == "finance"
    assert "#1 [BANK]" in text
    assert "/fix" in text and "/split" in text and "/ok" in text

    # Re-sending same batch does not re-alert.
    assert (
        send_triage_digest(
            added,
            state_path=state_path,
            settings_path=str(settings_path),
            chat_client=client_ok,  # type: ignore[arg-type]
        )
        == 0
    )
    assert len(client_ok.sent) == 1
    assert "Review triage needed (1 item):" in format_triage_digest(
        TriageStore(state_path).list_open()
    )


def test_parse_money_currency_and_corrupt_state_refused(tmp_path):
    import pytest

    from src.triage import parse_money

    assert parse_money("₹91,000.00") == 91000.0
    assert parse_money("Rs. 1,250.50 Cr") == 1250.50
    assert parse_money("$200.00 Dr") == -200.0
    assert parse_money("(1,000.00)") == -1000.0
    assert parse_money("bad") == 0.0
    assert parse_money("nan") == 0.0
    assert parse_money("inf") == 0.0
    assert parse_money(float("nan")) == 0.0

    corrupt = tmp_path / "pending_triage.json"
    corrupt.write_text("{not valid json", encoding="utf-8")
    store = TriageStore(str(corrupt))
    with pytest.raises(RuntimeError, match="corrupt"):
        store.list_open()
    # Original corrupt file left untouched.
    assert corrupt.read_text(encoding="utf-8") == "{not valid json"


def test_triage_handles_pd_na_fields(tmp_path):
    """pd.NA in description/account/category/remarks cells must not raise TypeError."""
    import pandas as pd

    txn = {
        "date": datetime.date(2026, 8, 5),
        "description": pd.NA,
        "amount": 6000.0,
        "category": pd.NA,
        "account": pd.NA,
        "remarks": "REVIEW: high-value credit",
    }
    fp = txn_fingerprint("bank", txn, occurrence=1)
    assert len(fp) == 16

    store = TriageStore(str(tmp_path / "triage.json"))
    added = store.register_candidates({"bank": [txn], "cc": []})
    assert len(added) == 1
    assert added[0]["description"] == ""
    assert added[0]["account"] == ""
    assert added[0]["category"] == "Uncategorized"
