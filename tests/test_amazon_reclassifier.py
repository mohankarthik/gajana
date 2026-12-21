"""Unit and dual-mode E2E tests for plugins/amazon_reclassifier/."""

from __future__ import annotations

import base64
import datetime
import hashlib
import json
import os
import socket
import subprocess
import sys
import threading
from pathlib import Path
from typing import Any, Callable

import pytest

from plugins.amazon_reclassifier.classifier import (
    AMAZON_LLM_SYSTEM_PROMPT,
    BASE_ALLOWED_CATEGORIES,
    AmazonItemClassifier,
)
from plugins.amazon_reclassifier.gmail_orders import (
    AmazonItem,
    collect_monthly_items,
    fetch_amazon_messages,
    month_bounds,
    parse_amazon_email,
)
from plugins.amazon_reclassifier.reclassifier import AmazonReclassifier
from src.csv_data_source import CSVDataSource
from src.llm_client import LLMUnavailableError

REPO_DIR = Path(__file__).resolve().parent.parent
SAMPLE_EMAILS_PATH = (
    REPO_DIR / "tests" / "fixtures" / "amazon_reclassifier" / "sample_emails.json"
)
RECORDED_LLM_PATH = (
    REPO_DIR / "tests" / "fixtures" / "amazon_reclassifier" / "recorded_llm.json"
)
LIVE_GATEWAY_SOCKET = Path("/root/.local/state/agentic/gateway/llm.sock")


class _UnixLLMServer:
    """Minimal in-process AF_UNIX newline-delimited JSON gateway server."""

    def __init__(
        self, sock_path: Path, handler: Callable[[dict[str, Any]], dict[str, Any]]
    ) -> None:
        self.handler = handler
        self.requests: list[dict[str, Any]] = []
        self._srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self._srv.bind(str(sock_path))
        self._srv.listen(8)
        self._stop = False
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def _serve(self) -> None:
        while not self._stop:
            try:
                conn, _ = self._srv.accept()
            except OSError:
                break
            with conn:
                data = b""
                while True:
                    chunk = conn.recv(65536)
                    if not chunk:
                        break
                    data += chunk
                    if b"\n" in data:
                        break
                if not data.strip():
                    continue
                req = json.loads(data.splitlines()[0].decode("utf-8"))
                self.requests.append(req)
                conn.sendall((json.dumps(self.handler(req)) + "\n").encode("utf-8"))

    def close(self) -> None:
        self._stop = True
        try:
            self._srv.close()
        except OSError:
            pass
        self._thread.join(timeout=2)


def _b64(text: str) -> str:
    return base64.urlsafe_b64encode(text.encode("utf-8")).decode("ascii")


def test_month_bounds_validation():
    assert month_bounds("2026-11") == (
        datetime.date(2026, 11, 1),
        datetime.date(2026, 11, 30),
    )
    assert month_bounds("2024-02") == (
        datetime.date(2024, 2, 1),
        datetime.date(2024, 2, 29),
    )
    with pytest.raises(ValueError):
        month_bounds("2026-13")
    with pytest.raises(ValueError):
        month_bounds("bad")


def test_parse_multi_order_qty_pricing_voucher_zero_and_url_id():
    """Unit price * qty, multi-order blocks, Total 0 INR voucher orders, and orderID URL fallback."""
    body = (
        "Your Orders\n"
        "Order #\n"
        "405-1234567-1234567\n"
        '* AGRILEAF 12" Round Areca Palm Leaf Plates (48-Pack)\n'
        "  Quantity: 2\n"
        "  929 INR\n"
        "Total\n"
        "1863 INR\n"
        "Order #\n"
        "View order details\n"
        "https://www.amazon.in/your-orders/order-details?orderID=405-7654321-7654321&ref_=x\n"
        "* PRAKASAM COTTON Dhoti & Towel Set\n"
        "  Quantity: 8\n"
        "  464 INR\n"
        "Total\n"
        "0 INR\n"
    )
    msg = {
        "payload": {
            "headers": [
                {"name": "From", "value": '"Amazon.in" <auto-confirm@amazon.in>'},
                {"name": "Subject", "value": "Ordered: 2 AGRILEAF and more"},
                {"name": "Date", "value": "Tue, 01 Dec 2026 05:38:07 +0000"},
            ],
            "mimeType": "multipart/alternative",
            "parts": [{"mimeType": "text/plain", "body": {"data": _b64(body)}}],
        }
    }
    items = parse_amazon_email(msg)
    assert len(items) == 2
    assert items[0].order_id == "405-1234567-1234567"
    assert items[0].quantity == 2
    assert items[0].unit_price == 929.0
    assert items[0].line_total == 1858.0
    assert items[0].order_total == 1863.0
    assert items[1].order_id == "405-7654321-7654321"
    assert items[1].quantity == 8
    assert items[1].line_total == 3712.0
    assert items[1].order_total is None  # 0 INR means voucher-funded


def test_parse_html_fallback_ignores_delivered_and_comforter_not_fresh():
    html_body = (
        "<html><body><p>Order #</p><p>405-9999999-1111111</p>"
        "<p>* FRESH FROM LOOM Rotary Printed Micro Fiber Comforter</p>"
        "<p>Quantity: 1</p><p>995 INR</p></body></html>"
    )
    msg = {
        "payload": {
            "headers": [
                {"name": "From", "value": '"Amazon.in" <auto-confirm@amazon.in>'},
                {"name": "Subject", "value": 'Ordered: "FRESH FROM LOOM Rotary..."'},
                {"name": "Date", "value": "Tue, 21 Jul 2026 06:29:00 +0000"},
            ],
            "mimeType": "text/html",
            "body": {"data": _b64(html_body)},
        }
    }
    items = parse_amazon_email(msg)
    assert len(items) == 1
    assert items[0].is_fresh is False
    clf = AmazonItemClassifier(enable_llm=False)
    assert clf.classify_deterministic(items[0]) == "Expense:Household"

    delivered = {
        "payload": {
            "headers": [
                {"name": "From", "value": '"Amazon.in" <order-update@amazon.in>'},
                {"name": "Subject", "value": "Delivered in 7 hrs 8 mins"},
            ],
            "plain_text": (
                "Order #\n* Aveeno Baby Cream\nQuantity: 1\n"
                "Return or replace items in Your Orders"
            ),
        }
    }
    assert parse_amazon_email(delivered) == []

    # Order confirmation whose product title says "Refund" / footer mentions "Amazon Fresh"
    # must stay a normal non-Fresh purchase, NOT a cancellation or Fresh grocery order.
    refund_title_order = {
        "payload": {
            "headers": [
                {"name": "From", "value": '"Amazon.in" <auto-confirm@amazon.in>'},
                {
                    "name": "Subject",
                    "value": 'Ordered: "Cancelled No-Refund Guide Book"',
                },
                {"name": "Date", "value": "Tue, 21 Jul 2026 06:29:00 +0000"},
            ],
            "plain_text": (
                "Order #\n405-8888888-1111111\n"
                "* Cancelled No-Refund Guide Book\n"
                "  Quantity: 1\n  450 INR\n"
                "Order #\n405-8888888-2222222\n"
                "* Ceramic Mug\n  Quantity: 1\n  300 INR\n"
                "Promo: try Amazon Fresh today\n"
            ),
        }
    }
    parsed_misc = parse_amazon_email(refund_title_order)
    assert len(parsed_misc) == 2
    assert all(not i.is_cancellation for i in parsed_misc)
    assert all(not i.is_fresh for i in parsed_misc)


def test_return_subject_and_multi_partial_cancels():
    """order-update@amazon.in 'return' subjects act as cancellations, and two
    distinct partial-cancel emails of qty=1 each both deduct from the order."""
    order_msg = {
        "id": "ord-1",
        "internalDate": "1794681000000",  # 2026-11-15 IST
        "payload": {
            "headers": [
                {"name": "From", "value": '"Amazon.in" <auto-confirm@amazon.in>'},
                {"name": "Subject", "value": "Ordered: 3 Towels"},
            ],
            "plain_text": (
                "Order #\n405-7777777-1111111\n"
                "* Cotton Bath Towel\n  Quantity: 3\n  500 INR\n"
            ),
        },
    }
    ret_1 = {
        "id": "ret-1",
        "internalDate": "1794767400000",
        "payload": {
            "headers": [
                {"name": "From", "value": '"Amazon.in" <order-update@amazon.in>'},
                {"name": "Subject", "value": "Return initiated for Cotton Bath Towel"},
            ],
            "plain_text": (
                "Order #\n405-7777777-1111111\n"
                "* Cotton Bath Towel\n  Quantity: 1\n  500 INR\n"
            ),
        },
    }
    ret_2 = {
        "id": "ret-2",
        "internalDate": "1794853800000",
        "payload": {
            "headers": [
                {"name": "From", "value": '"Amazon.in" <order-update@amazon.in>'},
                {"name": "Subject", "value": "Return initiated for Cotton Bath Towel"},
            ],
            "plain_text": (
                "Order #\n405-7777777-1111111\n"
                "* Cotton Bath Towel\n  Quantity: 1\n  500 INR\n"
            ),
        },
    }
    items = collect_monthly_items([order_msg, ret_1, ret_2], "2026-11")
    assert len(items) == 1
    assert items[0].quantity == 1
    assert items[0].line_total == 500.0


def test_reclassifier_matches_post_cancel_line_sum(tmp_path):
    ds = CSVDataSource(str(tmp_path))
    ds.write_transactions_to_log(
        "cc",
        [
            [
                "2026-11-16",
                "AMAZON MUMBAI",
                "1200.00",
                "",
                "Expense:Gifts",
                "",
                "cc-hdfc-infiniametal",
            ]
        ],
    )
    items = [
        AmazonItem(
            order_id="405-1111111-1111111",
            order_date=datetime.date(2026, 11, 15),
            item_name="Aveeno Baby Cream",
            quantity=1,
            unit_price=680.0,
            order_total=1880.0,  # pre-cancel printed total
        ),
        AmazonItem(
            order_id="405-1111111-1111111",
            order_date=datetime.date(2026, 11, 15),
            item_name="Friends Adult Diapers",
            quantity=1,
            unit_price=520.0,
            order_total=1880.0,
        ),
    ]
    rec = AmazonReclassifier(
        ds,
        classifier=AmazonItemClassifier(
            cache_path=str(tmp_path / "c.json"), enable_llm=False
        ),
    )
    remaining, matched, _ = rec._exclude_already_booked_orders(
        items,
        [
            {
                "date": datetime.datetime(2026, 11, 16),
                "amount": -1200.0,
                "category": "Expense:Gifts",
            }
        ],
        "2026-11",
    )
    assert remaining == []
    assert matched == [("405-1111111-1111111", "Expense:Gifts", 1200.0)]


def test_reclassifier_cross_month_match_and_triage_split_dedup(tmp_path):
    """Nov 30 order matches Dec 2 CC charge in Step 1 without leaking unmatched
    Dec rows into Nov Step 2, and Slice 3 triage-split Amazon rows are netted."""
    ds = CSVDataSource(str(tmp_path))
    ds.write_transactions_to_log(
        "cc",
        [
            # Dec 2 charge for Nov 30 order (within +5d) -> matched & excluded
            [
                "2026-12-02",
                "AMAZON MUMBAI",
                "12500.00",
                "",
                "Life Event",
                "",
                "cc-hdfc-infiniametal",
            ],
            # Unmatched Dec 3 Amazon grocery debit -> must NOT deduct from Nov!
            [
                "2026-12-03",
                "AMAZON PAY IN GROCERY",
                "900.00",
                "",
                "Bills:Groceries",
                "",
                "cc-icici-amazonpay",
            ],
        ],
    )
    ds.append_cash_rows(
        [
            [
                "2026-11-20",
                "Split #9: AMAZON BIG ORDER → Expense:Baby",
                "600.00",
                "",
                "Expense:Baby",
                "auto:triage-split:9:abcd1234:Expense:Baby",
            ],
            [
                "2026-11-20",
                "Split #9 offset (from Expense:Household)",
                "",
                "600.00",
                "Expense:Household",
                "auto:triage-split:9:abcd1234:offset",
            ],
        ]
    )
    msgs = [
        {
            "id": "nov30-saree",
            "internalDate": "1796000000000",  # 2026-11-30 IST
            "payload": {
                "headers": [
                    {"name": "From", "value": '"Amazon.in" <auto-confirm@amazon.in>'},
                    {"name": "Subject", "value": "Ordered: Saree"},
                ],
                "plain_text": (
                    "Order #\n405-5555555-9999999\n"
                    "* Banarasi Silk Wedding Saree\n  Quantity: 1\n  12500 INR\nTotal\n12500 INR\n"
                ),
            },
        },
        {
            "id": "nov-items",
            "internalDate": "1794681000000",  # 2026-11-15 IST
            "payload": {
                "headers": [
                    {"name": "From", "value": '"Amazon.in" <auto-confirm@amazon.in>'},
                    {"name": "Subject", "value": "Ordered: Baby & Whey"},
                ],
                "plain_text": (
                    "Order #\n405-1111111-8888888\n"
                    "* Aveeno Baby Cream\n  Quantity: 1\n  1000 INR\n"
                    "* Optimum Nutrition Whey Protein\n  Quantity: 1\n  2000 INR\n"
                ),
            },
        },
    ]
    fixture = tmp_path / "msgs.json"
    fixture.write_text(json.dumps(msgs), encoding="utf-8")
    clf = AmazonItemClassifier(cache_path=str(tmp_path / "c.json"), enable_llm=False)
    report = AmazonReclassifier(ds, classifier=clf, fixture_path=str(fixture)).run(
        "2026-11", dry_run=True
    )
    assert report.matched_cc_orders == [("405-5555555-9999999", "Life Event", 12500.0)]
    assert report.net_moves["Bills:Groceries"] == 2000.0  # Dec 3 row did NOT leak
    assert report.net_moves["Expense:Baby"] == 400.0  # 1000 - 600 triage-split


def test_fetch_amazon_messages_paginates_read_only():
    class _FakeMessages:
        def __init__(self):
            self.list_calls = []

        def list(self, **kwargs):
            self.list_calls.append(kwargs)
            q = kwargs["q"]
            if "auto-confirm@amazon.in" in q and "pageToken" not in kwargs:
                return _Exec({"messages": [{"id": "m1"}], "nextPageToken": "p2"})
            if "auto-confirm@amazon.in" in q and kwargs.get("pageToken") == "p2":
                return _Exec({"messages": [{"id": "m2"}]})
            return _Exec({"messages": [{"id": "m2"}, {"id": "m3"}]})

        def get(self, **kwargs):
            return _Exec({"id": kwargs["id"], "payload": {}})

    class _Exec:
        def __init__(self, res):
            self._res = res

        def execute(self):
            return self._res

    fake_msgs = _FakeMessages()

    class _FakeUsers:
        def messages(self):
            return fake_msgs

    class _FakeSvc:
        def users(self):
            return _FakeUsers()

    msgs = fetch_amazon_messages(_FakeSvc(), "2026-11")
    assert [m["id"] for m in msgs] == ["m1", "m2", "m3"]
    assert len(fake_msgs.list_calls) == 3


def test_collect_monthly_items_dedups_filters_month_and_nets_cancels():
    with open(SAMPLE_EMAILS_PATH, "r", encoding="utf-8") as f:
        msgs = json.load(f)
    # Add an October order that must be excluded from 2026-11.
    msgs.append(
        {
            "id": "msg-oct",
            "internalDate": "1791000000000",  # 2026-10-03
            "payload": {
                "headers": [
                    {"name": "From", "value": '"Amazon.in" <auto-confirm@amazon.in>'},
                    {"name": "Subject", "value": "Ordered: Old"},
                ],
                "plain_text": "Order #\n405-0000000-0000001\n* Old Item\nQuantity: 1\n100 INR\n",
            },
        }
    )
    items = collect_monthly_items(msgs, "2026-11")
    by_name = {i.item_name: i for i in items}
    assert "Old Item" not in by_name
    assert by_name["Aveeno Baby Dermexa Moisturising Cream 100g"].quantity == 1
    assert by_name["Aveeno Baby Dermexa Moisturising Cream 100g"].line_total == 680.0
    assert by_name["Organic Banana Robusta 1 kg"].is_fresh is True


@pytest.mark.parametrize(
    "title,is_fresh,expected",
    [
        ("Friends Adult Diapers Overnight (Pack of 10)", False, "Expense:Medical"),
        ("Optimum Nutrition Whey Protein Gold Standard", False, "Bills:Groceries"),
        ("Pistaa's Women Cotton Kurta Set", False, "Expense:Clothing"),
        ("Atomic Humidifier Cool Mist 3L", False, "Expense:Household"),
        ("Aveeno Baby Daily Moisturising Lotion", False, "Expense:Baby"),
        ("Marks & Spencer 3 Pack T-Shirt Bras", False, "Expense:Clothing"),
        ("Anker USB-C Fast Charging Cable", False, "Expense:Electronics"),
        ("Organic Spinach 250g", True, "Bills:Groceries"),
        # Word-boundary non-collisions: must NOT hit bra/ups/pant!
        ("Custom Brand Acoustic Widget", False, None),
        ("Groups Therapy Handbook", False, None),
        ("Pantry Organizer Tin", False, "Expense:Household"),
        # Specific medical/saree-bag disambiguations
        ("Samsung Galaxy Tab A9 Tablet", False, "Expense:Electronics"),
        ("Nespresso Coffee Capsules Pack of 20", False, "Bills:Groceries"),
        ("SOLSTICE Cotton Saree Bags For Storage", False, "Expense:Household"),
    ],
)
def test_classifier_edge_cases(title, is_fresh, expected, tmp_path):
    clf = AmazonItemClassifier(cache_path=str(tmp_path / "c.json"), enable_llm=False)
    it = AmazonItem(
        order_id="405-1111111-1111111",
        order_date=datetime.date(2026, 11, 10),
        item_name=title,
        quantity=1,
        unit_price=500.0,
        is_fresh=is_fresh,
    )
    assert clf.classify_deterministic(it) == expected


def test_classifier_llm_fallback_cache_and_error_handling(tmp_path):
    class _StubLLM:
        def __init__(self, resp=None, err=None):
            self.resp = resp
            self.err = err
            self.calls = 0

        def complete_json(self, *args, **kwargs):
            self.calls += 1
            if self.err:
                raise self.err
            return self.resp, {}

    cache_path = tmp_path / "cache.json"
    it = AmazonItem(
        "405-1111111-1111111", datetime.date(2026, 11, 10), "Mystery Gizmo", 1, 500.0
    )

    # Off-vocab / error falls back safely to Household without caching junk.
    bad_llm = _StubLLM(resp={"items": [{"i": 0, "category": "Bogus:Cat"}]})
    clf_bad = AmazonItemClassifier(cache_path=str(cache_path), llm_client=bad_llm)  # type: ignore[arg-type]
    assert clf_bad.classify_batch([it]) == ["Expense:Household"]
    assert not cache_path.exists()

    err_llm = _StubLLM(err=LLMUnavailableError("down"))
    clf_err = AmazonItemClassifier(cache_path=str(cache_path), llm_client=err_llm)  # type: ignore[arg-type]
    assert clf_err.classify_batch([it]) == ["Expense:Household"]

    # Good LLM response gets cached; second classifier instance hits cache (0 LLM calls).
    good_llm = _StubLLM(resp={"items": [{"i": 0, "category": "Expense:Electronics"}]})
    clf_good = AmazonItemClassifier(cache_path=str(cache_path), llm_client=good_llm)  # type: ignore[arg-type]
    assert clf_good.classify_batch([it]) == ["Expense:Electronics"]
    assert good_llm.calls == 1

    never_llm = _StubLLM(err=AssertionError("must hit cache"))
    clf_cached = AmazonItemClassifier(cache_path=str(cache_path), llm_client=never_llm)  # type: ignore[arg-type]
    assert clf_cached.classify_batch([it]) == ["Expense:Electronics"]
    assert never_llm.calls == 0


def test_reclassifier_dry_run_idempotency_and_double_count_netting(tmp_path):
    ds = CSVDataSource(str(tmp_path))
    ds.write_transactions_to_log(
        "cc",
        [
            # Manually moved order matching 405-5555555-5555555 (12500.00, +2d)
            [
                "2026-11-25",
                "AMAZON MUMBAI",
                "12500.00",
                "",
                "Life Event",
                "",
                "cc-hdfc-infiniametal",
            ],
            # Already-booked Amazon grocery debit (unmatched to order total)
            [
                "2026-11-18",
                "AMAZON PAY IN GROCERY",
                "500.00",
                "",
                "Bills:Groceries",
                "",
                "cc-icici-amazonpay",
            ],
            # Already-booked gift card debit
            [
                "2026-11-19",
                "AMAZON GIFT CARD",
                "1000.00",
                "",
                "Expense:Gifts",
                "",
                "cc-icici-amazonpay",
            ],
            # Card bill payment / reversal / addon must be ignored
            [
                "2026-11-20",
                "AMAZON PAY CREDIT CAR",
                "15000.00",
                "",
                "Transfer:Credit Card",
                "",
                "cc-icici-amazonpay",
            ],
            [
                "2026-11-21",
                "AMAZON REFUND",
                "",
                "300.00",
                "Reversal",
                "",
                "cc-icici-amazonpay",
            ],
        ],
    )
    clf = AmazonItemClassifier(
        cache_path=str(tmp_path / "cache.json"), enable_llm=False
    )
    rec = AmazonReclassifier(ds, classifier=clf, fixture_path=str(SAMPLE_EMAILS_PATH))

    dry = rec.run("2026-11", dry_run=True)
    assert dry.dry_run is True
    assert dry.rows_written == 0
    assert ds.get_cash_log_data() == []
    assert dry.matched_cc_orders == [("405-5555555-5555555", "Life Event", 12500.0)]
    assert dry.net_moves["Expense:Baby"] == 680.0
    assert dry.net_moves["Expense:Medical"] == 520.0
    assert dry.net_moves["Bills:Groceries"] == 2795.0  # 3200 + 95 - 500
    assert dry.net_moves["Expense:Clothing"] == 1499.0  # Life Event saree excluded!

    posted = rec.run("2026-11", dry_run=False)
    assert posted.rows_written == len(posted.journal_rows)
    cash_rows = ds.get_cash_log_data()
    assert len(cash_rows) == posted.rows_written
    sum_dr = sum(float(r[2]) for r in cash_rows if r[2])
    sum_cr = sum(float(r[3]) for r in cash_rows if r[3])
    assert abs(sum_dr - sum_cr) < 1e-6
    assert cash_rows[-1][4] == "Expense:Household"
    assert cash_rows[-1][5] == "auto:amazon-reclass:2026-11:offset"

    # Second run is a strict no-op.
    rerun = rec.run("2026-11", dry_run=False)
    assert rerun.already_posted is True
    assert rerun.rows_written == 0
    assert len(ds.get_cash_log_data()) == len(cash_rows)


def test_e2e_amazon_reclassifier_dual_mode(tmp_path, monkeypatch):
    """Dual-mode E2E: offline fixture replay via Unix socket (default) or live LLM."""
    live = os.environ.get("AGENTIC_LIVE_LLM_E2E") == "1"
    recorded = json.loads(RECORDED_LLM_PATH.read_text(encoding="utf-8"))
    expected_sha = hashlib.sha256(AMAZON_LLM_SYSTEM_PROMPT.encode("utf-8")).hexdigest()
    assert (
        recorded["prompt_schema_sha256"] == expected_sha
    ), "AMAZON_LLM_SYSTEM_PROMPT changed; re-record tests/fixtures/amazon_reclassifier/recorded_llm.json"

    ds = CSVDataSource(str(tmp_path / "db"))
    ds.write_transactions_to_log(
        "cc",
        [
            [
                "2026-11-25",
                "AMAZON MUMBAI",
                "12500.00",
                "",
                "Life Event",
                "",
                "cc-hdfc-infiniametal",
            ],
            [
                "2026-11-18",
                "AMAZON PAY IN GROCERY",
                "500.00",
                "",
                "Bills:Groceries",
                "",
                "cc-icici-amazonpay",
            ],
        ],
    )
    cache_path = tmp_path / "amazon_cache.json"

    srv = None
    if live:
        sock_path = Path(
            os.environ.get("AGENTIC_LLM_SOCKET") or str(LIVE_GATEWAY_SOCKET)
        )
        assert sock_path.exists(), f"Live LLM gateway socket missing: {sock_path}"
        env = dict(os.environ)
        env["AGENTIC_LLM_SOCKET"] = str(sock_path)
    else:
        sock_path = tmp_path / "llm.sock"

        def _handler(req: dict[str, Any]) -> dict[str, Any]:
            if req.get("op") == "ping":
                return {"ok": True}
            return {
                "ok": True,
                "data": recorded["items_response"],
                "meta": {"model": recorded["recorded_model"]},
            }

        srv = _UnixLLMServer(sock_path, _handler)
        env = dict(os.environ)
        env["AGENTIC_LLM_SOCKET"] = str(sock_path)
        env["LLM_GATEWAY_SOCKET"] = str(sock_path)

    try:
        res = subprocess.run(
            [
                sys.executable,
                "run_amazon_reclassifier.py",
                "--month",
                "2026-11",
                "--csv-db-path",
                str(tmp_path / "db"),
                "--gmail-fixture",
                str(SAMPLE_EMAILS_PATH),
                "--cache-path",
                str(cache_path),
            ],
            cwd=str(REPO_DIR),
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, f"CLI failed:\n{res.stdout}\n{res.stderr}"
        assert "Amazon Reclassifier Report (2026-11)" in res.stdout

        cash_rows = ds.get_cash_log_data()
        assert cash_rows, "Expected zero-sum journal rows in Cash Transactions.csv"
        sum_dr = sum(float(r[2]) for r in cash_rows if r[2])
        sum_cr = sum(float(r[3]) for r in cash_rows if r[3])
        assert abs(sum_dr - sum_cr) < 1e-6

        if srv is not None:
            complete_reqs = [r for r in srv.requests if r.get("op") == "complete"]
            assert len(complete_reqs) == 1
            assert complete_reqs[0]["title"] == "gajana_amazon_reclass"
            assert "<untrusted_artifact_payload>" in complete_reqs[0]["prompt"]

        cached = json.loads(cache_path.read_text(encoding="utf-8"))
        assert "zenvora acoustic foam panel pack of 6" in cached
        assert (
            cached["zenvora acoustic foam panel pack of 6"] in BASE_ALLOWED_CATEGORIES
        )

        # Re-run is strict no-op and makes zero additional LLM calls.
        res2 = subprocess.run(
            [
                sys.executable,
                "run_amazon_reclassifier.py",
                "--month",
                "2026-11",
                "--csv-db-path",
                str(tmp_path / "db"),
                "--gmail-fixture",
                str(SAMPLE_EMAILS_PATH),
                "--cache-path",
                str(cache_path),
            ],
            cwd=str(REPO_DIR),
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert res2.returncode == 0
        assert "already posted" in res2.stdout
        assert len(ds.get_cash_log_data()) == len(cash_rows)
        if srv is not None:
            assert len([r for r in srv.requests if r.get("op") == "complete"]) == 1
    finally:
        if srv is not None:
            srv.close()
        monkeypatch.undo()


def test_triage_split_amazon_locale_dates_amzn_and_non_hh_anchor():
    """Handles locale-formatted Sheets dates, ₹ amounts, AMZN descriptions, and
    only nets splits whose :offset row actually credited Expense:Household."""
    cash_rows = [
        # Household-anchored split with DD/MM/YYYY date, ₹ amount, and AMZN desc -> NET
        [
            "20/11/2026",
            "Split #10: AMZN MKTP IN → Expense:Baby",
            "₹1,200.00",
            "",
            "Expense:Baby",
            "auto:triage-split:10:a1b2c3d4:Expense:Baby",
        ],
        [
            "20-Nov-2026",
            "Split #10 offset (from Expense:Household)",
            "",
            "₹1,200.00",
            "Expense:Household",
            "auto:triage-split:10:a1b2c3d4:offset",
        ],
        # Non-Household-anchored split (Expense:Medical -> Expense:Baby) -> IGNORE
        [
            "21/11/2026",
            "Split #11: AMAZON BIG ORDER → Expense:Baby",
            "800.00",
            "",
            "Expense:Baby",
            "auto:triage-split:11:b2c3d4e5:Expense:Baby",
        ],
        [
            "21/11/2026",
            "Split #11 offset (from Expense:Medical)",
            "",
            "800.00",
            "Expense:Medical",
            "auto:triage-split:11:b2c3d4e5:offset",
        ],
        # Legacy marker without fingerprint hash, Household-anchored -> NET
        [
            "22-Nov-2026",
            "Split #12: AMAZON RETAIL → Expense:Clothing",
            "450.50",
            "",
            "Expense:Clothing",
            "auto:triage-split:12:Expense:Clothing",
        ],
        [
            "22-Nov-2026",
            "Split #12 offset (from Expense:Household)",
            "",
            "450.50",
            "Expense:Household",
            "auto:triage-split:12:offset",
        ],
    ]
    assert AmazonReclassifier._triage_split_amazon_by_cat(cash_rows, "2026-11") == {
        "Expense:Baby": 1200.0,
        "Expense:Clothing": 450.5,
    }


def test_reclassifier_cross_category_overflow_bank_upi_and_standalone_gift_card(
    tmp_path,
):
    """Unmatched multi-shipment Life Event charges + bank UPI Amazon debits reduce
    total moved out of Household proportionally, while standalone AMAZON GIFT CARD
    is excluded from overflow."""
    ds = CSVDataSource(str(tmp_path))
    ds.write_transactions_to_log(
        "cc",
        [
            # Two partial shipments for a ₹3500 Life Event order (Step 1 misses total)
            [
                "2026-11-16",
                "AMAZON RETAIL INDIA",
                "2000.00",
                "",
                "Life Event",
                "",
                "cc-hdfc-infiniametal",
            ],
            [
                "2026-11-17",
                "AMAZON RETAIL INDIA",
                "1500.00",
                "",
                "Life Event",
                "",
                "cc-hdfc-infiniametal",
            ],
            # Standalone gift card must NOT trigger cross-category overflow
            [
                "2026-11-19",
                "AMAZON GIFT CARD",
                "1000.00",
                "",
                "Expense:Gifts",
                "",
                "cc-icici-amazonpay",
            ],
        ],
    )
    ds.write_transactions_to_log(
        "bank",
        [
            # Bank UPI debit paid directly to Amazon and categorized as Expense:Baby
            [
                "2026-11-18",
                "UPI-AMAZON PAY-amazon@apl",
                "400.00",
                "",
                "Expense:Baby",
                "",
                "bank-hdfc-karti",
            ],
        ],
    )
    msgs = [
        {
            "id": "m-cloth",
            "internalDate": "1794681000000",  # 2026-11-15 IST
            "payload": {
                "headers": [
                    {"name": "From", "value": '"Amazon.in" <auto-confirm@amazon.in>'},
                    {"name": "Subject", "value": "Ordered: Clothes & Baby"},
                ],
                "plain_text": (
                    "Order #\n405-2222222-3333333\n"
                    "* Pistaa's Women Cotton Kurta Set\n  Quantity: 1\n  5000 INR\n"
                    "* Aveeno Baby Cream\n  Quantity: 1\n  1400 INR\n"
                ),
            },
        },
    ]
    fixture = tmp_path / "msgs.json"
    fixture.write_text(json.dumps(msgs), encoding="utf-8")
    clf = AmazonItemClassifier(cache_path=str(tmp_path / "c.json"), enable_llm=False)
    report = AmazonReclassifier(ds, classifier=clf, fixture_path=str(fixture)).run(
        "2026-11", dry_run=False
    )
    # Bank UPI Expense:Baby (400) nets Baby from 1400 -> 1000; Clothing residual is 5000.
    # Raw residual sum = 6000; unmatched Life Event overflow = 3500 (Gift Card excluded).
    # max_movable = 6000 - 3500 = 2500, scaled 5:1 -> Clothing 2083.33, Baby 416.67.
    assert report.net_moves == {"Expense:Clothing": 2083.33, "Expense:Baby": 416.67}
    cash_rows = ds.get_cash_log_data()
    sum_dr = sum(float(r[2]) for r in cash_rows if r[2])
    sum_cr = sum(float(r[3]) for r in cash_rows if r[3])
    assert round(sum_dr, 2) == 2500.0
    assert abs(sum_dr - sum_cr) < 1e-6


def test_reclassifier_handles_blank_pd_na_category_cells(tmp_path):
    """Blank Category/Account cells become pd.NA in TransactionProcessor; ensure no
    TypeError and that blank-category Amazon retail debits enter overflow_non_hh."""
    ds = CSVDataSource(str(tmp_path))
    ds.write_transactions_to_log(
        "cc",
        [
            [
                "2026-11-16",
                "AMAZON RETAIL INDIA",
                "1000.00",
                "",
                "",
                "",
                "cc-hdfc-infiniametal",
            ],
        ],
    )
    ds.write_transactions_to_log(
        "bank",
        [
            [
                "2026-11-17",
                "AMAZON PAY",
                "500.00",
                "",
                "",
                "",
                "",
            ],
        ],
    )
    msgs = [
        {
            "id": "m-na",
            "internalDate": "1794681000000",  # 2026-11-15 IST
            "payload": {
                "headers": [
                    {"name": "From", "value": '"Amazon.in" <auto-confirm@amazon.in>'},
                    {"name": "Subject", "value": "Ordered: Baby"},
                ],
                "plain_text": (
                    "Order #\n405-3333333-4444444\n"
                    "* Aveeno Baby Cream\n  Quantity: 1\n  2500 INR\n"
                ),
            },
        },
    ]
    fixture = tmp_path / "msgs.json"
    fixture.write_text(json.dumps(msgs), encoding="utf-8")
    clf = AmazonItemClassifier(cache_path=str(tmp_path / "c.json"), enable_llm=False)
    report = AmazonReclassifier(ds, classifier=clf, fixture_path=str(fixture)).run(
        "2026-11", dry_run=True
    )
    # 2500 Gmail Baby minus (1000 + 500) blank-category Amazon overflow = 1000.
    assert report.net_moves == {"Expense:Baby": 1000.0}


def test_parse_unpadded_malformed_b64_whitespace_plain_and_comma_price():
    """Unpadded RFC 4648 base64url decodes cleanly; malformed b64 returns empty;
    whitespace-only text/plain falls back to text/html; ', INR' does not raise."""
    body = (
        "Order #\n405-1234567-9999999\n"
        "* Bad Price Line\n  Quantity: 1\n  , INR\n"
        "* Aveeno Baby Lotion\n  Quantity: 1\n  499 INR\n"
        "Total\n, INR\n"
    )
    unpadded = _b64(body).rstrip("=")
    assert len(unpadded) % 4 != 0
    msg_unpadded = {
        "payload": {
            "headers": [
                {"name": "From", "value": '"Amazon.in" <auto-confirm@amazon.in>'},
                {"name": "Subject", "value": "Ordered: Aveeno Baby Lotion"},
                {"name": "Date", "value": "Tue, 10 Nov 2026 05:38:07 +0000"},
            ],
            "mimeType": "multipart/alternative",
            "parts": [
                {"mimeType": "text/plain", "body": {"data": _b64("   \n  ")}},
                {
                    "mimeType": "text/html",
                    "body": {"data": unpadded},
                },
            ],
        }
    }
    items = parse_amazon_email(msg_unpadded)
    assert len(items) == 1
    assert items[0].item_name == "Aveeno Baby Lotion"
    assert items[0].unit_price == 499.0
    assert items[0].order_total is None

    msg_bad_b64 = {
        "payload": {
            "headers": [
                {"name": "From", "value": '"Amazon.in" <auto-confirm@amazon.in>'},
                {"name": "Subject", "value": "Ordered: Broken"},
            ],
            "mimeType": "text/plain",
            "body": {"data": "%%%not-valid-base64%%%"},
        }
    }
    assert parse_amazon_email(msg_bad_b64) == []


def test_reclassifier_triage_split_life_event_overflow_and_direct_sheets_append(
    tmp_path,
):
    """Household-anchored /split into a non-classifier category (Life Event) reduces
    remaining moves via overflow_non_hh, and _append_cash_rows bypasses @retry_on_gcp_error.
    """
    from src.google_data_source import GoogleDataSource

    ds = CSVDataSource(str(tmp_path))
    ds.append_cash_rows(
        [
            [
                "2026-11-20",
                "Split #15: AMAZON BIG ORDER → Life Event",
                "3000.00",
                "",
                "Life Event",
                "auto:triage-split:15:deadbeef:Life Event",
            ],
            [
                "2026-11-20",
                "Split #15 offset (from Expense:Household)",
                "",
                "3000.00",
                "Expense:Household",
                "auto:triage-split:15:deadbeef:offset",
            ],
        ]
    )
    msgs = [
        {
            "id": "m-le",
            "internalDate": "1794681000000",  # 2026-11-15 IST
            "payload": {
                "headers": [
                    {"name": "From", "value": '"Amazon.in" <auto-confirm@amazon.in>'},
                    {"name": "Subject", "value": "Ordered: Clothes & Baby"},
                ],
                "plain_text": (
                    "Order #\n405-4444444-5555555\n"
                    "* Pistaa's Women Cotton Kurta Set\n  Quantity: 1\n  4000 INR\n"
                    "* Aveeno Baby Cream\n  Quantity: 1\n  2000 INR\n"
                ),
            },
        },
    ]
    fixture = tmp_path / "msgs.json"
    fixture.write_text(json.dumps(msgs), encoding="utf-8")
    clf = AmazonItemClassifier(cache_path=str(tmp_path / "c.json"), enable_llm=False)
    report = AmazonReclassifier(ds, classifier=clf, fixture_path=str(fixture)).run(
        "2026-11", dry_run=True
    )
    # 6000 Gmail total - 3000 Household-anchored Life Event triage split = 3000 movable (2:1).
    assert report.net_moves == {"Expense:Clothing": 2000.0, "Expense:Baby": 1000.0}

    appended: list[dict[str, Any]] = []

    class _DirectSheets:
        def spreadsheets(self):
            return self

        def values(self):
            return self

        def append(self, **kwargs):
            appended.append(kwargs)

            class _R:
                def execute(self_inner):
                    return {}

            return _R()

    class _FakeGoogleDS(GoogleDataSource):
        def __init__(self) -> None:
            self.sheets_service = _DirectSheets()

        def append_cash_rows(self, rows):
            raise AssertionError("must bypass @retry_on_gcp_error wrapper")

    rec_g = AmazonReclassifier(_FakeGoogleDS(), classifier=clf)
    rec_g._append_cash_rows([["2026-11-30", "desc", "10.00", "", "Cat", "m"]])
    assert len(appended) == 1
    assert "Cash Transactions" in appended[0]["range"]
    assert appended[0]["body"]["values"] == [
        ["2026-11-30", "desc", "10.00", "", "Cat", "m"]
    ]


def test_crlf_multi_order_asspl_bundle_and_triage_and_non_collision(tmp_path):
    """CRLF confirmation emails split every Order # section cleanly (including
    split same-order sections), and ASSPLBangalore matches bundled Life Event
    orders in Step 1b without leaking into Expense:Clothing."""
    from plugins.amazon_reclassifier.reclassifier import _is_amazon_ledger_row

    assert _is_amazon_ledger_row({"description": "ASSPLBangalore", "amount": -23926.09})
    assert _is_amazon_ledger_row({"description": "EMI ASSPLBangalore", "amount": -8500})
    assert not _is_amazon_ledger_row(
        {"description": "GLASSPLATE STORE", "amount": -500}
    )

    # CRLF multi-order email where 3 sections form 2 orders (one split across 2 sections)
    body = (
        "Your Orders\r\n"
        "Order #\r\n"
        "https://www.amazon.in/your-orders/order-details?orderID=405-7098389-5673113&ref_=x\r\n"
        "* C J Enterprise Women's Banarasi Saree\r\n"
        "  Quantity: 1\r\n"
        "  12000 INR\r\n"
        "Total\r\n"
        "11950.09 INR\r\n"
        "Order #\r\n"
        "https://www.amazon.in/your-orders/order-details?orderID=405-7427414-3079550&ref_=x\r\n"
        "* Monjolika Fashion Women's Silk Saree\r\n"
        "  Quantity: 1\r\n"
        "  5000 INR\r\n"
        "Order #\r\n"
        "https://www.amazon.in/your-orders/order-details?orderID=405-7427414-3079550&ref_=x\r\n"
        "* SWORNOF Women's Kanjivaram Saree\r\n"
        "  Quantity: 1\r\n"
        "  7000 INR\r\n"
        "Total\r\n"
        "11976.00 INR\r\n"
    )
    msg_bundle = {
        "id": "msg-nov25-bundle",
        "internalDate": "1795564800000",  # 2026-11-25 IST
        "payload": {
            "headers": [
                {"name": "From", "value": '"Amazon.in" <auto-confirm@amazon.in>'},
                {"name": "Subject", "value": "Ordered: 3 Sarees"},
            ],
            "mimeType": "text/plain",
            "body": {"data": _b64(body)},
        },
    }
    msg_other = {
        "id": "msg-nov26-baby",
        "internalDate": "1795651200000",  # 2026-11-26 IST
        "payload": {
            "headers": [
                {"name": "From", "value": '"Amazon.in" <auto-confirm@amazon.in>'},
                {"name": "Subject", "value": "Ordered: Baby"},
            ],
            "plain_text": (
                "Order #\n405-9999999-1111111\n"
                "* Aveeno Baby Cream\n  Quantity: 1\n  1200 INR\nTotal\n1200 INR\n"
            ),
        },
    }
    parsed = parse_amazon_email(msg_bundle)
    assert len(parsed) == 3
    assert {i.order_id for i in parsed} == {
        "405-7098389-5673113",
        "405-7427414-3079550",
    }
    assert all(i.bundle_id == "msg-nov25-bundle" for i in parsed)

    ds = CSVDataSource(str(tmp_path))
    ds.write_transactions_to_log(
        "cc",
        [
            [
                "2026-11-25",
                "ASSPLBangalore",
                "23926.09",
                "",
                "Life Event",
                "",
                "cc-hdfc-infiniametal",
            ],
        ],
    )
    fixture = tmp_path / "bundle.json"
    fixture.write_text(json.dumps([msg_bundle, msg_other]), encoding="utf-8")
    clf = AmazonItemClassifier(cache_path=str(tmp_path / "c.json"), enable_llm=False)
    report = AmazonReclassifier(ds, classifier=clf, fixture_path=str(fixture)).run(
        "2026-11", dry_run=True
    )
    assert report.matched_cc_orders == [
        ("405-7098389-5673113+405-7427414-3079550", "Life Event", 23926.09)
    ]
    assert report.net_moves == {"Expense:Baby": 1200.0}

    # Verify ASSPLBangalore also works in _triage_split_amazon_by_cat.
    cash_rows = [
        [
            "2026-11-22",
            "Split #20: ASSPLBangalore → Expense:Personal Care",
            "655.34",
            "",
            "Expense:Personal Care",
            "auto:triage-split:20:cafebabe:Expense:Personal Care",
        ],
        [
            "2026-11-22",
            "Split #20 offset (from Expense:Household)",
            "",
            "655.34",
            "Expense:Household",
            "auto:triage-split:20:cafebabe:offset",
        ],
    ]
    assert AmazonReclassifier._triage_split_amazon_by_cat(cash_rows, "2026-11") == {
        "Expense:Personal Care": 655.34
    }


def test_same_day_bundle_without_bundle_id_and_min_month_guard(tmp_path):
    """Same-day multi-order bundle matches even without bundle_id, and
    --min-month skips earlier months without touching Gmail or Sheets."""
    ds = CSVDataSource(str(tmp_path / "db"))
    items = [
        AmazonItem(
            order_id="405-1000000-0000001",
            order_date=datetime.date(2026, 11, 22),
            item_name="Venusia Max Cream",
            quantity=1,
            unit_price=4000.0,
            order_total=4000.0,
        ),
        AmazonItem(
            order_id="405-1000000-0000002",
            order_date=datetime.date(2026, 11, 22),
            item_name="Plum Serum",
            quantity=1,
            unit_price=4655.34,
            order_total=4655.34,
        ),
    ]
    clf = AmazonItemClassifier(cache_path=str(tmp_path / "c.json"), enable_llm=False)
    rec = AmazonReclassifier(ds, classifier=clf)
    remaining, matched, _ = rec._exclude_already_booked_orders(
        items,
        [
            {
                "date": datetime.datetime(2026, 11, 22),
                "description": "ASSPLBangalore",
                "amount": -8655.34,
                "category": "Expense:Personal Care",
            }
        ],
        "2026-11",
    )
    assert remaining == []
    assert matched == [
        ("405-1000000-0000001+405-1000000-0000002", "Expense:Personal Care", 8655.34)
    ]

    class _ExplodingDS:
        def get_cash_log_data(self):
            raise AssertionError("must not read Sheets before min_month check")

    skipped = AmazonReclassifier(_ExplodingDS(), classifier=clf).run(
        "2026-12", dry_run=False, min_month="2027-01"
    )
    assert skipped.skipped_before_min_month is True
    assert skipped.rows_written == 0

    # Allowed month proceeds normally.
    allowed = AmazonReclassifier(
        ds, classifier=clf, fixture_path=str(SAMPLE_EMAILS_PATH)
    ).run("2027-01", dry_run=True, min_month="2027-01")
    assert allowed.skipped_before_min_month is False

    # CLI --min-month exits 0 cleanly as no-op.
    res = subprocess.run(
        [
            sys.executable,
            "run_amazon_reclassifier.py",
            "--month",
            "2026-12",
            "--min-month",
            "2027-01",
            "--csv-db-path",
            str(tmp_path / "db"),
            "--no-llm",
        ],
        cwd=str(REPO_DIR),
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, res.stderr
    assert "skipped (before min-month)" in res.stdout


def test_bundle_matching_directional_date_and_no_cross_email_combine(tmp_path):
    """Charges dated days before an order never match it, and separate confirmation
    emails on the same day never combine into a fake cross-email bundle."""
    ds = CSVDataSource(str(tmp_path / "db"))
    clf = AmazonItemClassifier(cache_path=str(tmp_path / "c.json"), enable_llm=False)
    rec = AmazonReclassifier(ds, classifier=clf)
    items = [
        AmazonItem(
            order_id="405-2000000-0000001",
            order_date=datetime.date(2026, 11, 25),
            item_name="Item A",
            quantity=1,
            unit_price=1000.0,
            order_total=1000.0,
            bundle_id="email-a",
        ),
        AmazonItem(
            order_id="405-2000000-0000002",
            order_date=datetime.date(2026, 11, 25),
            item_name="Item B",
            quantity=1,
            unit_price=733.41,
            order_total=733.41,
            bundle_id="email-b",
        ),
    ]
    remaining, matched, _ = rec._exclude_already_booked_orders(
        items,
        [
            # 5 days BEFORE order date -> must NOT match Item A!
            {
                "date": datetime.datetime(2026, 11, 20),
                "description": "AMAZONMUMBAI",
                "amount": -1000.0,
                "category": "Expense:Electronics",
            },
            # Separate emails email-a + email-b must NOT combine to match 1733.41!
            {
                "date": datetime.datetime(2026, 11, 27),
                "description": "ASSPLBangalore",
                "amount": -1733.41,
                "category": "Expense:Personal Care",
            },
        ],
        "2026-11",
    )
    assert len(remaining) == 2
    assert matched == []
