"""Integration tests for the layered Categorizer (index + rules + LLM stub)."""

from __future__ import annotations

import json

import pytest

from src.categorizer import LOWCONF_REMARK, REVIEW_REMARK, Categorizer
from src.constants import DEFAULT_CATEGORY


@pytest.fixture
def matchers_file(tmp_path):
    p = tmp_path / "matchers.json"
    p.write_text(
        json.dumps(
            [{"category": "Expense:Dining", "description": ["zomato"], "debit": True}]
        )
    )
    return str(p)


def _history():
    return [
        {
            "description": "NETFLIX SUBSCRIPTION 4499",
            "amount": -649,
            "category": "Bills:Subscriptions",
        },
        {
            "description": "ACME GLOBAL CONSULTING RETAINER",
            "amount": 75000,
            "category": "Income:Consulting",
        },
        {
            "description": "ACME GLOBAL CONSULTING RETAINER",
            "amount": 75000,
            "category": "Income:Consulting",
        },
        {
            "description": "ACME GLOBAL CONSULTING RETAINER",
            "amount": 75000,
            "category": "Income:Consulting",
        },
    ]


class _StubLLM:
    """Returns a fixed category for every uncovered txn; records calls."""

    def __init__(self, category="Expense:Shopping"):
        self.category = category
        self.calls = 0

    def classify(self, txns, allowed_categories, examples=None):
        self.calls += 1
        return {i: (self.category, "llm") for i in range(len(txns))}


def test_exact_layer_wins(matchers_file):
    c = Categorizer(matchers_file=matchers_file)
    c.build_index(_history())
    out = c.categorize(
        [{"description": "NETFLIX SUBSCRIPTION 9", "amount": -649, "account": "b"}]
    )
    assert out[0]["category"] == "Bills:Subscriptions"


def test_rule_layer_when_no_exact(matchers_file):
    c = Categorizer(matchers_file=matchers_file)
    c.build_index(_history())
    out = c.categorize(
        [{"description": "zomato order", "amount": -300, "account": "cc"}]
    )
    assert out[0]["category"] == "Expense:Dining"


def test_fuzzy_layer(matchers_file):
    c = Categorizer(matchers_file=matchers_file)
    c.build_index(_history())
    out = c.categorize(
        [
            {
                "description": "ACME GLOBAL CONSULTING RETAINER PAYOUT",
                "amount": 75000,
                "account": "b",
            }
        ]
    )
    assert out[0]["category"] == "Income:Consulting"
    assert out[0]["remarks"] == LOWCONF_REMARK


def test_llm_fallback_and_cache_back(matchers_file):
    stub = _StubLLM("Expense:Shopping")
    c = Categorizer(matchers_file=matchers_file, llm=stub)
    c.build_index(_history())
    txn = {"description": "weird new merchant", "amount": -42, "account": "b"}
    out = c.categorize([txn])
    assert out[0]["category"] == "Expense:Shopping"
    assert out[0]["remarks"] == LOWCONF_REMARK
    assert stub.calls == 1
    # cache-back: the same merchant now resolves via exact lookup (no LLM call).
    cat, _conf, src = c.index.lookup("WEIRD NEW MERCHANT", -42)
    assert (cat, src) == ("Expense:Shopping", "exact")


def test_review_flag_when_unresolved(matchers_file):
    c = Categorizer(matchers_file=matchers_file)  # no index, no llm
    c.build_index(_history())
    txn = {"description": "nothing matches here", "amount": -1, "account": "b"}
    out = c.categorize([txn])
    assert out[0]["category"] == DEFAULT_CATEGORY
    assert out[0]["remarks"] == REVIEW_REMARK


def test_lowconf_flag_set_over_nan_remark(matchers_file):
    """A NaN/None remark (empty sheet cell) must not suppress the review tag."""
    c = Categorizer(matchers_file=matchers_file)
    c.build_index(_history())
    txn = {
        "description": "ACME GLOBAL CONSULTING RETAINER PAYOUT",
        "amount": 75000,
        "account": "b",
        "remarks": float("nan"),
    }
    out = c.categorize([txn])
    assert out[0]["category"] == "Income:Consulting"
    assert out[0]["remarks"] == LOWCONF_REMARK


def test_review_flag_preserves_existing_remark(matchers_file):
    c = Categorizer(matchers_file=matchers_file)
    c.build_index(_history())
    txn = {
        "description": "nothing matches",
        "amount": -1,
        "account": "b",
        "remarks": "keep me",
    }
    out = c.categorize([txn])
    assert out[0]["remarks"] == "keep me"


def test_llm_live_path_mocked(tmp_path, mocker):
    """Exercises LLMCategorizer._call_llm + cache persistence with a mock."""
    from src.llm_categorizer import LLMCategorizer

    mocker.patch(
        "src.llm_categorizer.llm_client.complete_text",
        return_value=('[{"i": 0, "category": "Expense:Dining"}]', {}),
    )
    cache = tmp_path / "cache.json"
    llm = LLMCategorizer(cache_file=str(cache), enabled=True)
    llm._client_ready = True  # bypass real gateway requirement
    txns = [{"description": "some cafe bill", "amount": -250, "account": "cc"}]
    res = llm.classify(txns, ["Expense:Dining"], {"Expense:Dining": ['"x" [DEBIT]']})
    assert res == {0: ("Expense:Dining", "llm")}
    # persisted to cache
    saved = json.loads(cache.read_text())
    assert saved == {"some cafe bill|DEBIT": "Expense:Dining"}


def test_llm_off_vocab_prediction_dropped(tmp_path, mocker):
    from src.llm_categorizer import LLMCategorizer

    mocker.patch(
        "src.llm_categorizer.llm_client.complete_text",
        return_value=('[{"i": 0, "category": "Bogus"}]', {}),
    )
    llm = LLMCategorizer(cache_file=str(tmp_path / "c.json"), enabled=True)
    llm._client_ready = True
    txns = [{"description": "x", "amount": -1, "account": "a"}]
    assert llm.classify(txns, ["Expense:Dining"]) == {}


def test_creditcard_payment_not_automobile():
    """Regression: 'car' matcher must be word-bounded so it never matches
    'creditcard'. Uses the real data/matchers.json."""
    c = Categorizer()  # real matchers, no index
    debit = [
        {
            "description": "CREDITCARD PAYMENT XX 5742 REF#NSUU3",
            "amount": -5742,
            "account": "bank-axis-primary",
        }
    ]
    c.categorize(debit)
    assert debit[0]["category"] == "Transfer:Credit Card"
    # genuine automobile keywords still match
    for desc in ("CAR WASH DOWNTOWN", "HP PETROL PUMP", "INDIAN OIL FUEL"):
        t = [{"description": desc, "amount": -900, "account": "bank-axis-primary"}]
        c.categorize(t)
        assert t[0]["category"] == "Expense:Automobile", desc


def test_retired_categories_blocked_across_all_layers(tmp_path, mocker):
    """Retired categories must never be emitted by exact history, rules,
    fuzzy lookup, LLM cache, or fresh LLM classification — while active
    categories for the same payee still work."""
    from src.category_index import CategoryIndex, normalize_retired_categories
    from src.llm_categorizer import LLMCategorizer, _cache_key
    from src.settings import _parse_str_list

    assert _parse_str_list(None, "retired_categories") == []
    assert _parse_str_list("Income:Mini's Kitchen", "retired_categories") == [
        "Income:Mini's Kitchen"
    ]
    assert _parse_str_list(["A", None, "  ", "B"], "retired_categories") == ["A", "B"]
    assert _parse_str_list(123, "retired_categories") == []
    assert normalize_retired_categories("Income:Mini's Kitchen") == {
        "income:mini's kitchen"
    }
    assert normalize_retired_categories(None) == set()

    matchers = tmp_path / "matchers.json"
    matchers.write_text(
        json.dumps(
            [
                {
                    "category": "Income:Mini's Kitchen",
                    "debit": False,
                    "description": ["kitchen order"],
                },
                {
                    "category": "Income:WOU",
                    "debit": False,
                    "description": ["wou payout"],
                },
            ]
        )
    )

    stale_desc = "UPI/P2A/133141727427/S HARSHIT/HDFC/UPI/"
    stale_key = _cache_key(stale_desc, 750)
    cache = tmp_path / "llm_cache.json"
    cache.write_text(json.dumps({stale_key: "Income:Mini's Kitchen"}))

    history = [
        # Retired rows heavily outnumber the active row for a mixed payee
        *[
            {
                "description": "UPI/P2A/111/MIXED PAYEE/HDFC/UPI",
                "amount": 500,
                "category": "Income:Mini's Kitchen",
            }
            for _ in range(5)
        ],
        {
            "description": "UPI/P2A/222/MIXED PAYEE/HDFC/UPI",
            "amount": 500,
            "category": "Income:WOU",
        },
        # Retired-only rows that trigger fuzzy match when not retired
        *[
            {
                "description": f"OLD KITCHEN SPECIALTY CATERING ORDER {i}",
                "amount": 750,
                "category": "Income:Mini's Kitchen",
            }
            for i in range(4)
        ],
    ]

    # Sanity baseline: without retired_categories, fuzzy candidate hits Mini's Kitchen.
    fuzzy_desc = "OLD KITCHEN SPECIALTY CATERING DELIVERY"
    unfiltered_idx = CategoryIndex().build(history)
    base_cat, _base_conf, base_src = unfiltered_idx.lookup(fuzzy_desc, 750)
    assert (base_cat, base_src) == ("Income:Mini's Kitchen", "fuzzy")

    # Cache-only mode: stale retired cache hit must NOT be served; fuzzy and
    # retired-rule candidates must also stay Uncategorized through categorize().
    llm_cache_only = LLMCategorizer(cache_file=str(cache), enabled=False)
    c_offline = Categorizer(
        matchers_file=str(matchers),
        llm=llm_cache_only,
        retired_categories=["Income:Mini's Kitchen"],
    )
    c_offline.build_index(history)

    assert "Income:Mini's Kitchen" not in c_offline.allowed_categories
    assert "Income:WOU" in c_offline.allowed_categories
    assert "Income:Mini's Kitchen" not in c_offline.examples
    assert c_offline.index is not None
    assert c_offline.index.lookup(fuzzy_desc, 750) == (None, 0.0, None)

    mixed = {
        "description": "UPI/P2A/999/MIXED PAYEE/HDFC/UPI",
        "amount": 500,
        "account": "bank-axis-mini",
    }
    rule_hit = {
        "description": "kitchen order #42",
        "amount": 750,
        "account": "bank-axis-mini",
    }
    fuzzy_hit = {
        "description": fuzzy_desc,
        "amount": 750,
        "account": "bank-axis-mini",
    }
    stale_offline = {
        "description": stale_desc,
        "amount": 750,
        "account": "bank-axis-mini",
    }
    c_offline.categorize([mixed, rule_hit, fuzzy_hit, stale_offline])
    assert mixed["category"] == "Income:WOU"
    assert rule_hit["category"] == "Uncategorized"
    assert fuzzy_hit["category"] == "Uncategorized"
    assert stale_offline["category"] == "Uncategorized"

    # Live LLM mode: stale retired cache entry is bypassed, reclassified, and overwritten.
    mock_complete = mocker.patch(
        "src.llm_categorizer.llm_client.complete_text",
        return_value=('[{"i": 0, "category": "Income:WOU"}]', {}),
    )
    llm_live = LLMCategorizer(cache_file=str(cache), enabled=True)
    llm_live._client_ready = True
    c_live = Categorizer(
        matchers_file=str(matchers),
        llm=llm_live,
        retired_categories=["Income:Mini's Kitchen"],
    )
    c_live.build_index(history)

    stale_live = {
        "description": stale_desc,
        "amount": 750,
        "account": "bank-axis-mini",
    }
    c_live.categorize([stale_live])
    assert stale_live["category"] == "Income:WOU"
    mock_complete.assert_called_once()
    assert "Mini's Kitchen" not in mock_complete.call_args.kwargs["system"]
    assert json.loads(cache.read_text())[stale_key] == "Income:WOU"

    # CategoryIndex.add() refuses retired categories, and a pre-built index or
    # stub LLM returning a retired category cannot leak through categorize().
    assert c_live.index is not None
    c_live.index.add("FRESH KITCHEN PAYEE", 500, "Income:Mini's Kitchen")
    assert c_live.index.lookup("FRESH KITCHEN PAYEE", 500) == (None, 0.0, None)

    class _StubRetiredLLM:
        def classify(self, txns, allowed, examples=None):
            return {i: ("Income:Mini's Kitchen", "llm") for i in range(len(txns))}

    prebuilt = CategoryIndex().build(
        [
            {
                "description": "PREBUILT RETIRED",
                "amount": 300,
                "category": "Income:Mini's Kitchen",
            }
        ]
    )
    c_prebuilt = Categorizer(
        matchers_file=str(matchers),
        index=prebuilt,
        llm=_StubRetiredLLM(),  # type: ignore[arg-type]
        retired_categories=["income:mini's kitchen"],
    )
    t_pre = {"description": "PREBUILT RETIRED", "amount": 300, "account": "b"}
    c_prebuilt.categorize([t_pre])
    assert t_pre["category"] == "Uncategorized"


def test_credit_layered_precedence_and_smartbuy_non_collision(tmp_path):
    """Unrelated SmartBuy merchants never collide in refund matching, and
    non-Reversal exact history / fuzzy / LLM credit paths keep working."""
    from datetime import datetime

    from src.categorizer import (
        HIGH_VALUE_CREDIT_REMARK,
        _merchants_match,
        _refund_merchant_signature,
        _to_date,
    )

    assert _to_date(None) is None
    assert _to_date("not-a-date") is None
    assert not _merchants_match(
        _refund_merchant_signature("PHARMEASY VIA SMARTBUYMUMBAI"),
        _refund_merchant_signature("GYFTR VIA SMARTBUYMUMBAI"),
    )

    matchers = tmp_path / "m.json"
    matchers.write_text(
        json.dumps(
            [
                {
                    "category": "Expense:Medical",
                    "debit": False,
                    "override_history": True,
                    "description": ["the new india assurance"],
                },
                {
                    "category": "Reversal",
                    "debit": False,
                    "use_regex": True,
                    "description": [r"\brefund"],
                },
            ]
        )
    )
    stub = _StubLLM("Income:Other")
    c = Categorizer(matchers_file=str(matchers), llm=stub)
    c.build_index(
        [
            {
                "date": datetime(2026, 6, 1),
                "description": "GYFTR VIA SMARTBUYMUMBAI",
                "amount": -10000.0,
                "category": "Expense:Household",
                "account": "cc-hdfc-infiniametal",
            },
            {
                "date": datetime(2026, 6, 2),
                "description": "ACME ROYALTY DIVIDEND",
                "amount": 3000.0,
                "category": "Income:Royalty",
                "account": "bank-hdfc-karti",
            },
            {
                "date": datetime(2026, 6, 3),
                "description": "NOVEL CREDIT PAYOUT ALPHA",
                "amount": 2000.0,
                "category": "Expense:Gifts",
                "account": "bank-hdfc-karti",
            },
            {
                "date": datetime(2026, 6, 4),
                "description": "NOVEL CREDIT PAYOUT ALPHA",
                "amount": 2000.0,
                "category": "Expense:Gifts",
                "account": "bank-hdfc-karti",
            },
            {
                "date": datetime(2026, 6, 5),
                "description": "NOVEL CREDIT PAYOUT ALPHA",
                "amount": 2000.0,
                "category": "Expense:Gifts",
                "account": "bank-hdfc-karti",
            },
        ]
    )
    txns = [
        # Exact non-Reversal credit hit wins
        {
            "date": datetime(2026, 6, 10),
            "description": "ACME ROYALTY DIVIDEND",
            "amount": 3000.0,
            "account": "bank-hdfc-karti",
        },
        # Unrelated SmartBuy merchant credit must NOT collide with GyFTR debit
        {
            "date": datetime(2026, 6, 12),
            "description": "PHARMEASY VIA SMARTBUYMUMBAI",
            "amount": 6000.0,
            "account": "cc-hdfc-infiniametal",
        },
        # Fuzzy credit hit
        {
            "date": datetime(2026, 6, 15),
            "description": "NOVEL CREDIT PAYOUT ALPHA BONUS",
            "amount": 2000.0,
            "account": "bank-hdfc-karti",
        },
        # Medical claim override rule wins & is not flagged
        {
            "date": datetime(2026, 6, 16),
            "description": "NEFT CR-THE NEW INDIA ASSURANCE COMPANY LIMITED",
            "amount": 7580.0,
            "account": "bank-hdfc-karti",
        },
    ]
    c.categorize(txns)
    assert txns[0]["category"] == "Income:Royalty"
    assert txns[1]["category"] == "Income:Other"
    assert HIGH_VALUE_CREDIT_REMARK not in str(txns[1].get("remarks", ""))
    assert txns[2]["category"] == "Expense:Gifts"
    assert txns[2]["remarks"] == LOWCONF_REMARK
    assert txns[3]["category"] == "Expense:Medical"
    assert not txns[3].get("remarks")
