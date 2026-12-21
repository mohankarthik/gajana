# tests/test_categorizer.py
from __future__ import annotations

import json
import logging
from typing import Any, Dict, List

import pytest

from src.categorizer import Categorizer
from src.constants import DEFAULT_CATEGORY


@pytest.fixture(autouse=True)
def mock_log_and_exit(mocker):
    """Mocks utils.log_and_exit to prevent test termination and allow assertion."""
    return mocker.patch("src.categorizer.log_and_exit", side_effect=SystemExit)


@pytest.fixture
def mock_matchers_file(tmp_path):
    """Creates a temporary matchers.json file and returns its path."""
    matchers_content = []
    file_path = tmp_path / "matchers.json"
    with open(file_path, "w") as f:
        json.dump(matchers_content, f)
    return str(file_path)  # Return as string, as open() expects


@pytest.fixture
def sample_transactions() -> List[Dict[str, Any]]:
    return [
        {
            "description": "Payment to Zomato",
            "amount": -500.00,
            "account": "cc-hdfc-infiniametal",
        },
        {
            "description": "Salary Credit",
            "amount": 50000.00,
            "account": "bank-hdfc-primary",
        },
        {
            "description": "AMAZON PAYMENTS INDIA",
            "amount": -1200.00,
            "account": "cc-icici-amazonpay",
        },
        {
            "description": "ATM WITHDRAWAL",
            "amount": -2000.00,
            "account": "bank-axis-primary",
        },
        {
            "description": "Unknown random stuff",
            "amount": -100.00,
            "account": "cc-axis-neo",
        },
        {
            "description": "Regex Target 123",
            "amount": -50.00,
            "account": "bank-axis-secondary",
        },
    ]


def write_matchers(file_path: str, matchers_data: List[Dict[str, Any]]):
    with open(file_path, "w") as f:
        json.dump(matchers_data, f)


# --- Tests for __init__ ---


def test_categorizer_init_success(mock_matchers_file):
    """Test successful initialization with a valid (empty) matchers file."""
    write_matchers(mock_matchers_file, [{"category": "Test", "description": ["test"]}])
    categorizer = Categorizer(matchers_file=mock_matchers_file)
    assert len(categorizer.matchers) == 1
    assert categorizer.matchers[0]["category"] == "Test"


def test_categorizer_init_file_not_found(mock_log_and_exit, caplog):
    """Test __init__ when matchers file is not found."""
    with pytest.raises(SystemExit):  # Expect log_and_exit to cause SystemExit
        Categorizer(matchers_file="non_existent_file.json")
    mock_log_and_exit.assert_called_once()
    # Check if the logger passed to log_and_exit was the categorizer's logger
    # and if the message was correct.
    args, _ = mock_log_and_exit.call_args
    assert "Matchers file not found" in args[1]  # args[1] is the message
    assert isinstance(args[0], logging.Logger)  # args[0] is the logger instance


def test_categorizer_init_json_decode_error(mock_matchers_file, mock_log_and_exit):
    """Test __init__ with a malformed JSON file."""
    with open(mock_matchers_file, "w") as f:
        f.write("this is not json")
    with pytest.raises(SystemExit):
        Categorizer(matchers_file=mock_matchers_file)
    mock_log_and_exit.assert_called_once()
    args, _ = mock_log_and_exit.call_args
    assert "Error loading or validating matchers file" in args[1]


def test_categorizer_init_matchers_not_a_list(mock_matchers_file, mock_log_and_exit):
    """Test __init__ when matchers JSON root is not a list."""
    write_matchers(mock_matchers_file, {"not_a_list": "value"})  # Root is a dict
    with pytest.raises(SystemExit):
        Categorizer(matchers_file=mock_matchers_file)
    mock_log_and_exit.assert_called_once()
    args, _ = mock_log_and_exit.call_args
    assert (
        "Error loading or validating matchers file" in args[1]
    )  # Catches AssertionError


# --- Tests for categorize method ---


def test_categorize_no_matchers_loaded(
    mock_matchers_file, sample_transactions, mock_log_and_exit
):
    """Test categorize when no matchers are loaded (e.g., init failed softly or empty list)."""
    # Simulate no matchers by providing an empty list
    write_matchers(mock_matchers_file, [])
    categorizer = Categorizer(matchers_file=mock_matchers_file)
    categorizer.matchers = []  # Explicitly empty matchers after init for this test

    with pytest.raises(SystemExit):
        categorizer.categorize(sample_transactions)
    mock_log_and_exit.assert_called_with(
        logging.getLogger(
            "src.categorizer"
        ),  # or categorizer.logger if it's an instance var
        "No valid matchers loaded. Assigning default category to all transactions.",
    )


def test_categorize_simple_description_match_debit(
    mock_matchers_file, sample_transactions
):
    matchers = [{"category": "Food", "description": ["zomato"], "debit": True}]
    write_matchers(mock_matchers_file, matchers)
    categorizer = Categorizer(matchers_file=mock_matchers_file)
    result = categorizer.categorize([sample_transactions[0]])
    assert result[0]["category"] == "Food"


def test_categorize_simple_description_match_credit(
    mock_matchers_file, sample_transactions
):
    matchers = [
        {"category": "Salary", "description": ["salary credit"], "debit": False}
    ]
    write_matchers(mock_matchers_file, matchers)
    categorizer = Categorizer(matchers_file=mock_matchers_file)
    result = categorizer.categorize([sample_transactions[1]])
    assert result[0]["category"] == "Salary"


def test_categorize_account_match(mock_matchers_file, sample_transactions):
    matchers = [
        {
            "category": "Online Shopping",
            "description": ["amazon"],
            "account": "cc-icici-amazonpay",
        }
    ]
    write_matchers(mock_matchers_file, matchers)
    categorizer = Categorizer(matchers_file=mock_matchers_file)
    result = categorizer.categorize([sample_transactions[2]])
    assert result[0]["category"] == "Online Shopping"


def test_categorize_regex_match(mock_matchers_file, sample_transactions):
    matchers = [
        {"category": "Regex Matched", "description": [r"target \d+"], "use_regex": True}
    ]
    write_matchers(mock_matchers_file, matchers)
    categorizer = Categorizer(matchers_file=mock_matchers_file)
    result = categorizer.categorize([sample_transactions[5]])
    assert result[0]["category"] == "Regex Matched"


def test_categorize_no_match(mock_matchers_file, sample_transactions):
    matchers = [{"category": "Specific", "description": ["non_existent_keyword"]}]
    write_matchers(mock_matchers_file, matchers)
    categorizer = Categorizer(matchers_file=mock_matchers_file)
    result = categorizer.categorize([sample_transactions[4]])  # "Unknown random stuff"
    assert result[0]["category"] == DEFAULT_CATEGORY


def test_categorize_empty_transactions_list(mock_matchers_file):
    write_matchers(mock_matchers_file, [{"category": "Test", "description": ["test"]}])
    categorizer = Categorizer(matchers_file=mock_matchers_file)
    result = categorizer.categorize([])
    assert result == []


def test_categorize_transaction_missing_amount(mock_matchers_file, mock_log_and_exit):
    tx_missing_amount = {"description": "test", "account": "test-acc"}
    write_matchers(mock_matchers_file, [{"category": "Test", "description": ["test"]}])
    categorizer = Categorizer(matchers_file=mock_matchers_file)
    with pytest.raises(SystemExit):
        categorizer.categorize([tx_missing_amount])
    args, _ = mock_log_and_exit.call_args
    assert "missing keys" in args[1]


def test_categorize_transaction_unparsable_amount(
    mock_matchers_file, mock_log_and_exit
):
    tx_bad_amount = {
        "description": "test",
        "amount": "not-a-float",
        "account": "test-acc",
    }
    write_matchers(mock_matchers_file, [{"category": "Test", "description": ["test"]}])
    categorizer = Categorizer(matchers_file=mock_matchers_file)
    with pytest.raises(SystemExit):
        categorizer.categorize([tx_bad_amount])
    args, _ = mock_log_and_exit.call_args
    assert "Could not determine debit/credit" in args[1]


def test_categorize_matcher_invalid_description_format(
    mock_matchers_file, sample_transactions, mock_log_and_exit
):
    matchers = [{"category": "Error Test", "description": "not_a_list_of_strings"}]
    write_matchers(mock_matchers_file, matchers)
    categorizer = Categorizer(matchers_file=mock_matchers_file)
    with pytest.raises(SystemExit):
        categorizer.categorize([sample_transactions[0]])
    args, _ = mock_log_and_exit.call_args
    assert "Matcher has invalid 'description' format" in args[1]


def test_categorize_matcher_invalid_regex_pattern(
    mock_matchers_file, sample_transactions, mock_log_and_exit
):
    matchers = [
        {
            "category": "Regex Error",
            "description": ["*invalid_regex("],
            "use_regex": True,
        }
    ]
    write_matchers(mock_matchers_file, matchers)
    categorizer = Categorizer(matchers_file=mock_matchers_file)
    with pytest.raises(SystemExit):
        categorizer.categorize([sample_transactions[0]])
    args, _ = mock_log_and_exit.call_args
    assert "Invalid regex pattern in matcher" in args[1]


def test_categorize_first_matching_rule_applies(
    mock_matchers_file, sample_transactions
):
    matchers = [
        {"category": "Food First", "description": ["zomato"], "debit": True},
        {"category": "Generic Expense", "description": ["payment"], "debit": True},
    ]
    write_matchers(mock_matchers_file, matchers)
    categorizer = Categorizer(matchers_file=mock_matchers_file)
    # Transaction "Payment to Zomato"
    result = categorizer.categorize([sample_transactions[0]])
    assert result[0]["category"] == "Food First"


def test_categorize_case_insensitivity_description(
    mock_matchers_file, sample_transactions
):
    matchers = [
        {
            "category": "Food",
            "description": ["ZOMATO"],
            "debit": True,
        }  # Uppercase matcher
    ]
    write_matchers(mock_matchers_file, matchers)
    categorizer = Categorizer(matchers_file=mock_matchers_file)
    # Transaction "Payment to Zomato" (lowercase in description)
    result = categorizer.categorize([sample_transactions[0]])
    assert result[0]["category"] == "Food"


def test_categorize_case_insensitivity_account(mock_matchers_file):
    matchers = [
        {
            "category": "Test Account",
            "description": ["test"],
            "account": "CC-HDFC-TEST",
        }  # Uppercase account in matcher
    ]
    write_matchers(mock_matchers_file, matchers)
    categorizer = Categorizer(matchers_file=mock_matchers_file)
    test_txn = [
        {"description": "test desc", "amount": -100, "account": "cc-hdfc-test"}
    ]  # Lowercase account in txn
    result = categorizer.categorize(test_txn)
    assert result[0]["category"] == "Test Account"


def test_atm_withdrawal_beats_merchant_name_in_the_atm_location():
    """A withdrawal at a hospital ATM is cash, not a medical expense.

    The category drives the cash mirror, so losing Transfer:Cash here means the
    withdrawal never reaches the Cash tab (bank-axis-karti, Jul-2026).
    """
    from src.categorizer import Categorizer

    categorizer = Categorizer()
    txn = {
        "description": "ATM WITHDRAWAL : YBL MANIPAL HSPTL-ANGALORE",
        "account": "bank-axis-karti",
    }
    assert categorizer._match_rules(txn, is_debit=True) == "Transfer:Cash"
    assert (
        categorizer._match_rules(
            {"description": "ATM-CASH/+YBL MANIPAL HSPTL/BANGALORE", "account": "x"},
            is_debit=True,
        )
        == "Transfer:Cash"
    )
    # A withdrawal *fee* is a charge; mirroring it would invent cash.
    assert (
        categorizer._match_rules(
            {"description": "ATM W/D Chrgs Incl GST", "account": "x"}, is_debit=True
        )
        != "Transfer:Cash"
    )


def test_icici_card_bill_is_booked_as_transfer():
    """The Amazon Pay ICICI card now has an automated statement feed (Jul 2026+),
    so its HDFC standing-instruction bill payment is a credit card transfer
    (not spend, which would double-count itemized CC rows) — and must beat
    Layer-1 exact history built from older pre-Jul-2026 Expense:Household rows.

    The pattern stays tight: 'ICICI Bank' appears in hundreds of unrelated
    UPI descriptions, so it keys on the standing-instruction reference instead.
    """
    from src.categorizer import Categorizer

    categorizer = Categorizer(matchers_file="data/matchers.example.json")
    # Build Layer-1 history populated with older Expense:Household SI rows that
    # normalize to the exact same key as new ICICI SI bill payments.
    history = [
        {
            "description": f"SI HGALP07382100359684{i} ICICI C-27/0{i}/26Value Dt 27/0{i}/2026",
            "amount": -5000.0,
            "category": "Expense:Household",
            "account": "bank-hdfc-karti",
        }
        for i in range(1, 7)
    ]
    categorizer.build_index(history, enable_llm=False)

    bill = {
        "description": "SI HGALP073821003596845 ICICI C-27/12/26Value Dt 27/12/2026",
        "amount": -26221.14,
        "account": "bank-hdfc-karti",
    }
    categorizer.categorize([bill])
    assert bill["category"] == "Transfer:Credit Card"

    # ...and must not swallow ordinary payments routed through ICICI.
    for other in (
        "UPI/P2M/657863952538/SWIGGY /UPI/ICICI Bank",
        "NEFT DR-ICIC0000605-AMIT KUMAR SINGH-SANDOZ - MUM",
    ):
        assert (
            categorizer._match_rules(
                {"description": other, "account": "x"}, is_debit=True
            )
            != "Transfer:Credit Card"
        )


def test_automobile_car_regex_ignores_truncated_health_car():
    """Truncated 'HEALTH CAR' must not match Expense:Automobile's car regex."""
    categorizer = Categorizer(matchers_file="data/matchers.example.json")

    truncated = [
        {
            "description": "UPI-EASY HOME HEALTH CAR-8152018533-1@ okbizaxis",
            "amount": -1500.0,
            "account": "bank-hdfc-primary",
        }
    ]
    categorizer.categorize(truncated)
    assert truncated[0]["category"] != "Expense:Automobile"

    for desc in ("HPCL FUEL STATION", "CAR WASH BANGALORE"):
        txn = [{"description": desc, "amount": -900.0, "account": "bank-hdfc-primary"}]
        categorizer.categorize(txn)
        assert txn[0]["category"] == "Expense:Automobile", desc


def test_local_travel_excludes_kolar_and_uber_eats(mock_matchers_file):
    """Word-bounded ola and uber-eats exclusion prevent Local Travel false positives."""
    categorizer = Categorizer(matchers_file="data/matchers.example.json")

    kolar = [
        {
            "description": "RAZ*Kolar Mangoes Kolar",
            "amount": -800.0,
            "account": "cc-hdfc-test",
        }
    ]
    categorizer.categorize(kolar)
    assert kolar[0]["category"] != "Expense:Local Travel"

    # Build Layer-1 history that wrongly classifies Uber Eats as Local Travel to
    # confirm override_history on Expense:Dining wins.
    history = [
        {
            "description": "UBER *EATSHELP.UBER.",
            "amount": -450.0,
            "category": "Expense:Local Travel",
            "account": "cc-hdfc-test",
        }
    ]
    categorizer.build_index(history, enable_llm=False)

    uber_eats = [
        {
            "description": "UBER *EATSHELP.UBER.",
            "amount": -450.0,
            "account": "cc-hdfc-test",
        },
        {
            "description": "UBEREATS ORDER",
            "amount": -350.0,
            "account": "cc-hdfc-test",
        },
    ]
    categorizer.categorize(uber_eats)
    assert uber_eats[0]["category"] == "Expense:Dining"
    assert uber_eats[1]["category"] == "Expense:Dining"

    # Verify the Local Travel regex itself excludes both 'UBER *EATS' and 'UBER *EATSHELP.UBER.'.
    local_travel_rules = [
        m for m in categorizer.matchers if m["category"] == "Expense:Local Travel"
    ]
    write_matchers(mock_matchers_file, local_travel_rules)
    travel_only = Categorizer(matchers_file=mock_matchers_file)
    for eats_desc in ("UBER *EATS", "UBER *EATSHELP.UBER."):
        assert (
            travel_only._match_rules(
                {"description": eats_desc, "account": "cc-hdfc-test"}, is_debit=True
            )
            is None
        ), eats_desc

    for desc in ("UBER INDIA SYSTEMS PRINOIDA", "OLACABS BANGALORE"):
        txn = [{"description": desc, "amount": -300.0, "account": "cc-hdfc-test"}]
        categorizer.categorize(txn)
        assert txn[0]["category"] == "Expense:Local Travel", desc


def test_credit_card_overpayment_refunds_booked_as_transfer(mock_matchers_file):
    """CC overpayment/credit-balance refunds stay Transfer:Credit Card for both
    debits and credits, beating both Layer-1 history and a Reversal refund rule."""
    with open("data/matchers.example.json", "r", encoding="utf-8") as f:
        matchers = json.load(f)
    matchers.append(
        {
            "category": "Reversal",
            "debit": False,
            "use_regex": True,
            "description": [r"\brefund"],
        }
    )
    write_matchers(mock_matchers_file, matchers)

    categorizer = Categorizer(matchers_file=mock_matchers_file)
    categorizer.build_index(
        [
            {
                "description": "EXC PYT REFUND TO AC 1252",
                "amount": -5000.0,
                "category": "Expense:Household",
                "account": "cc-icici-test",
            },
            {
                "description": "CREDIT BALANCE REFUND 1590000000699060-1004",
                "amount": 5000.0,
                "category": "Reversal",
                "account": "bank-hdfc-test",
            },
        ],
        enable_llm=False,
    )

    txns = [
        {
            "description": "EXC PYT REFUND TO AC 1252",
            "amount": -5000.0,
            "account": "cc-icici-test",
        },
        {
            "description": "CREDIT BALANCE REFUND 1590000000699060-1004",
            "amount": 5000.0,
            "account": "bank-hdfc-test",
        },
        {
            "description": "REFUND FROM STORE",
            "amount": 250.0,
            "account": "cc-icici-test",
        },
    ]
    categorizer.categorize(txns)
    assert txns[0]["category"] == "Transfer:Credit Card"
    assert txns[1]["category"] == "Transfer:Credit Card"
    assert txns[2]["category"] == "Reversal"


# --- Slice 1: refund matching, GyFTR override rules & review guards ---


def test_refund_matches_historical_and_same_batch_hdfc_debits(mock_matchers_file):
    """Same-statement and historical refunds match HDFC EMI / Ref# variants and
    beat historical Reversal entries."""
    from datetime import datetime

    from src.categorizer import REFUND_MATCH_PREFIX

    matchers = [
        {"category": "Vacation:Lodging", "debit": True, "description": ["sb ct hotel"]},
        {"category": "Expense:Medical", "debit": True, "description": ["pharmeasy"]},
        {
            "category": "Expense:Medical",
            "debit": False,
            "description": ["pharmeasy"],
        },
        {
            "category": "Reversal",
            "debit": False,
            "use_regex": True,
            "description": [r"\brefund", r"\bupiret-"],
        },
    ]
    write_matchers(mock_matchers_file, matchers)
    cat = Categorizer(matchers_file=mock_matchers_file)
    cat.build_index(
        [
            {
                "date": datetime(2026, 5, 15),
                "description": "EMI SB CT HOTELBANGALORE",
                "amount": -44256.0,
                "category": "Vacation:Lodging",
                "account": "cc-hdfc-infiniametal",
            },
            # Historical Reversal must NOT shadow refund matcher
            {
                "date": datetime(2026, 4, 1),
                "description": "SB CT HOTELBANGALORE",
                "amount": 44256.0,
                "category": "Reversal",
                "account": "cc-hdfc-infiniametal",
            },
        ]
    )

    txns = [
        # Refund appears BEFORE debit in same batch -> still matches!
        {
            "date": datetime(2026, 7, 19),
            "description": "PHARMEASY VIA SMARTBUYMUMBAI (Ref# VT262020075023030000118)",
            "amount": 10004.90,
            "account": "cc-hdfc-infiniametal",
        },
        {
            "date": datetime(2026, 7, 10),
            "description": "EMI PHARMEASY VIA SMARTBUYMUMBAI",
            "amount": -11386.36,
            "account": "cc-hdfc-infiniametal",
        },
        {
            "date": datetime(2026, 5, 21),
            "description": "SB CT HOTELBANGALORE",
            "amount": 44256.0,
            "account": "cc-hdfc-infiniametal",
        },
    ]
    cat.categorize(txns)
    assert txns[0]["category"] == "Expense:Medical"
    assert txns[0]["remarks"] == f"{REFUND_MATCH_PREFIX}2026-07-10"
    assert txns[2]["category"] == "Vacation:Lodging"
    assert txns[2]["remarks"] == f"{REFUND_MATCH_PREFIX}2026-05-15"


def test_pharmeasy_baby_refund_vs_fallback_medical_rule(mock_matchers_file):
    """PharmEasy refund inherits Expense:Baby when matched; falls back to
    Expense:Medical rule when no recent debit exists."""
    from datetime import date

    matchers = [
        {"category": "Expense:Medical", "debit": False, "description": ["pharmeasy"]},
        {
            "category": "Reversal",
            "debit": False,
            "use_regex": True,
            "description": [r"\brefund"],
        },
    ]
    write_matchers(mock_matchers_file, matchers)
    cat = Categorizer(matchers_file=mock_matchers_file)
    cat.build_index(
        [
            {
                "date": date(2026, 6, 1),
                "description": "PHARMEASY VIA SMARTBUYMUMBAI",
                "amount": -3500.0,
                "category": "Expense:Baby",
                "account": "cc-hdfc-infiniametal",
            }
        ]
    )

    txns = [
        {
            "date": "2026-06-10",
            "description": "PHARMEASY VIA SMARTBUYMUMBAI refund",
            "amount": 1200.0,
            "account": "cc-hdfc-infiniametal",
        },
        {
            "date": "2026-10-15",
            "description": "PHARMEASY VIA SMARTBUYMUMBAI refund",
            "amount": 8000.0,
            "account": "cc-hdfc-infiniametal",
        },
    ]
    cat.categorize(txns)
    assert txns[0]["category"] == "Expense:Baby"
    assert txns[1]["category"] == "Expense:Medical"
    assert not txns[1].get("remarks")


def test_refund_cross_account_and_exact_amount_and_bank_p2p_safety(mock_matchers_file):
    """Cross-account merchant refunds match; CC / UPIRET- exact-amount fallback
    matches within 30d (±₹50); plain P2P UPI bank credits do NOT false-match."""
    from datetime import datetime

    from src.categorizer import HIGH_VALUE_CREDIT_REMARK

    matchers = [
        {
            "category": "Reversal",
            "debit": False,
            "use_regex": True,
            "description": [r"\brefund", r"\bupiret-"],
        }
    ]
    write_matchers(mock_matchers_file, matchers)
    cat = Categorizer(matchers_file=mock_matchers_file)
    cat.build_index(
        [
            {
                "date": datetime(2026, 6, 15),
                "description": "PAYPAL *HARDWARE STORE",
                "amount": -16327.76,
                "category": "Expense:Electronics",
                "account": "cc-hdfc-infiniametal",
            },
            {
                "date": datetime(2026, 6, 20),
                "description": "MYSTERY GATEWAY X",
                "amount": -21050.00,
                "category": "Expense:Household",
                "account": "bank-hdfc-karti",
            },
            {
                "date": datetime(2026, 6, 25),
                "description": "UNKNOWN CC GATEWAY",
                "amount": -4200.00,
                "category": "Vacation:Travel",
                "account": "cc-hdfc-infiniametal",
            },
            {
                "date": datetime(2026, 6, 26),
                "description": "SWIGGY ORDER",
                "amount": -900.00,
                "category": "Expense:Dining",
                "account": "bank-hdfc-karti",
            },
        ]
    )

    txns = [
        # Cross-account merchant token match (PAYPAL)
        {
            "date": datetime(2026, 6, 29),
            "description": "NEFT Cr-CITI0100000-PAYPAL PAYMENTS PVT LTD",
            "amount": 16327.76,
            "account": "bank-hdfc-karti",
        },
        # Unrelated P2P UPI bank credit of matching amount must NOT false-match!
        {
            "date": datetime(2026, 6, 30),
            "description": "UPI-SREESH G-iamsreesh@okhdfcbank",
            "amount": 21050.68,
            "account": "bank-hdfc-karti",
        },
        # CC exact-amount fallback (±₹50) with mutated merchant name
        {
            "date": datetime(2026, 7, 10),
            "description": "SETTLEMENT CREDIT ACQ 9912",
            "amount": 4180.00,
            "account": "cc-hdfc-infiniametal",
        },
        # Bank UPIRET- credit matches same-account exact debit within 30d
        {
            "date": datetime(2026, 7, 1),
            "description": "UPIRET-654321-BUNDL",
            "amount": 900.00,
            "account": "bank-hdfc-karti",
        },
    ]
    cat.categorize(txns)
    assert txns[0]["category"] == "Expense:Electronics"
    assert txns[1]["category"] == DEFAULT_CATEGORY
    assert (
        HIGH_VALUE_CREDIT_REMARK in txns[1]["remarks"]
        or "REVIEW:" in txns[1]["remarks"]
    )
    assert txns[2]["category"] == "Vacation:Travel"
    assert txns[3]["category"] == "Expense:Dining"


def test_refund_ambiguous_multi_category_and_lookback_expiry(mock_matchers_file):
    """Ambiguous partial refunds across multiple categories and refunds older
    than the lookback window must fall back safely instead of guessing."""
    from datetime import datetime

    matchers = [
        {
            "category": "Reversal",
            "debit": False,
            "use_regex": True,
            "description": [r"\brefund"],
        }
    ]
    write_matchers(mock_matchers_file, matchers)
    cat = Categorizer(matchers_file=mock_matchers_file)
    cat.build_index(
        [
            {
                "date": datetime(2026, 5, 10),
                "description": "SB MMT HOTELBANGALORE",
                "amount": -20000.0,
                "category": "Vacation:Lodging",
                "account": "cc-hdfc-infiniametal",
            },
            {
                "date": datetime(2026, 5, 12),
                "description": "SB MMT HOTELBANGALORE",
                "amount": -15000.0,
                "category": "Expense:Gifts",
                "account": "cc-hdfc-infiniametal",
            },
            {
                "date": datetime(2026, 1, 1),
                "description": "INNOVATIVE RETAIL CONCEPTS",
                "amount": -3000.0,
                "category": "Bills:Groceries",
                "account": "cc-hdfc-infiniametal",
            },
        ]
    )

    txns = [
        # Partial refund matches two different categories -> ambiguous -> Reversal
        {
            "date": datetime(2026, 5, 20),
            "description": "SB MMT HOTELBANGALORE refund",
            "amount": 5000.0,
            "account": "cc-hdfc-infiniametal",
        },
        # Exact match >60d ago -> expired -> Reversal
        {
            "date": datetime(2026, 4, 1),
            "description": "INNOVATIVE RETAIL refund",
            "amount": 3000.0,
            "account": "cc-hdfc-infiniametal",
        },
        # Exact match resolves ambiguity cleanly when only one debit matches amount
        {
            "date": datetime(2026, 5, 21),
            "description": "SB MMT HOTELBANGALORE refund",
            "amount": 15000.0,
            "account": "cc-hdfc-infiniametal",
        },
    ]
    cat.categorize(txns)
    assert txns[0]["category"] == "Reversal"
    assert txns[1]["category"] == "Reversal"
    assert txns[2]["category"] == "Expense:Gifts"


def test_gyftr_and_medical_credit_rules_override_history():
    """GyFTR rules lock holding buckets and medical claim rules beat historical Reversal."""
    from datetime import datetime

    cat = Categorizer(matchers_file="data/matchers.example.json")
    cat.build_index(
        [
            {
                "date": datetime(2026, 6, 1),
                "description": "GYFTR VIA SMARTBUYNEW DELHI",
                "amount": -10000.0,
                "category": "Bills:Groceries",
                "account": "cc-hdfc-infiniametal",
            },
            {
                "date": datetime(2026, 6, 2),
                "description": "NEFT CR-HEALTH ASSURANCE CLAIM",
                "amount": 7580.0,
                "category": "Reversal",
                "account": "bank-hdfc-karti",
            },
        ]
    )

    from src.categorizer import AMBIGUOUS_MERCHANT_REMARK

    txns = [
        {
            "date": datetime(2026, 8, 1),
            "description": "GYFTR VIA SMARTBUYNEW DELHI",
            "amount": -12413.0,
            "account": "cc-hdfc-infiniametal",
        },
        {
            "date": datetime(2026, 8, 1),
            "description": "GYFTR VIA SMARTBUYNEW DELHI",
            "amount": -4000.0,
            "account": "cc-hdfc-infiniametal",
        },
        {
            "date": datetime(2026, 8, 1),
            "description": "GYFTR SMARTBUY",
            "amount": -10000.0,
            "account": "cc-hdfc-infiniametal",
        },
        {
            "date": datetime(2026, 8, 2),
            "description": "GYFTR COM BANGALORE",
            "amount": -9900.0,
            "account": "cc-hdfc-infiniametal",
        },
        {
            "date": datetime(2026, 8, 3),
            "description": "NEFT CR-HEALTH ASSURANCE CLAIM 2",
            "amount": 8390.0,
            "account": "bank-hdfc-karti",
        },
    ]
    cat.categorize(txns)
    assert txns[0]["category"] == "Expense:Household"
    assert txns[0]["remarks"] == AMBIGUOUS_MERCHANT_REMARK
    assert txns[1]["category"] == "Expense:Household"
    assert not txns[1].get("remarks")  # < ₹5,000 books quietly
    assert txns[2]["category"] == "Expense:Household"
    assert txns[2]["remarks"] == AMBIGUOUS_MERCHANT_REMARK
    assert txns[3]["category"] == "Bills:Groceries"
    assert not txns[3].get("remarks")  # gyftr com routes cleanly to Groceries
    assert txns[4]["category"] == "Expense:Medical"
    assert not txns[4].get("remarks")  # explicit medical-claim credit exempt


def test_refund_matcher_respects_protected_income_and_transfer_rules(
    mock_matchers_file,
):
    """Protected Transfer:Credit Card / Income:* / Investment Income:* rules win
    over refund matching even when a same-amount debit exists."""
    from datetime import datetime

    matchers = [
        {
            "category": "Transfer:Credit Card",
            "debit": False,
            "description": ["autopay rev"],
        },
        {
            "category": "Income:Interest",
            "debit": False,
            "description": ["int.pd"],
        },
        {
            "category": "Investment Income:Mutual Funds",
            "debit": False,
            "description": ["mf utilities"],
        },
    ]
    write_matchers(mock_matchers_file, matchers)
    cat = Categorizer(matchers_file=mock_matchers_file)
    cat.build_index(
        [
            {
                "date": datetime(2026, 6, 1),
                "description": "MF UTILITIES",
                "amount": -10000.0,
                "category": "Investment Expense:Mutual Funds",
                "account": "bank-hdfc-karti",
            },
            {
                "date": datetime(2026, 6, 2),
                "description": "INT.PD",
                "amount": -5000.0,
                "category": "Expense:Charges",
                "account": "bank-hdfc-karti",
            },
            {
                "date": datetime(2026, 6, 3),
                "description": "AUTOPAY REV",
                "amount": -12000.0,
                "category": "Expense:Household",
                "account": "cc-hdfc-infiniametal",
            },
        ]
    )

    txns = [
        {
            "date": datetime(2026, 6, 10),
            "description": "AUTOPAY REV",
            "amount": 12000.0,
            "account": "cc-hdfc-infiniametal",
        },
        {
            "date": datetime(2026, 6, 11),
            "description": "INT.PD",
            "amount": 5000.0,
            "account": "bank-hdfc-karti",
        },
        {
            "date": datetime(2026, 6, 12),
            "description": "MF UTILITIES",
            "amount": 10000.0,
            "account": "bank-hdfc-karti",
        },
    ]
    cat.categorize(txns)
    assert txns[0]["category"] == "Transfer:Credit Card"
    assert txns[1]["category"] == "Income:Interest"
    assert txns[2]["category"] == "Investment Income:Mutual Funds"
    for t in txns:
        assert not t.get("remarks")


def test_review_guards_thresholds_and_addon_preservation(mock_matchers_file):
    """High-value credits/debits, lodging-as-Dining, Google IT reimbursements,
    and PharmEasy >= ₹2,000 get REVIEW remarks while preserving addon: tags."""
    from datetime import datetime

    from src.categorizer import (
        AMBIGUOUS_MERCHANT_REMARK,
        CORP_REIMBURSE_REMARK,
        DINING_LODGING_REMARK,
        HIGH_VALUE_CREDIT_REMARK,
        HIGH_VALUE_DEBIT_REMARK,
    )

    matchers = [
        {
            "category": "Expense:Dining",
            "debit": True,
            "description": ["holiday inn", "grand hotel", "restaurant"],
        },
        {
            "category": "Expense:Household",
            "debit": True,
            "description": ["gyftr", "ikea home"],
        },
        {"category": "Expense:Medical", "debit": True, "description": ["pharmeasy"]},
        {"category": "Income:Interest", "debit": False, "description": ["int.pd"]},
        {
            "category": "Reversal",
            "debit": False,
            "description": ["google it services", "p vydehi"],
        },
    ]
    write_matchers(mock_matchers_file, matchers)
    cat = Categorizer(
        matchers_file=mock_matchers_file,
        addon_cards={
            "primary_cardholders": ["Primary"],
            "users": [
                {
                    "id": "partner",
                    "label": "Partner",
                    "cardholder_patterns": ["Partner"],
                    "reimburse": False,
                }
            ],
        },
    )
    cat.build_index([])

    txns = [
        # 1. Lodging keyword in Dining (even under 15k) -> lodging/event remark
        {
            "date": datetime(2026, 7, 1),
            "description": "GRAND HOTEL BANGALORE",
            "amount": -4500.0,
            "account": "cc-hdfc-infiniametal",
        },
        # 1b. High-value Holiday Inn Express in Dining (>= 15k) -> high-value spend remark
        {
            "date": datetime(2026, 7, 1),
            "description": "HOLIDAY INN EXPRESS",
            "amount": -91000.0,
            "account": "cc-hdfc-infiniametal",
        },
        # 2. GyFTR SmartBuy >= 5k, preserving addon:Partner (ambiguous merchant remark)
        {
            "date": datetime(2026, 7, 2),
            "description": "GYFTR VIA SMARTBUY",
            "amount": -30826.0,
            "account": "cc-hdfc-infiniametal",
            "remarks": "addon:Partner",
        },
        # 2b. High-value non-GyFTR Household >= 15k -> HIGH_VALUE_DEBIT_REMARK
        {
            "date": datetime(2026, 7, 2),
            "description": "IKEA HOME",
            "amount": -22000.0,
            "account": "cc-hdfc-infiniametal",
        },
        # 3. High-value non-watched Expense:Medical (non-PharmEasy) -> NOT flagged
        {
            "date": datetime(2026, 7, 3),
            "description": "MANIPAL HOSPITAL",
            "amount": -25000.0,
            "account": "cc-hdfc-infiniametal",
        },
        # 4. PharmEasy >= 2000 -> flagged
        {
            "date": datetime(2026, 7, 4),
            "description": "PHARMEASY VIA SMARTBUY",
            "amount": -2400.0,
            "account": "cc-hdfc-infiniametal",
        },
        # 5. PharmEasy < 2000 -> NOT flagged
        {
            "date": datetime(2026, 7, 5),
            "description": "PHARMEASY VIA SMARTBUY",
            "amount": -1200.0,
            "account": "cc-hdfc-infiniametal",
        },
        # 6. Non-salary Google IT Services credit -> flagged
        {
            "date": datetime(2026, 7, 6),
            "description": "NEFT CR-GOOGLE IT SERVICES INDIA PVT LTD INTERNET REIMBURSEMENT",
            "amount": 17994.0,
            "account": "bank-hdfc-karti",
        },
        # 7. Unmatched P2P credit >= 5000 -> flagged
        {
            "date": datetime(2026, 7, 7),
            "description": "UPI-P VYDEHI",
            "amount": 42000.0,
            "account": "bank-hdfc-karti",
        },
        # 8. Protected Income credit >= 5000 -> NOT flagged
        {
            "date": datetime(2026, 7, 8),
            "description": "INT.PD",
            "amount": 15000.0,
            "account": "bank-hdfc-karti",
        },
    ]
    cat.build_index(
        [
            {
                "date": datetime(2026, 6, 1),
                "description": "MANIPAL HOSPITAL",
                "amount": -5000.0,
                "category": "Expense:Medical",
                "account": "cc-hdfc-infiniametal",
            }
        ]
    )
    cat.categorize(txns)

    assert txns[0]["remarks"] == DINING_LODGING_REMARK
    assert txns[1]["remarks"] == HIGH_VALUE_DEBIT_REMARK
    assert txns[2]["remarks"] == f"addon:Partner; {AMBIGUOUS_MERCHANT_REMARK}"
    assert txns[3]["remarks"] == HIGH_VALUE_DEBIT_REMARK
    assert not txns[4].get("remarks")
    assert txns[5]["remarks"] == AMBIGUOUS_MERCHANT_REMARK
    assert not txns[6].get("remarks")
    assert txns[7]["remarks"] == CORP_REIMBURSE_REMARK
    assert txns[8]["remarks"] == HIGH_VALUE_CREDIT_REMARK
    assert not txns[9].get("remarks")


def test_parse_categorizer_guards_handles_invalid_and_overrides():
    """Verify guard parsing covers invalid inputs and partial overrides cleanly."""
    from src.settings import DEFAULT_CATEGORIZER_GUARDS, _parse_categorizer_guards

    assert _parse_categorizer_guards(None) == DEFAULT_CATEGORIZER_GUARDS
    assert _parse_categorizer_guards("bad") == DEFAULT_CATEGORIZER_GUARDS
    custom = _parse_categorizer_guards(
        {
            "refund_lookback_days": 90,
            "refund_exact_amount_days": "oops",
            "refund_amount_tolerance": True,
            "high_value_credit_threshold": 10000,
            "high_value_debit_threshold": "bad",
            "high_value_debit_categories": "not-a-list",
            "dining_lodging_keywords": ["hotel", "  "],
            "ambiguous_merchant_thresholds": {
                "PharmEasy": 3000,
                "bad": "nope",
                "skip_bool": True,
                "": 100,
            },
        }
    )
    assert custom["refund_lookback_days"] == 90
    assert custom["refund_exact_amount_days"] == 30
    assert custom["refund_amount_tolerance"] == 50.0
    assert custom["high_value_credit_threshold"] == 10000.0
    assert custom["high_value_debit_threshold"] == 15000.0
    assert (
        custom["high_value_debit_categories"]
        == DEFAULT_CATEGORIZER_GUARDS["high_value_debit_categories"]
    )
    assert custom["dining_lodging_keywords"] == ["hotel"]
    assert custom["ambiguous_merchant_thresholds"] == {"pharmeasy": 3000.0}
    bad_merch = _parse_categorizer_guards({"ambiguous_merchant_thresholds": "bad"})
    assert (
        bad_merch["ambiguous_merchant_thresholds"]
        == DEFAULT_CATEGORIZER_GUARDS["ambiguous_merchant_thresholds"]
    )


def test_refund_matcher_critic_regressions(mock_matchers_file):
    """Covers: (1) non-protected exact credit history must not shadow refund matching;
    (2) bank P2P UPI sharing @okhdfcbank never false-matches; (3) NEFT sharing
    account-holder surname never false-matches; (4) Step-3 amount-only >= 5k gets REVIEW.
    """
    from datetime import datetime

    from src.categorizer import HIGH_VALUE_CREDIT_REMARK, REFUND_MATCH_PREFIX

    matchers = [
        {
            "category": "Reversal",
            "debit": False,
            "use_regex": True,
            "description": [r"\brefund"],
        }
    ]
    write_matchers(mock_matchers_file, matchers)
    cat = Categorizer(matchers_file=mock_matchers_file)
    cat.build_index(
        [
            # Earlier PHARMEASY auto-matched credit (must NOT pollute Layer-1 exact history)
            {
                "date": datetime(2026, 4, 1),
                "description": "PHARMEASY VIA SMARTBUYMUMBAI (Ref# VT111)",
                "amount": 1000.0,
                "category": "Expense:Baby",
                "account": "cc-hdfc-infiniametal",
                "remarks": "auto-refund-match:2026-03-25",
            },
            # Recent PHARMEASY Medical debit
            {
                "date": datetime(2026, 7, 10),
                "description": "EMI PHARMEASY VIA SMARTBUYMUMBAI",
                "amount": -5000.0,
                "category": "Expense:Medical",
                "account": "cc-hdfc-infiniametal",
            },
            # Rent UPI debit on @okhdfcbank
            {
                "date": datetime(2026, 7, 1),
                "description": "UPI-LANDLORD-owner@okhdfcbank-HDFC0000123-RENT",
                "amount": -60000.0,
                "category": "Expense:Housing",
                "account": "bank-hdfc-karti",
            },
            # Unrelated NEFT debit containing account holder name
            {
                "date": datetime(2026, 7, 2),
                "description": "NEFT DR-ICIC0000605-RANDOM VENDOR-MOHAN KARTHIK PERUMAL-REF1",
                "amount": -25000.0,
                "category": "Expense:Household",
                "account": "bank-hdfc-karti",
            },
            # Recent CC debit for Step-3 amount-only fallback test (>= 5k)
            {
                "date": datetime(2026, 7, 12),
                "description": "OBSCURE TRAVEL PORTAL",
                "amount": -7500.0,
                "category": "Vacation:Travel",
                "account": "cc-hdfc-infiniametal",
            },
        ]
    )
    txns = [
        {
            "date": datetime(2026, 7, 15),
            "description": "PHARMEASY VIA SMARTBUYMUMBAI (Ref# VT222)",
            "amount": 5000.0,
            "account": "cc-hdfc-infiniametal",
        },
        {
            "date": datetime(2026, 7, 15),
            "description": "UPI-FRIEND-friend@okhdfcbank-HDFC0000999-SPLIT",
            "amount": 40000.0,
            "account": "bank-hdfc-karti",
        },
        {
            "date": datetime(2026, 7, 16),
            "description": "NEFT CR-UTIB0000004-OTHER CORP-MOHAN KARTHIK PERUMAL-REF2",
            "amount": 25000.0,
            "account": "bank-hdfc-karti",
        },
        {
            "date": datetime(2026, 7, 18),
            "description": "SETTLEMENT CREDIT ACQ 8888",
            "amount": 7500.0,
            "account": "cc-hdfc-infiniametal",
        },
    ]
    cat.categorize(txns)

    assert txns[0]["category"] == "Expense:Medical"
    assert txns[0]["remarks"] == f"{REFUND_MATCH_PREFIX}2026-07-10"
    assert txns[1]["category"] == DEFAULT_CATEGORY
    assert "REVIEW:" in txns[1]["remarks"]
    assert txns[2]["category"] == DEFAULT_CATEGORY
    assert "REVIEW:" in txns[2]["remarks"]
    assert txns[3]["category"] == "Vacation:Travel"
    assert txns[3]["remarks"] == (
        f"{REFUND_MATCH_PREFIX}2026-07-12; {HIGH_VALUE_CREDIT_REMARK}"
    )


def test_manual_exact_credit_history_beats_refund_and_non_override_rules(
    mock_matchers_file,
):
    """Hand-corrected non-Reversal exact credit history (without auto-refund-match
    remark) must beat both refund matching (including Step 3) and non-override rules."""
    from datetime import datetime

    matchers = [
        {"category": "Expense:Medical", "debit": False, "description": ["pharmacy"]},
        {
            "category": "Reversal",
            "debit": False,
            "use_regex": True,
            "description": [r"\brefund"],
        },
    ]
    write_matchers(mock_matchers_file, matchers)
    cat = Categorizer(matchers_file=mock_matchers_file)
    cat.build_index(
        [
            # Manual non-Reversal credit history (no auto-refund-match: remark)
            {
                "date": datetime(2026, 5, 1),
                "description": "APOLLO PHARMACY REIMBURSEMENT",
                "amount": 3200.0,
                "category": "Expense:Baby",
                "account": "cc-hdfc-infiniametal",
            },
            # Recent same-amount debit that would otherwise win via Step 1 or Step 3
            {
                "date": datetime(2026, 7, 10),
                "description": "APOLLO PHARMACY REIMBURSEMENT",
                "amount": -3200.0,
                "category": "Expense:Medical",
                "account": "cc-hdfc-infiniametal",
            },
            {
                "date": datetime(2026, 7, 12),
                "description": "UNRELATED DEBIT",
                "amount": -1500.0,
                "category": "Vacation:Travel",
                "account": "cc-hdfc-infiniametal",
            },
            {
                "date": datetime(2026, 4, 2),
                "description": "ACME LOYALTY CREDIT",
                "amount": 1500.0,
                "category": "Expense:Gifts",
                "account": "cc-hdfc-infiniametal",
            },
        ]
    )
    txns = [
        {
            "date": datetime(2026, 7, 15),
            "description": "APOLLO PHARMACY REIMBURSEMENT",
            "amount": 3200.0,
            "account": "cc-hdfc-infiniametal",
        },
        {
            "date": datetime(2026, 7, 16),
            "description": "ACME LOYALTY CREDIT",
            "amount": 1500.0,
            "account": "cc-hdfc-infiniametal",
        },
    ]
    cat.categorize(txns)
    assert txns[0]["category"] == "Expense:Baby"
    assert not txns[0].get("remarks")
    assert txns[1]["category"] == "Expense:Gifts"
    assert not txns[1].get("remarks")


def test_refund_matcher_rejects_stopword_and_noise_only_credits(mock_matchers_file):
    """Noise/stopword-only credit descriptions must never false-match debits via
    compact substring overlap and must trigger HIGH_VALUE_CREDIT_REMARK when >= 5k."""
    from datetime import datetime

    from src.categorizer import HIGH_VALUE_CREDIT_REMARK, REVIEW_REMARK

    write_matchers(
        mock_matchers_file,
        [
            {
                "category": "Reversal",
                "debit": False,
                "use_regex": True,
                "description": [r"\brefund"],
            }
        ],
    )
    cat = Categorizer(matchers_file=mock_matchers_file)
    cat.build_index(
        [
            {
                "date": datetime(2026, 7, 1),
                "description": "PHARMEASY VIA SMARTBUYMUMBAI",
                "amount": -12000.0,
                "category": "Expense:Medical",
                "account": "cc-hdfc-infiniametal",
            },
            {
                "date": datetime(2026, 7, 2),
                "description": "FLIGHT REFUNDABLE FARE",
                "amount": -18000.0,
                "category": "Vacation:Travel",
                "account": "bank-hdfc-karti",
            },
            {
                "date": datetime(2026, 7, 3),
                "description": "AMAZON INDIA PVT LTD",
                "amount": -15000.0,
                "category": "Expense:Household",
                "account": "bank-hdfc-karti",
            },
            {
                "date": datetime(2026, 7, 4),
                "description": "HDFC BANK LOCKER",
                "amount": -10000.0,
                "category": "Expense:Charges",
                "account": "bank-hdfc-karti",
            },
            {
                "date": datetime(2026, 7, 5),
                "description": "SB CT HOTEL",
                "amount": -20000.0,
                "category": "Vacation:Lodging",
                "account": "cc-hdfc-infiniametal",
            },
        ]
    )
    txns = [
        {
            "date": datetime(2026, 7, 10),
            "description": "SMARTBUY MUMBAI",
            "amount": 6000.0,
            "account": "cc-hdfc-infiniametal",
        },
        {
            "date": datetime(2026, 7, 11),
            "description": "NEFT CR-HDFC0000123-REFUND",
            "amount": 8000.0,
            "account": "bank-hdfc-karti",
        },
        {
            "date": datetime(2026, 7, 12),
            "description": "HDFC BANK",
            "amount": 9000.0,
            "account": "bank-hdfc-karti",
        },
        {
            "date": datetime(2026, 7, 13),
            "description": "INDIA PVT LTD",
            "amount": 7000.0,
            "account": "bank-hdfc-karti",
        },
        {
            "date": datetime(2026, 7, 14),
            "description": "HOTEL",
            "amount": 6500.0,
            "account": "cc-hdfc-infiniametal",
        },
    ]
    cat.categorize(txns)
    for t in txns:
        assert t["category"] in (DEFAULT_CATEGORY, "Reversal")
        if t["category"] == "Reversal":
            assert HIGH_VALUE_CREDIT_REMARK in str(t.get("remarks") or "")
        else:
            assert REVIEW_REMARK in str(t.get("remarks") or "")
    assert txns[1]["category"] == "Reversal"
    assert HIGH_VALUE_CREDIT_REMARK in str(txns[1].get("remarks") or "")


def test_refund_matcher_dash_and_slash_delimited_upi_narrations(mock_matchers_file):
    """Token-local VPA stripping preserves merchant tokens in dash- and
    slash-delimited UPI debits and refunds (including exact >= 5k without false REVIEW).
    """
    from datetime import datetime

    from src.categorizer import HIGH_VALUE_CREDIT_REMARK, REFUND_MATCH_PREFIX

    write_matchers(
        mock_matchers_file,
        [
            {
                "category": "Reversal",
                "debit": False,
                "use_regex": True,
                "description": [r"\brefund", r"\bupiret-"],
            }
        ],
    )
    cat = Categorizer(matchers_file=mock_matchers_file)
    cat.build_index(
        [
            {
                "date": datetime(2026, 7, 1),
                "description": "UPI-SWIGGY-swiggy@okhdfcbank-HDFC0000123-ORDER",
                "amount": -1200.0,
                "category": "Expense:Dining",
                "account": "bank-hdfc-karti",
            },
            {
                "date": datetime(2026, 7, 2),
                "description": "UPI/P2M/123456/ZOMATO/zomato@icici/ORDER",
                "amount": -950.0,
                "category": "Expense:Dining",
                "account": "bank-hdfc-karti",
            },
            {
                "date": datetime(2026, 7, 3),
                "description": "UPI-APOLLO-apollo@okaxis-AXIS0000123-ORDER",
                "amount": -6500.0,
                "category": "Expense:Medical",
                "account": "bank-hdfc-karti",
            },
        ]
    )
    txns = [
        # Dash-delimited partial UPI refund
        {
            "date": datetime(2026, 7, 5),
            "description": "UPIRET-123456-SWIGGY-swiggy@okhdfcbank-REFUND",
            "amount": 400.0,
            "account": "bank-hdfc-karti",
        },
        # Slash-delimited partial UPI refund
        {
            "date": datetime(2026, 7, 6),
            "description": "UPI/P2M/654321/ZOMATO/zomato@icici/REFUND",
            "amount": 300.0,
            "account": "bank-hdfc-karti",
        },
        # Exact >= 5k UPI refund must match via merchant (refund_match), NOT Step 3
        {
            "date": datetime(2026, 7, 7),
            "description": "UPIRET-999999-APOLLO-apollo@okaxis-REFUND",
            "amount": 6500.0,
            "account": "bank-hdfc-karti",
        },
    ]
    cat.categorize(txns)
    assert txns[0]["category"] == "Expense:Dining"
    assert txns[0]["remarks"] == f"{REFUND_MATCH_PREFIX}2026-07-01"
    assert txns[1]["category"] == "Expense:Dining"
    assert txns[1]["remarks"] == f"{REFUND_MATCH_PREFIX}2026-07-02"
    assert txns[2]["category"] == "Expense:Medical"
    assert txns[2]["remarks"] == f"{REFUND_MATCH_PREFIX}2026-07-03"
    assert HIGH_VALUE_CREDIT_REMARK not in txns[2]["remarks"]


def test_categorizer_handles_pd_na_fields(mock_matchers_file):
    """pd.NA in category/description/account cells must not raise TypeError."""
    from datetime import datetime

    import pandas as pd

    write_matchers(
        mock_matchers_file,
        [{"category": "Expense:Dining", "debit": True, "description": ["swiggy"]}],
    )
    cat = Categorizer(matchers_file=mock_matchers_file)
    cat.build_index(
        [
            {
                "date": datetime(2026, 7, 1),
                "description": pd.NA,
                "amount": -200.0,
                "category": pd.NA,
                "account": pd.NA,
                "remarks": pd.NA,
            },
            {
                "date": datetime(2026, 7, 2),
                "description": "SWIGGY",
                "amount": -300.0,
                "category": "Expense:Dining",
                "account": pd.NA,
                "remarks": pd.NA,
            },
        ]
    )
    txns = [
        {
            "date": datetime(2026, 7, 5),
            "description": pd.NA,
            "amount": 6000.0,
            "account": pd.NA,
            "remarks": pd.NA,
        }
    ]
    cat.categorize(txns)
    assert txns[0]["category"] == DEFAULT_CATEGORY
    assert "REVIEW:" in str(txns[0].get("remarks") or "")


def test_refund_matcher_rejects_two_generic_tokens_and_blank_account_step3(
    mock_matchers_file,
):
    """Two unrelated merchants sharing only generic words ('hotel', 'resort') must
    not match, and blank-account credits must not Step-3 amount-match blank debits."""
    from datetime import datetime

    write_matchers(
        mock_matchers_file,
        [
            {
                "category": "Reversal",
                "debit": False,
                "use_regex": True,
                "description": [r"\brefund"],
            }
        ],
    )
    cat = Categorizer(matchers_file=mock_matchers_file)
    cat.build_index(
        [
            {
                "date": datetime(2026, 7, 1),
                "description": "GRAND HOTEL RESORT",
                "amount": -8000.0,
                "category": "Vacation:Lodging",
                "account": "cc-hdfc-infiniametal",
            },
            {
                "date": datetime(2026, 7, 2),
                "description": "MYSTERY VENDOR A",
                "amount": -1500.0,
                "category": "Expense:Gifts",
                "account": "",
            },
        ]
    )
    txns = [
        {
            "date": datetime(2026, 7, 5),
            "description": "PALACE HOTEL RESORT refund",
            "amount": 3000.0,
            "account": "cc-hdfc-infiniametal",
        },
        {
            "date": datetime(2026, 7, 6),
            "description": "UNRELATED REFUND",
            "amount": 1500.0,
            "account": "",
        },
    ]
    cat.categorize(txns)
    assert txns[0]["category"] == "Reversal"
    assert txns[1]["category"] == "Reversal"
