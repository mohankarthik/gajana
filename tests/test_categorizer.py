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
