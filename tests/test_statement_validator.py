import datetime

from src.statement_validator import (
    reconcile_mismatches,
    reconcile_summary,
    validate_statement,
    _amount_in_text,
    _norm,
    _txn_like_line_count,
)

# A compact stand-in for the extracted PDF text layer (the validation oracle).
SOURCE_TEXT = """
Statement Period 20/05/2026 - 18/06/2026
22/05/2026 UPI/MVJ M C AND R H/Q869697156@YBL 20.00 Dr
04/06/2026 BBPS PAYMENT RECEIVED - HD016154 9350.51 Cr
18/06/2026 UPI/ORION UPTOWN BLR/PAYTM-75234692 224.00 Dr
"""

CONFIG = {
    "date_formats": ["%d/%m/%Y"],
    "statement_period_patterns": [
        r"(?P<start>\d{2}/\d{2}/\d{4}) - (?P<end>\d{2}/\d{2}/\d{4})"
    ],
}

TODAY = datetime.datetime(2026, 7, 9)
END = datetime.datetime(2026, 6, 18)


def _txn(date, desc, debit="", credit=""):
    return {"date": date, "description": desc, "debit": debit, "credit": credit}


def test_clean_transaction_passes():
    txns = [_txn("22/05/2026", "UPI/MVJ M C AND R H/Q869697156@YBL", debit="20.00")]
    res = validate_statement(txns, SOURCE_TEXT, CONFIG, END, TODAY)
    assert len(res.passed) == 1
    assert not res.flagged


def test_hallucinated_date_not_in_source_is_flagged():
    # Real amount/description, but a date the statement never printed.
    txns = [_txn("2026-08-06", "UPI/MVJ M C AND R H/Q869697156@YBL", debit="20.00")]
    res = validate_statement(txns, SOURCE_TEXT, CONFIG, END, TODAY)
    assert not res.passed
    _, reasons = res.flagged[0]
    assert any("date_not_in_source" in r for r in reasons)


def test_future_date_after_statement_end_is_flagged():
    # Format matches config and could parse, but it is beyond the period end.
    txns = [_txn("20/08/2026", "UPI/MVJ M C AND R H/Q869697156@YBL", debit="20.00")]
    res = validate_statement(txns, SOURCE_TEXT, CONFIG, END, TODAY)
    _, reasons = res.flagged[0]
    assert any("date_after_end" in r for r in reasons)


def test_end_capped_at_today_even_without_config():
    # No period pattern, no filename end -> end defaults to today.
    future = _txn("22/05/2027", "MVJ", debit="20.00")  # next year, in the future
    res = validate_statement(
        [future], SOURCE_TEXT, {"date_formats": ["%d/%m/%Y"]}, None, TODAY
    )
    _, reasons = res.flagged[0]
    assert any("date_after_end" in r for r in reasons)


def test_near_boundary_date_within_grace_passes():
    # A txn posted 2 days after the statement end (value-date lag) is legit.
    text = SOURCE_TEXT + "\n20/06/2026 UPI/LATE POST/Q1@YBL 33.00 Dr"
    txns = [_txn("20/06/2026", "UPI/LATE POST/Q1@YBL", debit="33.00")]
    res = validate_statement(txns, text, CONFIG, END, TODAY)  # END = 18/06
    assert len(res.passed) == 1
    assert not res.flagged


def test_high_volume_account_no_false_count_mismatch():
    # Many txns sharing few dates must not trip the count heuristic.
    text = "22/05/2026 shop a 10.00\n22/05/2026 shop b 20.00\n"
    txns = [
        _txn("22/05/2026", "shop a", debit="10.00"),
        _txn("22/05/2026", "shop b", debit="20.00"),
    ]
    res = validate_statement(txns, text, {"date_formats": ["%d/%m/%Y"]}, END, TODAY)
    assert not any("count_mismatch" in f for f in res.statement_flags)


def test_reconcile_summary_matches_statement_totals():
    txns = [
        _txn("x", "a", debit="100.00"),
        _txn("x", "b", credit="500.00"),
        _txn("x", "c", debit="50.00"),
    ]
    summary = {"total_debit": "150.00", "total_credit": "500.00"}
    assert reconcile_summary(txns, summary) == []


def test_reconcile_summary_catches_debit_credit_swap():
    # A debit booked as a credit: debit sum falls short, credit sum overshoots.
    txns = [_txn("x", "a", credit="100.00"), _txn("x", "b", credit="500.00")]
    summary = {"total_debit": "100.00", "total_credit": "500.00"}
    labels = [label for label, _ in reconcile_summary(txns, summary)]
    assert "debit" in labels and "credit" in labels


def test_reconcile_summary_no_summary_is_noop():
    assert reconcile_summary([_txn("x", "a", debit="1.00")], {}) == []
    assert reconcile_summary([_txn("x", "a", debit="1.00")], None) == []


def test_reconcile_summary_skips_side_the_statement_omits():
    # Statement prints only total_credit -> debit side is not checked.
    txns = [_txn("x", "a", debit="999.00"), _txn("x", "b", credit="500.00")]
    assert reconcile_summary(txns, {"total_credit": "500.00"}) == []


def test_reconcile_summary_tolerates_paise_rounding():
    txns = [_txn("x", "a", debit="60557.59")]
    assert reconcile_summary(txns, {"total_debit": "60557.16"}) == []  # 0.43 off


def test_reconcile_summary_net_fallback_from_balances():
    # No printed totals, but opening/closing balances -> net-magnitude check.
    # axis-mini: open 66302.94 -> close 82790.88, true net 16487.94.
    summary = {"opening_balance": "66302.94", "closing_balance": "82790.88"}
    good = [_txn("x", "dep", credit="16487.94")]
    assert reconcile_summary(good, summary) == []
    # A bad parse whose net is far off is caught.
    bad = [_txn("x", "dep", credit="80499.94")]
    labels = [label for label, _ in reconcile_summary(bad, summary)]
    assert labels == ["net"]


def test_reconcile_summary_uses_side_when_totals_agree_with_balances():
    # Totals reproduce the balance change (|100-500| == |0-400|) -> trust per-side.
    summary = {
        "total_debit": "100.00",
        "total_credit": "500.00",
        "opening_balance": "0.00",
        "closing_balance": "400.00",
    }
    txns = [_txn("x", "a", debit="100.00"), _txn("x", "b", credit="500.00")]
    assert reconcile_summary(txns, summary) == []


def test_reconcile_summary_subtotal_falls_back_to_balance_net():
    # Axis CC: total_debit is the Purchase subtotal (9489), not all debits
    # (16251.51 incl a refund). Totals don't match the balance net, so the exact
    # balance-net is used instead -> a correct parse must NOT false-fail.
    summary = {
        "total_debit": "9489.00",  # Purchase only
        "total_credit": "25358.02",
        "opening_balance": "9350.51",  # both Dr; magnitude only
        "closing_balance": "244.00",
    }
    # All debits sum to 16251.51; net |16251.51 - 25358.02| == |244 - 9350.51|.
    txns = [
        _txn("x", "purchase", debit="9489.00"),
        _txn("x", "refund", debit="6762.51"),
        _txn("x", "payment", credit="25358.02"),
    ]
    assert reconcile_summary(txns, summary) == []


def test_reconcile_summary_mismatch_surfaces_statement_flag():
    txns = [_txn("22/05/2026", "MVJ", debit="20.00")]
    res = validate_statement(
        txns, SOURCE_TEXT, CONFIG, END, TODAY, summary={"total_debit": "9999.00"}
    )
    assert any("reconcile_mismatch" in f for f in res.statement_flags)


def test_amount_digit_drop_is_flagged():
    # Description + date real, but the amount 20.00 was mis-read as 200.00.
    txns = [_txn("22/05/2026", "UPI/MVJ M C AND R H/Q869697156@YBL", debit="200.00")]
    res = validate_statement(txns, SOURCE_TEXT, CONFIG, END, TODAY)
    _, reasons = res.flagged[0]
    assert any("debit_not_in_source" in r for r in reasons)


def test_no_text_layer_quarantines_everything():
    txns = [_txn("22/05/2026", "MVJ", debit="20.00")]
    res = validate_statement(txns, "", CONFIG, END, TODAY)
    assert not res.passed
    assert len(res.flagged) == 1
    assert res.statement_flags


def test_low_confidence_description_is_soft_flag_not_reject():
    # Amount + date corroborated, but the merchant text is garbled. The row still
    # passes (per-txn scope); the statement carries a soft warning.
    txns = [_txn("22/05/2026", "ZZZ QQQ WWW GARBLED", debit="20.00")]
    res = validate_statement(txns, SOURCE_TEXT, CONFIG, END, TODAY)
    assert len(res.passed) == 1
    assert any("low_confidence_descriptions" in f for f in res.statement_flags)


def test_amount_in_text_comma_insensitive():
    assert _amount_in_text("9350.51", _norm("total 9,350.51 cr"))
    assert _amount_in_text("1000", _norm("paid 1,000.00 dr"))
    assert not _amount_in_text("9999", _norm("total 9,350.51 cr"))


def test_date_in_text_tolerates_time_suffix():
    text = _norm("row 20/04/2026 | 08:34 shop 100.00 and 11/04/2026 19:51:23 x")
    txns = [
        _txn("20/04/2026 | 08:34", "shop", debit="100.00"),
    ]
    # date corroborated (ignoring the appended time); amount present -> passes
    res = validate_statement(txns, text, {"date_formats": ["%d/%m/%Y"]}, END, TODAY)
    assert len(res.passed) == 1


def test_gross_reconcile_break_quarantines_the_whole_statement():
    """A column flip must not reach the ledger just because each token checks out.

    Every row here is individually corroborated by the text; only the totals show
    that the sides were swapped (bank-axis-mini Jul-2026, cc-hdfc-infinia
    Jun-2026). Those rows have to go to review, not to the ledger.
    """
    text = "22/05/2026 shop a 40000.00\n04/06/2026 payment 40000.00\n"
    txns = [
        _txn("22/05/2026", "shop a", credit="40000.00"),  # really a debit
        _txn("04/06/2026", "payment", credit="40000.00"),
    ]
    summary = {"total_debit": "40000.00", "total_credit": "40000.00"}
    res = validate_statement(txns, text, CONFIG, END, TODAY, summary=summary)
    assert res.passed == []
    assert len(res.flagged) == 2
    assert all("reconcile_gross" in r for _, reasons in res.flagged for r in reasons)


def test_minor_reconcile_break_still_books():
    """A near-tolerance break stays advisory: flag it, but don't block the rows."""
    text = "22/05/2026 shop a 100.00\n"
    txns = [_txn("22/05/2026", "shop a", debit="100.00")]
    summary = {"total_debit": "140.00", "total_credit": "0.00"}
    res = validate_statement(txns, text, CONFIG, END, TODAY, summary=summary)
    assert len(res.passed) == 1
    assert any("minor" in f for f in res.statement_flags)


def test_reconcile_mismatch_severity_scales_with_the_statement():
    (minor,) = reconcile_mismatches(
        [_txn("x", "a", debit="10000.00")], {"total_debit": "10050.00"}
    )
    assert not minor.gross  # 50 on 10,050 -- rounding-scale
    (gross,) = reconcile_mismatches(
        [_txn("x", "a", debit="10000.00")], {"total_debit": "20139.00"}
    )
    assert gross.gross


def test_count_heuristic_ignores_boilerplate_dates():
    """Due-date/fee-schedule lines are not transactions.

    bank-axis-karti Jul-2026 parsed correctly (9 txns) yet was flagged "9 txns vs
    ~28 dated lines" because every dated line in the footer counted.
    """
    text = (
        "Statement for the period from 01-07-2026 to 31-07-2026\n"
        "01-07-2026 INT.PD 974.00 342954.70\n"
        "20-07-2026 NO SAL CREDIT CHRGS 118.00 360836.70\n"
        "31-07-2026 ATM WITHDRAWAL 10000.00 489658.80\n"
        "31-07-2026 ATM WITHDRAWAL 10000.00 479658.80\n"
        "Fees revised w.e.f. 01-04-2024. Card rules changed 25-12-25.\n"
        "Eligibility calculated as on 25th of every month from 25-11-20.\n"
    )
    assert _txn_like_line_count(text) == 4
    txns = [
        _txn("01-07-2026", "INT.PD", credit="974.00"),
        _txn("20-07-2026", "NO SAL CREDIT CHRGS", debit="118.00"),
        _txn("31-07-2026", "ATM WITHDRAWAL", debit="10000.00"),
        _txn("31-07-2026", "ATM WITHDRAWAL", debit="10000.00"),
        _txn("31-07-2026", "ATM WITHDRAWAL", debit="10000.00"),
    ]
    res = validate_statement(
        txns,
        text,
        {"date_formats": ["%d-%m-%Y"]},
        datetime.datetime(2026, 7, 31),
        datetime.datetime(2026, 8, 5),
    )
    assert not any("count_mismatch" in f for f in res.statement_flags)


def test_hdfc_config_reads_the_printed_billing_period():
    """HDFC's cycle is the 13th to the 12th, not a calendar month.

    Without a period pattern the bound came from the filename's month-end, so
    every cycle's last week was quarantined as "date_after_end" (24 real txns
    across the Jun/Jul 2026 Infinia statements).
    """
    import json

    config = json.load(open("data/configs/cc-hdfc.json"))
    text = (
        "Credit Card No. Alternate Account Number Statement Date Billing Period "
        "437546XXXXXX4812 0001015720000994818 12 Jul, 2026 "
        "13 Jun, 2026 - 12 Jul, 2026\n"
        "12/07/2026 | 00:00 CONSOLIDATED FCY MARKUP FEE 1,298.33\n"
    )
    txns = [_txn("12/07/2026 | 00:00", "CONSOLIDATED FCY MARKUP FEE", debit="1298.33")]
    res = validate_statement(
        txns,
        text,
        config,
        datetime.datetime(2026, 6, 30),  # filename-derived month end
        datetime.datetime(2026, 8, 19),
    )
    assert len(res.passed) == 1
    assert not res.flagged


def test_count_heuristic_is_one_sided():
    """More txns than matching lines is normal; far fewer is the real signal."""
    text = "\n".join(f"0{i}/07/2026 shop {i} 10.00 500.00" for i in range(1, 10))
    many = [_txn(f"0{i}/07/2026", f"shop {i}", debit="10.00") for i in range(1, 10)]
    res = validate_statement(many * 3, text, {"date_formats": ["%d/%m/%Y"]}, END, TODAY)
    assert not any("count_mismatch" in f for f in res.statement_flags)

    # 5 rows extracted from a 24-line statement: two thirds of it went missing.
    text_long = "\n".join(
        f"{i:02d}/07/2026 shop {i} 10.00 500.00" for i in range(1, 25)
    )
    res = validate_statement(
        many[:5], text_long, {"date_formats": ["%d/%m/%Y"]}, END, TODAY
    )
    assert any("count_mismatch" in f for f in res.statement_flags)


def test_cc_icici_parsing_config_validates_amazon_pay_statement(monkeypatch):
    """Verify data/configs/cc-icici.json loads, extracts the statement period
    upper bound, applies statement_cycle_end_day=12, validates clean rows, and
    rejects non-PDF sheets instead of mis-signing unsigned debit columns."""
    from unittest.mock import MagicMock

    from src.constants import PARSING_CONFIG
    from src.interfaces import DataSourceFile
    from src.transaction_processor import TransactionProcessor

    assert "cc-icici" in PARSING_CONFIG
    cfg = PARSING_CONFIG["cc-icici"]
    assert "column_map" not in cfg
    assert cfg["statement_cycle_end_day"] == 12
    assert TransactionProcessor._apply_cycle_end(
        datetime.datetime(2026, 11, 30), cfg
    ) == datetime.datetime(2026, 12, 12)

    text = (
        "Statement period : November 13, 2026 to December 12, 2026\n"
        "20/11/2026 14613628421 AMAZON PAY IN E COMMERC BANGALORE IN 180 3,619.05\n"
        "26/11/2026 14647498665 BBPS Payment received 0 35,054.69 CR\n"
        "08/12/2026 14730281266 AMAZON PAY IN GROCERY BANGALORE IN 58 1,174.00\n"
        "18/12/2026 14730299999 AFTER PERIOD ROW 10 50.00\n"
    )
    txns = [
        {
            "date": "20/11/2026",
            "description": "AMAZON PAY IN E COMMERC BANGALORE IN",
            "debit": "3619.05",
            "credit": "",
        },
        {
            "date": "26/11/2026",
            "description": "BBPS Payment received",
            "debit": "",
            "credit": "35054.69",
        },
        {
            "date": "08/12/2026",
            "description": "AMAZON PAY IN GROCERY BANGALORE IN",
            "debit": "1174.00",
            "credit": "",
        },
    ]
    # Pass stmt_end_date=None so 08/12/2026 and the negative 18/12/2026 check
    # depend strictly on statement_period_patterns matching "December 12, 2026".
    res = validate_statement(
        txns,
        text,
        cfg,
        stmt_end_date=None,
        today=datetime.datetime(2026, 12, 19),
        summary={
            "total_debit": "4793.05",
            "total_credit": "35054.69",
            "opening_balance": "35054.69",
            "closing_balance": "4793.05",
        },
    )
    assert len(res.passed) == 3
    assert res.flagged == []
    assert res.statement_flags == []

    # 18/12/2026 is past Dec 12 + 5 grace days (Dec 17) yet before today=Dec 19.
    after_end_res = validate_statement(
        [
            {
                "date": "18/12/2026",
                "description": "AFTER PERIOD ROW",
                "debit": "50.00",
                "credit": "",
            }
        ],
        text,
        cfg,
        stmt_end_date=None,
        today=datetime.datetime(2026, 12, 19),
    )
    assert len(after_end_res.flagged) == 1
    assert any("date_after_end" in r for r in after_end_res.flagged[0][1])

    # Non-PDF statement using PDF-only cc-icici config fails loudly instead of
    # booking unsigned debits as credits.
    monkeypatch.setattr("src.transaction_processor.CC_ACCOUNTS", ["cc-icici-amazonpay"])
    mock_ds = MagicMock()
    mock_ds.list_statement_file_details.return_value = [
        DataSourceFile(id="f_csv", name="cc-icici-amazonpay-2026-11.csv")
    ]
    mock_ds.get_processed_statements.return_value = {}
    proc = TransactionProcessor(mock_ds)
    assert proc.get_new_transactions_from_statements("cc", {}) == []
    assert "cc-icici-amazonpay-2026-11.csv" in proc.failed_files
    assert "PDF-only" in proc.failed_files["cc-icici-amazonpay-2026-11.csv"]


def test_reconcile_handles_overpaid_cc_credit_balance():
    """Overpaid credit cards print a 'CR' balance (negative due). Reconcile
    must accept both 'CR'-suffixed balances (with or without space, and even
    without per-side totals) and zero-crossings where the LLM dropped 'CR'
    while preserving exact per-side totals."""
    from src.statement_validator import _balance_num, reconcile_mismatches

    # Direct _balance_num boundary checks
    assert _balance_num("8,012.70 CR") == -8012.70
    assert _balance_num("8,012.70CR") == -8012.70
    assert _balance_num("-8,012.70 CR") == -8012.70
    assert _balance_num("8,012.70 DR") == 8012.70
    assert _balance_num(None) is None

    # Balance-only zero-crossing (no total_debit/total_credit) relies directly
    # on _balance_num negating CR.
    assert (
        reconcile_mismatches(
            [{"debit": "16026.76", "credit": ""}],
            {"opening_balance": "8,012.70CR", "closing_balance": "8,014.06"},
        )
        == []
    )

    # Aug 2026: paid twice -> closing balance 8,012.70 CR (-8,012.70)
    aug_txns = [
        {"debit": "40629.10", "credit": ""},
        {"debit": "", "credit": "96386.55"},
    ]
    assert (
        reconcile_mismatches(
            aug_txns,
            {
                "opening_balance": "47,744.75",
                "closing_balance": "8,012.70 CR",
                "total_debit": "40,629.10",
                "total_credit": "96,386.55",
            },
        )
        == []
    )
    # Even if LLM strips 'CR' from closing_balance, per-side totals corroborate
    # the zero-crossing (|40629.10 - 96386.55| == 47744.75 + 8012.70).
    assert (
        reconcile_mismatches(
            aug_txns,
            {
                "opening_balance": "47,744.75",
                "closing_balance": "8,012.70",
                "total_debit": "40,629.10",
                "total_credit": "96,386.55",
            },
        )
        == []
    )

    # Explicit DR on both balances disables the stripped-CR zero-crossing escape.
    dr_both = reconcile_mismatches(
        [{"debit": "1500.00", "credit": ""}],
        {
            "opening_balance": "1,000.00 DR",
            "closing_balance": "500.00 DR",
            "total_debit": "1,500.00",
            "total_credit": "0.00",
        },
    )
    assert len(dr_both) == 1 and dr_both[0].label == "net"

    # Sep 2026: opening balance 8,012.70 CR -> closing 8,014.06
    sep_txns = [{"debit": "16026.76", "credit": ""}]
    assert (
        reconcile_mismatches(
            sep_txns,
            {
                "opening_balance": "8,012.70 CR",
                "closing_balance": "8,014.06",
                "total_debit": "16,026.76",
                "total_credit": "0.00",
            },
        )
        == []
    )
    assert (
        reconcile_mismatches(
            sep_txns,
            {
                "opening_balance": "8,012.70",
                "closing_balance": "8,014.06",
                "total_debit": "16,026.76",
                "total_credit": "0.00",
            },
        )
        == []
    )

    # Corrupted transactions still fail per-side checks even across zero-crossing.
    corrupt = reconcile_mismatches(
        [{"debit": "10000.00", "credit": ""}],
        {
            "opening_balance": "8,012.70",
            "closing_balance": "8,014.06",
            "total_debit": "16,026.76",
            "total_credit": "0.00",
        },
    )
    assert len(corrupt) == 1 and corrupt[0].gross

    # Bank statement where BOTH opening and closing carry 'Cr' stays invariant.
    assert (
        reconcile_mismatches(
            [{"debit": "", "credit": "5000.00"}],
            {"opening_balance": "10,000.00 Cr", "closing_balance": "15,000.00 Cr"},
        )
        == []
    )
