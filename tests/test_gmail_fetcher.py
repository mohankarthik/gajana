from datetime import datetime

from plugins.gmail_fetcher.fetcher import _statement_month_from_message


def _msg(subject: str, dt: datetime) -> dict:
    return {
        "internalDate": str(int(dt.timestamp() * 1000)),
        "payload": {"headers": [{"name": "Subject", "value": subject}]},
    }


def test_statement_month_uses_subject_period_when_present():
    # Forwarded on Dec 19, 2026, but the statement covers Jul 13 – Aug 12, 2026.
    msg = _msg(
        "Fwd: Amazon Pay ICICI Bank Credit Card Statement for the period "
        "July 13, 2026 to August 12, 2026",
        datetime(2026, 12, 19, 22, 17),
    )
    assert _statement_month_from_message(msg) == "2026-07"


def test_statement_month_uses_abbreviated_month_in_subject_period():
    msg = _msg(
        "Amazon Pay ICICI Bank Credit Card Statement for the period "
        "Nov 13, 2026 to Dec 12, 2026",
        datetime(2026, 12, 19, 22, 10),
    )
    assert _statement_month_from_message(msg) == "2026-11"


def test_statement_month_subject_period_end_date_rules():
    # Short opening cycle ending Dec 12 -> 2026-11 (no collision with Dec 13..Jan 12)
    opening = _msg(
        "Amazon Pay ICICI Bank Credit Card Statement for the period "
        "December 1, 2026 to December 12, 2026",
        datetime(2026, 12, 14),
    )
    assert _statement_month_from_message(opening) == "2026-11"

    next_cycle = _msg(
        "Amazon Pay ICICI Bank Credit Card Statement for the period "
        "December 13, 2026 to January 12, 2027",
        datetime(2027, 1, 14),
    )
    assert _statement_month_from_message(next_cycle) == "2026-12"

    # Cycle ending on/after 15th uses end date's month (matches arrival convention)
    late_end = _msg(
        "Statement for the period May 20, 2026 to June 18, 2026",
        datetime(2026, 6, 19),
    )
    assert _statement_month_from_message(late_end) == "2026-06"


def test_statement_month_falls_back_to_internal_date():
    # Before the 15th -> previous month
    early = _msg(
        "AXIS BANK : Statement for November 2026", datetime(2026, 12, 6, 19, 2)
    )
    assert _statement_month_from_message(early) == "2026-11"

    # On or after the 15th -> same month
    late = _msg(
        "Your Axis Bank Neo Rupay Credit Card Statement", datetime(2026, 12, 19)
    )
    assert _statement_month_from_message(late) == "2026-12"

    # Invalid month name in subject period end date falls back safely
    bad = _msg(
        "Statement for the period March 13, 2026 to Smarch 12, 2026",
        datetime(2026, 12, 19),
    )
    assert _statement_month_from_message(bad) == "2026-12"
