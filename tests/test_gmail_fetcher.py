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

    # Invalid month name in subject period falls back safely
    bad = _msg(
        "Statement for the period Smarch 13, 2026 to April 12, 2026",
        datetime(2026, 12, 19),
    )
    assert _statement_month_from_message(bad) == "2026-12"
