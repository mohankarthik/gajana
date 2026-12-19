import datetime
import json
import os

import pytest

from src import monitor


@pytest.fixture(autouse=True)
def _state_in_tmp(tmp_path, monkeypatch):
    """Redirect the monitor state file into a tmp dir so tests never touch the
    real data/state/monitor_state.json."""
    monkeypatch.setattr(
        monitor, "STATE_FILE", str(tmp_path / "state" / "monitor_state.json")
    )


TODAY = datetime.date(2026, 7, 3)


def _dt(y, m, d):
    return datetime.datetime(y, m, d)


def test_days_since_handles_none_and_bad_input():
    assert monitor.days_since(None) is None
    assert monitor.days_since("not-a-date") is None
    assert monitor.days_since("2026-07-01", today=TODAY) == 2


def test_record_pdf_fetch_advances_only_on_new_pdf():
    monitor.record_pdf_fetch(0, today=TODAY)
    state = monitor.load_state()
    assert state["last_fetch_attempt"] == TODAY.isoformat()
    assert "last_new_pdf_date" not in state

    monitor.record_pdf_fetch(2, today=TODAY)
    state = monitor.load_state()
    assert state["last_new_pdf_date"] == TODAY.isoformat()
    assert state["last_new_pdf_count"] == 2


def test_save_state_creates_directory():
    monitor.save_state({"a": 1})
    assert os.path.exists(monitor.STATE_FILE)
    with open(monitor.STATE_FILE) as f:
        assert json.load(f) == {"a": 1}


def test_health_up_when_fresh():
    monitor.record_pdf_fetch(1, today=TODAY)
    is_up, msg = monitor.evaluate_health(
        pipeline_error=None,
        new_pdf_count=1,
        latest_txn_date=_dt(2026, 7, 2),
        today=TODAY,
    )
    assert is_up is True
    assert "latest txn 2026-07-02" in msg


def test_health_down_on_pipeline_error():
    monitor.record_pdf_fetch(1, today=TODAY)
    is_up, msg = monitor.evaluate_health(
        pipeline_error="boom",
        new_pdf_count=1,
        latest_txn_date=_dt(2026, 7, 2),
        today=TODAY,
    )
    assert is_up is False
    assert "boom" in msg


def test_health_down_on_stale_pdf():
    # Last new PDF was 60 days ago (> STALE_DAYS) and none fetched now.
    monitor.record_pdf_fetch(1, today=TODAY - datetime.timedelta(days=60))
    is_up, msg = monitor.evaluate_health(
        pipeline_error=None,
        new_pdf_count=0,
        latest_txn_date=_dt(2026, 7, 2),
        today=TODAY,
    )
    assert is_up is False
    assert "no new statement in 60d" in msg


def test_health_down_on_stale_txn():
    monitor.record_pdf_fetch(1, today=TODAY)
    is_up, msg = monitor.evaluate_health(
        pipeline_error=None,
        new_pdf_count=1,
        latest_txn_date=_dt(2026, 4, 1),  # ~93 days old
        today=TODAY,
    )
    assert is_up is False
    assert "latest txn" in msg and "old" in msg


def test_health_down_when_no_txns():
    monitor.record_pdf_fetch(1, today=TODAY)
    is_up, msg = monitor.evaluate_health(
        pipeline_error=None,
        new_pdf_count=1,
        latest_txn_date=None,
        today=TODAY,
    )
    assert is_up is False
    assert "no transactions in log" in msg


def test_health_down_on_quarantined_files():
    monitor.record_pdf_fetch(1, today=TODAY)
    is_up, msg = monitor.evaluate_health(
        pipeline_error=None,
        new_pdf_count=1,
        latest_txn_date=_dt(2026, 7, 2),
        today=TODAY,
        quarantined_files={"bank-axis-test.pdf": 3},
    )
    assert is_up is False
    assert "3 txn(s) quarantined in bank-axis-test.pdf (3)" in msg


def test_run_daily_mode_propagates_quarantined_files(monkeypatch):
    import main
    from unittest.mock import MagicMock

    mock_ds = MagicMock()
    mock_processor = MagicMock()
    mock_processor.quarantined_files = {"stmt.pdf": 2}
    mock_categorizer = MagicMock()

    captured_push = {}

    def _mock_push_daily(is_up, msg):
        captured_push["is_up"] = is_up
        captured_push["msg"] = msg

    monkeypatch.setattr(main.monitor, "push_daily", _mock_push_daily)
    monkeypatch.setattr(main, "run_normal_mode", lambda proc, cat: None)
    monkeypatch.setattr(main, "_latest_txn_date", lambda proc: datetime.datetime.now())
    monitor.record_pdf_fetch(1, today=datetime.date.today())

    main.run_daily_mode(mock_ds, mock_processor, mock_categorizer, fetch_days=1)
    assert captured_push["is_up"] is False
    assert "quarantined in stmt.pdf (2)" in captured_push["msg"]


def test_run_daily_mode_uses_unresolved_review_counts_when_available(monkeypatch):
    import main
    from unittest.mock import MagicMock

    mock_ds = MagicMock()
    # Review tab has 0 unresolved rows because user marked them ack
    mock_ds.get_unresolved_review_counts.return_value = {}
    mock_processor = MagicMock()
    mock_processor.quarantined_files = {"stmt.pdf": 2}
    mock_categorizer = MagicMock()

    captured_push = {}

    def _mock_push_daily(is_up, msg):
        captured_push["is_up"] = is_up
        captured_push["msg"] = msg

    monkeypatch.setattr(main.monitor, "push_daily", _mock_push_daily)
    monkeypatch.setattr(main, "run_normal_mode", lambda proc, cat: None)
    monkeypatch.setattr(main, "_latest_txn_date", lambda proc: datetime.datetime.now())
    monitor.record_pdf_fetch(1, today=datetime.date.today())

    main.run_daily_mode(mock_ds, mock_processor, mock_categorizer, fetch_days=1)
    # Because unresolved_review is {} (user acknowledged in Review tab), health is UP!
    assert captured_push["is_up"] is True
    assert "OK" in captured_push["msg"]


def test_run_daily_mode_propagates_normal_mode_errors(monkeypatch):
    import main
    from unittest.mock import MagicMock

    mock_ds = MagicMock()
    mock_ds.get_unresolved_review_counts.return_value = {}
    mock_processor = MagicMock()
    mock_processor.quarantined_files = {}
    mock_categorizer = MagicMock()

    captured_push = {}
    monkeypatch.setattr(
        main.monitor,
        "push_daily",
        lambda is_up, msg: captured_push.update(is_up=is_up, msg=msg),
    )
    monkeypatch.setattr(main, "run_normal_mode", lambda proc, cat: ["cc: Sheets 503"])
    monkeypatch.setattr(main, "_latest_txn_date", lambda proc: datetime.datetime.now())
    monitor.record_pdf_fetch(1, today=datetime.date.today())

    main.run_daily_mode(mock_ds, mock_processor, mock_categorizer, fetch_days=1)
    assert captured_push["is_up"] is False
    assert "cc: Sheets 503" in captured_push["msg"]


def test_run_daily_mode_merges_review_write_failures_with_unresolved_review(
    monkeypatch,
):
    import main
    from unittest.mock import MagicMock

    mock_ds = MagicMock()
    mock_ds.get_unresolved_review_counts.return_value = {}
    mock_processor = MagicMock()
    mock_processor.quarantined_files = {"bad.pdf": 1}
    mock_processor.review_write_failed_files = {"bad.pdf": 1}
    mock_categorizer = MagicMock()

    captured_push = {}
    monkeypatch.setattr(
        main.monitor,
        "push_daily",
        lambda is_up, msg: captured_push.update(is_up=is_up, msg=msg),
    )
    monkeypatch.setattr(main, "run_normal_mode", lambda proc, cat: [])
    monkeypatch.setattr(main, "_latest_txn_date", lambda proc: datetime.datetime.now())
    monitor.record_pdf_fetch(1, today=datetime.date.today())

    main.run_daily_mode(mock_ds, mock_processor, mock_categorizer, fetch_days=1)
    assert captured_push["is_up"] is False
    assert "bad.pdf (1)" in captured_push["msg"]


def test_health_down_on_failed_files():
    monitor.record_pdf_fetch(1, today=TODAY)
    is_up, msg = monitor.evaluate_health(
        pipeline_error=None,
        new_pdf_count=0,
        latest_txn_date=_dt(2026, 7, 2),
        today=TODAY,
        failed_files={"bank-axis-mini-2026-11.pdf": "LimitReachedError"},
    )
    assert is_up is False
    assert "parse failed: bank-axis-mini-2026-11.pdf (LimitReachedError)" in msg


def test_run_daily_mode_propagates_failed_files(monkeypatch):
    import main
    from unittest.mock import MagicMock

    mock_ds = MagicMock()
    mock_ds.get_unresolved_review_counts.return_value = {}
    mock_processor = MagicMock()
    mock_processor.quarantined_files = {}
    mock_processor.failed_files = {"bank-axis-mini-2026-11.pdf": "decryption failed"}
    mock_categorizer = MagicMock()

    captured_push = {}
    monkeypatch.setattr(
        main.monitor,
        "push_daily",
        lambda is_up, msg: captured_push.update(is_up=is_up, msg=msg),
    )
    monkeypatch.setattr(main, "run_normal_mode", lambda proc, cat: [])
    monkeypatch.setattr(main, "_latest_txn_date", lambda proc: datetime.datetime.now())
    monitor.record_pdf_fetch(1, today=datetime.date.today())

    main.run_daily_mode(mock_ds, mock_processor, mock_categorizer, fetch_days=1)
    assert captured_push["is_up"] is False
    assert (
        "parse failed: bank-axis-mini-2026-11.pdf (decryption failed)"
        in captured_push["msg"]
    )


def test_transaction_processor_tracks_pdf_parse_failures(monkeypatch):
    from unittest.mock import MagicMock

    from src.transaction_processor import TransactionProcessor

    mock_ds = MagicMock()
    proc = TransactionProcessor(mock_ds)

    class _FailParser:
        primary_model = "gemini"
        fallback_model = "claude"
        last_error = "decryption failed"

        def parse_pdf_with_text(self, pdf_bytes, password, models=None):
            return [], "", {}

    monkeypatch.setattr("src.pdf_parser.PDFParser", _FailParser)
    monkeypatch.setattr(
        "src.statement_extractor.extract_statement_bytes",
        lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom")),
    )

    txns, clean = proc._parse_validate_pdf(
        b"bad", "", {}, "bank-axis-mini", None, "bank-axis-mini-2026-11.pdf"
    )
    assert txns == []
    assert clean is False
    assert proc.failed_files == {"bank-axis-mini-2026-11.pdf": "decryption failed"}

    # Legitimate 0-txn statement (last_error=None) clears failed_files.
    class _EmptyOkParser:
        primary_model = "gemini"
        fallback_model = "claude"
        last_error = None

        def parse_pdf_with_text(self, pdf_bytes, password, models=None):
            return [], "No transactions this cycle", {}

    monkeypatch.setattr("src.pdf_parser.PDFParser", _EmptyOkParser)
    txns, clean = proc._parse_validate_pdf(
        b"empty", "", {}, "bank-axis-mini", None, "bank-axis-mini-2026-11.pdf"
    )
    assert txns == []
    assert clean is False
    assert proc.failed_files == {}


def test_push_noop_when_url_empty(monkeypatch):
    called = {"n": 0}

    def _fail_get(*a, **k):  # pragma: no cover - must not be called
        called["n"] += 1
        raise AssertionError("should not be called")

    monkeypatch.setattr(monitor.requests, "get", _fail_get)
    monitor.push("", True, "msg")  # empty url -> no HTTP
    assert called["n"] == 0


def test_push_merges_into_existing_query(monkeypatch):
    captured = {}

    class _Resp:
        def raise_for_status(self):
            pass

    def _get(url, timeout=None):
        captured["url"] = url
        return _Resp()

    monkeypatch.setattr(monitor.requests, "get", _get)
    # URL already carries a Kuma template query; must not double the '?'.
    monitor.push("https://kuma/api/push/abc?status=up&msg=OK&ping=", False, "boom down")
    url = captured["url"]
    assert url.count("?") == 1
    assert "status=down" in url
    assert "msg=boom+down" in url
    assert "status=up" not in url


def test_push_swallows_request_errors(monkeypatch):
    def _raise(*a, **k):
        raise monitor.requests.RequestException("down")

    monkeypatch.setattr(monitor.requests, "get", _raise)
    # Must not raise despite the request failing.
    monitor.push("http://kuma/push/abc", False, "boom")
