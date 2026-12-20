from __future__ import annotations

import json
import logging
import os
from typing import Any

logger = logging.getLogger(__name__)

# Overridable so tests (and other environments) can point at a non-personal
# settings file without touching the user's settings.json.
_SETTINGS_FILE = os.environ.get("GAJANA_SETTINGS_FILE", "settings.json")
_BANK_DATA_RANGE = "B2:H"
_CC_DATA_RANGE = "B2:H"


def _load() -> dict:
    if not os.path.exists(_SETTINGS_FILE):
        raise FileNotFoundError(
            f"{_SETTINGS_FILE} not found. Copy settings.example.json to settings.json and fill in your values."
        )
    with open(_SETTINGS_FILE, "r", encoding="utf-8") as f:
        return json.load(f)


_s = _load()

CSV_FOLDER: str = _s["google_drive_csv_folder_id"]
TRANSACTIONS_SHEET_ID: str = _s["google_sheets_transactions_id"]
# Separate investment-portfolio spreadsheet, read by src/finance_summary.py.
# Optional so pre-existing settings.json without the key still load.
INVESTMENTS_SHEET_ID: str = _s.get("google_sheets_investments_id", "")
BANK_TRANSACTIONS_SHEET_NAME: str = _s["bank_transactions_sheet_name"]
CC_TRANSACTIONS_SHEET_NAME: str = _s["cc_transactions_sheet_name"]
# Single shared cash ledger tab (also written by plugins/telegram_bot). Optional
# so pre-existing settings.json without the key still load.
CASH_TRANSACTIONS_SHEET_NAME: str = _s.get(
    "cash_transactions_sheet_name", "Cash Transactions"
)
# Tab that holds transactions which failed extraction validation, for manual
# review. Optional so pre-existing settings.json without the key still load.
REVIEW_TRANSACTIONS_SHEET_NAME: str = _s.get("review_transactions_sheet_name", "Review")
CC_ACCOUNTS: list[str] = _s["cc_accounts"]
BANK_ACCOUNTS: list[str] = _s["bank_accounts"]

BANK_TRANSACTIONS_FULL_RANGE = f"{BANK_TRANSACTIONS_SHEET_NAME}!{_BANK_DATA_RANGE}"
CC_TRANSACTIONS_FULL_RANGE = f"{CC_TRANSACTIONS_SHEET_NAME}!{_CC_DATA_RANGE}"


def _parse_str_list(raw: Any, key: str) -> list[str]:
    if raw is None:
        return []
    if isinstance(raw, str):
        val = raw.strip()
        return [val] if val else []
    if isinstance(raw, list):
        return [
            str(item).strip() for item in raw if item is not None and str(item).strip()
        ]
    logger.warning(
        f"Ignoring invalid {key} in {_SETTINGS_FILE} (expected list of strings)."
    )
    return []


ADDON_CARDS: dict[str, Any] = _s.get("addon_cards", {})
# Categories retired from future auto-categorization (historical rows stay intact).
RETIRED_CATEGORIES: list[str] = _parse_str_list(
    _s.get("retired_categories"), "retired_categories"
)
