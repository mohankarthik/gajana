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

DEFAULT_CATEGORIZER_GUARDS: dict[str, Any] = {
    "refund_lookback_days": 60,
    "refund_exact_amount_days": 30,
    "refund_amount_tolerance": 50.0,
    "high_value_credit_threshold": 5000.0,
    "high_value_debit_threshold": 15000.0,
    "high_value_debit_categories": [
        "Expense:Dining",
        "Expense:Gifts",
        "Expense:Household",
        "Expense:Personal Care",
        "Expense:Local Travel",
    ],
    "dining_lodging_keywords": [
        "hotel",
        "resort",
        "convention",
        "banquet",
        "caterer",
    ],
    "ambiguous_merchant_thresholds": {
        "pharmeasy": 2000.0,
        "gyftr via smartbuy": 5000.0,
        "gyftr smartbuy": 5000.0,
    },
}


def _copy_default_guards() -> dict[str, Any]:
    return {
        k: (list(v) if isinstance(v, list) else dict(v) if isinstance(v, dict) else v)
        for k, v in DEFAULT_CATEGORIZER_GUARDS.items()
    }


def _parse_categorizer_guards(raw: Any) -> dict[str, Any]:
    """Merge optional categorizer_guards settings onto defaults safely."""
    guards = _copy_default_guards()
    if raw is None:
        return guards
    if not isinstance(raw, dict):
        logger.warning(
            f"Ignoring invalid categorizer_guards in {_SETTINGS_FILE} (expected object)."
        )
        return guards

    for int_key in ("refund_lookback_days", "refund_exact_amount_days"):
        if int_key in raw and not isinstance(raw[int_key], bool):
            try:
                val = int(raw[int_key])
                if val >= 0:
                    guards[int_key] = val
            except (TypeError, ValueError):
                logger.warning(f"Ignoring invalid {int_key} in categorizer_guards.")

    for float_key in (
        "refund_amount_tolerance",
        "high_value_credit_threshold",
        "high_value_debit_threshold",
    ):
        if float_key in raw and not isinstance(raw[float_key], bool):
            try:
                val_f = float(raw[float_key])
                if val_f >= 0:
                    guards[float_key] = val_f
            except (TypeError, ValueError):
                logger.warning(f"Ignoring invalid {float_key} in categorizer_guards.")

    for list_key in ("high_value_debit_categories", "dining_lodging_keywords"):
        if list_key in raw:
            if isinstance(raw[list_key], list):
                guards[list_key] = [
                    str(item).strip()
                    for item in raw[list_key]
                    if item is not None and str(item).strip()
                ]
            else:
                logger.warning(f"Ignoring invalid {list_key} in categorizer_guards.")

    if "ambiguous_merchant_thresholds" in raw:
        raw_merch = raw["ambiguous_merchant_thresholds"]
        if isinstance(raw_merch, dict):
            parsed: dict[str, float] = {}
            for k, v in raw_merch.items():
                key = str(k).strip().lower()
                if not key or isinstance(v, bool):
                    continue
                try:
                    thresh = float(v)
                    if thresh >= 0:
                        parsed[key] = thresh
                except (TypeError, ValueError):
                    continue
            guards["ambiguous_merchant_thresholds"] = parsed
        else:
            logger.warning(
                "Ignoring invalid ambiguous_merchant_thresholds in categorizer_guards."
            )

    return guards


CATEGORIZER_GUARDS: dict[str, Any] = _parse_categorizer_guards(
    _s.get("categorizer_guards")
)
