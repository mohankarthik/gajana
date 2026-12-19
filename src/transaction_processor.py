# gajana/transaction_processor.py
from __future__ import annotations

from collections import Counter
import datetime
import logging
from operator import itemgetter
from typing import Any, Hashable, List, Optional, Tuple

import pandas as pd

from src.addon_tracker import _clean_remark_str, resolve_cardholder_tag
from src.constants import (
    ADDON_CARDS,
    BANK_ACCOUNTS,
    CC_ACCOUNTS,
    DEFAULT_CATEGORY,
    EXPECTED_SHEET_COLUMNS,
    INTERNAL_TXN_KEYS,
    PARSING_CONFIG,
)
from src.interfaces import DataSourceInterface
from src.transaction_matcher import (
    EFFECTIVE_WM_KEY,
    LOOKBACK_DATE_TOLERANCE_DAYS,
    PRE_CONSUMED_KEY,
    SOURCE_KEY,
)
from src.utils import (
    is_card_bill_payment_or_cashback,
    log_and_exit,
    parse_mixed_datetime,
)

logger = logging.getLogger(__name__)

# Transient key: a txn's position among the log's data rows (0 = first
# row after the header). Set by get_old_transactions, never stored.
ROW_KEY = "_row"

STATEMENT_LOOKBACK_DAYS = 45


class TransactionProcessor:
    """
    Handles processing of raw statement data into standardized transactions,
    interpreting filenames, and preparing data for storage.
    """

    def __init__(
        self,
        data_source: DataSourceInterface,
        addon_cards: Optional[dict[str, Any]] = None,
    ):
        self.data_source = data_source
        self.addon_cards = addon_cards if addon_cards is not None else ADDON_CARDS
        self.quarantined_files: dict[str, int] = {}
        self.failed_files: dict[str, str] = {}
        self.review_write_failed_files: dict[str, int] = {}
        self._soft_flagged_files: set[str] = set()
        self._pending_cache_updates: dict[str, dict[str, Any]] = {}
        self._pending_review_clears: dict[str, list[tuple[str, str]]] = {}

    def commit_statement_progress(self, account_type: str) -> None:
        """Persist staged statement cache updates and execute queued Review-tab clears
        only after ledger booking has succeeded."""
        pending_updates = self._pending_cache_updates.pop(account_type, None)
        if pending_updates:
            current_cache = self.data_source.get_processed_statements()
            self.data_source.save_processed_statements(
                {**current_cache, **pending_updates}
            )
            logger.info(
                f"Cached {len(pending_updates)} processed {account_type} "
                "statement(s) to skip next run."
            )
        pending_clears = self._pending_review_clears.pop(account_type, None)
        if pending_clears:
            for matched_account, file_name in pending_clears:
                try:
                    self.data_source.clear_review_rows(matched_account, file_name)
                except Exception as e:
                    logger.warning(
                        f"Failed to clear review rows for '{file_name}': {e}"
                    )

    @staticmethod
    def _parse_amount(value: Any) -> float:
        if value is None or pd.isna(value) or value == "":
            return 0.0
        try:
            s_val = (
                str(value).strip().replace(",", "").replace("₹", "").replace("$", "")
            )
            if s_val.startswith("(") and s_val.endswith(")"):
                s_val = "-" + s_val[1:-1]
            if s_val.endswith(" Cr") or s_val.endswith(" CR"):
                s_val = s_val[:-3].strip()
            elif s_val.endswith(" Dr") or s_val.endswith(" DR"):
                s_val = "-" + s_val[:-3].strip()
            if "E+" in s_val.upper():
                return float(pd.to_numeric(s_val))
            if s_val.endswith("%"):
                s_val = s_val[:-1]
            return float(s_val)
        except (ValueError, TypeError):
            if value not in [0, 0.0, "0", "0.0", "", None]:
                log_and_exit(logger, f"Could not parse amount: '{value}'")
            return 0.0

    def _get_account_and_date_from_filename(
        self, filename: str, account_list: list[str], account_type: str
    ) -> Tuple[Optional[str], Optional[datetime.datetime]]:
        """Attempts to extract account name and statement end date from filename."""
        matched_account = None
        filename_lower = filename.lower()
        # Match the most specific (longest) account name first so that a name
        # which is a prefix of another (e.g. cc-axis-neo vs cc-axis-neorupay)
        # does not shadow the longer one.
        for acc in sorted(account_list, key=len, reverse=True):
            if acc.lower() in filename_lower:
                matched_account = acc
                break
        if not matched_account:
            return None, None

        try:
            import re as _re

            base_name = filename_lower.split(".")[0]
            base_name = _re.sub(r"_copy\d+$", "", base_name)
            parts = base_name.split("-")

            year_part = parts[-2].strip()
            month_part = parts[-1].strip()
            if (
                len(year_part) == 4
                and year_part.isdigit()
                and len(month_part) == 2
                and month_part.isdigit()
            ):
                year = int(year_part)
                month = int(month_part)
                next_month_start = datetime.datetime(year, month, 1) + pd.DateOffset(
                    months=1
                )
                return (
                    matched_account,
                    next_month_start - datetime.timedelta(days=1),
                )
            if account_type == "bank":
                # Legacy year-only format: bank-account-YYYY.pdf
                date_part = parts[-1].strip()
                if len(date_part) == 4 and date_part.isdigit():
                    year = int(date_part)
                    return matched_account, datetime.datetime(year, 12, 31)

            logger.warning(
                f"Could not parse standard date pattern from date part in filename '{filename}'"
            )
            return (
                matched_account,
                None,
            )
        except (IndexError, ValueError, TypeError) as e:
            logger.warning(f"Error parsing date from filename '{filename}': {e}")
            return matched_account, None

    @staticmethod
    def _apply_cycle_end(
        stmt_end_date: Optional[datetime.datetime], config: dict[str, Any]
    ) -> Optional[datetime.datetime]:
        """Move a filename-derived month end onto the bank's real cycle end.

        A file named ``...-2026-07.pdf`` implies 31 Jul, but HDFC's Infinia cycle
        runs the 13th to the 12th, so that statement actually ends 12 Aug. The
        gap is not cosmetic: the "watermark already covers this statement" skip
        compares against this date, so a too-early end made the last week of
        every cycle unreachable — the statement was skipped before it could be
        re-read. Configured per account type via ``statement_cycle_end_day``
        (day-of-month in the *following* month); absent, the month end stands.
        """
        day = config.get("statement_cycle_end_day")
        if stmt_end_date is None or not day:
            return stmt_end_date
        first_of_next = (stmt_end_date + datetime.timedelta(days=1)).replace(day=1)
        return first_of_next + datetime.timedelta(days=int(day) - 1)

    def _parse_validate_pdf(
        self,
        pdf_bytes: bytes,
        password: "str | list[str]",
        account_config: dict[str, Any],
        matched_account: str,
        stmt_end_date: Optional[datetime.datetime],
        file_name: str,
    ) -> Tuple[list[dict], bool]:
        """Vision-parse a statement PDF, validate the extracted tokens against
        the PDF text layer, retry once with the fallback model if anything looks
        wrong, and route rows that still fail to the review surface. Returns
        ``(passed_transactions, clean)`` where ``clean`` is True only if nothing
        was flagged for review — the caller caches only fully-clean statements so
        flagged ones keep re-parsing until a retry rescues them."""
        # First try deterministic extraction via StatementExtractor
        try:
            pw_list: list[str] = (
                [password] if isinstance(password, str) else list(password)
            )
            from src.statement_extractor import extract_statement_bytes

            st = extract_statement_bytes(pdf_bytes, file_name, pw_list)
            if st.verified:
                self.quarantined_files.pop(file_name, None)
                self.failed_files.pop(file_name, None)
                self._soft_flagged_files.discard(file_name)
                passed_txns = [
                    {
                        "date": r.date.strftime("%Y-%m-%d"),
                        "description": r.description,
                        "debit": f"{-r.amount:.2f}" if r.amount < 0 else "",
                        "credit": f"{r.amount:.2f}" if r.amount >= 0 else "",
                        "cardholder": r.cardholder or "",
                    }
                    for r in st.rows
                ]
                logger.info(
                    f"'{file_name}': deterministic extractor verified "
                    f"({st.kind}, {len(passed_txns)} txn(s)); skipping LLM parser."
                )
                return passed_txns, True
            else:
                logger.info(
                    f"'{file_name}': deterministic extractor not verified "
                    f"({st.problems}); falling back to LLM parser."
                )
        except Exception as e:
            logger.warning(
                f"'{file_name}': deterministic extraction errored ({type(e).__name__}: {e}); "
                "falling back to LLM parser."
            )

        from src.pdf_parser import PDFParser
        from src.statement_validator import validate_statement

        parser = PDFParser()
        txns, text, summary = parser.parse_pdf_with_text(pdf_bytes, password)
        if not txns:
            parse_err = getattr(parser, "last_error", None)
            if isinstance(parse_err, str) and parse_err:
                self.failed_files[file_name] = parse_err
            else:
                self.failed_files.pop(file_name, None)
            return [], False
        self.failed_files.pop(file_name, None)

        result = validate_statement(
            txns, text, account_config, stmt_end_date, summary=summary
        )

        # Retry with the fallback model first — non-determinism / a stronger
        # model often fixes the flagged rows. Keep whichever parse validates
        # cleaner.
        if result.flagged:
            logger.warning(
                f"{len(result.flagged)} txn(s) flagged in '{file_name}'; "
                "retrying with fallback model."
            )
            retry_txns, retry_text, retry_summary = parser.parse_pdf_with_text(
                pdf_bytes,
                password,
                models=[parser.fallback_model, parser.primary_model],
            )
            if retry_txns:
                retry_result = validate_statement(
                    retry_txns,
                    retry_text or text,
                    account_config,
                    stmt_end_date,
                    summary=retry_summary,
                )
                if len(retry_result.flagged) < len(result.flagged):
                    logger.info(
                        f"Retry improved '{file_name}': "
                        f"{len(retry_result.flagged)} flagged "
                        f"(was {len(result.flagged)})."
                    )
                    result = retry_result

        if result.flagged or result.statement_flags:
            self._write_review_rows(result, matched_account, file_name)

        if result.statement_flags:
            self._soft_flagged_files.add(file_name)
        else:
            self._soft_flagged_files.discard(file_name)

        if result.flagged:
            self.quarantined_files[file_name] = len(result.flagged)
        else:
            self.quarantined_files.pop(file_name, None)

        logger.info(
            f"'{file_name}': {len(result.passed)} txn(s) passed validation, "
            f"{len(result.flagged)} flagged for review."
        )
        return result.passed, not bool(result.flagged)

    def _write_review_rows(self, result: Any, account: str, file_name: str) -> None:
        """Append flagged rows and statement-level warnings to the review surface
        for manual triage. Never raises — a review-write failure must not abort
        the run."""
        rows: list[list[Any]] = []
        for txn, reasons in result.flagged:
            rows.append(
                [
                    account,
                    str(txn.get("date", "")),
                    str(txn.get("description", "")),
                    str(txn.get("debit", "")),
                    str(txn.get("credit", "")),
                    "; ".join(reasons),
                    file_name,
                ]
            )
        for flag in result.statement_flags:
            rows.append([account, "", "STATEMENT", "", "", flag, file_name])
        if not rows:
            return
        try:
            self.data_source.write_review_rows(rows)
            self.review_write_failed_files.pop(file_name, None)
        except Exception as e:
            if result.flagged:
                self.review_write_failed_files[file_name] = len(result.flagged)
            logger.error(f"Failed to write review rows for '{file_name}': {e}")

    def _parse_statement_data_with_pandas(
        self, statement_data: list[list[str]], config: dict[str, Any]
    ) -> Optional[pd.DataFrame]:
        """Parses statement data (list of lists) using pandas, attempting dynamic header detection."""
        if not statement_data:
            logger.warning("No statement data provided to parse.")
            return None

        header_patterns = config.get("header_patterns", [])
        best_header_row_index = None

        # Attempt to find the header row index within the fetched data
        try:
            # Check first 30 rows
            max_check_rows = min(30, len(statement_data))
            for i in range(max_check_rows):
                row_content_lower = " ".join(map(str, statement_data[i])).lower()
                for pattern in header_patterns:
                    matches = sum(
                        1
                        for header_word in pattern
                        if header_word.lower() in row_content_lower
                    )
                    # Adjust threshold as needed (e.g., > 75% of words match)
                    if matches >= len(pattern) * 0.75:
                        best_header_row_index = i
                        logger.debug(
                            f"Detected header at row index {i}: {statement_data[i]}"
                        )
                        break
                if best_header_row_index is not None:
                    break
            if best_header_row_index is None:
                logger.warning(
                    f"Could not reliably detect header row based on patterns: {header_patterns}. "
                    f"Attempting parse assuming header is first row."
                )
                # Default to first row if detection fails
                best_header_row_index = 0

        except Exception as e:
            logger.error(
                f"Error during header detection: {e}. Defaulting to first row.",
                exc_info=True,
            )
            best_header_row_index = 0

        # Create DataFrame using detected header row
        try:
            header = statement_data[best_header_row_index]
            data = statement_data[best_header_row_index + 1 :]
            if (
                "special_handling" in config
                and config["special_handling"] == "hdfc_cc_tilde"
            ):
                new_data = []
                header = statement_data[best_header_row_index][0].split("~")
                for i in range(best_header_row_index + 1, len(statement_data)):
                    if statement_data[i]:
                        temp = statement_data[i][0].split("~")
                        if len(temp) == len(header):
                            new_data.append(temp)
                data = new_data

            df = pd.DataFrame(data, columns=header)

            # --- Basic Data Cleaning ---
            # Replace empty strings with NaN for better handling
            df.replace("", pd.NA, inplace=True)
            # Drop rows where all values are NaN (completely empty rows)
            df.dropna(how="all", inplace=True)
            # Remove potential unnamed columns pandas might add if header had issues
            df = df.loc[:, ~df.columns.str.contains("^Unnamed")]
            # Remove columns that are entirely empty/NaN
            df.dropna(axis=1, how="all", inplace=True)

            logger.debug(
                f"Pandas DataFrame created. Shape before standardization: {df.shape}"
            )
            if df.empty:
                logger.warning("DataFrame is empty after initial creation/cleaning.")
                return None
            return df
        except Exception as e:
            logger.error(f"Pandas DataFrame creation/cleaning failed: {e}", exc_info=e)
            return None

    def _standardize_parsed_df(
        self,
        df: pd.DataFrame,
        config: dict[str, Any],
        account_name: Optional[str] = None,
    ) -> Optional[pd.DataFrame]:
        """Standardizes column names, parses dates, and calculates amount."""
        if df is None or df.empty:
            return None

        # Make a copy
        df = df.copy()

        column_map = config["column_map"]
        date_formats = config.get("date_formats", [])
        amount_sign_col = config.get("amount_sign_col")
        debit_value = str(config.get("debit_value", "")).lower()

        # --- Rename columns ---
        rename_dict = {}
        current_columns_map = {
            str(col).strip().lower(): str(col).strip() for col in df.columns
        }
        for source_key, target_key in column_map.items():
            source_key_clean = str(source_key).strip().lower()
            if source_key_clean in current_columns_map:
                original_col_name = current_columns_map[source_key_clean]
                rename_dict[original_col_name] = target_key
            else:
                logger.warning(
                    f"Expected column '{source_key}' not found for config {config}. Skipping."
                )
        df.rename(columns=rename_dict, inplace=True)
        logger.debug(f"Columns after rename: {df.columns.tolist()}")

        # --- Date Parsing ---
        if "date" not in df.columns:
            logger.error("Standardized 'date' column not found. Cannot proceed.")
            return None
        try:
            df["date"] = df["date"].astype(object)
            df.loc[:, "date"] = df["date"].apply(
                lambda x: parse_mixed_datetime(logger, x, date_formats)
            )
            df.dropna(subset=["date"], inplace=True)
            if df.empty:
                logger.warning(
                    "DataFrame empty after date parsing/dropping failed dates."
                )
                return None
        except Exception as e:
            log_and_exit(logger, f"Error applying custom date parsing: {e}", e)
            return None

        # --- Amount Calculation ---
        if "debit" in df.columns and "credit" in df.columns:
            df["amount"] = df.apply(
                lambda row: self._parse_amount(row.get("credit"))
                - self._parse_amount(row.get("debit")),
                axis=1,
            )
        elif (
            "amount" in df.columns and amount_sign_col and amount_sign_col in df.columns
        ):
            # Ensure the 'amount' column is numeric before applying sign
            df["amount"] = df["amount"].astype(object)
            df.loc[:, "amount"] = df["amount"].apply(self._parse_amount)
            df.loc[:, "amount"] = df.apply(
                lambda r: (
                    -r["amount"]
                    if (not debit_value and pd.isna(r.get(amount_sign_col)))
                    or (str(r.get(amount_sign_col, "")).strip().lower() == debit_value)
                    else r["amount"]
                ),
                axis=1,
            )
        elif "amount" in df.columns:
            df["amount"] = df["amount"].astype(object)
            df.loc[:, "amount"] = df["amount"].apply(self._parse_amount)
        else:
            logger.error("Could not find columns to calculate amount.")
            return None

        # If an account name is passed, set it for all rows. Otherwise, assume it exists.
        if account_name:
            df["account"] = account_name

        # --- Select and Order Final Columns ---
        final_cols_data = {}
        for key in INTERNAL_TXN_KEYS:
            if key in df.columns:
                final_cols_data[key] = df[key]
            else:
                default_value: Any = None
                if key == "category":
                    default_value = DEFAULT_CATEGORY
                elif key == "remarks":
                    default_value = ""
                elif key == "description":
                    default_value = ""
                elif key == "amount":
                    default_value = 0.0
                elif key == "account":
                    default_value = account_name if account_name else "Unknown"
                final_cols_data[key] = default_value
                if key not in ["category", "remarks"]:
                    logger.warning(
                        f"Internal key '{key}' missing. Added default: {default_value}"
                    )

        final_df = pd.DataFrame(final_cols_data)
        # Ensure correct column order and select only these columns
        final_df = final_df[INTERNAL_TXN_KEYS]
        if "remarks" in final_df.columns:
            final_df["remarks"] = final_df["remarks"].apply(_clean_remark_str)

        logger.debug(f"Standardized DataFrame shape: {final_df.shape}")
        return final_df if not final_df.empty else None

    def get_old_transactions(self, account_type: str) -> list[dict[Hashable, Any]]:
        """
        Fetches and processes transactions from the main log sheet, using the
        same robust standardization pipeline as new transactions.
        """
        logger.info(f"Fetching old {account_type} transactions for processing.")
        raw_data = self.data_source.get_transaction_log_data(account_type)
        if not raw_data or len(raw_data) <= 1:
            logger.warning(f"No old {account_type} data found in data source.")
            return []

        try:
            header = raw_data[0]
            df = pd.DataFrame(raw_data[1:], columns=header)
            df.replace("", pd.NA, inplace=True)
            df.dropna(how="all", inplace=True)

            if df.empty:
                return []

            # A generic config that maps the log sheet columns to internal keys
            log_config = {
                "column_map": {
                    "Date": "date",
                    "Description": "description",
                    "Category": "category",
                    "Remarks": "remarks",
                    "Account": "account",
                    "Debit": "debit",
                    "Credit": "credit",
                },
                "date_formats": ["%Y-%m-%d"],
            }

            standardized_df = self._standardize_parsed_df(df, log_config)

            if standardized_df is None or standardized_df.empty:
                logger.warning(
                    f"Standardization of old {account_type} txns resulted in empty data."
                )
                return []

            txns = standardized_df.to_dict("records")
            # The DataFrame index is still each row's position among the log's
            # data rows: nothing in this pipeline resets it and dropna preserves
            # it. Carrying it lets recategorize address a row exactly instead of
            # matching it back by content (descriptions repeat; amounts repeat).
            # Transient, like SOURCE_KEY - storage and backup read named keys
            # only, so it never reaches either.
            for txn, row_index in zip(txns, standardized_df.index):
                txn[ROW_KEY] = int(row_index)
                if isinstance(txn["date"], pd.Timestamp):
                    txn["date"] = txn["date"].to_pydatetime()

            txns.sort(key=itemgetter("date", "account", "amount", "description"))
            if txns:
                logger.info(
                    f"Processed {len(txns)} old {account_type} txns. Latest: {txns[-1]['date']:%Y-%m-%d}"
                )
            return txns

        except Exception as e:
            log_and_exit(
                logger,
                f"Error processing old {account_type} txns from raw data: {e}",
                e,
            )
            return []

    def get_new_transactions_from_statements(
        self,
        account_type: str,
        latest_txn_by_account: dict[str, datetime.datetime],
        defer_commit: bool = False,
    ) -> list[dict[Hashable, Any]]:
        self._pending_cache_updates.pop(account_type, None)
        self._pending_review_clears.pop(account_type, None)
        all_parsed_txns = []
        account_list = BANK_ACCOUNTS if account_type == "bank" else CC_ACCOUNTS
        statement_files = self.data_source.list_statement_file_details()
        logger.info(
            f"Scanning {len(statement_files)} statement files for {account_type} transactions."
        )

        # Cache of statement file IDs already fully parsed (file ID -> latest
        # booked txn date). A statement is immutable, so once the account
        # watermark covers its latest txn there is nothing new to gain from
        # re-parsing (and re-paying the LLM). Self-healing: if rows are later
        # deleted the watermark drops below the cached date and it re-parses.
        processed_cache = self.data_source.get_processed_statements()
        newly_processed: dict[str, Any] = {}
        pending_clears: list[tuple[str, str]] = []

        seen_account_dates: set[tuple[str, Any]] = set()
        for file_info in statement_files:
            file_name, file_id = file_info.name, file_info.id
            if not file_id or account_type not in file_name.lower():
                continue

            matched_account, stmt_end_date = self._get_account_and_date_from_filename(
                file_name, account_list, account_type
            )
            if not matched_account:
                continue

            parts = matched_account.split("-")
            # Accounts are "{type}-{bank}-{name}"; tolerate shorter ids so a
            # malformed one falls through to the "no parsing config" warning
            # below rather than raising here.
            config_key = (
                f"{account_type}-{parts[1]}" if len(parts) > 1 else matched_account
            )
            stmt_end_date = self._apply_cycle_end(
                stmt_end_date, PARSING_CONFIG.get(config_key, {})
            )

            dedup_key = (matched_account, stmt_end_date)
            if stmt_end_date and dedup_key in seen_account_dates:
                logger.info(
                    f"Skipping duplicate statement '{file_name}' (already processing this period)."
                )
                continue
            if stmt_end_date:
                seen_account_dates.add(dedup_key)

            last_txn_date = latest_txn_by_account.get(matched_account)
            # Strictly *after* the statement end: a watermark sitting exactly on
            # the end date usually means we hold only that last day's rows (the
            # rest were filtered out by an inflated watermark), so the statement
            # deserves another look. Re-parsing is cheap to bound -- once it
            # parses cleanly the processed-statements cache skips it by file id.
            if (
                last_txn_date
                and stmt_end_date
                and last_txn_date.date() > stmt_end_date.date()
            ):
                continue

            # Skip statements we've already fully parsed whose latest txn the
            # account watermark still covers — no re-download, no LLM call.
            # A "partial:..." entry must NOT skip re-parsing so daily retries continue.
            cached_entry = processed_cache.get(file_id)
            if (
                isinstance(cached_entry, str)
                and not cached_entry.startswith("partial:")
                and last_txn_date
                and last_txn_date.date() >= datetime.date.fromisoformat(cached_entry)
            ):
                logger.info(
                    f"Skipping already-processed statement '{file_name}' "
                    "(cached; watermark covers it)."
                )
                continue

            is_partial_retry = (
                isinstance(cached_entry, dict)
                and cached_entry.get("status") == "partial"
            ) or (isinstance(cached_entry, str) and cached_entry.startswith("partial:"))

            logger.info(
                f"Processing statement Sheet: '{file_name}' (ID: {file_id}) for '{matched_account}'"
            )
            if config_key not in PARSING_CONFIG:
                logger.warning(
                    f"No parsing config for '{config_key}'. Skipping '{file_name}'."
                )
                continue
            config = PARSING_CONFIG[config_key]

            # Only immutable PDF statements are cached; Google Sheet statements
            # are mutable, so never cache them (and re-reading a sheet is cheap).
            pdf_clean = False

            is_pdf = file_name.lower().endswith(".pdf")
            try:
                if is_pdf:
                    logger.info(f"Processing statement PDF: '{file_name}'")
                    pdf_bytes = self.data_source.download_file(file_id)
                    passwords: list[str] = []
                    try:
                        import json
                        import os

                        from src.pdf_parser import password_candidates

                        pw_path = os.path.join("secrets", "passwords.json")
                        if os.path.exists(pw_path):
                            with open(pw_path, "r") as f:
                                pw_data = json.load(f)
                                # Account-specific key first (e.g.
                                # "axis-secondary"), then the bank-level key
                                # (e.g. "axis"). Each value may be a single
                                # password or a list of them; every candidate is
                                # tried in order, so a rotated password can be
                                # added ahead of the old one without breaking
                                # statements still locked with the old one.
                                parts = matched_account.split("-")
                                specific_key = "-".join(parts[1:]).lower()
                                bank_key = (
                                    parts[1].lower()
                                    if len(parts) > 1
                                    else matched_account.lower()
                                )
                                for key in (specific_key, bank_key):
                                    for pw in password_candidates(pw_data.get(key)):
                                        if pw not in passwords:
                                            passwords.append(pw)
                    except Exception as e:
                        logger.warning(
                            f"Failed to load password for {matched_account}: {e}"
                        )

                    passed_txns, pdf_clean = self._parse_validate_pdf(
                        pdf_bytes,
                        passwords,
                        config,
                        matched_account,
                        stmt_end_date,
                        file_name,
                    )
                    if passed_txns:
                        df = pd.DataFrame(passed_txns)
                        df.replace("", pd.NA, inplace=True)
                        if "cardholder" in df.columns:

                            def _apply_cardholder_tag(row: pd.Series) -> str:
                                desc = _clean_remark_str(row.get("description"))
                                raw_cr = row.get("credit")
                                raw_amt = row.get("amount")
                                credit: Any = 0.0
                                if (
                                    raw_cr is not None
                                    and not pd.isna(raw_cr)
                                    and str(raw_cr).strip() != ""
                                ):
                                    credit = raw_cr
                                elif (
                                    raw_amt is not None
                                    and not pd.isna(raw_amt)
                                    and str(raw_amt).strip() != ""
                                ):
                                    credit = raw_amt

                                if is_card_bill_payment_or_cashback(desc, credit):
                                    tag = None
                                else:
                                    ch = row.get("cardholder")
                                    tag = resolve_cardholder_tag(ch, self.addon_cards)
                                existing_rem = _clean_remark_str(row.get("remarks"))
                                if existing_rem:
                                    if tag and tag not in existing_rem:
                                        return f"{existing_rem}; {tag}"
                                    return existing_rem
                                return tag or ""

                            df["remarks"] = df.apply(_apply_cardholder_tag, axis=1)
                        else:
                            df["remarks"] = ""
                        # Parse the verbatim date tokens deterministically with
                        # the account's own formats (LLM no longer reformats).
                        # Always allow ISO as a fallback: it is unambiguous, so
                        # strptime matches it exactly and we never fall through to
                        # parse_mixed_datetime's dayfirst pandas guess, which
                        # silently garbles ISO dates (2026-05-02 -> 2026-02-05).
                        pdf_date_formats = list(config.get("date_formats", []))
                        if "%Y-%m-%d" not in pdf_date_formats:
                            pdf_date_formats.append("%Y-%m-%d")
                        config = {
                            "column_map": {
                                "date": "date",
                                "description": "description",
                                "debit": "debit",
                                "credit": "credit",
                                "remarks": "remarks",
                            },
                            "date_formats": pdf_date_formats,
                        }
                    else:
                        df = None
                else:
                    if not config.get("column_map"):
                        raise ValueError(
                            f"Config '{config_key}' is PDF-only (no column_map); "
                            f"cannot parse non-PDF '{file_name}'."
                        )
                    first_sheet_name = self.data_source.get_first_sheet_name_from_file(
                        file_id
                    )
                    if not first_sheet_name:
                        logger.warning(
                            f"Cannot get sheet name for {file_id}. Skipping."
                        )
                        continue

                    raw_statement_data = self.data_source.get_sheet_data(
                        file_id, first_sheet_name, "A:Z"
                    )
                    if not raw_statement_data:
                        logger.warning(
                            f"No data from statement Sheet '{file_name}'. Skipping."
                        )
                        continue

                    df = self._parse_statement_data_with_pandas(
                        raw_statement_data, config
                    )

                if df is not None and not df.empty:
                    std_df = self._standardize_parsed_df(df, config, matched_account)
                    surviving_idx = (
                        set(std_df.index)
                        if (std_df is not None and not std_df.empty)
                        else set()
                    )
                    std_dropped_raw: list[dict[str, Any]] = (
                        [
                            passed_txns[idx]
                            for idx in range(len(passed_txns))
                            if idx not in surviving_idx
                        ]
                        if is_pdf
                        else []
                    )
                    if (std_df is None or std_df.empty) and not std_dropped_raw:
                        logger.warning(f"Standardization empty for '{file_name}'.")
                        continue

                    file_txns = (
                        std_df.to_dict("records")
                        if (std_df is not None and not std_df.empty)
                        else []
                    )
                    for txn in file_txns:
                        if isinstance(txn["date"], pd.Timestamp):
                            txn["date"] = txn["date"].to_pydatetime()
                    file_txns = [
                        txn
                        for txn in file_txns
                        if isinstance(txn["date"], datetime.datetime)
                    ]
                    unparseable_count = len(std_dropped_raw)

                    # Universal future-date guard: a real transaction cannot be
                    # dated after today. Catches parser hallucinations on every
                    # path (PDF or Sheet) regardless of the incremental filter
                    # below, which — being forward-only — would otherwise let a
                    # future-dated row sail straight through.
                    now = datetime.datetime.now()
                    future = [t for t in file_txns if t["date"] > now]
                    if future:
                        logger.warning(
                            f"Dropped {len(future)} future-dated txn(s) from "
                            f"'{file_name}' (latest {max(t['date'] for t in future):%Y-%m-%d})."
                        )
                        file_txns = [t for t in file_txns if t["date"] <= now]

                    stmt_max_date = (
                        max(t["date"] for t in file_txns) if file_txns else None
                    )
                    original_count = len(file_txns)
                    dropped_parse_rows = unparseable_count + len(future)
                    parse_loss = bool(dropped_parse_rows)
                    if is_pdf and dropped_parse_rows:
                        self.quarantined_files[file_name] = (
                            self.quarantined_files.get(file_name, 0)
                            + dropped_parse_rows
                        )
                        if pdf_clean:
                            loss_rows: list[list[Any]] = []
                            for raw_ut in std_dropped_raw:
                                loss_rows.append(
                                    [
                                        matched_account,
                                        str(raw_ut.get("date") or "UNPARSEABLE"),
                                        str(raw_ut.get("description") or ""),
                                        str(raw_ut.get("debit") or ""),
                                        str(raw_ut.get("credit") or ""),
                                        "unparseable date",
                                        file_name,
                                    ]
                                )
                            for ft in future:
                                amt = float(ft.get("amount", 0.0) or 0.0)
                                loss_rows.append(
                                    [
                                        matched_account,
                                        ft["date"].strftime("%Y-%m-%d"),
                                        self._clean_cell(ft.get("description", "")),
                                        f"{-amt:.2f}" if amt < 0 else "",
                                        f"{amt:.2f}" if amt >= 0 else "",
                                        "future date",
                                        file_name,
                                    ]
                                )
                            try:
                                self.data_source.write_review_rows(loss_rows)
                                self.review_write_failed_files.pop(file_name, None)
                            except Exception as e:
                                self.review_write_failed_files[file_name] = (
                                    dropped_parse_rows
                                )
                                logger.error(
                                    f"Failed to write parse-loss review rows for '{file_name}': {e}"
                                )

                    if is_pdf:
                        if is_partial_retry:
                            prev_emitted_list: list[list[Any]] = (
                                [
                                    [str(item[0]), round(float(item[1]), 2)]
                                    for item in cached_entry.get("emitted", [])
                                    if isinstance(item, (list, tuple))
                                    and len(item) == 2
                                ]
                                if isinstance(cached_entry, dict)
                                else []
                            )
                            base_wm: Optional[datetime.datetime] = None
                            if isinstance(cached_entry, dict) and cached_entry.get(
                                "base_watermark"
                            ):
                                try:
                                    base_wm = datetime.datetime.fromisoformat(
                                        cached_entry["base_watermark"]
                                    )
                                except Exception:
                                    base_wm = None

                            opened_lookback_flag = (
                                bool(cached_entry.get("opened_lookback", False))
                                if isinstance(cached_entry, dict)
                                else True
                            )
                            if (
                                not opened_lookback_flag
                                and isinstance(cached_entry, dict)
                                and cached_entry.get("was_first_ingest", False)
                                and not prev_emitted_list
                                and base_wm is not None
                                and stmt_max_date
                                and stmt_max_date.date() > base_wm.date()
                            ):
                                opened_lookback_flag = True

                            if base_wm is not None:
                                if opened_lookback_flag:
                                    cutoff = base_wm - datetime.timedelta(
                                        days=STATEMENT_LOOKBACK_DAYS
                                    )
                                    file_txns = [
                                        t for t in file_txns if t["date"] >= cutoff
                                    ]
                                else:
                                    file_txns = [
                                        t for t in file_txns if t["date"] > base_wm
                                    ]

                            prev_counts = Counter((d, a) for d, a in prev_emitted_list)
                            consumed_txns: list[dict[Hashable, Any]] = []
                            pass1_remaining: list[dict[Hashable, Any]] = []
                            for txn in file_txns:
                                ms_key = (
                                    txn["date"].strftime("%Y-%m-%d"),
                                    round(float(txn["amount"]), 2),
                                )
                                if prev_counts[ms_key] > 0:
                                    prev_counts[ms_key] -= 1
                                    consumed_txns.append(txn)
                                else:
                                    pass1_remaining.append(txn)

                            # Pass 2: absorb value-date vs transaction-date drift
                            # (±LOOKBACK_DATE_TOLERANCE_DAYS) when Day 1 used the LLM
                            # and Day 2 used deterministic extraction on the same row.
                            rescued: list[dict[Hashable, Any]] = []
                            for txn in pass1_remaining:
                                t_date = txn["date"].date()
                                t_amt = round(float(txn["amount"]), 2)
                                matched_drift_key: Optional[tuple[str, float]] = None
                                for delta in range(1, LOOKBACK_DATE_TOLERANCE_DAYS + 1):
                                    for sign in (-1, 1):
                                        cand_d = (
                                            t_date
                                            + datetime.timedelta(days=sign * delta)
                                        ).isoformat()
                                        cand_key = (cand_d, t_amt)
                                        if prev_counts[cand_key] > 0:
                                            matched_drift_key = cand_key
                                            break
                                    if matched_drift_key is not None:
                                        break
                                if matched_drift_key is not None:
                                    prev_counts[matched_drift_key] -= 1
                                    consumed_txns.append(txn)
                                else:
                                    rescued.append(txn)
                            file_txns = rescued
                            if file_txns:
                                for ct in consumed_txns:
                                    ct[SOURCE_KEY] = file_name
                                    ct[EFFECTIVE_WM_KEY] = base_wm
                                for rt in file_txns:
                                    rt[EFFECTIVE_WM_KEY] = base_wm
                                if consumed_txns:
                                    file_txns[0][PRE_CONSUMED_KEY] = consumed_txns

                            if pdf_clean and stmt_max_date and not parse_loss:
                                newly_processed[file_id] = (
                                    stmt_max_date.date().isoformat()
                                )
                            else:
                                newly_processed[file_id] = {
                                    "status": "partial",
                                    "base_watermark": (
                                        cached_entry.get("base_watermark")
                                        if isinstance(cached_entry, dict)
                                        else (base_wm.isoformat() if base_wm else None)
                                    ),
                                    "opened_lookback": opened_lookback_flag,
                                    "was_first_ingest": (
                                        cached_entry.get("was_first_ingest", False)
                                        if isinstance(cached_entry, dict)
                                        else False
                                    ),
                                    "emitted": prev_emitted_list
                                    + [
                                        [
                                            t["date"].strftime("%Y-%m-%d"),
                                            round(float(t["amount"]), 2),
                                        ]
                                        for t in file_txns
                                    ],
                                }
                        else:
                            was_first_ingest = file_id not in processed_cache
                            opened_lookback = bool(
                                was_first_ingest
                                and last_txn_date
                                and stmt_max_date
                                and stmt_max_date.date() > last_txn_date.date()
                            )
                            if last_txn_date:
                                if opened_lookback:
                                    cutoff = last_txn_date - datetime.timedelta(
                                        days=STATEMENT_LOOKBACK_DAYS
                                    )
                                    file_txns = [
                                        txn
                                        for txn in file_txns
                                        if txn["date"] >= cutoff
                                    ]
                                else:
                                    file_txns = [
                                        txn
                                        for txn in file_txns
                                        if txn["date"] > last_txn_date
                                    ]

                            if pdf_clean and stmt_max_date and not parse_loss:
                                newly_processed[file_id] = (
                                    stmt_max_date.date().isoformat()
                                )
                            elif not pdf_clean or parse_loss:
                                newly_processed[file_id] = {
                                    "status": "partial",
                                    "base_watermark": (
                                        last_txn_date.isoformat()
                                        if last_txn_date
                                        else None
                                    ),
                                    "opened_lookback": opened_lookback,
                                    "was_first_ingest": was_first_ingest,
                                    "emitted": [
                                        [
                                            t["date"].strftime("%Y-%m-%d"),
                                            round(float(t["amount"]), 2),
                                        ]
                                        for t in file_txns
                                    ],
                                }
                    else:
                        if last_txn_date:
                            file_txns = [
                                txn for txn in file_txns if txn["date"] > last_txn_date
                            ]
                    logger.debug(
                        f"Filtered {original_count - len(file_txns)} old txns from '{file_name}'."
                    )
                    if file_txns:
                        logger.info(
                            f"Parsed {len(file_txns)} new txns from '{file_name}'."
                        )
                        # Tag the origin so the matcher can tell a statement's own
                        # repeated rows (real) from the same row arriving via a
                        # second feed (a duplicate). Stripped before storage.
                        for txn in file_txns:
                            txn[SOURCE_KEY] = file_name
                        all_parsed_txns.extend(file_txns)
                    else:
                        logger.info(f"No new txns in '{file_name}' after filter.")

                    if (
                        is_pdf
                        and pdf_clean
                        and not parse_loss
                        and file_name not in self._soft_flagged_files
                    ):
                        pending_clears.append((matched_account, file_name))
                else:
                    if is_pdf and not passed_txns:
                        if pdf_clean and file_name not in self._soft_flagged_files:
                            pending_clears.append((matched_account, file_name))
                        elif not pdf_clean and file_id not in processed_cache:
                            newly_processed[file_id] = {
                                "status": "partial",
                                "base_watermark": (
                                    last_txn_date.isoformat() if last_txn_date else None
                                ),
                                "opened_lookback": False,
                                "was_first_ingest": True,
                                "emitted": [],
                            }
                    logger.info(f"0 txns or empty DataFrame from '{file_name}'.")
            except Exception as e:
                self.failed_files[file_name] = f"{type(e).__name__}: {e}"
                logger.error(f"Failed to process sheet '{file_name}': {e}", exc_info=e)

        if all_parsed_txns:
            all_parsed_txns.sort(
                key=itemgetter("date", "account", "amount", "description")
            )
            logger.info(
                f"Total {len(all_parsed_txns)} new {account_type} txns from statements. "
                f"Latest: {all_parsed_txns[-1]['date']:%Y-%m-%d}"
            )
        else:
            logger.info(f"No new {account_type} txns from statements.")

        if newly_processed:
            self._pending_cache_updates[account_type] = newly_processed
        if pending_clears:
            self._pending_review_clears[account_type] = pending_clears
        if not defer_commit:
            self.commit_statement_progress(account_type)
        return all_parsed_txns

    @staticmethod
    def _clean_cell(value: Any, default: Any = "") -> Any:
        """Coerce None / NaN / pd.NA to a JSON-safe default.

        Empty sheet cells come back from pandas as float('nan') or pd.NA; left as-is they
        serialize to a literal ``NaN`` token or raise TypeError on pd.NA, and the Sheets
        API rejects the whole payload.
        """
        if value is None:
            return default
        try:
            if bool(pd.isna(value)):
                return default
        except (TypeError, ValueError):
            pass
        return value

    def _format_txns_for_storage(self, txns: list[dict]) -> List[List[Any]]:
        values = []
        for txn in txns:
            date_str = (
                txn["date"].strftime("%Y-%m-%d")
                if isinstance(txn.get("date"), datetime.datetime)
                else ""
            )
            amount = txn.get("amount", 0.0)
            try:
                amount = float(amount)
                debit = f"{-amount:.2f}" if amount < 0 else ""
                credit = f"{amount:.2f}" if amount >= 0 else ""
            except (ValueError, TypeError):
                debit, credit = "", ""
            values.append(
                [
                    date_str,
                    self._clean_cell(txn.get("description", "")),
                    debit,
                    credit,
                    self._clean_cell(txn.get("category"), DEFAULT_CATEGORY),
                    self._clean_cell(txn.get("remarks", "")),
                    self._clean_cell(txn.get("account"), "Unknown"),
                ]
            )
        return values

    def add_new_transactions_to_log(self, txns: list[dict], account_type: str) -> None:
        if not txns:
            logger.info(f"No new {account_type} txns to add.")
            return
        logger.info(f"Preparing to add {len(txns)} new {account_type} txns to log.")
        data_values = self._format_txns_for_storage(txns)
        self.data_source.append_transactions_to_log(account_type, data_values)

    def apply_category_updates(
        self, account_type: str, updates: list[Tuple[int, str]]
    ) -> int:
        """Write new categories into specific log rows, and nothing else.

        Re-reads the log and refuses any row whose Category cell is not still
        DEFAULT_CATEGORY. Recategorization only ever *fills in* a blank label, so
        a row that already carries one means the index is stale (something wrote
        to this log in between) — better to skip it and say so than to overwrite
        a real category.
        """
        if not updates:
            logger.info(f"No category updates to apply for {account_type}.")
            return 0

        raw = self.data_source.get_transaction_log_data(account_type)
        rows = raw[1:] if raw else []
        cat_col = EXPECTED_SHEET_COLUMNS.index("Category")

        safe: list[Tuple[int, str]] = []
        skipped: list[Tuple[int, str]] = []
        for row_index, category in updates:
            if not 0 <= row_index < len(rows):
                skipped.append((row_index, "row index out of range"))
                continue
            row = rows[row_index]
            current = str(row[cat_col]).strip() if len(row) > cat_col else ""
            if current != DEFAULT_CATEGORY:
                skipped.append(
                    (row_index, f"category is {current!r}, not uncategorized")
                )
                continue
            safe.append((row_index, category))

        if skipped:
            logger.warning(
                f"Skipping {len(skipped)} category update(s) for {account_type}: "
                + "; ".join(f"row {i}: {why}" for i, why in skipped[:10])
            )

        updated = self.data_source.update_transaction_categories(account_type, safe)
        logger.info(
            f"Applied {updated} category update(s) to the {account_type} log "
            f"({len(skipped)} skipped)."
        )
        return updated

    def overwrite_transaction_log(self, txns: list[dict], account_type: str) -> None:
        if not txns:
            logger.warning(f"No txns to overwrite for {account_type}.")
            return
        logger.info(f"Preparing to overwrite {len(txns)} {account_type} txns in log.")
        data_values = self._format_txns_for_storage(txns)
        # write_transactions_to_log is a safe overwrite (write-then-trim); do NOT
        # pre-clear here or a failed write would leave the log empty.
        self.data_source.write_transactions_to_log(account_type, data_values)
        self._verify_overwrite(account_type, len(data_values))

    def _verify_overwrite(self, account_type: str, expected: int) -> None:
        """Read the log back and confirm it holds exactly `expected` data rows.

        A silent partial write or a truncated read-back would otherwise leave the
        sheet short without anyone noticing; fail loudly so the run stops and the
        user can restore from backup (--restore-db).
        """
        readback = self.data_source.get_transaction_log_data(account_type)
        rows = [r for r in readback if any(str(c).strip() for c in r)]
        # Drop a leading header row if present (Sheets range starts at the header).
        if rows and str(rows[0][0]).strip().lower() == "date":
            rows = rows[1:]
        if len(rows) != expected:
            log_and_exit(
                logger,
                f"Post-write verification FAILED for {account_type}: wrote {expected} "
                f"rows but read back {len(rows)}. The sheet may be truncated/corrupted "
                f"- restore from backup with `python main.py --restore-db`.",
            )
        logger.info(
            f"Verified {account_type} log: {len(rows)} rows written and read back."
        )

    def get_all_transactions_for_recategorize(self) -> list[dict]:
        logger.info(
            "Fetching all existing transactions for recategorization via TransactionProcessor."
        )
        bank_txns = self.get_old_transactions("bank")
        cc_txns = self.get_old_transactions("cc")
        all_txns = bank_txns + cc_txns
        all_txns.sort(key=itemgetter("date", "account", "amount", "description"))
        logger.info(f"Processor fetched {len(all_txns)} total txns for recategorize.")
        return all_txns
