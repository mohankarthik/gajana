"""Local CSV implementation of the DataSourceInterface for testing and local use."""

from __future__ import annotations

import csv
import logging
import os
from typing import Any, List, Optional, Tuple

from src.interfaces import DataSourceFile, DataSourceInterface
from src.constants import (
    BANK_TRANSACTIONS_SHEET_NAME,
    CC_TRANSACTIONS_SHEET_NAME,
    EXPECTED_SHEET_COLUMNS,
)
from src.settings import CASH_TRANSACTIONS_SHEET_NAME

CASH_SHEET_COLUMNS = ["Date", "Description", "Debit", "Credit", "Category", "Remarks"]

logger = logging.getLogger(__name__)


class CSVDataSource(DataSourceInterface):
    """CSV implementation of the DataSourceInterface.

    Handles reading and writing transaction data using local CSV files.
    Useful for end-to-end testing without external API dependencies.
    """

    def __init__(self, root_path: str) -> None:
        """Constructor.

        Args:
            root_path: The base directory where CSV files are stored.
                       It should contain a 'statements' directory and
                       the master log files.
        """
        self.root_path = root_path
        self.statements_path = os.path.join(root_path, "statements")
        self.logger = logger

        # Ensure directories exist
        os.makedirs(self.statements_path, exist_ok=True)

        # Initialize master log files if they don't exist
        self._init_log_file(BANK_TRANSACTIONS_SHEET_NAME)
        self._init_log_file(CC_TRANSACTIONS_SHEET_NAME)

    def _get_log_path(self, log_type: str) -> str:
        """Helper to get the full path for a transaction log file."""
        sheet_name = (
            BANK_TRANSACTIONS_SHEET_NAME
            if log_type == "bank"
            else CC_TRANSACTIONS_SHEET_NAME
        )
        return os.path.join(self.root_path, f"{sheet_name}.csv")

    def _init_log_file(self, sheet_name: str) -> None:
        """Creates the CSV file with headers if it doesn't exist."""
        path = os.path.join(self.root_path, f"{sheet_name}.csv")
        if not os.path.exists(path):
            self.logger.info(f"Initializing master log: {path}")
            with open(path, "w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                # First column is usually empty in the sheet or contains an ID,
                # but based on range B2:H, we map to EXPECTED_SHEET_COLUMNS directly.
                # However, the Google Sheets range is B2:H, and the interface returns List[List[Any]].
                # To match Google Sheet behavior exactly, we should store data
                # consistent with how it's retrieved.
                writer.writerow(EXPECTED_SHEET_COLUMNS)

    def list_statement_file_details(self) -> List[DataSourceFile]:
        """Lists details of CSV files in the statements directory."""
        files_details: List[DataSourceFile] = []
        self.logger.info(f"Listing CSV statements from: {self.statements_path}")

        if not os.path.exists(self.statements_path):
            return files_details

        for filename in os.listdir(self.statements_path):
            if (
                filename.endswith(".csv")
                or filename.endswith(".gsheet.csv")
                or filename.endswith(".pdf")
            ):
                # We use the filename as the ID for local files
                files_details.append(DataSourceFile(filename, filename))

        self.logger.info(f"Found {len(files_details)} statement files.")
        return files_details

    def get_sheet_data(
        self, source_id: str, sheet_name: Optional[str], range_spec: str
    ) -> List[List[Any]]:
        """Fetches raw data from a specific local CSV file.

        For statements, source_id is the filename.
        range_spec is currently ignored for simplicity or could be implemented if needed.
        """
        file_path = os.path.join(self.statements_path, source_id)
        # If not in statements, check if it's one of the master logs
        if not os.path.exists(file_path):
            file_path = os.path.join(
                self.root_path,
                source_id if source_id.endswith(".csv") else f"{source_id}.csv",
            )

        if not os.path.exists(file_path):
            self.logger.warning(f"File not found: {file_path}")
            return []

        self.logger.debug(f"Reading CSV data from: {file_path}")
        try:
            with open(file_path, "r", encoding="utf-8") as f:
                reader = csv.reader(f)
                return list(reader)
        except Exception as e:
            self.logger.error(f"Error reading CSV {file_path}: {e}")
            return []

    def get_transaction_log_data(self, log_type: str) -> List[List[Any]]:
        """Fetches data from the local master CSV log."""
        path = self._get_log_path(log_type)
        self.logger.info(f"Reading {log_type} log from: {path}")

        if not os.path.exists(path):
            return []

        try:
            with open(path, "r", encoding="utf-8") as f:
                reader = csv.reader(f)
                data = list(reader)
                # Google Sheets range B2:H seems to include the header as the first row.
                # So we must return the entire data including the header to match GoogleDataSource.
                return data
        except Exception as e:
            self.logger.error(f"Error reading path {path}: {e}")
            return []

    def append_transactions_to_log(
        self, log_type: str, data_values: List[List[Any]]
    ) -> None:
        """Appends rows to the local master CSV log."""
        if not data_values:
            return

        path = self._get_log_path(log_type)
        self.logger.info(f"Appending {len(data_values)} rows to {path}")

        try:
            with open(path, "a", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerows(data_values)
        except Exception as e:
            self.logger.error(f"Error appending to {path}: {e}")

    def clear_transaction_log_range(self, log_type: str, start_row: int = 3) -> None:
        """Clears data from the local master CSV log (keeps header).

        ``start_row`` exists for interface parity with the Sheets backend. For a
        local file the master log is fully rewritten on every overwrite, so a
        trailing-only clear (start_row > 3) has nothing to remove and is a no-op.
        """
        if start_row > 3:
            return
        path = self._get_log_path(log_type)
        self.logger.info(f"Clearing log: {path}")

        try:
            with open(path, "w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow(EXPECTED_SHEET_COLUMNS)
        except Exception as e:
            self.logger.error(f"Error clearing {path}: {e}")

    def write_transactions_to_log(
        self, log_type: str, data_values: List[List[Any]]
    ) -> None:
        """Overwrites the local master CSV log atomically (header + all rows)."""
        path = self._get_log_path(log_type)
        tmp_path = f"{path}.tmp"
        try:
            with open(tmp_path, "w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow(EXPECTED_SHEET_COLUMNS)
                writer.writerows(data_values)
            os.replace(tmp_path, path)
        except Exception as e:
            self.logger.error(f"Error writing {path}: {e}")
            if os.path.exists(tmp_path):
                os.remove(tmp_path)

    def update_transaction_categories(
        self, log_type: str, updates: List[Tuple[int, str]]
    ) -> int:
        """Rewrite only the Category field of the given rows, atomically."""
        if not updates:
            return 0
        path = self._get_log_path(log_type)
        if not os.path.exists(path):
            self.logger.warning(f"No log to update at {path}")
            return 0
        with open(path, "r", encoding="utf-8") as f:
            rows = list(csv.reader(f))
        if not rows:
            return 0
        header, data = rows[0], rows[1:]
        cat_col = EXPECTED_SHEET_COLUMNS.index("Category")
        updated = 0
        for row_index, category in updates:
            if not 0 <= row_index < len(data):
                self.logger.warning(f"Row index {row_index} out of range; skipped.")
                continue
            row = data[row_index]
            if len(row) <= cat_col:
                row.extend([""] * (cat_col + 1 - len(row)))
            row[cat_col] = category
            updated += 1
        tmp_path = f"{path}.tmp"
        try:
            with open(tmp_path, "w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow(header)
                writer.writerows(data)
            os.replace(tmp_path, path)
        except Exception as e:
            self.logger.error(f"Error writing {path}: {e}")
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
            return 0
        return updated

    def update_transaction_cells(
        self,
        log_type: str,
        updates: List[Tuple[int, Optional[str], Optional[str]]],
    ) -> int:
        """Atomically update Category and/or Remarks cells on the local CSV log."""
        if not updates:
            return 0
        path = self._get_log_path(log_type)
        if not os.path.exists(path):
            self.logger.warning(f"No log to update at {path}")
            return 0
        with open(path, "r", encoding="utf-8") as f:
            rows = list(csv.reader(f))
        if not rows:
            return 0
        header, data = rows[0], rows[1:]
        cat_col = EXPECTED_SHEET_COLUMNS.index("Category")
        rem_col = EXPECTED_SHEET_COLUMNS.index("Remarks")
        needed_len = max(cat_col, rem_col) + 1
        updated_cells = 0
        for row_index, category, remarks in updates:
            if not 0 <= row_index < len(data):
                self.logger.warning(f"Row index {row_index} out of range; skipped.")
                continue
            row = data[row_index]
            if len(row) < needed_len:
                row.extend([""] * (needed_len - len(row)))
            if category is not None:
                row[cat_col] = category
                updated_cells += 1
            if remarks is not None:
                row[rem_col] = remarks
                updated_cells += 1
        if updated_cells == 0:
            return 0
        tmp_path = f"{path}.tmp"
        try:
            with open(tmp_path, "w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow(header)
                writer.writerows(data)
            os.replace(tmp_path, path)
        except Exception as e:
            self.logger.error(f"Error writing {path}: {e}")
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
            return 0
        return updated_cells

    def get_first_sheet_name_from_file(self, file_id: str) -> Optional[str]:
        """For CSV, we just return the filename or a dummy value."""
        return "Sheet1"

    def download_file(self, file_id: str) -> bytes:
        """Reads and returns the raw bytes of a local statement file."""
        file_path = os.path.join(self.statements_path, file_id)
        if not os.path.exists(file_path):
            file_path = os.path.join(self.root_path, file_id)
        if not os.path.exists(file_path):
            raise FileNotFoundError(f"File not found: {file_path}")
        self.logger.debug(f"Downloading/reading local file bytes: {file_path}")
        with open(file_path, "rb") as f:
            return f.read()

    # --- Cash ledger (lazy; created only on append) -------------------------
    def _get_cash_log_path(self) -> str:
        return os.path.join(self.root_path, f"{CASH_TRANSACTIONS_SHEET_NAME}.csv")

    def get_cash_log_data(self) -> List[List[Any]]:
        """Return data rows (header excluded) from the local Cash Transactions CSV."""
        path = self._get_cash_log_path()
        if not os.path.exists(path):
            return []
        try:
            with open(path, "r", encoding="utf-8") as f:
                rows = list(csv.reader(f))
            return rows[1:] if len(rows) > 1 else []
        except Exception as e:
            self.logger.error(f"Error reading cash log {path}: {e}")
            return []

    def append_cash_rows(self, data_values: List[List[Any]]) -> None:
        """Append rows (B:G schema) to the local Cash Transactions CSV, creating it lazily."""
        if not data_values:
            return
        path = self._get_cash_log_path()
        needs_header = not os.path.exists(path)
        with open(path, "a", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            if needs_header:
                writer.writerow(CASH_SHEET_COLUMNS)
            writer.writerows(data_values)
