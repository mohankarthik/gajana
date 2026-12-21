# gajana/interfaces.py
from __future__ import annotations

import abc
from typing import Any, List, Optional, Dict, Tuple


class DataSourceFile:
    def __init__(self, id: str, name: str):
        self.id = id
        self.name = name


class DataSourceInterface(abc.ABC):
    """
    Abstract Base Class defining the interface for data source operations.
    Implementations of this interface will handle the specifics of interacting
    with a particular data storage backend (e.g., Google Sheets, a database).
    """

    @abc.abstractmethod
    def list_statement_file_details(self) -> List[DataSourceFile]:
        """
        Lists details of statement files (e.g., Sheets in Google Drive).

        Returns:
            A list of dictionaries, where each dictionary contains details
            like 'id' and 'name' of a statement file.
        """
        pass

    @abc.abstractmethod
    def get_sheet_data(
        self, source_id: str, sheet_name: Optional[str], range_spec: str
    ) -> List[List[Any]]:
        """
        Fetches raw data from a specific sheet or source.

        Args:
            source_id: The identifier of the data source (e.g., Google Sheet ID).
            sheet_name: The specific sheet/table name within the source.
            If None, implementation might use a default or the first.
            range_spec: The range within the sheet to fetch (e.g., "A:Z", "A1:H100").

        Returns:
            A list of lists representing the raw row data.
        """
        pass

    @abc.abstractmethod
    def get_transaction_log_data(self, log_type: str) -> List[List[Any]]:
        """
        Fetches raw data from the main transaction log (e.g., "Bank transactions" sheet).

        Args:
            log_type: Identifier for the log (e.g., "bank", "cc").

        Returns:
            A list of lists representing the raw row data from the log.
        """
        pass

    @abc.abstractmethod
    def append_transactions_to_log(
        self, log_type: str, data_values: List[List[Any]]
    ) -> None:
        """
        Appends new rows of data to the specified transaction log.

        Args:
            log_type: Identifier for the log (e.g., "bank", "cc").
            data_values: A list of lists, where each inner list is a row to append.
        """
        pass

    @abc.abstractmethod
    def clear_transaction_log_range(self, log_type: str, start_row: int = 3) -> None:
        """
        Clears the data range in the specified transaction log.

        Args:
            log_type: Identifier for the log (e.g., "bank", "cc").
            start_row: First (1-indexed) row to clear from; rows above are kept.
        """
        pass

    @abc.abstractmethod
    def write_transactions_to_log(
        self, log_type: str, data_values: List[List[Any]]
    ) -> None:
        """
        Writes data to the specified transaction log, typically overwriting existing data in a defined range.

        Args:
            log_type: Identifier for the log (e.g., "bank", "cc").
            data_values: A list of lists, where each inner list is a row to write.
        """
        pass

    @abc.abstractmethod
    def update_transaction_categories(
        self, log_type: str, updates: List[Tuple[int, str]]
    ) -> int:
        """Rewrite only the Category cell of specific rows, leaving all else alone.

        Recategorization changes at most a few hundred cells; rewriting the whole
        log to do that puts every row in the blast radius for no reason (and a
        full round-trip re-formats amounts that nobody asked to touch).

        Args:
            log_type: Identifier for the log (e.g., "bank", "cc").
            updates: (row_index, category) pairs. row_index indexes the *data*
                rows of get_transaction_log_data(), i.e. 0 is the first row
                after the header, so callers never deal in backend addressing.

        Returns:
            The number of rows actually updated.
        """
        pass

    def update_transaction_cells(
        self,
        log_type: str,
        updates: List[Tuple[int, Optional[str], Optional[str]]],
    ) -> int:
        """Rewrite Category (col F) and/or Remarks (col G) cells for specific rows.

        Each tuple is ``(row_index, category_or_none, remarks_or_none)``, where
        ``row_index`` is 0-based within data rows after the header and ``None``
        leaves that cell untouched.
        """
        raise NotImplementedError(
            f"{type(self).__name__} does not implement update_transaction_cells."
        )

    @abc.abstractmethod
    def get_first_sheet_name_from_file(self, file_id: str) -> Optional[str]:
        """Gets the name (title) of the first visible sheet in a spreadsheet file."""
        pass

    @abc.abstractmethod
    def download_file(self, file_id: str) -> bytes:
        """Downloads/reads a file's raw content and returns its bytes."""
        pass

    def write_review_rows(self, data_values: List[List[Any]]) -> None:
        """Appends rows that failed extraction validation to a review location
        for manual inspection. Default is a no-op so backends without a review
        surface (e.g. CSV) simply skip it."""
        return None

    def clear_review_rows(self, account: str, file_name: str) -> None:
        """Clears rows from the review location for a statement that parsed cleanly.
        Default is a no-op so backends without a review surface simply skip it."""
        return None

    def get_unresolved_review_counts(self) -> Optional[Dict[str, int]]:
        """Returns unresolved review rows mapped by file_name -> count.
        Returns None if not supported or unable to read, so caller can fall back."""
        return None

    def get_processed_statements(self) -> Dict[str, Any]:
        """Returns a cache of statement file IDs already fully parsed, mapping
        file ID -> the latest transaction date (ISO) or partial status dict that
        parse booked. Used to skip re-parsing (and re-paying the LLM for)
        immutable statements the account watermark already covers. Default empty
        so backends without persistent state (e.g. CSV, tests) always re-parse."""
        return {}

    def save_processed_statements(self, cache: Dict[str, Any]) -> None:
        """Persists the processed-statements cache. Default no-op."""
        return None


class BackupInterface(abc.ABC):
    """
    Abstract Base Class defining the interface for backup operations.
    """

    @abc.abstractmethod
    def backup(self, transactions: List[Dict[str, Any]]) -> None:
        """
        Backs up a list of transactions to a persistent store.

        Args:
            transactions: A list of standardized transaction dictionaries.
        """
        pass

    @abc.abstractmethod
    def restore(self) -> List[Dict[str, Any]]:
        """
        Restores all transactions from the persistent store.

        Returns:
            A list of all standardized transaction dictionaries from the backup.
        """
        pass
