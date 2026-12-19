import os
import os.path
import json
import logging
import re
from datetime import datetime, timedelta
import base64
import io

from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from google_auth_oauthlib.flow import InstalledAppFlow
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
from googleapiclient.http import MediaIoBaseUpload

logger = logging.getLogger(__name__)

# If modifying these scopes, delete the file token.json.
SCOPES = ["https://www.googleapis.com/auth/gmail.modify"]

# Processed emails are tagged with this label (instead of being trashed) so the
# source email is preserved for recovery and excluded from future fetches.
PROCESSED_LABEL = "GajanaProcessed"

# Matches e.g. "for the period November 13, 2026 to December 12, 2026" in
# ICICI CC statement subjects so manually forwarded or delayed statements still
# get the exact statement cycle's YYYY-MM prefix instead of the forward date.
_SUBJECT_PERIOD_RE = re.compile(
    r"for the period\s+([A-Za-z]+\s+\d{1,2},\s+\d{4})\s+to\s+"
    r"([A-Za-z]+\s+\d{1,2},\s+\d{4})",
    re.IGNORECASE,
)


def _month_for_statement_date(ref_date: datetime) -> str:
    """Map a statement end/arrival date to its ``YYYY-MM`` filename bucket.

    Statements arriving or ending before the 15th belong to the previous month
    (matching Gajana's ``statement_cycle_end_day`` convention); on/after the
    15th they belong to that month.
    """
    if ref_date.day < 15:
        return (ref_date - timedelta(days=20)).strftime("%Y-%m")
    return ref_date.strftime("%Y-%m")


def _statement_month_from_message(msg: dict) -> str:
    """Derive the ``YYYY-MM`` statement month from an email's subject period
    end date when present, falling back to the email's internal arrival date."""
    headers = msg.get("payload", {}).get("headers", [])
    subject = ""
    for hdr in headers:
        if str(hdr.get("name", "")).lower() == "subject":
            subject = str(hdr.get("value", ""))
            break

    match = _SUBJECT_PERIOD_RE.search(subject)
    if match:
        end_str = " ".join(match.group(2).split())
        for fmt in ("%B %d, %Y", "%b %d, %Y"):
            try:
                return _month_for_statement_date(datetime.strptime(end_str, fmt))
            except ValueError:
                continue

    internal_date = int(msg["internalDate"]) / 1000.0
    return _month_for_statement_date(datetime.fromtimestamp(internal_date))


class GmailFetcher:
    def __init__(self, drive_service):
        self.drive_service = drive_service  # Reuse Gajana's service account for Drive
        self.gmail_service = self._get_gmail_service()
        self.settings = self._load_settings()

    def _load_settings(self):
        settings_path = os.path.join(os.path.dirname(__file__), "settings.json")
        try:
            with open(settings_path, "r") as f:
                return json.load(f)
        except Exception as e:
            logger.error(f"Failed to load settings.json: {e}")
            return None

    _OAUTH_PORT = 8081

    def _get_gmail_service(self):
        creds = None
        # Put credentials in the root secrets/ folder
        token_path = os.path.join(os.getcwd(), "secrets", "gmail_token.json")
        creds_path = os.path.join(os.getcwd(), "secrets", "gmail_credentials.json")

        if os.path.exists(token_path):
            creds = Credentials.from_authorized_user_file(token_path, SCOPES)

        if not creds or not creds.valid:
            if creds and creds.expired and creds.refresh_token:
                creds.refresh(Request())
            else:
                if not os.path.exists(creds_path):
                    logger.error(
                        f"Missing {creds_path}. Please download an OAuth 2.0 "
                        "Desktop Client ID JSON from GCP and place it there."
                    )
                    return None
                flow = InstalledAppFlow.from_client_secrets_file(creds_path, SCOPES)
                port = self._OAUTH_PORT
                logger.info("\n" + "=" * 80)
                logger.info(
                    "HEADLESS AUTHENTICATION — two steps before opening the URL:"
                )
                logger.info("")
                logger.info(
                    "STEP 1: In a NEW terminal on your LOCAL machine, open an SSH tunnel:"
                )
                logger.info(
                    f"        ssh -L {port}:localhost:{port} <user>@<this-server-ip>"
                )
                logger.info("")
                logger.info("STEP 2: Open this URL in your local browser:")
                # Generate and print the URL so user can see it before run_local_server blocks
                flow.redirect_uri = f"http://localhost:{port}/"
                auth_url, _ = flow.authorization_url(prompt="consent")
                logger.info(f"        {auth_url}")
                logger.info("")
                logger.info(
                    "After you approve access, the browser will redirect to localhost "
                    f"(port {port}) through the tunnel. Auth completes automatically."
                )
                logger.info("=" * 80 + "\n")
                creds = flow.run_local_server(port=port, open_browser=False)

            with open(token_path, "w") as token:
                token.write(creds.to_json())

        try:
            service = build("gmail", "v1", credentials=creds)
            return service
        except HttpError as error:
            logger.error(f"An error occurred setting up Gmail service: {error}")
            return None

    def _get_or_create_label_id(self):
        """Returns the id of the processed-marker label, creating it if needed."""
        try:
            labels = (
                self.gmail_service.users()
                .labels()
                .list(userId="me")
                .execute()
                .get("labels", [])
            )
            for lbl in labels:
                if lbl["name"] == PROCESSED_LABEL:
                    return lbl["id"]
            created = (
                self.gmail_service.users()
                .labels()
                .create(
                    userId="me",
                    body={
                        "name": PROCESSED_LABEL,
                        "labelListVisibility": "labelShow",
                        "messageListVisibility": "show",
                    },
                )
                .execute()
            )
            logger.info(f"Created Gmail label '{PROCESSED_LABEL}'.")
            return created["id"]
        except HttpError as error:
            logger.error(f"Could not get/create label '{PROCESSED_LABEL}': {error}")
            return None

    def fetch_and_upload(self, days_back=7):
        """Fetch statement PDFs from Gmail and upload to Drive.

        Returns the number of new PDFs uploaded this run (used by the daily
        monitor to detect a stale statement pipeline)."""
        if not self.gmail_service or not self.settings:
            return 0

        uploaded_count = 0
        folder_id = self.settings.get("gajana_folder_id")
        configs = self.settings.get("configs", [])
        label_id = self._get_or_create_label_id()

        # Calculate date for search query
        date_from = (datetime.now() - timedelta(days=days_back)).strftime("%Y/%m/%d")

        for config in configs:
            subject = config["subject"]
            prefix = config["prefix"]
            sender = config.get("from")
            recipient = config.get("to")

            query = ""
            if sender:
                query += f"from:{sender} "
            if recipient:
                query += f"to:{recipient} "
            query += (
                f'subject:"{subject}" has:attachment '
                f"-in:trash -label:{PROCESSED_LABEL} after:{date_from}"
            )

            logger.info(f"Searching Gmail for: {query}")

            try:
                results = (
                    self.gmail_service.users()
                    .messages()
                    .list(userId="me", q=query)
                    .execute()
                )
                messages = results.get("messages", [])

                if not messages:
                    continue

                for message in messages:
                    msg = (
                        self.gmail_service.users()
                        .messages()
                        .get(userId="me", id=message["id"])
                        .execute()
                    )

                    date_str = _statement_month_from_message(msg)
                    file_name = f"{prefix}-{date_str}.pdf"

                    # Check if file already exists in Drive. If so, append _copyX so we NEVER lose data.
                    base_file_name = file_name
                    copy_idx = 1
                    while True:
                        query_drive = f"name='{file_name}' and '{folder_id}' in parents and trashed=false"
                        res = (
                            self.drive_service.files()
                            .list(q=query_drive, spaces="drive")
                            .execute()
                        )
                        if not res.get("files", []):
                            break
                        # Append copy suffix
                        name_part, ext_part = base_file_name.rsplit(".", 1)
                        file_name = f"{name_part}_copy{copy_idx}.{ext_part}"
                        copy_idx += 1

                    # Find PDF attachment
                    parts = msg["payload"].get("parts", [])
                    for part in parts:
                        if part["filename"] and part["filename"].lower().endswith(
                            ".pdf"
                        ):
                            if "data" in part["body"]:
                                data = part["body"]["data"]
                            else:
                                att_id = part["body"]["attachmentId"]
                                att = (
                                    self.gmail_service.users()
                                    .messages()
                                    .attachments()
                                    .get(userId="me", messageId=msg["id"], id=att_id)
                                    .execute()
                                )
                                data = att["data"]

                            file_data = base64.urlsafe_b64decode(data.encode("UTF-8"))

                            # Upload to Drive
                            file_metadata = {"name": file_name, "parents": [folder_id]}
                            media = MediaIoBaseUpload(
                                io.BytesIO(file_data),
                                mimetype="application/pdf",
                                resumable=True,
                            )

                            logger.info(f"Uploading {file_name} to Drive...")
                            uploaded_file = (
                                self.drive_service.files()
                                .create(
                                    body=file_metadata, media_body=media, fields="id"
                                )
                                .execute()
                            )
                            logger.info(
                                f"Successfully created {file_name} with ID: {uploaded_file.get('id')}"
                            )
                            uploaded_count += 1

                            # Label the email as processed (instead of trashing)
                            # so the source email is preserved for recovery and
                            # excluded from future fetches.
                            if label_id:
                                self.gmail_service.users().messages().modify(
                                    userId="me",
                                    id=msg["id"],
                                    body={"addLabelIds": [label_id]},
                                ).execute()
                                logger.info(
                                    f"Labeled email {msg['id']} '{PROCESSED_LABEL}'."
                                )
                            else:
                                logger.warning(
                                    f"No label id; email {msg['id']} left as-is."
                                )
                            break  # Found the attachment

            except HttpError as error:
                logger.error(f"An error occurred searching Gmail: {error}")

        return uploaded_count


def run_plugin(drive_service, days_back=7):
    logger.info("Starting Gmail Fetcher Plugin...")
    fetcher = GmailFetcher(drive_service)
    uploaded_count = fetcher.fetch_and_upload(days_back=days_back)
    logger.info(f"Gmail Fetcher Plugin finished. Uploaded {uploaded_count} new PDF(s).")
    return uploaded_count
