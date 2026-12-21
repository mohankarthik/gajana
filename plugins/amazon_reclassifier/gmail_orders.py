"""Read-only Gmail fetcher and parser for Amazon.in order and cancellation emails."""

from __future__ import annotations

import base64
import binascii
import calendar
import datetime
import email.utils
import html
import json
import logging
import os
import re
import tempfile
from dataclasses import dataclass
from typing import Any, Optional

logger = logging.getLogger(__name__)

SCOPES = ["https://www.googleapis.com/auth/gmail.modify"]
IST = datetime.timezone(datetime.timedelta(hours=5, minutes=30))

_ORDER_ID_RE = re.compile(r"\b(\d{3}-\d{7}-\d{7})\b")
_ORDER_ID_URL_RE = re.compile(r"orderID=(\d{3}-\d{7}-\d{7})", re.IGNORECASE)
_ORDER_SECTION_SPLIT_RE = re.compile(r"(?im)^[ \t]*Order\s*#[ \t]*\r?$")
_ITEM_RE = re.compile(
    r"^[ \t]*\*\s+([^\r\n]+?)(?:\r?\n\s*){1,2}Quantity:\s*(\d+)(?:\r?\n\s*){1,2}"
    r"(?:(\d[\d,]*(?:\.\d+)?)\s*INR|(?:Rs\.?|₹)\s*(\d[\d,]*(?:\.\d+)?))",
    re.MULTILINE | re.IGNORECASE,
)
_ORDER_TOTAL_RE = re.compile(
    r"^[ \t]*Total(?:\r?\n\s*){1,2}"
    r"(?:(\d[\d,]*(?:\.\d+)?)\s*INR|(?:Rs\.?|₹)\s*(\d[\d,]*(?:\.\d+)?))",
    re.MULTILINE | re.IGNORECASE,
)
_FRESH_MARKER_RE = re.compile(
    r"(?:\bamazon\s+fresh\b|fresh\.amazon\.in)", re.IGNORECASE
)
_TAG_RE = re.compile(r"<[^>]+>")


@dataclass
class AmazonItem:
    """One parsed Amazon.in order (or cancellation/refund) line item."""

    order_id: str
    order_date: datetime.date
    item_name: str
    quantity: int
    unit_price: float
    is_fresh: bool = False
    is_cancellation: bool = False
    order_total: Optional[float] = None
    bundle_id: str = ""

    @property
    def line_total(self) -> float:
        sign = -1.0 if self.is_cancellation else 1.0
        return round(sign * self.unit_price * self.quantity, 2)


def normalize_item_name(name: str) -> str:
    """Normalize an item title for dedup, cancellation matching, and caching."""
    s = re.sub(r"\s+", " ", str(name or "")).strip().lower()
    return s


def month_bounds(ym: str) -> tuple[datetime.date, datetime.date]:
    """Return (first_day, last_day) for a ``YYYY-MM`` string."""
    m = re.fullmatch(r"(\d{4})-(\d{2})", ym.strip())
    if not m:
        raise ValueError(f"Invalid month format {ym!r}; expected YYYY-MM.")
    year, month = int(m.group(1)), int(m.group(2))
    if not 1 <= month <= 12:
        raise ValueError(f"Invalid month number in {ym!r}.")
    last_day = calendar.monthrange(year, month)[1]
    return datetime.date(year, month, 1), datetime.date(year, month, last_day)


def build_gmail_service(
    token_path: str = os.path.join("secrets", "gmail_token.json"),
    creds_path: str = os.path.join("secrets", "gmail_credentials.json"),
) -> Any:
    """Build a read-only-usage Gmail API service reusing Gajana's OAuth token.

    Never deletes, trashes, or modifies emails.
    """
    from google.auth.transport.requests import Request
    from google.oauth2.credentials import Credentials
    from googleapiclient.discovery import build

    del creds_path  # interactive OAuth stays in gmail_fetcher
    if not os.path.exists(token_path):
        logger.error(
            f"Missing Gmail token at {token_path}. Run gmail_fetcher authentication first."
        )
        return None
    with open(token_path, "r", encoding="utf-8") as f:
        token_data = json.load(f)
    token_scopes = token_data.get("scopes") or SCOPES
    creds = Credentials.from_authorized_user_file(token_path, token_scopes)
    if creds and creds.expired and creds.refresh_token:
        creds.refresh(Request())
        token_dir = os.path.dirname(os.path.abspath(token_path)) or "."
        fd, tmp_path = tempfile.mkstemp(prefix=".token_", suffix=".tmp", dir=token_dir)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(creds.to_json())
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, token_path)
        except Exception:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
            raise
    if not creds or not creds.valid:
        logger.error(f"Gmail token at {token_path} is invalid.")
        return None
    return build("gmail", "v1", credentials=creds, cache_discovery=False)


def _extract_headers(msg: dict[str, Any]) -> dict[str, str]:
    headers = msg.get("payload", {}).get("headers", [])
    return {
        str(h.get("name", "")).lower(): str(h.get("value", ""))
        for h in headers
        if isinstance(h, dict)
    }


def _decode_b64url(data: str) -> str:
    cleaned = "".join(data.split())
    if not cleaned:
        return ""
    padded = cleaned + ("=" * (-len(cleaned) % 4))
    try:
        return base64.urlsafe_b64decode(padded.encode("ascii")).decode(
            "utf-8", errors="replace"
        )
    except (binascii.Error, ValueError) as e:
        logger.warning(f"Skipping undecodable base64url email body part: {e}")
        return ""


def _extract_body_text(payload: dict[str, Any]) -> str:
    """Extract text/plain recursively, falling back to stripped text/html."""
    if isinstance(payload.get("plain_text"), str):
        return payload["plain_text"]

    def _find_mime(node: dict[str, Any], wanted: str) -> str:
        mt = str(node.get("mimeType", "")).lower()
        body = node.get("body", {})
        data = body.get("data") if isinstance(body, dict) else None
        if mt == wanted and isinstance(data, str) and data:
            return _decode_b64url(data)
        for part in node.get("parts", []) or []:
            if isinstance(part, dict):
                found = _find_mime(part, wanted)
                if found:
                    return found
        return ""

    plain = _find_mime(payload, "text/plain")
    if plain.strip():
        return plain
    raw_html = _find_mime(payload, "text/html")
    if raw_html:
        text = re.sub(r"(?is)<(script|style).*?>.*?</\1>", " ", raw_html)
        text = re.sub(r"(?i)<br\s*/?>|</p>|</div>|</li>|</tr>", "\n", text)
        return html.unescape(_TAG_RE.sub(" ", text))
    return ""


def _parse_message_date(msg: dict[str, Any], headers: dict[str, str]) -> datetime.date:
    """Resolve message timestamp in IST so late-night orders stay in the right month."""
    internal = msg.get("internalDate")
    if internal is not None:
        try:
            dt = datetime.datetime.fromtimestamp(int(internal) / 1000.0, tz=IST)
            return dt.date()
        except (TypeError, ValueError, OSError):
            pass
    date_hdr = headers.get("date", "")
    if date_hdr:
        try:
            dt = email.utils.parsedate_to_datetime(date_hdr)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=datetime.timezone.utc)
            return dt.astimezone(IST).date()
        except (TypeError, ValueError):
            pass
    return datetime.date.today()


def _parse_price(raw_a: Optional[str], raw_b: Optional[str]) -> float:
    raw = raw_a if raw_a is not None else (raw_b or "0")
    return round(float(raw.replace(",", "")), 2)


def _is_cancellation_email(headers: dict[str, str], body: str) -> bool:
    sender = headers.get("from", "").lower()
    if "auto-confirm@amazon.in" in sender:
        return False
    subject = headers.get("subject", "").lower()
    body_low = body.lower()
    if "return@amazon.in" in sender:
        return True
    if any(k in subject for k in ("cancelled", "canceled", "refund", "return")):
        return True
    if "payments-messages@amazon.in" in sender and "refund" in body_low:
        return True
    return "your items were cancelled" in body_low or "item was cancelled" in body_low


def parse_amazon_email(msg: dict[str, Any]) -> list[AmazonItem]:
    """Parse one Gmail API message dict (or fixture dict) into AmazonItem records."""
    headers = _extract_headers(msg)
    payload = msg.get("payload", {})
    body = _extract_body_text(payload)
    if not body:
        return []

    msg_date = _parse_message_date(msg, headers)
    msg_id = str(msg.get("id") or "")
    is_cancel = _is_cancellation_email(headers, body)
    parts = _ORDER_SECTION_SPLIT_RE.split(body)
    if len(parts) > 1:
        preamble = parts[0]
        sections = parts[1:]
    else:
        preamble = ""
        sections = parts
    msg_fresh = bool(
        _FRESH_MARKER_RE.search(headers.get("subject", ""))
        or _FRESH_MARKER_RE.search(preamble)
    )

    items: list[AmazonItem] = []
    for sec in sections:
        parsed_matches = list(_ITEM_RE.finditer(sec))
        if not parsed_matches:
            continue
        header_chunk = sec[: parsed_matches[0].start()]
        m_hdr = _ORDER_ID_URL_RE.search(header_chunk) or _ORDER_ID_RE.search(
            header_chunk
        )
        m_any = _ORDER_ID_URL_RE.search(sec) or _ORDER_ID_RE.search(sec)
        m_ord = m_hdr or m_any
        order_id = m_ord.group(1) if m_ord else "unknown"

        total_match = _ORDER_TOTAL_RE.search(sec)
        order_total: Optional[float] = None
        if total_match:
            raw_total = _parse_price(total_match.group(1), total_match.group(2))
            if raw_total > 0:
                order_total = raw_total

        sec_fresh = msg_fresh or bool(_FRESH_MARKER_RE.search(header_chunk))
        for m_item in parsed_matches:
            name = re.sub(r"\s+", " ", m_item.group(1)).strip()
            qty = int(m_item.group(2))
            price = _parse_price(m_item.group(3), m_item.group(4))
            if qty <= 0 or price <= 0 or not name:
                continue
            items.append(
                AmazonItem(
                    order_id=order_id,
                    order_date=msg_date,
                    item_name=name,
                    quantity=qty,
                    unit_price=price,
                    is_fresh=sec_fresh,
                    is_cancellation=is_cancel,
                    order_total=order_total,
                    bundle_id=msg_id,
                )
            )
    return items


def _list_all_message_ids(gmail_service: Any, query: str) -> list[str]:
    ids: list[str] = []
    page_token: Optional[str] = None
    while True:
        kwargs: dict[str, Any] = {"userId": "me", "q": query}
        if page_token:
            kwargs["pageToken"] = page_token
        resp = gmail_service.users().messages().list(**kwargs).execute()
        for m in resp.get("messages", []) or []:
            if "id" in m:
                ids.append(str(m["id"]))
        page_token = resp.get("nextPageToken")
        if not page_token:
            break
    return ids


def fetch_amazon_messages(gmail_service: Any, ym: str) -> list[dict[str, Any]]:
    """Fetch order confirmations and cancellation/refund emails for ``ym`` (read-only)."""
    first_day, last_day = month_bounds(ym)
    q_start = (first_day - datetime.timedelta(days=1)).strftime("%Y/%m/%d")
    q_order_end = (last_day + datetime.timedelta(days=2)).strftime("%Y/%m/%d")
    q_cancel_end = (last_day + datetime.timedelta(days=15)).strftime("%Y/%m/%d")

    queries = [
        f"from:auto-confirm@amazon.in after:{q_start} before:{q_order_end}",
        (
            "((from:order-update@amazon.in subject:(cancelled OR refund OR return)) "
            "OR from:return@amazon.in "
            "OR (from:payments-messages@amazon.in subject:refund)) "
            f"after:{q_start} before:{q_cancel_end}"
        ),
    ]

    seen_ids: set[str] = set()
    messages: list[dict[str, Any]] = []
    for q in queries:
        logger.info(f"Searching Gmail (read-only): {q}")
        for msg_id in _list_all_message_ids(gmail_service, q):
            if msg_id in seen_ids:
                continue
            seen_ids.add(msg_id)
            msg = (
                gmail_service.users()
                .messages()
                .get(userId="me", id=msg_id, format="full")
                .execute()
            )
            messages.append(msg)
    return messages


def load_emails_from_fixture(path: str) -> list[dict[str, Any]]:
    """Load recorded Gmail message dicts from a JSON fixture file."""
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
    if not isinstance(data, list):
        raise ValueError(f"Email fixture {path} must contain a JSON list.")
    return data


def collect_monthly_items(messages: list[dict[str, Any]], ym: str) -> list[AmazonItem]:
    """Parse, deduplicate, filter to ``ym``, and net cancellations against orders."""
    order_items: list[AmazonItem] = []
    cancel_items: list[AmazonItem] = []
    seen_orders: set[tuple[str, str, int, float]] = set()
    seen_cancels: set[tuple[str, str, str, int, float]] = set()

    for msg in messages:
        msg_id = str(msg.get("id") or "")
        for item in parse_amazon_email(msg):
            key = (
                item.order_id,
                normalize_item_name(item.item_name),
                item.quantity,
                round(item.unit_price, 2),
            )
            if item.is_cancellation:
                cancel_key = (msg_id,) + key
                if cancel_key not in seen_cancels:
                    seen_cancels.add(cancel_key)
                    cancel_items.append(item)
            else:
                if item.order_date.strftime("%Y-%m") != ym:
                    continue
                if key not in seen_orders:
                    seen_orders.add(key)
                    order_items.append(item)

    # Apply cancellations against matching order items (even if cancelled next month).
    for cancel in cancel_items:
        c_norm = normalize_item_name(cancel.item_name)
        rem_qty = cancel.quantity
        for orig in order_items:
            if rem_qty <= 0:
                break
            if (
                orig.order_id == cancel.order_id
                and normalize_item_name(orig.item_name) == c_norm
                and orig.quantity > 0
            ):
                take = min(orig.quantity, rem_qty)
                orig.quantity -= take
                rem_qty -= take
        if rem_qty > 0:
            logger.warning(
                f"Unmatched Amazon cancellation ({cancel.order_id}, "
                f"{cancel.item_name!r}, unmatched_qty={rem_qty})."
            )

    return [item for item in order_items if item.quantity > 0]
