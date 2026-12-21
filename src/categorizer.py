"""Provides methods to categorize transactions.

Layered categorization (each layer only runs if configured):

1. Exact lookup   -- (norm-desc, sign) majority vote from labeled history.
2. Rule matchers  -- hand-written rules in ``data/matchers.json``.
3. Consensus fuzzy-- IDF nearest-neighbour, strict unanimous gate.
4. LLM fallback   -- Haiku for novel merchants, cached + fed back to layer 1.
5. Default        -- ``Uncategorized`` + a REVIEW remark for human triage.

With no index built and the LLM disabled (the default), only layer 2 runs, so
behaviour is identical to the original rule-only categorizer.
"""

from __future__ import annotations

import datetime
import json
import logging
import math
import re
from collections.abc import Iterable
from typing import Any, Hashable, Optional

from src.category_index import CategoryIndex, normalize_retired_categories
from src.constants import DEFAULT_CATEGORY, MATCHERS_FILE_PATH
from src.llm_categorizer import LLMCategorizer
from src.settings import (
    ADDON_CARDS,
    CATEGORIZER_GUARDS,
    RETIRED_CATEGORIES,
    _parse_categorizer_guards,
)
from src.addon_tracker import (
    _clean_remark_str,
    is_card_bill_payment_or_cashback,
    is_reimbursable_addon_row,
    match_addon_repayment,
    parse_addon_repay_tag,
    parse_addon_tag,
    parse_addon_config,
)
from src.utils import log_and_exit

logger = logging.getLogger(__name__)

REVIEW_REMARK = "REVIEW: auto-categorization uncertain"
LOWCONF_REMARK = "REVIEW: low-confidence auto-category"
REFUND_MATCH_PREFIX = "auto-refund-match:"
HIGH_VALUE_CREDIT_REMARK = "REVIEW: high-value credit — verify category"
CORP_REIMBURSE_REMARK = "REVIEW: corporate reimbursement — verify category"
HIGH_VALUE_DEBIT_REMARK = "REVIEW: high-value spend — verify category"
DINING_LODGING_REMARK = "REVIEW: lodging/event booked as Dining — verify category"
AMBIGUOUS_MERCHANT_REMARK = "REVIEW: mixed-category merchant — verify/split"

_REFUND_CUE_RE = re.compile(
    r"(?:\b(?:refund|reversal|chargeback)\b|\bupiret-)",
    re.IGNORECASE,
)
_TRAILING_REF_RE = re.compile(r"\(?\bref#?\b.*|\bvalue\s+dt\b.*", re.IGNORECASE)
_LEADING_EMI_RE = re.compile(r"^\s*emi\s+", re.IGNORECASE)
_GLUED_NOISE_RE = re.compile(
    r"(?:smartbuy|bangalore|bengaluru|mumbai|delhi|gurgaon|chennai|hyderabad|kochi|pune|noida|kolkata)",
    re.IGNORECASE,
)
_VPA_HANDLE_RE = re.compile(r"[^\s/-]*@[^\s/-]*")
_IFSC_CODE_RE = re.compile(r"\b[a-z]{4}0[a-z0-9]{6}\b", re.IGNORECASE)
_STRUCTURED_NEFT_IMPS_RE = re.compile(
    r"^\s*(?:neft|imps)\s+(?:cr|dr)\s*[-/]\s*[a-z]{4}0[a-z0-9]{6}\s*[-/]\s*([^-/]+)",
    re.IGNORECASE,
)
_REFUND_STOPWORDS = frozenset(
    {
        "neft",
        "imps",
        "upi",
        "upiret",
        "refund",
        "reversal",
        "rev",
        "emi",
        "pos",
        "ind",
        "raz",
        "pvt",
        "ltd",
        "limited",
        "private",
        "india",
        "bangalore",
        "bengaluru",
        "mumbai",
        "delhi",
        "new",
        "gurgaon",
        "chennai",
        "hyderabad",
        "kochi",
        "payments",
        "payment",
        "bank",
        "hdfc",
        "icici",
        "axis",
        "sbi",
        "okhdfcbank",
        "okicici",
        "okaxis",
        "oksbi",
        "okbizaxis",
        "okkotak",
        "ybl",
        "ibl",
        "axl",
        "paytm",
        "ptaxis",
        "ptsbi",
        "apl",
        "value",
        "ref",
        "via",
        "smartbuy",
        "com",
        "www",
        "http",
        "https",
        "cr",
        "dr",
        "in",
        "to",
        "by",
        "of",
        "at",
        "on",
        "dt",
        "ac",
        "no",
        "id",
        "rs",
        "mr",
        "ms",
        "vt",
    }
)
_GENERIC_MERCHANT_WORDS = frozenset(
    {
        "hotel",
        "hotels",
        "resort",
        "resorts",
        "store",
        "stores",
        "market",
        "online",
        "digital",
        "services",
        "service",
        "solutions",
        "enterprises",
        "enterprise",
        "technologies",
        "technology",
        "systems",
        "trading",
        "retail",
        "global",
        "shopping",
        "travel",
        "travels",
        "flight",
        "flights",
        "credit",
        "transfer",
        "health",
        "healthcare",
        "hospital",
        "clinic",
        "medical",
        "pharmacy",
        "company",
    }
)


def _to_date(val: Any) -> Optional[datetime.date]:
    """Convert datetime/date/ISO string to datetime.date, or None."""
    if val is None:
        return None
    if isinstance(val, datetime.datetime):
        return val.date()
    if isinstance(val, datetime.date):
        return val
    s = str(val).strip()
    if len(s) >= 10:
        try:
            return datetime.date.fromisoformat(s[:10])
        except ValueError:
            return None
    return None


def _is_protected_credit_category(category: str) -> bool:
    """True for Transfer/Income/Investment Income/Tax categories that refund matching must never override."""
    low = str(category or "").strip().lower()
    return (
        low.startswith("transfer:")
        or low.startswith("income:")
        or low.startswith("investment income:")
        or low in ("transfer", "tax")
    )


def _is_eligible_refund_source_category(category: str, retired: set[str]) -> bool:
    """True if a debit's category can serve as the target of a matched refund."""
    low = str(category or "").strip().lower()
    if not low or low == DEFAULT_CATEGORY.lower() or low == "reversal":
        return False
    if low in retired:
        return False
    return not _is_protected_credit_category(category)


def _refund_merchant_signature(desc: Any) -> tuple[str, set[str]]:
    """Return (compact_alpha_key, distinctive_tokens) for refund-to-debit matching."""
    s = _clean_remark_str(desc).lower()
    s = _TRAILING_REF_RE.sub("", s)
    s = _LEADING_EMI_RE.sub("", s)
    m_neft = _STRUCTURED_NEFT_IMPS_RE.match(s)
    if m_neft:
        s = m_neft.group(1)
    s = _VPA_HANDLE_RE.sub(" ", s)
    s = _IFSC_CODE_RE.sub(" ", s)
    spaced = _GLUED_NOISE_RE.sub(" ", s)
    ordered_tokens = [
        tok for tok in re.findall(r"[a-z]{2,}", spaced) if tok not in _REFUND_STOPWORDS
    ]
    compact = "".join(ordered_tokens)
    tokens = {tok for tok in ordered_tokens if len(tok) >= 3}
    return compact, tokens


def _merchants_match(sig_a: tuple[str, set[str]], sig_b: tuple[str, set[str]]) -> bool:
    """True when two normalized merchant signatures refer to the same merchant."""
    compact_a, tokens_a = sig_a
    compact_b, tokens_b = sig_b
    if (
        compact_a
        and compact_b
        and compact_a not in _GENERIC_MERCHANT_WORDS
        and compact_b not in _GENERIC_MERCHANT_WORDS
    ):
        if compact_a == compact_b and len(compact_a) >= 4:
            return True
        if min(len(compact_a), len(compact_b)) >= 6 and (
            compact_a in compact_b or compact_b in compact_a
        ):
            return True
    shared = {t for t in (tokens_a & tokens_b) if t not in _GENERIC_MERCHANT_WORDS}
    if len(shared) >= 2:
        return True
    if len(shared) == 1:
        tok = next(iter(shared))
        if len(tok) >= 6:
            return True
    return False


def _flag_remark(txn: dict[Hashable, Any], remark: str) -> None:
    """Set a review remark only if the txn has no existing remark (preserving addon tags).

    Empty sheet cells arrive as float('nan') or pd.NA; treat those (and None) as empty so
    the tag is not silently suppressed by a NaN/NA remark.
    """
    cur_str = _clean_remark_str(txn.get("remarks"))
    if not cur_str:
        txn["remarks"] = remark
        return
    if remark in cur_str:
        return
    if cur_str.lower().startswith(("addon:", "addon-repay:", "auto-refund-match:")):
        txn["remarks"] = f"{cur_str}; {remark}"


_set_auto_remark = _flag_remark


class Categorizer:
    """Categorizes transactions via lookup + rules + fuzzy + optional LLM.

    Each rule object should have:
        - "category": string (the category to assign)
        - "description": list of strings/regex patterns to match against description
    Optional keys in rule objects:
        - "debit": boolean (true = match only debits, false = match only credits)
        - "account": string (substring to match against transaction account name)
        - "use_regex": boolean (true if description strings are regex patterns)
    """

    def __init__(
        self,
        matchers_file: str = MATCHERS_FILE_PATH,
        index: Optional[CategoryIndex] = None,
        llm: Optional[LLMCategorizer] = None,
        addon_cards: Optional[dict[str, Any]] = None,
        retired_categories: Optional[Iterable[str]] = None,
        guard_config: Optional[dict[str, Any]] = None,
    ) -> None:
        """Constructor.

        Args:
            matchers_file: Path to the matchers JSON. Defaults to MATCHERS_FILE_PATH.
            index: Pre-built CategoryIndex (lookup + fuzzy). None disables those layers.
            llm: LLMCategorizer for novel-merchant fallback. None disables that layer.
            addon_cards: Add-on cards configuration. Defaults to ADDON_CARDS.
            retired_categories: Categories excluded from all auto-categorization layers.
                Defaults to RETIRED_CATEGORIES from settings.json.
            guard_config: Optional refund-matching and REVIEW threshold overrides.
                Defaults to CATEGORIZER_GUARDS from settings.json.
        """
        self.matchers: list[dict[str, Any]] = []
        self.index = index
        self.llm = llm
        self.addon_cards = addon_cards if addon_cards is not None else ADDON_CARDS
        self.addon_primaries, self.addon_users = parse_addon_config(self.addon_cards)
        raw_retired = (
            retired_categories if retired_categories is not None else RETIRED_CATEGORIES
        )
        self.retired_categories: set[str] = normalize_retired_categories(raw_retired)
        self.guards: dict[str, Any] = _parse_categorizer_guards(
            guard_config if guard_config is not None else CATEGORIZER_GUARDS
        )
        self._debit_history: list[dict[str, Any]] = []
        self.allowed_categories: list[str] = []
        self.examples: dict[str, list[str]] = {}
        try:
            logger.info(f"Loading categorization matchers from: {matchers_file}")
            with open(matchers_file, "r", encoding="utf-8") as f:
                self.matchers = json.load(f)
            assert isinstance(self.matchers, list), "Matchers JSON root must be a list."
            logger.info(f"Successfully loaded {len(self.matchers)} matchers.")
        except FileNotFoundError:
            log_and_exit(
                logger,
                f"Matchers file not found at '{matchers_file}'. Categorization will default.",
            )
        except (json.JSONDecodeError, AssertionError):
            log_and_exit(
                logger, f"Error loading or validating matchers file '{matchers_file}'"
            )
        except Exception as e:
            log_and_exit(
                logger,
                f"Unexpected error loading matchers from '{matchers_file}': {e}",
                e,
            )

    def build_index(
        self,
        historical_txns: list[dict[Hashable, Any]],
        enable_llm: bool = False,
    ) -> None:
        """Build the lookup index (and optional LLM) from labeled history.

        Derives the allowed-category vocabulary from history + matcher rules and
        precomputes few-shot examples so the LLM layer is constrained to known
        categories.
        """
        filtered_txns = [
            t
            for t in historical_txns
            if not is_reimbursable_addon_row(t, self.addon_cards)
            and _clean_remark_str(t.get("category")).lower()
            not in self.retired_categories
        ]

        def _is_auto_refund_credit(txn: dict[Hashable, Any]) -> bool:
            try:
                raw_amt = float(txn.get("amount", 0.0))
                is_credit = not math.isnan(raw_amt) and raw_amt > 0
            except (TypeError, ValueError):
                return False
            return (
                is_credit
                and REFUND_MATCH_PREFIX in _clean_remark_str(txn.get("remarks")).lower()
            )

        clean_history = [
            t
            for t in filtered_txns
            if _clean_remark_str(t.get("category"))
            and _clean_remark_str(t.get("description"))
        ]
        index_txns = [t for t in clean_history if not _is_auto_refund_credit(t)]
        self.index = CategoryIndex().build(
            index_txns, retired_categories=self.retired_categories
        )
        self._debit_history = []
        for txn in filtered_txns:
            entry = self._make_debit_record(txn)
            if entry is not None:
                self._debit_history.append(entry)

        cats: set[str] = set()
        for txn in filtered_txns:
            c = _clean_remark_str(txn.get("category"))
            if c and c != DEFAULT_CATEGORY:
                cats.add(c)
        for m in self.matchers:
            m_cat = _clean_remark_str(m.get("category"))
            if (
                m_cat
                and m_cat != DEFAULT_CATEGORY
                and m_cat.lower() not in self.retired_categories
            ):
                cats.add(m_cat)
        self.allowed_categories = sorted(cats)
        self.examples = LLMCategorizer.build_examples(
            clean_history, self.allowed_categories
        )

        if enable_llm and self.llm is None:
            self.llm = LLMCategorizer()
        logger.info(
            f"Categorizer index ready: {len(self.allowed_categories)} categories, "
            f"LLM={'on' if self.llm else 'off'}."
        )

    def _match_rules(
        self, txn: dict[Hashable, Any], is_debit: bool, *, override_only: bool = False
    ) -> Optional[str]:
        """Return the category from the first matching rule, or None."""
        txn_description = str(txn.get("description", "")).lower()
        txn_account = str(txn.get("account", "")).lower()

        for matcher in self.matchers:
            if override_only and not matcher.get("override_history", False):
                continue
            matcher_cat = matcher.get("category", DEFAULT_CATEGORY)
            if str(matcher_cat).strip().lower() in self.retired_categories:
                continue
            if (
                "debit" in matcher
                and isinstance(matcher["debit"], bool)
                and matcher["debit"] != is_debit
            ):
                continue
            if (
                "account" in matcher
                and isinstance(matcher["account"], str)
                and matcher["account"].lower() not in txn_account
            ):
                continue

            matcher_descriptions = matcher.get("description", [])
            use_regex = matcher.get("use_regex", False)
            if not isinstance(matcher_descriptions, list):
                log_and_exit(
                    logger,
                    f"Matcher has invalid 'description' format (expected list): {matcher}",
                )

            for pattern in matcher_descriptions:
                pattern_str = str(pattern)
                match_found = False
                try:
                    if use_regex and re.search(
                        pattern_str, txn_description, re.IGNORECASE
                    ):
                        match_found = True
                    elif pattern_str.lower() in txn_description:
                        match_found = True
                except re.error as e:
                    log_and_exit(
                        logger,
                        f"Invalid regex pattern in matcher: '{pattern_str}'. Error: {e}."
                        f"Matcher: {matcher}",
                        e,
                    )

                if match_found:
                    category_to_set = matcher.get("category", DEFAULT_CATEGORY)
                    assert isinstance(
                        category_to_set, str
                    ), f"Invalid category type in matcher: {matcher}"
                    logger.debug(
                        f"Matched txn desc '{txn.get('description')}' to '{category_to_set}' "
                        f"using pattern '{pattern_str}'"
                    )
                    return category_to_set
        return None

    def _make_debit_record(self, txn: dict[Hashable, Any]) -> Optional[dict[str, Any]]:
        """Build a refund-match candidate record for an eligible debit, else None."""
        try:
            amt = float(txn.get("amount", 0.0))
        except (TypeError, ValueError):
            return None
        if math.isnan(amt) or amt >= 0:
            return None
        cat = _clean_remark_str(txn.get("category"))
        if not _is_eligible_refund_source_category(cat, self.retired_categories):
            return None
        dt = _to_date(txn.get("date"))
        if dt is None:
            return None
        desc = _clean_remark_str(txn.get("description"))
        compact_key, tokens = _refund_merchant_signature(desc)
        return {
            "date": dt,
            "amount": amt,
            "abs_amount": abs(amt),
            "account": _clean_remark_str(txn.get("account")).lower(),
            "description": desc,
            "category": cat,
            "compact_key": compact_key,
            "tokens": tokens,
        }

    def _match_refund_to_debit(
        self, txn: dict[Hashable, Any], extra_debits: list[dict[str, Any]]
    ) -> Optional[tuple[str, datetime.date, str]]:
        """Match a credit against recent debits; return (category, debit_date, match_kind)."""
        credit_date = _to_date(txn.get("date"))
        if credit_date is None:
            return None
        credit_mag = float(txn["amount"])
        if credit_mag <= 0:
            return None
        desc = _clean_remark_str(txn.get("description"))
        desc_low = desc.lower()
        if is_card_bill_payment_or_cashback(desc, credit_mag):
            return None

        lookback_days = int(self.guards["refund_lookback_days"])
        exact_days = int(self.guards["refund_exact_amount_days"])
        tol = float(self.guards["refund_amount_tolerance"])
        credit_acct = _clean_remark_str(txn.get("account")).lower()
        has_refund_cue = bool(_REFUND_CUE_RE.search(desc))
        is_cc_credit = credit_acct.startswith("cc-")

        # Exclude bank P2P UPI credits lacking explicit refund cues from all
        # refund-matching steps so shared PSP handles/surnames never false-match.
        if credit_acct.startswith("bank-") and "upi" in desc_low and not has_refund_cue:
            return None

        credit_sig = _refund_merchant_signature(desc)

        window = [
            d
            for d in (self._debit_history + extra_debits)
            if 0 <= (credit_date - d["date"]).days <= lookback_days
        ]
        if not window:
            return None

        # Step 1: Same merchant + exact amount (±tol) within lookback_days.
        merch_hits = [
            d
            for d in window
            if _merchants_match(credit_sig, (d["compact_key"], d["tokens"]))
        ]
        exact_merch = [
            d for d in merch_hits if abs(d["abs_amount"] - credit_mag) <= tol
        ]
        if exact_merch:
            same_acct = [
                d for d in exact_merch if credit_acct and d["account"] == credit_acct
            ]
            chosen = same_acct if same_acct else exact_merch
            cats = {d["category"] for d in chosen}
            if len(cats) == 1:
                best = max(chosen, key=lambda d: d["date"])
                return best["category"], best["date"], "refund_match"
            return None

        # Step 2: Same merchant + smaller refund amount within lookback_days.
        # Restricted to CC credits or credits carrying an explicit refund cue so
        # unrelated bank NEFT/IMPS credits cannot partial-match a larger debit.
        if is_cc_credit or has_refund_cue:
            partial_merch = [
                d for d in merch_hits if credit_mag <= d["abs_amount"] + tol
            ]
            if partial_merch:
                same_acct = [
                    d
                    for d in partial_merch
                    if credit_acct and d["account"] == credit_acct
                ]
                chosen = same_acct if same_acct else partial_merch
                cats = {d["category"] for d in chosen}
                if len(cats) == 1:
                    best = min(
                        chosen,
                        key=lambda d: (
                            abs(d["abs_amount"] - credit_mag),
                            -d["date"].toordinal(),
                        ),
                    )
                    return best["category"], best["date"], "refund_match"
                return None

        # Step 3: Exact-amount fallback (±tol) within exact_days on the same account.
        if credit_acct and (is_cc_credit or has_refund_cue):
            same_acct_exact = [
                d
                for d in window
                if d["account"] == credit_acct
                and (credit_date - d["date"]).days <= exact_days
                and abs(d["abs_amount"] - credit_mag) <= tol
            ]
            if same_acct_exact:
                cats = {d["category"] for d in same_acct_exact}
                if len(cats) == 1:
                    best = max(same_acct_exact, key=lambda d: d["date"])
                    return best["category"], best["date"], "refund_match_amount_only"
        return None

    def _apply_review_guards(
        self, txns: list[dict[Hashable, Any]], txn_sources: dict[int, str]
    ) -> None:
        """Flag high-value outliers, lodging/event Dining hits, and mixed-category merchants."""
        high_credit = float(self.guards["high_value_credit_threshold"])
        high_debit = float(self.guards["high_value_debit_threshold"])
        watched_cats = {
            str(c).strip().lower() for c in self.guards["high_value_debit_categories"]
        }
        dining_kws = [
            re.escape(str(k).strip().lower())
            for k in self.guards["dining_lodging_keywords"]
            if str(k).strip()
        ]
        dining_re = (
            re.compile(r"\b(?:" + "|".join(dining_kws) + r")", re.IGNORECASE)
            if dining_kws
            else None
        )
        ambig_merchants: dict[str, float] = self.guards["ambiguous_merchant_thresholds"]

        for i, txn in enumerate(txns):
            src = txn_sources.get(i, "")
            if src in ("addon", "addon_repay"):
                continue
            cat = _clean_remark_str(txn.get("category"))
            cat_low = cat.lower()
            desc_low = _clean_remark_str(txn.get("description")).lower()
            amt = float(txn["amount"])
            abs_amt = abs(amt)
            is_debit = amt < 0

            if not is_debit:
                if (
                    "google it services" in desc_low
                    and not cat_low.startswith("income:")
                    and "auto-split from payslip" not in desc_low
                ):
                    _flag_remark(txn, CORP_REIMBURSE_REMARK)
                elif (
                    abs_amt >= high_credit
                    and not _is_protected_credit_category(cat)
                    and src != "refund_match"
                    and not (
                        cat_low == "expense:medical"
                        and src in ("rule", "rule_override")
                    )
                ):
                    _flag_remark(txn, HIGH_VALUE_CREDIT_REMARK)
            else:
                if (
                    cat_low == "expense:dining"
                    and dining_re is not None
                    and dining_re.search(desc_low)
                ):
                    _flag_remark(txn, DINING_LODGING_REMARK)
                elif any(
                    merch in desc_low and abs_amt >= thresh
                    for merch, thresh in ambig_merchants.items()
                ):
                    _flag_remark(txn, AMBIGUOUS_MERCHANT_REMARK)
                elif cat_low in watched_cats and abs_amt >= high_debit:
                    _flag_remark(txn, HIGH_VALUE_DEBIT_REMARK)

    def _handle_layer0_addon(
        self, txn: dict[Hashable, Any], is_debit: bool
    ) -> Optional[str]:
        """Apply Layer-0 add-on card/repayment logic; return source key or None."""
        is_cc = str(txn.get("account", "")).startswith("cc-")
        is_bank = str(txn.get("account", "")).startswith("bank-")

        if is_cc:
            tag = parse_addon_tag(txn.get("remarks"))
            amt = float(txn.get("amount", 0.0) or 0.0)
            desc = txn.get("description", "")
            if tag and not (amt > 0 and is_card_bill_payment_or_cashback(desc, amt)):
                matched_user = None
                for u in self.addon_users:
                    if u.label.lower() == tag.lower() or u.id.lower() == tag.lower():
                        matched_user = u
                        break
                if matched_user and matched_user.reimburse:
                    txn["category"] = matched_user.reimburse_category
                    return "addon"
        elif is_bank and not is_debit:
            matched_user = match_addon_repayment(txn, self.addon_users)
            if matched_user:
                txn["category"] = matched_user.reimburse_category
                cur_repay = parse_addon_repay_tag(txn.get("remarks"))
                if not cur_repay:
                    cur_rem = _clean_remark_str(txn.get("remarks"))
                    if cur_rem and not cur_rem.startswith("addon-repay:"):
                        txn["remarks"] = f"addon-repay:{matched_user.label}; {cur_rem}"
                    else:
                        txn["remarks"] = f"addon-repay:{matched_user.label}"
                return "addon_repay"
        return None

    def categorize(self, txns: list[dict[Hashable, Any]]) -> list[dict[Hashable, Any]]:
        """Categorizes a list of transactions in-place.

        Args:
            txns: Transaction dicts. Expected keys: 'amount', 'description', 'account'.

        Returns:
            The same list with the 'category' key added/updated.
        """
        if not self.matchers:
            log_and_exit(
                logger,
                "No valid matchers loaded. Assigning default category to all transactions.",
            )

        logger.info(f"Starting categorization for {len(txns)} transactions...")

        sources: dict[str, int] = {}
        txn_sources: dict[int, str] = {}
        needs_llm: list[int] = []
        fuzzy_pending: dict[int, str] = {}
        debit_indices: list[int] = []
        credit_indices: list[int] = []
        batch_debits: list[dict[str, Any]] = []

        for i, txn in enumerate(txns):
            if not all(k in txn for k in ["amount", "description", "account"]):
                log_and_exit(
                    logger,
                    f"Skipping transaction index {i} due to missing keys. Txn: {txn}",
                )

            txn["category"] = DEFAULT_CATEGORY
            try:
                is_debit = float(txn["amount"]) < 0
            except (TypeError, ValueError):
                log_and_exit(
                    logger, f"Could not determine debit/credit for txn index {i}."
                )
            if is_debit:
                debit_indices.append(i)
            else:
                credit_indices.append(i)

        # Pass 1: Debits (Layers 0-2), collecting eligible rows so same-statement
        # debit/refund pairs match in Pass 2 regardless of row ordering.
        for i in debit_indices:
            txn = txns[i]
            addon_src = self._handle_layer0_addon(txn, is_debit=True)
            if addon_src is not None:
                sources[addon_src] = sources.get(addon_src, 0) + 1
                txn_sources[i] = addon_src
                continue

            override_cat = self._match_rules(txn, is_debit=True, override_only=True)
            if override_cat is not None:
                txn["category"] = override_cat
                sources["rule"] = sources.get("rule", 0) + 1
                txn_sources[i] = "rule_override"
                rec = self._make_debit_record(txn)
                if rec is not None:
                    batch_debits.append(rec)
                continue

            lk_cat, _conf, lk_src = (None, 0.0, None)
            if self.index is not None:
                lk_cat, _conf, lk_src = self.index.lookup(
                    _clean_remark_str(txn.get("description")), txn["amount"]
                )
                if lk_cat and str(lk_cat).strip().lower() in self.retired_categories:
                    lk_cat, lk_src = None, None

            if lk_src == "exact" and lk_cat:
                txn["category"] = lk_cat
                sources["exact"] = sources.get("exact", 0) + 1
                txn_sources[i] = "exact"
                rec = self._make_debit_record(txn)
                if rec is not None:
                    batch_debits.append(rec)
                continue

            rule_cat = self._match_rules(txn, is_debit=True)
            if rule_cat is not None:
                txn["category"] = rule_cat
                sources["rule"] = sources.get("rule", 0) + 1
                txn_sources[i] = "rule"
                rec = self._make_debit_record(txn)
                if rec is not None:
                    batch_debits.append(rec)
                continue

            if lk_src == "fuzzy" and lk_cat:
                fuzzy_pending[i] = lk_cat
                continue

            needs_llm.append(i)

        # Pass 2: Credits (Layer 0 -> override rules -> non-Reversal exact ->
        # protected rules -> refund-to-original-debit -> non-Reversal rules ->
        # deferred Reversal exact/rules -> fuzzy -> LLM).
        for i in credit_indices:
            txn = txns[i]
            addon_src = self._handle_layer0_addon(txn, is_debit=False)
            if addon_src is not None:
                sources[addon_src] = sources.get(addon_src, 0) + 1
                txn_sources[i] = addon_src
                continue

            override_cat = self._match_rules(txn, is_debit=False, override_only=True)
            if override_cat is not None:
                txn["category"] = override_cat
                sources["rule"] = sources.get("rule", 0) + 1
                txn_sources[i] = "rule_override"
                continue

            lk_cat, _conf, lk_src = (None, 0.0, None)
            if self.index is not None:
                lk_cat, _conf, lk_src = self.index.lookup(
                    _clean_remark_str(txn.get("description")), txn["amount"]
                )
                if lk_cat and str(lk_cat).strip().lower() in self.retired_categories:
                    lk_cat, lk_src = None, None

            if (
                lk_src == "exact"
                and lk_cat
                and str(lk_cat).strip().lower() != "reversal"
            ):
                txn["category"] = lk_cat
                sources["exact"] = sources.get("exact", 0) + 1
                txn_sources[i] = "exact"
                continue

            rule_cat = self._match_rules(txn, is_debit=False)
            if rule_cat is not None and _is_protected_credit_category(rule_cat):
                txn["category"] = rule_cat
                sources["rule"] = sources.get("rule", 0) + 1
                txn_sources[i] = "rule"
                continue

            refund_match = self._match_refund_to_debit(txn, batch_debits)
            if refund_match is not None:
                orig_cat, orig_date, match_kind = refund_match
                txn["category"] = orig_cat
                _set_auto_remark(txn, f"{REFUND_MATCH_PREFIX}{orig_date.isoformat()}")
                sources["refund_match"] = sources.get("refund_match", 0) + 1
                txn_sources[i] = match_kind
                continue

            if rule_cat is not None and rule_cat.strip().lower() != "reversal":
                txn["category"] = rule_cat
                sources["rule"] = sources.get("rule", 0) + 1
                txn_sources[i] = "rule"
                continue

            if lk_src == "exact" and lk_cat:
                txn["category"] = lk_cat
                sources["exact"] = sources.get("exact", 0) + 1
                txn_sources[i] = "exact"
                continue

            if rule_cat is not None:
                txn["category"] = rule_cat
                sources["rule"] = sources.get("rule", 0) + 1
                txn_sources[i] = "rule"
                continue

            if lk_src == "fuzzy" and lk_cat:
                fuzzy_pending[i] = lk_cat
                continue

            needs_llm.append(i)

        needs_llm.sort()

        # Apply fuzzy results (low-confidence -> flag for review).
        for i, cat in fuzzy_pending.items():
            txns[i]["category"] = cat
            _flag_remark(txns[i], LOWCONF_REMARK)
            sources["fuzzy"] = sources.get("fuzzy", 0) + 1
            txn_sources[i] = "fuzzy"

        # Layer 4: LLM fallback for whatever remains.
        if needs_llm and self.llm is not None:
            batch = [txns[i] for i in needs_llm]
            preds = self.llm.classify(batch, self.allowed_categories, self.examples)
            for local, gi in enumerate(needs_llm):
                if local in preds:
                    cat, src = preds[local]
                    if str(cat).strip().lower() in self.retired_categories:
                        continue
                    txns[gi]["category"] = cat
                    _flag_remark(txns[gi], LOWCONF_REMARK)
                    sources[src] = sources.get(src, 0) + 1
                    txn_sources[gi] = src
                    # Cache-back: future exact hit.
                    if self.index is not None:
                        self.index.add(
                            txns[gi].get("description"), txns[gi]["amount"], cat
                        )

        # Layer 5: anything still default -> flag for human review.
        uncategorized = 0
        for i, txn in enumerate(txns):
            if txn["category"] == DEFAULT_CATEGORY:
                uncategorized += 1
                _flag_remark(txn, REVIEW_REMARK)
                txn_sources[i] = "default"

        # Post-layer review guards for outliers, lodging-as-Dining, and mixed merchants.
        self._apply_review_guards(txns, txn_sources)

        logger.info(
            f"Categorization complete. Processed: {len(txns)}. "
            f"By source: {sources or 'none'}."
        )
        if uncategorized:
            logger.warning(
                f"{uncategorized}/{len(txns)} remain '{DEFAULT_CATEGORY}' (flagged for review)."
            )
        else:
            logger.info("All processed transactions were categorized.")

        return txns
