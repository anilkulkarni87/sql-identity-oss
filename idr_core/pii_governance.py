"""Shared PII/PHI/PCI classification, catalog metadata & tag hints, and prompt-boundary masking."""

from __future__ import annotations

import hashlib
import json
import re
from typing import Any, Collection, Dict, Iterable, List, Optional, Tuple

_UUID_RE = re.compile(
    r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"
)
_EMAIL_RE = re.compile(
    r"\b([A-Za-z0-9._%+-])([A-Za-z0-9._%+-]*)(@[A-Za-z0-9.-]+\.[A-Za-z]{2,})\b"
)
_PHONE_RE = re.compile(
    r"(?<![A-Za-z0-9])(?:\+?1[-.\s]?)?\(?(\d{3})\)?[-.\s]?(\d{3})[-.\s]?(\d{4})(?![A-Za-z0-9])"
)
_SSN_RE = re.compile(r"\b\d{3}-\d{2}-(\d{4})\b")

# Exact underscore-split tokens indicating PII/PHI/PCI across domains.
PII_EXACT_TOKENS = frozenset(
    {
        "email",
        "e-mail",
        "mail",
        "phone",
        "mobile",
        "cell",
        "telephone",
        "tel",
        "fax",
        "ssn",
        "sin",
        "nin",
        "mrn",
        "npi",
        "dob",
        "birthdate",
        "birth",
        "passport",
        "license",
        "licence",
        "drivers_license",
        "tin",
        "ein",
        "iban",
        "swift",
        "bic",
        "routing",
        "cvv",
        "cvc",
        "pan",
        "secret",
        "token",
        "password",
        "passwd",
        "pin",
        "address",
        "street",
        "addr",
        "surname",
        "firstname",
        "lastname",
        "fullname",
        "givenname",
        "middlename",
    }
)

PII_COMPOUND_RE = re.compile(
    r"(^|_)(first_name|last_name|full_name|given_name|middle_name|maiden_name|"
    r"patient_name|contact_name|person_name|member_name|subscriber_name|user_name|"
    r"username|date_of_birth|birth_date|tax_id|national_id|government_id|"
    r"driver_licen[sc]e|account_num(ber)?|card_num(ber)?|routing_num(ber)?|"
    r"social_security|email_addr(ess)?|phone_num(ber)?|home_addr(ess)?|"
    r"street_addr(ess)?|mailing_addr(ess)?|ip_address|zip_code|postal_code)($|_)",
    re.IGNORECASE,
)

# Sensitive JSON keys used by recursive payload masking.
SENSITIVE_KEY_TOKENS = (
    "email",
    "phone",
    "mobile",
    "ssn",
    "mrn",
    "npi",
    "ein",
    "iban",
    "tax_id",
    "address",
    "street",
    "first_name",
    "last_name",
    "full_name",
    "patient_name",
    "contact_name",
    "identifier_value",
    "raw_value",
    "dob",
    "date_of_birth",
    "birth_date",
    "ip_address",
    "zip_code",
    "postal_code",
    "passport",
    "license",
    "routing",
    "account_num",
    "card_num",
)

METADATA_PII_RE = re.compile(
    r"(?:^|[^A-Za-z0-9])(pii|phi|hipaa|pci|gdpr|confidential|restricted|sensitive|"
    r"personal\s+data|social\s+security|date\s+of\s+birth|medical\s+record|"
    r"national\s+id|tax\s+id|home\s+address|phone\s+number|email\s+address|"
    r"passport|driver.?s?\s+licen[sc]e|account\s+number|credit\s+card|policy_tag)(?:$|[^A-Za-z0-9])",
    re.IGNORECASE,
)

METADATA_MASKED_RE = re.compile(
    r"(?:^|[^A-Za-z0-9])(masked|redacted|anonymized|obfuscated|masking_policy|dynamic\s+mask)(?:$|[^A-Za-z0-9])",
    re.IGNORECASE,
)

METADATA_EXCLUDE_MATCH_RE = re.compile(
    r"(deprecated|do not use|do not join|internal test|sales rep|"
    r"account executive|agent email|employee email|placeholder)",
    re.IGNORECASE,
)

_ENTITY_KIND_HINT_PATTERNS: Tuple[Tuple[str, re.Pattern[str]], ...] = (
    ("patient", re.compile(r"\b(patients?|ehr|clinical|admissions?|encounters?)\b", re.I)),
    ("provider", re.compile(r"\b(providers?|physicians?|clinicians?|doctors?|npi)\b", re.I)),
    ("supplier", re.compile(r"\b(suppliers?|vendors?|manufacturers?)\b", re.I)),
    ("organization", re.compile(r"\b(organizations?|orgs?|enterprises?|companies|company|b2b_accounts?)\b", re.I)),
    ("counterparty", re.compile(r"\b(counterpart(?:y|ies)|beneficiar(?:y|ies))\b", re.I)),
    ("product", re.compile(r"\b(products?|skus?|catalog_items?)\b", re.I)),
)

_MASK_SENTINEL_EXACT = frozenset(
    {
        "***",
        "****",
        "***masked***",
        "masked",
        "redacted",
        "[redacted]",
        "<masked>",
        "xxxx",
        "xxxxx",
        "000-00-0000",
        "0000000000",
    }
)

_MASK_SENTINEL_TEXT_RE = re.compile(
    r"(\*{3,}MASKED\*{3,}|\[REDACTED\]|\b(?:REDACTED|MASKED)\b|(?<![A-Za-z0-9*-])\*{3,}(?![A-Za-z0-9*@-]))",
    re.IGNORECASE,
)


def normalize_tag_list(tags: Optional[Collection[Any]]) -> List[str]:
    """Normalize raw catalog/governance tags into concise non-empty strings."""
    out: List[str] = []
    seen = set()
    for raw in tags or ():
        s = str(raw or "").strip()
        if not s:
            continue
        if len(s) > 120:
            s = s[:117] + "..."
        if s not in seen:
            seen.add(s)
            out.append(s)
    return out


def extract_column_metadata_hints(
    description: Optional[str] = None,
    tags: Optional[Collection[Any]] = None,
) -> Dict[str, Any]:
    """Derive structured PII, masking, and match-exclusion hints from column metadata."""
    clean_tags = normalize_tag_list(tags)
    desc_text = str(description or "").strip()
    combined_tag_text = " ".join(clean_tags)

    has_tag_pii = bool(
        clean_tags
        and (
            METADATA_PII_RE.search(combined_tag_text)
            or METADATA_MASKED_RE.search(combined_tag_text)
            or "taxonomies/" in combined_tag_text.lower()
            or "policy_tag:" in combined_tag_text.lower()
        )
    )
    has_desc_pii = bool(
        desc_text and (METADATA_PII_RE.search(desc_text) or METADATA_MASKED_RE.search(desc_text))
    )
    is_masked = bool(
        (desc_text and METADATA_MASKED_RE.search(desc_text))
        or (combined_tag_text and METADATA_MASKED_RE.search(combined_tag_text))
    )
    exclude_match = bool(
        desc_text and METADATA_EXCLUDE_MATCH_RE.search(desc_text)
    )

    return {
        "is_pii_metadata": has_tag_pii or has_desc_pii,
        "has_governance_tag": has_tag_pii,
        "has_pii_description": has_desc_pii,
        "is_masked_metadata": is_masked,
        "exclude_from_matching": exclude_match,
        "tags": clean_tags,
    }


def classify_column_sensitivity(
    col_name: str,
    *,
    description: Optional[str] = None,
    tags: Optional[Collection[Any]] = None,
    mapped_identifier_tokens: Optional[Collection[str]] = None,
    extra_pii_columns: Optional[Collection[str]] = None,
) -> Tuple[bool, Optional[str]]:
    """Determine if a column must be PII/PHI/PCI-protected using metadata, tags, and name."""
    norm = (col_name or "").strip().lower()
    if not norm or norm in ("resolved_id", "run_id", "updated_at"):
        return False, None

    extra_set = {str(c).strip().lower() for c in (extra_pii_columns or ()) if str(c).strip()}
    if norm in extra_set:
        return True, "explicit_pii_exclusion"

    mapped_set = {str(c).strip().lower() for c in (mapped_identifier_tokens or ()) if str(c).strip()}
    if norm in mapped_set:
        return True, "mapped_identifier"

    hints = extract_column_metadata_hints(description=description, tags=tags)
    if hints["has_governance_tag"]:
        return True, "governance_tag"
    if hints["has_pii_description"]:
        return True, "catalog_description"

    parts = [p for p in re.split(r"[^a-z0-9]+", norm) if p]
    if any(p in PII_EXACT_TOKENS for p in parts):
        return True, "pii_pattern"
    if PII_COMPOUND_RE.search(norm):
        return True, "pii_pattern"

    return False, None


def extract_table_entity_kind_hint(
    table_fqn: str,
    description: Optional[str] = None,
    tags: Optional[Collection[Any]] = None,
) -> Optional[str]:
    """Infer domain entity_kind from table comments, governance labels, or table name."""
    combined = " ".join(
        part
        for part in (
            str(description or "").strip(),
            " ".join(normalize_tag_list(tags)),
            str(table_fqn or "").split(".")[-1],
        )
        if part
    )
    if not combined:
        return None
    for kind, pattern in _ENTITY_KIND_HINT_PATTERNS:
        if pattern.search(combined):
            return kind
    return None


def safe_adapter_table_metadata(adapter: Any, table_fqn: str) -> Tuple[Optional[str], List[str]]:
    """Best-effort read of table description and tags from an adapter without raising."""
    desc: Optional[str] = None
    if hasattr(adapter, "get_table_description"):
        try:
            raw_td = adapter.get_table_description(table_fqn)
            if isinstance(raw_td, str) and raw_td.strip():
                desc = raw_td.strip()[:240]
        except Exception:
            desc = None
    tags: List[str] = []
    if hasattr(adapter, "get_table_tags"):
        try:
            tags = normalize_tag_list(adapter.get_table_tags(table_fqn))
        except Exception:
            tags = []
    return desc, tags


def is_mask_sentinel_value(val: Any) -> bool:
    """Return True if a sampled value looks like a warehouse masking placeholder."""
    if val is None:
        return False
    s = str(val).strip().lower()
    if not s:
        return False
    if s in _MASK_SENTINEL_EXACT:
        return True
    if re.fullmatch(r"\*{3,}", s) or re.fullmatch(r"x{4,}", s):
        return True
    return False


def normalize_mask_sentinels(text: str) -> str:
    """Normalize warehouse-specific masking placeholders into canonical `<MASKED>`."""
    if not text:
        return text
    return _MASK_SENTINEL_TEXT_RE.sub("<MASKED>", text)


def mask_pii_text(text: str, *, normalize_sentinels: bool = False) -> str:
    """Redact emails, phone numbers, SSNs (and optional warehouse mask sentinels) in text."""
    if not text:
        return text

    def _mask_email_match(m: re.Match[str]) -> str:
        first, _, domain = m.group(1), m.group(2), m.group(3)
        dom_parts = domain.lstrip("@").split(".", 1)
        dom_head = dom_parts[0][0] + "***" if dom_parts[0] else "***"
        dom_tail = f".{dom_parts[1]}" if len(dom_parts) > 1 else ""
        return f"{first}***@{dom_head}{dom_tail}"

    uuids: List[str] = []

    def _stash_uuid(m: re.Match[str]) -> str:
        idx = len(uuids)
        uuids.append(m.group(0))
        return f"__IDR_UUID_{idx}__"

    masked = _UUID_RE.sub(_stash_uuid, text)
    if normalize_sentinels:
        masked = normalize_mask_sentinels(masked)
    masked = _EMAIL_RE.sub(_mask_email_match, masked)
    masked = _SSN_RE.sub(r"***-**-\1", masked)
    masked = _PHONE_RE.sub(r"***-***-\3", masked)
    for idx, tok in enumerate(uuids):
        masked = masked.replace(f"__IDR_UUID_{idx}__", tok)
    return masked


def mask_pii_payload(
    obj: Any,
    parent_key: str = "",
    extra_sensitive_keys: Optional[Iterable[str]] = None,
    *,
    normalize_sentinels: bool = False,
) -> Any:
    """Recursively mask PII fields in dicts, lists, and nested JSON strings."""
    extra_set = (
        {str(k).strip().lower() for k in extra_sensitive_keys if str(k).strip()}
        if extra_sensitive_keys
        else set()
    )

    def _walk(val: Any, key: str) -> Any:
        if isinstance(val, dict):
            return {k: _walk(v, str(k).lower()) for k, v in val.items()}
        if isinstance(val, list):
            return [_walk(item, key) for item in val]
        if isinstance(val, str):
            stripped = val.strip()
            if (stripped.startswith("{") and stripped.endswith("}")) or (
                stripped.startswith("[") and stripped.endswith("]")
            ):
                try:
                    parsed = json.loads(stripped)
                    if isinstance(parsed, (dict, list)):
                        masked_nested = _walk(parsed, key)
                        return json.dumps(masked_nested, sort_keys=True)
                except Exception:
                    pass
            if normalize_sentinels and is_mask_sentinel_value(val):
                return "<MASKED>"
            masked = mask_pii_text(val, normalize_sentinels=normalize_sentinels)
            key_parts = [p for p in re.split(r"[^a-z0-9]+", key) if p]
            is_sensitive = (
                any(tok in key for tok in SENSITIVE_KEY_TOKENS)
                or any(p in PII_EXACT_TOKENS for p in key_parts)
                or bool(PII_COMPOUND_RE.search(key))
                or (key in extra_set)
            )
            if masked == val and is_sensitive:
                if len(val) <= 2:
                    return "***"
                return f"{val[0]}***{val[-1]}"
            return masked
        return val

    return _walk(obj, parent_key.lower())


def assemble_warehouse_prompt(
    messages: List[Dict[str, str]],
    *,
    json_mode: bool = False,
    mask_pii: bool = False,
    normalize_sentinels: bool = False,
) -> Dict[str, Any]:
    """Deterministically assemble and optionally redact the exact prompt text entering a model."""
    processed: List[Dict[str, str]] = []
    prompt_parts: List[str] = []

    for msg in messages:
        role = str(msg.get("role", "user"))
        content = str(msg.get("content", ""))
        if mask_pii:
            content = mask_pii_text(content, normalize_sentinels=normalize_sentinels)
        elif normalize_sentinels:
            content = normalize_mask_sentinels(content)
        processed.append({"role": role, "content": content})
        prompt_parts.append(f"{role.upper()}:\n{content}")

    if json_mode:
        prompt_parts.append("SYSTEM:\nReturn valid JSON only with no markdown fences.")

    full_prompt = "\n\n".join(prompt_parts)
    digest = hashlib.sha256(full_prompt.encode("utf-8")).hexdigest()
    return {
        "messages": processed,
        "prompt_text": full_prompt,
        "prompt_sha256": digest,
        "mask_pii": bool(mask_pii),
        "normalize_sentinels": bool(normalize_sentinels),
        "json_mode": bool(json_mode),
    }
