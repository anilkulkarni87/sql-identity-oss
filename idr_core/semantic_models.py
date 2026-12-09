"""Domain-neutral Semantic Layer Pydantic models and Zero-PII column/value guards."""

from __future__ import annotations

import datetime as dt
import re
from decimal import Decimal
from typing import Any, Collection, Dict, List, Optional, Set, Tuple

from pydantic import BaseModel, Field

from idr_core.config import validate_identifier

_SQL_KEYWORD_OR_FUNC = frozenset(
    {
        "select",
        "from",
        "where",
        "as",
        "cast",
        "lower",
        "upper",
        "trim",
        "ltrim",
        "rtrim",
        "coalesce",
        "nullif",
        "concat",
        "substr",
        "substring",
        "split",
        "split_part",
        "safe_offset",
        "replace",
        "regexp_replace",
        "case",
        "when",
        "then",
        "else",
        "end",
        "and",
        "or",
        "not",
        "is",
        "null",
        "true",
        "false",
        "varchar",
        "string",
        "int",
        "int64",
        "integer",
        "bigint",
        "double",
        "float",
        "float64",
        "numeric",
        "decimal",
        "date",
        "timestamp",
    }
)

# Exact tokens (split on underscores) that indicate PII/PHI/PCI across domains.
_PII_EXACT_TOKENS = frozenset(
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

_PII_COMPOUND_RE = re.compile(
    r"(^|_)(first_name|last_name|full_name|given_name|middle_name|maiden_name|"
    r"patient_name|contact_name|person_name|member_name|subscriber_name|user_name|"
    r"username|date_of_birth|birth_date|tax_id|national_id|government_id|"
    r"driver_licen[sc]e|account_num(ber)?|card_num(ber)?|routing_num(ber)?|"
    r"social_security|email_addr(ess)?|phone_num(ber)?|home_addr(ess)?|"
    r"street_addr(ess)?|mailing_addr(ess)?)($|_)",
    re.IGNORECASE,
)


class SourceLineageSpec(BaseModel):
    table_id: str
    table_fqn: str
    entity_type: str
    entity_kind: str
    identifier_types: List[str] = Field(default_factory=list)
    mapped_attributes: List[str] = Field(default_factory=list)


class EntityKindSpec(BaseModel):
    entity_kind: str
    source_tables: List[str] = Field(default_factory=list)
    profile_count: int = 0
    share: float = 0.0


class AttributeSpec(BaseModel):
    name: str
    sql_type: str = "VARCHAR"
    semantic_role: str = "dimension"
    is_pii_protected: bool = False
    pii_reason: Optional[str] = None
    survivorship_strategy: Optional[str] = None
    source_priority: List[str] = Field(default_factory=list)
    contributing_sources: List[str] = Field(default_factory=list)
    row_group: Optional[str] = None
    fill_rate: Optional[float] = None
    conflict_rate: Optional[float] = None
    distinct_count: Optional[int] = None
    min_value: Optional[Any] = None
    max_value: Optional[Any] = None
    avg_value: Optional[float] = None
    top_values: List[Dict[str, Any]] = Field(default_factory=list)
    description: str = ""


class QualitySummary(BaseModel):
    total_profiles: int = 0
    avg_completeness: Optional[float] = None
    profiles_with_conflicts: int = 0
    conflict_rate: Optional[float] = None
    avg_confidence: Optional[float] = None
    multi_entity_clusters: int = 0
    has_quality_table: bool = False
    has_provenance_table: bool = False


class LensSummary(BaseModel):
    lens_id: str
    include_types: List[str] = Field(default_factory=list)
    exclude_types: List[str] = Field(default_factory=list)
    source_filter: List[str] = Field(default_factory=list)
    has_materialized_profiles: bool = False


class SemanticCatalog(BaseModel):
    schema_version: str = "1.0"
    generated_at: str
    dialect: str
    lens_id: str = "default"
    golden_table: str
    quality_table: Optional[str] = None
    provenance_table: Optional[str] = None
    clusters_table: str = "idr_out.identity_clusters_current"
    primary_key: str = "resolved_id"
    entity_kinds: List[EntityKindSpec] = Field(default_factory=list)
    sources: List[SourceLineageSpec] = Field(default_factory=list)
    lenses: List[LensSummary] = Field(default_factory=list)
    quality: QualitySummary = Field(default_factory=QualitySummary)
    attributes: List[AttributeSpec] = Field(default_factory=list)
    pii_excluded_columns: List[str] = Field(default_factory=list)
    recommended_quality_gates: Dict[str, Any] = Field(default_factory=dict)


def resolve_golden_table_name(lens_id: str = "default") -> str:
    """Resolve physical Golden Profile table FQN for 'default' or a named lens."""
    clean = (lens_id or "default").strip()
    if clean.lower() == "default":
        return "idr_out.golden_profiles"
    safe_lens = validate_identifier(clean, "lens_id")
    return f"idr_out.golden_profiles_{safe_lens}"


def sql_lit(val: str) -> str:
    return str(val).replace("'", "''")


def json_safe_scalar(val: Any) -> Any:
    if val is None:
        return None
    if isinstance(val, Decimal):
        f = float(val)
        return int(f) if f.is_integer() and "." not in str(val) else round(f, 4)
    if isinstance(val, (dt.datetime, dt.date)):
        return val.isoformat()
    if isinstance(val, float):
        return round(val, 4)
    return val


def extract_identifier_tokens(expr: str) -> Set[str]:
    """Extract likely column identifiers from a simple identifier SQL expression."""
    if not expr:
        return set()
    no_lits = re.sub(r"'[^']*'", " ", str(expr))
    tokens = re.findall(r"\b[a-zA-Z_][a-zA-Z0-9_]*\b", no_lits)
    return {t.lower() for t in tokens if t.lower() not in _SQL_KEYWORD_OR_FUNC}


def classify_pii_column(
    col_name: str,
    mapped_identifier_tokens: Optional[Collection[str]] = None,
    extra_pii_columns: Optional[Collection[str]] = None,
) -> Tuple[bool, Optional[str]]:
    """Determine if a column must be PII/PHI-protected across any industry domain."""
    norm = (col_name or "").strip().lower()
    if not norm or norm in ("resolved_id", "run_id", "updated_at"):
        return False, None

    extra_set = {str(c).strip().lower() for c in (extra_pii_columns or ()) if str(c).strip()}
    if norm in extra_set:
        return True, "explicit_pii_exclusion"

    mapped_set = {str(c).strip().lower() for c in (mapped_identifier_tokens or ()) if str(c).strip()}
    if norm in mapped_set:
        return True, "mapped_identifier"

    parts = [p for p in re.split(r"[^a-z0-9]+", norm) if p]
    if any(p in _PII_EXACT_TOKENS for p in parts):
        return True, "pii_pattern"

    if _PII_COMPOUND_RE.search(norm):
        return True, "pii_pattern"

    return False, None


def is_safe_categorical_value(raw_val: Any) -> bool:
    """Defense-in-depth check ensuring sampled values never resemble PII/PHI/secrets."""
    if raw_val is None:
        return False
    val = str(raw_val).strip()
    if not val or len(val) > 64:
        return False
    if "\n" in val or "\r" in val or "\x00" in val:
        return False
    if "@" in val:
        return False
    if re.search(r"\d{9,}", val):
        return False
    if re.search(r"\d{3}[-.\s]\d{2,3}[-.\s]\d{4}", val):
        return False
    return True


def infer_sql_category(sql_type: str) -> str:
    upper = (sql_type or "").upper()
    if "BOOL" in upper:
        return "boolean"
    if any(
        tok in upper
        for tok in ("INT", "FLOAT", "DOUBLE", "DECIMAL", "NUMERIC", "NUMBER", "REAL", "BIGINT", "SMALLINT")
    ):
        return "measure"
    if any(tok in upper for tok in ("TIMESTAMP", "DATETIME", "DATE", "TIME")):
        return "timestamp"
    return "dimension"


def row_get(row: Dict[str, Any], *keys: str) -> Any:
    if not row:
        return None
    lower_map = {str(k).lower(): v for k, v in row.items()}
    for key in keys:
        if key in row:
            return row[key]
        if key.lower() in lower_map:
            return lower_map[key.lower()]
    return None
