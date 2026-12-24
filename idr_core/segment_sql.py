"""Read-only SQL predicate validator and shared query helpers for governed segments."""

from __future__ import annotations

import re
from typing import Any, Collection, Dict, List, Optional

_FORBIDDEN_SQL_RE = re.compile(
    r"\b(select|from|join|union|intersect|except|insert|update|delete|drop|alter|"
    r"create|replace|merge|truncate|grant|revoke|exec|execute|call|copy|attach|"
    r"detach|pragma|load|install|system|into|with|comment)\b",
    re.IGNORECASE,
)

_SAFE_PREDICATE_KEYWORDS = frozenset(
    {
        "and",
        "or",
        "not",
        "is",
        "null",
        "true",
        "false",
        "in",
        "between",
        "like",
        "ilike",
        "escape",
        "lower",
        "upper",
        "trim",
        "ltrim",
        "rtrim",
        "coalesce",
        "nullif",
        "length",
        "char_length",
        "abs",
        "round",
        "floor",
        "ceil",
        "ceiling",
        "cast",
        "as",
        "case",
        "when",
        "then",
        "else",
        "end",
        "varchar",
        "string",
        "double",
        "float",
        "float64",
        "int",
        "int64",
        "integer",
        "bigint",
        "numeric",
        "decimal",
        "boolean",
        "bool",
        "date",
        "timestamp",
        "gp",
    }
)

SEGMENT_SUGGEST_SCHEMA: Dict[str, Any] = {
    "type": "object",
    "properties": {
        "segments": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "segment_id": {"type": "string"},
                    "name": {"type": "string"},
                    "description": {"type": "string"},
                    "entity_kind": {"type": ["string", "null"]},
                    "filter_sql": {"type": "string"},
                    "min_completeness": {"type": ["number", "null"]},
                    "exclude_conflicts": {"type": "boolean"},
                    "min_confidence": {"type": ["number", "null"]},
                    "rationale": {"type": "string"},
                },
                "required": ["segment_id", "name", "filter_sql"],
                "additionalProperties": False,
            },
        }
    },
    "required": ["segments"],
    "additionalProperties": False,
}


def sql_lit(val: str) -> str:
    return str(val).replace("'", "''")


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


def _strip_single_quoted_literals(sql: str) -> str:
    """Replace balanced `'...'` literals (handling `''`) with space; raise if unclosed."""
    out: List[str] = []
    i = 0
    n = len(sql)
    while i < n:
        ch = sql[i]
        if ch == "'":
            i += 1
            closed = False
            while i < n:
                if sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        i += 2
                        continue
                    closed = True
                    i += 1
                    break
                i += 1
            if not closed:
                raise ValueError("Unclosed single-quoted string literal in filter_sql")
            out.append(" ")
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def validate_segment_filter_sql(
    filter_sql: Optional[str],
    allowed_columns: Optional[Collection[str]] = None,
) -> str:
    """Validate that `filter_sql` is a safe, read-only SQL boolean WHERE predicate."""
    raw = str(filter_sql or "").strip()
    if not raw:
        return "1 = 1"
    if len(raw) > 1000:
        raise ValueError("filter_sql exceeds maximum length of 1000 characters")
    if "\x00" in raw or "`" in raw or '"' in raw or "\\" in raw:
        raise ValueError("filter_sql contains unsupported quote, escape, or control characters")
    if ";" in raw or "--" in raw or "/*" in raw or "*/" in raw:
        raise ValueError("filter_sql cannot contain semicolons or SQL comments")

    stripped = _strip_single_quoted_literals(raw)

    depth = 0
    for ch in stripped:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth < 0:
                raise ValueError("Unbalanced parentheses in filter_sql")
    if depth != 0:
        raise ValueError("Unbalanced parentheses in filter_sql")

    forbidden = _FORBIDDEN_SQL_RE.search(stripped)
    if forbidden:
        raise ValueError(f"Forbidden SQL keyword '{forbidden.group(1)}' in filter_sql")

    if allowed_columns is not None:
        allowed_set = {str(c).strip().lower() for c in allowed_columns if str(c).strip()}
        for match in re.finditer(
            r"(?<![0-9.])(?:([a-zA-Z_][a-zA-Z0-9_]*)\.)?([a-zA-Z_][a-zA-Z0-9_]*)",
            stripped,
        ):
            prefix = match.group(1)
            ident = match.group(2)
            low_ident = ident.lower()
            if prefix is not None:
                if prefix.lower() != "gp" or low_ident not in allowed_set:
                    raise ValueError(
                        f"Reference '{match.group(0)}' is not an allowed non-PII golden profile column"
                    )
                continue
            if low_ident in _SAFE_PREDICATE_KEYWORDS or low_ident in allowed_set:
                continue
            raise ValueError(
                f"Identifier '{ident}' is not an allowed non-PII golden profile column"
            )

    return raw


def validate_prob(val: Optional[float], name: str) -> Optional[float]:
    if val is None:
        return None
    f = float(val)
    if f < 0.0 or f > 1.0:
        raise ValueError(f"{name} must be between 0.0 and 1.0 (got {f})")
    return f
