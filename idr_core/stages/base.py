"""
Base stage infrastructure for IDR pipeline.

Provides StageContext (shared state) and BaseStage (validation helpers)
used by all pipeline stages.
"""

import logging
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional

from ..adapters.base import IDRAdapter
from ..canonicalizers import validate_canonicalize_spec
from ..config import (
    validate_float,
    validate_fqn,
    validate_identifier,
    validate_integer,
    validate_sql_expr,
)


@dataclass
class StageContext:
    """Shared context passed to all pipeline stages.

    Contains everything a stage needs to execute SQL and track state.
    """

    adapter: IDRAdapter
    dialect: Dict[str, str]
    run_id: str
    logger: logging.Logger
    warnings: List[str]
    generate_evidence: bool = False
    has_multiple_entity_kinds: bool = False
    progress_callback: Optional[Callable[[Dict[str, Any]], None]] = None
    dry_run: bool = False


class BaseStage:
    """Base class for pipeline stages with shared validation helpers."""

    _CANONICALIZE_ENUM = frozenset({"LOWERCASE", "UPPERCASE", "NONE", "EXACT", ""})

    def __init__(self, ctx: StageContext):
        self.ctx = ctx
        self.adapter = ctx.adapter
        self._dialect = ctx.dialect
        self.run_id = ctx.run_id
        self.logger = ctx.logger
        self._warnings = ctx.warnings

    @property
    def _generate_evidence(self) -> bool:
        return bool(self.ctx.generate_evidence)

    @_generate_evidence.setter
    def _generate_evidence(self, value: bool) -> None:
        self.ctx.generate_evidence = bool(value)

    def _validate_metadata_value(self, value, value_type: str, field_name: str):
        """
        Validate a value read from idr_meta tables before SQL interpolation.

        Args:
            value: The value to validate
            value_type: One of 'identifier', 'fqn', 'expr', 'integer', 'float', 'enum'
            field_name: Human-readable field name for error messages

        Returns:
            The validated (and possibly coerced) value

        Raises:
            RuntimeError: If validation fails (wraps ValueError for clearer pipeline errors)
        """
        try:
            if value_type == "identifier":
                return validate_identifier(str(value), field_name)
            elif value_type == "fqn":
                return validate_fqn(str(value), field_name)
            elif value_type == "expr":
                return validate_sql_expr(str(value), field_name)
            elif value_type == "integer":
                return validate_integer(value, field_name)
            elif value_type == "float":
                return validate_float(value, field_name)
            elif value_type == "enum":
                return validate_canonicalize_spec(str(value) if value else "", field_name)
            else:
                raise ValueError(f"Unknown validation type: {value_type}")
        except ValueError as e:
            raise RuntimeError(
                f"Metadata validation failed for {field_name}: {e}. "
                f"Check your idr_meta configuration for unsafe values."
            ) from e

    @staticmethod
    def _exclusion_match_predicate(type_expr: str, value_expr: str, dialect: str = "duckdb") -> str:
        """Build cross-dialect predicate matching idr_meta.identifier_exclusion.

        Separates EXACT exclusions into hash-joinable semi-joins (1-column for ANY/*,
        2-column for type-specific) so cloud warehouses (BigQuery, Snowflake, Databricks)
        avoid correlated nested-loop scans unless LIKE or REGEX rows are actually present.
        """
        norm_dialect = str(dialect or "duckdb").lower()
        if norm_dialect == "duckdb":
            regex_pred = f"REGEXP_MATCHES(LOWER({value_expr}), LOWER(ex.identifier_value_pattern))"
        elif norm_dialect == "postgres":
            regex_pred = f"LOWER({value_expr}) ~ LOWER(ex.identifier_value_pattern)"
        elif norm_dialect == "bigquery":
            regex_pred = f"REGEXP_CONTAINS(LOWER({value_expr}), LOWER(ex.identifier_value_pattern))"
        else:
            regex_pred = f"LOWER({value_expr}) RLIKE LOWER(ex.identifier_value_pattern)"
        return f"""
            (
                LOWER({value_expr}) IN (
                    SELECT LOWER(ex.identifier_value_pattern)
                    FROM idr_meta.identifier_exclusion ex
                    WHERE UPPER(ex.identifier_type) IN ('ANY', '*')
                      AND UPPER(COALESCE(ex.match_type, 'EXACT')) = 'EXACT'
                      AND REPLACE(ex.identifier_value_pattern, '%', '') = ex.identifier_value_pattern
                      AND REPLACE(ex.identifier_value_pattern, '_', '') = ex.identifier_value_pattern
                )
                OR EXISTS (
                    SELECT 1 FROM idr_meta.identifier_exclusion ex
                    WHERE UPPER(ex.identifier_type) = UPPER({type_expr})
                      AND LOWER(ex.identifier_value_pattern) = LOWER({value_expr})
                      AND UPPER(COALESCE(ex.match_type, 'EXACT')) = 'EXACT'
                      AND REPLACE(ex.identifier_value_pattern, '%', '') = ex.identifier_value_pattern
                      AND REPLACE(ex.identifier_value_pattern, '_', '') = ex.identifier_value_pattern
                )
                OR EXISTS (
                    SELECT 1 FROM idr_meta.identifier_exclusion ex
                    WHERE UPPER(COALESCE(ex.match_type, 'EXACT')) != 'REGEX'
                    AND (
                        UPPER(COALESCE(ex.match_type, 'EXACT')) = 'LIKE'
                        OR REPLACE(ex.identifier_value_pattern, '%', '') != ex.identifier_value_pattern
                        OR REPLACE(ex.identifier_value_pattern, '_', '') != ex.identifier_value_pattern
                    )
                    AND (
                        UPPER({type_expr}) = UPPER(ex.identifier_type)
                        OR UPPER(ex.identifier_type) IN ('ANY', '*')
                    )
                    AND LOWER({value_expr}) LIKE (
                        CASE
                            WHEN REPLACE(ex.identifier_value_pattern, '%', '') != ex.identifier_value_pattern
                              OR REPLACE(ex.identifier_value_pattern, '_', '') != ex.identifier_value_pattern
                            THEN LOWER(ex.identifier_value_pattern)
                            ELSE CONCAT('%', LOWER(ex.identifier_value_pattern), '%')
                        END
                    )
                )
                OR EXISTS (
                    SELECT 1 FROM idr_meta.identifier_exclusion ex
                    WHERE UPPER(COALESCE(ex.match_type, 'EXACT')) = 'REGEX'
                    AND (
                        UPPER({type_expr}) = UPPER(ex.identifier_type)
                        OR UPPER(ex.identifier_type) IN ('ANY', '*')
                    )
                    AND {regex_pred}
                )
            )
        """.strip()
