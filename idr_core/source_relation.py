"""Shared source-row selection for extraction, profiles and grouped outputs."""

from typing import List, Optional

from .config import validate_fqn, validate_identifier, validate_sql_expr


def source_relation_sql(
    table_fqn,
    entity_key_expr,
    deduplicate=False,
    dedup_order_by="",
    watermark_col="",
    tie_breakers: Optional[List[str]] = None,
):
    table = validate_fqn(table_fqn)
    key = validate_sql_expr(entity_key_expr, "source entity key")
    if not deduplicate:
        return table
    order_parts: List[str] = []
    if dedup_order_by:
        order_parts.append(validate_sql_expr(dedup_order_by, "dedup_order_by"))
    elif watermark_col:
        order_parts.append(f"{validate_identifier(watermark_col)} DESC")
    for expr in sorted({str(t).strip() for t in (tie_breakers or []) if str(t).strip()}):
        order_parts.append(f"{validate_sql_expr(expr, 'dedup_tie_breaker')} ASC")
    order_parts.append(f"({key}) ASC")
    order = ", ".join(order_parts)
    return (
        f"(SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY ({key}) ORDER BY {order}) AS _idr_rn "
        f"FROM {table} WHERE ({key}) IS NOT NULL) _idr_dedup WHERE _idr_rn = 1)"
    )
