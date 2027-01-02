"""
Zero-Code Declarative Probabilistic Hybrid (`probabilistic_rules`).

Compiles high-level declarative fuzzy matching rules into scored pair tables
(`idr_work.idr_prob_pairs_<id>`) and registers them in `idr_meta.external_edge_source`
so the existing 5-dialect external-edge pipeline handles degree capping, entity_kind
isolation, and connected components transparently.

Engine selection:
- `auto` / `splink`: uses Splink (DuckDB API) when `adapter.dialect == "duckdb"` and
  `splink` is importable, otherwise falls back to the pure-SQL Fellegi-Sunter scorer.
- `sql`: always runs the pure-SQL Fellegi-Sunter scorer across all 5 dialects
  (`duckdb`, `postgres`, `snowflake`, `bigquery`, `databricks`).
"""

from __future__ import annotations

import inspect
import logging
import math
import re
from collections import defaultdict
from typing import Any, Dict, List, Literal, Optional, Sequence, Tuple, Union

from pydantic import BaseModel, ConfigDict, Field, field_validator

from .adapters.base import get_dialect_config
from .config.sql_helpers import build_bq_type_map, build_single_upsert
from .config.validators import validate_identifier, validate_sql_expr
from .config_extensions import read_extensions

logger = logging.getLogger(__name__)

DEFAULT_CURVE_THRESHOLDS: Tuple[float, ...] = (0.55, 0.65, 0.75, 0.80, 0.85, 0.90, 0.95, 0.99)
MAX_SIMULATION_PAIRS = 250_000


class ProbabilisticColumnSpec(BaseModel):
    """One compared attribute/column inside a declarative probabilistic rule."""

    model_config = ConfigDict(extra="forbid")

    name: str
    match: Literal["fuzzy", "exact", "prefix"] = "fuzzy"
    weight: Optional[float] = Field(default=None, gt=0.0, le=5.0)
    m_prob: Optional[float] = Field(default=None, gt=0.0, lt=1.0)
    u_prob: Optional[float] = Field(default=None, gt=0.0, lt=1.0)

    @field_validator("name")
    @classmethod
    def _check_name(cls, v: str) -> str:
        clean = str(v or "").strip()
        if not clean:
            raise ValueError("probabilistic_rules column name cannot be empty")
        return validate_identifier(clean, "probabilistic_rules.columns.name")


class ProbabilisticRuleSpec(BaseModel):
    """Declarative probabilistic matching rule persisted in `idr_meta.config_extension`."""

    model_config = ConfigDict(extra="forbid")

    id: str
    columns: List[Union[str, ProbabilisticColumnSpec]] = Field(min_length=1)
    sources: Optional[List[str]] = None
    entity_kind: Optional[str] = None
    blocking_rules: Union[Literal["auto"], List[str]] = "auto"
    min_score: float = Field(default=0.85, ge=0.0, le=1.0)
    score_floor: float = Field(default=0.50, ge=0.0, le=1.0)
    max_degree: int = Field(default=25, ge=1, le=10000)
    prior_prob: float = Field(default=0.05, gt=0.0, lt=1.0)
    engine: Literal["auto", "splink", "sql"] = "auto"
    is_active: bool = True

    @field_validator("id")
    @classmethod
    def _check_id(cls, v: str) -> str:
        return validate_identifier(str(v or "").strip(), "probabilistic_rules.id")

    @field_validator("entity_kind")
    @classmethod
    def _check_kind(cls, v: Optional[str]) -> Optional[str]:
        if v is None or not str(v).strip():
            return None
        return validate_identifier(str(v).strip().lower(), "probabilistic_rules.entity_kind")

    @field_validator("sources")
    @classmethod
    def _check_sources(cls, v: Optional[List[str]]) -> Optional[List[str]]:
        if v is None:
            return None
        return [validate_identifier(str(s).strip(), "probabilistic_rules.sources") for s in v]

    def normalized_columns(self) -> List[ProbabilisticColumnSpec]:
        out: List[ProbabilisticColumnSpec] = []
        seen = set()
        for item in self.columns:
            spec = (
                item
                if isinstance(item, ProbabilisticColumnSpec)
                else ProbabilisticColumnSpec(name=str(item), match=_infer_match_type(str(item)))
            )
            key = spec.name.lower()
            if key in seen:
                continue
            seen.add(key)
            out.append(spec)
        if not out:
            raise ValueError(f"Probabilistic rule '{self.id}' requires at least 1 column")
        return out


def _infer_match_type(col_name: str) -> Literal["fuzzy", "exact", "prefix"]:
    low = col_name.lower()
    if any(tok in low for tok in ("dob", "birth", "zip", "postal", "date", "year", "ssn", "code", "id")):
        return "exact"
    return "fuzzy"


def validate_probabilistic_rules(raw: Any) -> List[ProbabilisticRuleSpec]:
    """Validate the top-level `probabilistic_rules` config section."""
    if not isinstance(raw, list):
        raise ValueError("Config 'probabilistic_rules' must be a list of rule specs")
    seen_ids = set()
    specs: List[ProbabilisticRuleSpec] = []
    for idx, entry in enumerate(raw):
        spec = ProbabilisticRuleSpec.model_validate(entry)
        if spec.score_floor > spec.min_score:
            raise ValueError(
                f"probabilistic_rules[{idx}].score_floor ({spec.score_floor}) "
                f"cannot exceed min_score ({spec.min_score})"
            )
        if spec.id.lower() in seen_ids:
            raise ValueError(f"Duplicate probabilistic_rules id: '{spec.id}'")
        seen_ids.add(spec.id.lower())
        spec.normalized_columns()
        specs.append(spec)
    return specs


def _load_source_registry(adapter) -> List[Dict[str, Any]]:
    if not adapter.table_exists("idr_meta.source_table"):
        return []
    return adapter.query(
        "SELECT table_id, table_fqn, entity_type, entity_kind, entity_key_expr, delete_expr, is_active "
        "FROM idr_meta.source_table WHERE is_active = TRUE ORDER BY table_id"
    )


def _load_identifier_mappings(adapter) -> Dict[str, Dict[str, Dict[str, Any]]]:
    out: Dict[str, Dict[str, Dict[str, Any]]] = defaultdict(dict)
    if not adapter.table_exists("idr_meta.identifier_mapping"):
        return out
    for row in adapter.query(
        "SELECT table_id, identifier_type, identifier_value_expr FROM idr_meta.identifier_mapping"
    ):
        out[row["table_id"]][str(row["identifier_type"]).lower()] = row
    return out


def _load_attribute_mappings(adapter) -> Dict[str, Dict[str, str]]:
    out: Dict[str, Dict[str, str]] = defaultdict(dict)
    if not adapter.table_exists("idr_meta.entity_attribute_mapping"):
        return out
    for row in adapter.query(
        "SELECT table_id, attribute_name, attribute_expr FROM idr_meta.entity_attribute_mapping"
    ):
        out[row["table_id"]][str(row["attribute_name"]).lower()] = row["attribute_expr"]
    return out


def _get_source_columns(adapter, table_fqn: str) -> Dict[str, str]:
    """Return `{col_lower: actual_col_name}` for a source table across dialects."""
    try:
        cols = adapter.get_table_columns(table_fqn)
    except Exception:
        return {}
    result: Dict[str, str] = {}
    for c in cols or []:
        if isinstance(c, dict):
            name = c.get("name") or c.get("column_name")
        elif isinstance(c, (tuple, list)) and c:
            name = c[0]
        else:
            name = str(c)
        if name:
            result[str(name).lower()] = str(name)
    return result


def _resolve_col_expr(
    col_name: str,
    attr_map: Dict[str, str],
    id_map: Dict[str, Dict[str, Any]],
    table_cols: Dict[str, str],
) -> Optional[str]:
    low = col_name.lower()
    if low in attr_map:
        return validate_sql_expr(str(attr_map[low]), f"attribute.{col_name}")
    if low in id_map:
        return validate_sql_expr(str(id_map[low]["identifier_value_expr"]), f"identifier.{col_name}")
    if low in table_cols:
        return validate_identifier(table_cols[low], f"column.{col_name}")
    return None


def _build_input_table(
    adapter, rule: ProbabilisticRuleSpec, columns: Sequence[ProbabilisticColumnSpec]
) -> Tuple[str, List[str]]:
    """Materialize unified input table `idr_work.idr_prob_in_<id>` for eligible active sources."""
    dialect = adapter.dialect
    cfg = get_dialect_config(dialect)
    str_t = cfg["string_type"]
    in_table = f"idr_work.idr_prob_in_{rule.id.lower()}"

    sources = _load_source_registry(adapter)
    id_maps = _load_identifier_mappings(adapter)
    attr_maps = _load_attribute_mappings(adapter)

    allowed_ids = {s.lower() for s in rule.sources} if rule.sources else None
    branches: List[str] = []
    usable_cols: set[str] = set()

    for src in sources:
        tid = str(src["table_id"])
        if allowed_ids is not None and tid.lower() not in allowed_ids:
            continue
        skind = str(src.get("entity_kind") or "person").strip().lower()
        if rule.entity_kind and skind != rule.entity_kind:
            continue
        table_fqn = str(src["table_fqn"])
        if not adapter.table_exists(table_fqn):
            continue

        table_cols = _get_source_columns(adapter, table_fqn)
        key_expr = validate_sql_expr(str(src["entity_key_expr"]), f"source.{tid}.entity_key_expr")
        col_selects: List[str] = []
        matched_any = False

        for cspec in columns:
            expr = _resolve_col_expr(
                cspec.name,
                attr_maps.get(tid, {}),
                id_maps.get(tid, {}),
                table_cols,
            )
            if expr:
                safe_expr = f"NULLIF(LOWER(TRIM(CAST(({expr}) AS {str_t}))), '')"
                col_selects.append(f"{safe_expr} AS {cspec.name.lower()}")
                usable_cols.add(cspec.name.lower())
                matched_any = True
            else:
                col_selects.append(f"CAST(NULL AS {str_t}) AS {cspec.name.lower()}")

        if not matched_any:
            continue

        safe_tid = validate_identifier(tid, "source.table_id")
        safe_kind = re.sub(r"[^a-zA-Z0-9_]", "_", skind)
        where_parts = [f"({key_expr}) IS NOT NULL"]
        if src.get("delete_expr"):
            del_sql = validate_sql_expr(str(src["delete_expr"]), f"source.{tid}.delete_expr")
            where_parts.append(f"NOT COALESCE(({del_sql}), FALSE)")
        branches.append(
            f"SELECT CONCAT('{safe_tid}', ':', CAST(({key_expr}) AS {str_t})) AS unique_id, "
            f"'{safe_tid}' AS source_dataset, "
            f"'{safe_kind}' AS entity_kind, "
            f"{', '.join(col_selects)} "
            f"FROM {table_fqn} "
            f"WHERE {' AND '.join(where_parts)}"
        )

    if not branches or not usable_cols:
        return in_table, []

    union_sql = "\nUNION ALL\n".join(branches)
    adapter.execute(f"CREATE OR REPLACE TABLE {in_table} AS\n{union_sql}")
    return in_table, [c.name.lower() for c in columns if c.name.lower() in usable_cols]


def _default_weights(col: ProbabilisticColumnSpec) -> Tuple[float, float]:
    """Return `(m_prob, u_prob)` defaults for Fellegi-Sunter scoring."""
    if col.m_prob is not None and col.u_prob is not None:
        return float(col.m_prob), float(col.u_prob)
    if col.match == "exact":
        m, u = 0.96, 0.02
    elif col.match == "prefix":
        m, u = 0.90, 0.06
    else:
        m, u = 0.92, 0.04
    if col.weight is not None:
        # Scale log-odds contribution smoothly while staying inside (0, 1).
        odds = max(1.1, (m / u) ** float(col.weight))
        m = min(0.995, odds / (odds + 1.0))
        u = max(0.002, 1.0 / (odds + 1.0))
    return m, u


def _similarity_sql(col: str, dialect: str, match: str) -> str:
    if match == "exact":
        return f"CASE WHEN a.{col} IS NOT NULL AND b.{col} IS NOT NULL AND a.{col} = b.{col} THEN 1.0 ELSE 0.0 END"
    if match == "prefix":
        return (
            f"CASE WHEN a.{col} IS NULL OR b.{col} IS NULL THEN 0.0 "
            f"WHEN a.{col} = b.{col} THEN 1.0 "
            f"WHEN SUBSTR(a.{col}, 1, 3) = SUBSTR(b.{col}, 1, 3) THEN 0.72 ELSE 0.0 END"
        )
    if dialect == "duckdb":
        return f"CASE WHEN a.{col} IS NULL OR b.{col} IS NULL THEN -1.0 ELSE jaro_winkler_similarity(a.{col}, b.{col}) END"
    if dialect == "snowflake":
        return (
            f"CASE WHEN a.{col} IS NULL OR b.{col} IS NULL THEN -1.0 "
            f"ELSE JAROWINKLER_SIMILARITY(a.{col}, b.{col}) / 100.0 END"
        )
    # Portable SQL fallback for postgres / bigquery / databricks without extensions
    return (
        f"CASE WHEN a.{col} IS NULL OR b.{col} IS NULL THEN -1.0 "
        f"WHEN a.{col} = b.{col} THEN 1.0 "
        f"WHEN LENGTH(a.{col}) >= 3 AND LENGTH(b.{col}) >= 3 "
        f"AND SUBSTR(a.{col}, 1, 3) = SUBSTR(b.{col}, 1, 3) THEN 0.84 "
        f"WHEN LENGTH(a.{col}) >= 2 AND LENGTH(b.{col}) >= 2 "
        f"AND SUBSTR(a.{col}, 1, 2) = SUBSTR(b.{col}, 1, 2) THEN 0.65 ELSE 0.0 END"
    )


def _build_blocking_predicate(
    rule: ProbabilisticRuleSpec,
    active_cols: Sequence[ProbabilisticColumnSpec],
    row_count: int,
) -> str:
    """Build SQL pair-blocking predicate keeping candidate volume tractable."""
    if rule.blocking_rules != "auto":
        clauses = []
        for raw_rule in rule.blocking_rules:
            cleaned = validate_sql_expr(str(raw_rule).strip(), "probabilistic_rules.blocking_rules")
            clauses.append(f"({cleaned})")
        if clauses:
            return " OR ".join(clauses)

    if row_count <= 2000:
        return "TRUE"

    clauses: List[str] = []
    for cspec in active_cols:
        col = cspec.name.lower()
        if cspec.match == "exact":
            clauses.append(f"(a.{col} IS NOT NULL AND a.{col} = b.{col})")
        else:
            clauses.append(
                f"(a.{col} IS NOT NULL AND b.{col} IS NOT NULL "
                f"AND SUBSTR(a.{col}, 1, 3) = SUBSTR(b.{col}, 1, 3))"
            )
    return " OR ".join(clauses) if clauses else "TRUE"


def _empty_pair_table(adapter, pair_table: str) -> None:
    cfg = get_dialect_config(adapter.dialect)
    str_t = cfg["string_type"]
    flt_t = cfg.get("float_type", "DOUBLE")
    adapter.execute(
        f"CREATE OR REPLACE TABLE {pair_table} ("
        f"unique_id_l {str_t}, unique_id_r {str_t}, "
        f"source_dataset_l {str_t}, source_dataset_r {str_t}, "
        f"match_probability {flt_t}, match_key {str_t})"
    )


def _try_splink_duckdb(
    adapter,
    rule: ProbabilisticRuleSpec,
    in_table: str,
    pair_table: str,
    active_cols: Sequence[ProbabilisticColumnSpec],
) -> bool:
    """Execute Splink 4/5 EM on DuckDB; honor explicit `engine='splink'` vs `auto` fallback."""
    if rule.engine == "sql":
        return False
    if adapter.dialect != "duckdb":
        if rule.engine == "splink":
            raise ValueError(
                "engine='splink' requires DuckDB adapter; use engine='auto' or 'sql' on other dialects"
            )
        return False
    try:
        import splink.comparison_library as cl  # type: ignore
        from splink import DuckDBAPI, Linker, SettingsCreator, block_on  # type: ignore
    except ImportError as exc:
        if rule.engine == "splink":
            raise ImportError(
                "Probabilistic rule requires Splink. Install with: "
                "pip install 'sql-identity-resolution[splink]' (or set engine='auto' / 'sql')."
            ) from exc
        return False

    try:
        con = getattr(adapter, "conn", None) or getattr(adapter, "con", None)
        if con is None:
            if rule.engine == "splink":
                raise RuntimeError("DuckDB connection handle not accessible for Splink execution")
            return False

        df = con.execute(f"SELECT * FROM {in_table}").df()
        if df is None or len(df) < 2:
            _empty_pair_table(adapter, pair_table)
            return True

        comparisons = []
        for cspec in active_cols:
            col = cspec.name.lower()
            if cspec.match == "exact":
                comparisons.append(cl.ExactMatch(col))
            elif cspec.match == "prefix":
                comparisons.append(cl.JaroWinklerAtThresholds(col, [0.92, 0.75]))
            else:
                comparisons.append(cl.JaroWinklerAtThresholds(col, [0.92, 0.80]))

        blocks: List[Any] = []
        if rule.blocking_rules == "auto":
            if len(df) <= 500:
                blocks = [block_on("entity_kind")]
            elif len(df) <= 5000:
                blocks = [block_on("entity_kind", c.name.lower()) for c in active_cols[:4]]
            elif len(active_cols) >= 2:
                col_names = [c.name.lower() for c in active_cols[:4]]
                for i in range(len(col_names)):
                    for j in range(i + 1, len(col_names)):
                        blocks.append(block_on("entity_kind", col_names[i], col_names[j]))
            else:
                blocks = [block_on("entity_kind", active_cols[0].name.lower())]
        else:
            for br in rule.blocking_rules:
                raw_br = str(br).strip()
                if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", raw_br):
                    blocks.append(block_on("entity_kind", raw_br.lower()))
                else:
                    blocks.append(f"(l.entity_kind = r.entity_kind) AND ({raw_br})")

        settings = SettingsCreator(
            link_type="dedupe_only",
            unique_id_column_name="unique_id",
            probability_two_random_records_match=float(rule.prior_prob),
            comparisons=comparisons,
            blocking_rules_to_generate_predictions=blocks,
            additional_columns_to_retain=["source_dataset", "entity_kind"],
            retain_matching_columns=False,
        )
        db_api = DuckDBAPI()
        if "db_api" in inspect.signature(Linker.__init__).parameters:
            linker = Linker(df, settings, db_api=db_api, input_table_aliases=[rule.id.lower()])
        else:
            sdf = db_api.register(df, dataset_display_name=rule.id.lower(), table_name=rule.id.lower())
            linker = Linker(sdf, settings)

        max_pairs = min(1_000_000, max(1_000, len(df) * len(df)))
        linker.training.estimate_u_using_random_sampling(max_pairs=max_pairs)

        # Train m probabilities via EM across up to 2 blocking rules (tolerate tiny-sample issues).
        em_blocks = (
            [block_on("entity_kind", c.name.lower()) for c in active_cols[:2]]
            if len(active_cols) >= 2
            else blocks[:1]
        )
        for em_rule in em_blocks:
            try:
                linker.training.estimate_parameters_using_expectation_maximisation(em_rule)
            except Exception as em_exc:
                logger.debug(
                    "Splink EM step skipped for rule '%s' (%s): %s", rule.id, em_rule, em_exc
                )

        preds = linker.inference.predict(threshold_match_probability=rule.score_floor).as_pandas_dataframe()
        if preds is None or preds.empty:
            _empty_pair_table(adapter, pair_table)
            return True

        if "entity_kind_l" in preds.columns and "entity_kind_r" in preds.columns:
            preds = preds[preds["entity_kind_l"].astype(str) == preds["entity_kind_r"].astype(str)]
        preds = preds[preds["unique_id_l"].astype(str) < preds["unique_id_r"].astype(str)]
        if preds.empty:
            _empty_pair_table(adapter, pair_table)
            return True

        preds_out = preds[["unique_id_l", "unique_id_r", "match_probability"]].copy()
        preds_out["source_dataset_l"] = (
            preds["source_dataset_l"].astype(str)
            if "source_dataset_l" in preds.columns
            else preds_out["unique_id_l"].astype(str).str.split(":", n=1).str[0]
        )
        preds_out["source_dataset_r"] = (
            preds["source_dataset_r"].astype(str)
            if "source_dataset_r" in preds.columns
            else preds_out["unique_id_r"].astype(str).str.split(":", n=1).str[0]
        )
        preds_out["match_key"] = f"splink_em_{rule.id}"

        con.register("_idr_splink_preds", preds_out)
        try:
            adapter.execute(
                f"CREATE OR REPLACE TABLE {pair_table} AS "
                "SELECT unique_id_l, unique_id_r, source_dataset_l, source_dataset_r, "
                "CAST(match_probability AS DOUBLE) AS match_probability, match_key "
                "FROM _idr_splink_preds"
            )
        finally:
            try:
                con.unregister("_idr_splink_preds")
            except Exception:
                pass
        return True
    except Exception as exc:
        if rule.engine == "splink":
            raise
        logger.warning("Splink execution fell back to SQL scorer for rule '%s': %s", rule.id, exc)
        return False


def _materialize_sql_pairs(
    adapter,
    rule: ProbabilisticRuleSpec,
    in_table: str,
    pair_table: str,
    active_cols: Sequence[ProbabilisticColumnSpec],
) -> None:
    """Run portable 5-dialect Fellegi-Sunter SQL scoring into `pair_table`."""
    dialect = adapter.dialect
    cfg = get_dialect_config(dialect)
    flt_t = cfg.get("float_type", "DOUBLE")
    row_count = int(adapter.query_one(f"SELECT COUNT(*) FROM {in_table}") or 0)
    if row_count < 2:
        str_t = cfg["string_type"]
        adapter.execute(
            f"CREATE OR REPLACE TABLE {pair_table} ("
            f"unique_id_l {str_t}, unique_id_r {str_t}, "
            f"source_dataset_l {str_t}, source_dataset_r {str_t}, "
            f"match_probability {flt_t}, match_key {str_t})"
        )
        return

    prior_logit = math.log(rule.prior_prob / (1.0 - rule.prior_prob))
    llr_terms: List[str] = [f"CAST({prior_logit:.6f} AS {flt_t})"]
    reason_terms: List[str] = []

    for cspec in active_cols:
        col = cspec.name.lower()
        m, u = _default_weights(cspec)
        w_exact = math.log(m / u)
        w_miss = math.log((1.0 - m) / (1.0 - u))
        sim_expr = _similarity_sql(col, dialect, cspec.match)
        if cspec.match == "exact":
            llr_terms.append(
                f"CASE WHEN a.{col} IS NULL OR b.{col} IS NULL THEN 0.0 "
                f"WHEN ({sim_expr}) >= 1.0 THEN {w_exact:.6f} "
                f"ELSE {w_miss:.6f} END"
            )
            reason_terms.append(
                f"CASE WHEN a.{col} = b.{col} AND a.{col} IS NOT NULL THEN '{col}=exact' ELSE NULL END"
            )
        else:
            w_high = math.log((m * 0.75) / max(u * 1.5, 0.005))
            w_mid = math.log((m * 0.40) / max(u * 2.5, 0.02))
            llr_terms.append(
                f"CASE WHEN a.{col} IS NULL OR b.{col} IS NULL THEN 0.0 "
                f"WHEN ({sim_expr}) >= 0.92 THEN {w_exact:.6f} "
                f"WHEN ({sim_expr}) >= 0.82 THEN {w_high:.6f} "
                f"WHEN ({sim_expr}) >= 0.65 THEN {w_mid:.6f} "
                f"ELSE {w_miss:.6f} END"
            )
            reason_terms.append(
                f"CASE WHEN ({sim_expr}) >= 0.82 THEN '{col}~fuzzy' ELSE NULL END"
            )

    block_pred = _build_blocking_predicate(rule, active_cols, row_count)
    logit_expr = " + ".join(llr_terms)
    # Clamp exponent to avoid overflow on Snowflake/Postgres/BigQuery.
    prob_expr = (
        "CASE WHEN logit >= 30.0 THEN 1.0 "
        "WHEN logit <= -30.0 THEN 0.0 "
        "ELSE 1.0 / (1.0 + EXP(-logit)) END"
    )
    reason_expr = (
        f"COALESCE(CONCAT_WS('+', {', '.join(reason_terms)}), 'prob_{rule.id}')"
        if dialect in ("duckdb", "postgres", "databricks")
        else f"'prob_{rule.id}'"
    )

    sql = f"""
CREATE OR REPLACE TABLE {pair_table} AS
WITH scored AS (
    SELECT
        a.unique_id AS unique_id_l,
        b.unique_id AS unique_id_r,
        a.source_dataset AS source_dataset_l,
        b.source_dataset AS source_dataset_r,
        ({logit_expr}) AS logit,
        {reason_expr} AS match_key
    FROM {in_table} a
    JOIN {in_table} b
      ON a.unique_id < b.unique_id
     AND a.entity_kind = b.entity_kind
     AND ({block_pred})
),
probs AS (
    SELECT
        unique_id_l,
        unique_id_r,
        source_dataset_l,
        source_dataset_r,
        CAST({prob_expr} AS {flt_t}) AS match_probability,
        match_key
    FROM scored
)
SELECT unique_id_l, unique_id_r, source_dataset_l, source_dataset_r, match_probability, match_key
FROM probs
WHERE match_probability >= {float(rule.score_floor):.6f}
""".strip()
    adapter.execute(sql)


def _upsert_external_edge_source(adapter, rule: ProbabilisticRuleSpec, pair_table: str) -> str:
    edge_source_id = f"prob_{rule.id.lower()}"
    edge_type = f"PROB_{rule.id.upper()}"
    row = {
        "edge_source_id": edge_source_id,
        "table_fqn": pair_table,
        "edge_type": edge_type,
        "left_entity_key_expr": "unique_id_l",
        "right_entity_key_expr": "unique_id_r",
        "left_source_id_expr": None,
        "right_source_id_expr": None,
        "score_expr": "match_probability",
        "min_score": float(rule.min_score),
        "max_degree": int(rule.max_degree),
        "match_reason_expr": "match_key",
        "is_active": bool(rule.is_active),
    }
    bq_map = build_bq_type_map() if adapter.dialect == "bigquery" else None
    upsert_sql = build_single_upsert(
        adapter.dialect, "idr_meta.external_edge_source", ["edge_source_id"], row, bq_map
    )
    adapter.execute(upsert_sql)
    return edge_source_id


def materialize_probabilistic_rule(adapter, rule: ProbabilisticRuleSpec) -> Dict[str, Any]:
    """Materialize one declarative probabilistic rule and register it as an external edge source."""
    columns = rule.normalized_columns()
    in_table, usable_col_names = _build_input_table(adapter, rule, columns)
    pair_table = f"idr_work.idr_prob_pairs_{rule.id.lower()}"
    cfg = get_dialect_config(adapter.dialect)

    if not usable_col_names:
        str_t = cfg["string_type"]
        flt_t = cfg.get("float_type", "DOUBLE")
        adapter.execute(
            f"CREATE OR REPLACE TABLE {pair_table} ("
            f"unique_id_l {str_t}, unique_id_r {str_t}, "
            f"source_dataset_l {str_t}, source_dataset_r {str_t}, "
            f"match_probability {flt_t}, match_key {str_t})"
        )
        edge_source_id = _upsert_external_edge_source(adapter, rule, pair_table)
        return {
            "rule_id": rule.id,
            "edge_source_id": edge_source_id,
            "engine_used": "none",
            "pairs_scored": 0,
            "warning": "No active source columns matched this rule",
        }

    active_cols = [c for c in columns if c.name.lower() in set(usable_col_names)]
    used_splink = _try_splink_duckdb(adapter, rule, in_table, pair_table, active_cols)
    if not used_splink:
        _materialize_sql_pairs(adapter, rule, in_table, pair_table, active_cols)

    edge_source_id = _upsert_external_edge_source(adapter, rule, pair_table)
    pairs_scored = int(adapter.query_one(f"SELECT COUNT(*) FROM {pair_table}") or 0)
    return {
        "rule_id": rule.id,
        "edge_source_id": edge_source_id,
        "pair_table": pair_table,
        "engine_used": "splink" if used_splink else "sql_fellegi_sunter",
        "pairs_scored": pairs_scored,
    }


def maybe_materialize_probabilistic_edges(adapter, run_id: str) -> List[Dict[str, Any]]:
    """Zero-overhead hook invoked before `graph.build_edges()`."""
    extensions = read_extensions(adapter)
    raw_rules = extensions.get("probabilistic_rules")
    if not raw_rules:
        return []
    specs = validate_probabilistic_rules(raw_rules)
    results: List[Dict[str, Any]] = []
    for spec in specs:
        if not spec.is_active:
            continue
        res = materialize_probabilistic_rule(adapter, spec)
        logger.info(
            "Materialized probabilistic rule '%s' (%s): %d candidate pairs",
            spec.id,
            res["engine_used"],
            res["pairs_scored"],
            extra={"run_id": run_id, "stage": "probabilistic_edges"},
        )
        results.append(res)
    return results


from .probabilistic_sim import (  # noqa: E402, F401
    apply_probabilistic_threshold,
    list_probabilistic_sources,
    simulate_threshold_counterfactual,
)
