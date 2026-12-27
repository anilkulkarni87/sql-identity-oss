"""
Canonical Pydantic v2 schemas for SQL Identity Resolution configurations
and AI-generated rule plans.

Serves as the single source of truth for:
- Constrained LLM structured outputs (Ollama `format`, OpenAI/vLLM `json_schema`,
  Gemini `responseSchema`, Anthropic `tool_use`)
- Strict validation & normalization before `config_to_sql()`
- Explainability & human-review metadata (`confidence`, `needs_review`, `evidence`, `risks`)
"""

from __future__ import annotations

from typing import Any, Dict, List, Literal, Optional, Sequence

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, field_validator

ConfidenceLevel = Literal["high", "medium", "low"]
GenerationMode = Literal["ai_validated", "ai_repaired", "deterministic_fallback"]


# =============================================================================
# Core IDR Configuration Models
# =============================================================================


class IdentifierMappingSpec(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    type: str = Field(..., description="Semantic identifier type (e.g., email, phone, customer_id, loyalty, device_id).")
    expr: str = Field(
        ...,
        validation_alias=AliasChoices("expr", "column"),
        description="Source column name or safe SQL expression.",
    )
    is_hashed: bool = Field(default=False, description="True if source values are pre-hashed (e.g., SHA-256/MD5).")
    source_is_hashed: bool = Field(default=False, description="True if source already stores a digest that should not be hashed again.")
    issuer: Optional[str] = Field(
        default=None,
        validation_alias=AliasChoices("issuer", "issuer_expr"),
        description="Optional SQL column or expression scoping the identifier to an issuing authority (e.g., facility_id for MRN).",
    )


class AttributeMappingSpec(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    name: str = Field(..., description="Canonical golden-profile attribute name (snake_case).")
    expr: str = Field(
        ...,
        validation_alias=AliasChoices("expr", "column"),
        description="Source column name or safe SQL expression.",
    )


class SourceSpec(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    id: str = Field(..., description="Unique alphanumeric/underscore source identifier.")
    table: str = Field(..., description="Fully qualified source table name (schema.table).")
    entity_type: str = Field(default="PERSON", description="Structural graph role (e.g., PRIMARY, PERSON, EVENT, CHILD).")
    entity_kind: Optional[str] = Field(default=None, description="Semantic entity domain kind (e.g., person, organization, product, asset).")
    entity_key: str = Field(default="AUTO", description="Primary key column or 'AUTO'.")
    key_columns: List[str] = Field(default_factory=list)
    watermark_lookback_minutes: int = Field(default=0, ge=0)
    watermark_column: Optional[str] = Field(
        default=None,
        validation_alias=AliasChoices("watermark_column", "watermark"),
        description="Timestamp/date column for incremental watermarking and recency.",
    )
    deduplicate: bool = Field(default=False, description="Deduplicate duplicate entity_key rows before extraction.")
    dedup_order_by: Optional[str] = Field(default=None, description="ORDER BY expression when deduplicate=True.")
    deleted_column: Optional[str] = Field(default=None, description="Boolean soft-delete tombstone column (e.g., _fivetran_deleted).")
    is_deleted_expr: Optional[str] = Field(
        default=None,
        validation_alias=AliasChoices("is_deleted_expr", "delete_expr"),
        description="SQL boolean predicate marking tombstone/deleted rows (e.g., op = 'd' or deleted_at IS NOT NULL).",
    )
    identifiers: List[IdentifierMappingSpec] = Field(default_factory=list)
    attributes: List[AttributeMappingSpec] = Field(default_factory=list)


class CompositeComponentSpec(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    identifier_type: str = Field(..., validation_alias=AliasChoices("identifier_type", "type", "key"))
    canonicalize: str = Field(default="LOWERCASE")


class ExactRuleSpec(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    id: str = Field(
        ...,
        validation_alias=AliasChoices("id", "rule_id"),
        description="Unique deterministic rule ID (e.g., exact_email).",
    )
    type: str = Field(default="EXACT", description="Rule type: EXACT or COMPOSITE_EXACT.")
    identifier_type: Optional[str] = Field(default=None, description="Optional explicit synthetic identifier_type for composite rules.")
    match_keys: List[str] = Field(
        default_factory=list,
        description="List containing the semantic identifier type(s) matched by this rule.",
    )
    components: List[CompositeComponentSpec] = Field(
        default_factory=list,
        description="Component specs for COMPOSITE_EXACT multi-column AND rules.",
    )
    hash_token: Optional[bool] = Field(default=None, description="Hash assembled composite token with SHA-256 (default True).")
    canonicalize: str = Field(
        default="LOWERCASE",
        description="Registered canonicalizer preset (e.g., EMAIL_STANDARD, EMAIL_STRIP_PLUS, PHONE_US_10, PHONE_DIGITS, ALPHANUMERIC_UPPER, LOWERCASE, UPPERCASE, EXACT).",
    )
    priority: int = Field(default=1, ge=1, le=1000, description="Lower number runs first (stronger match).")
    max_group_size: int = Field(default=500, ge=2, le=100000, description="Max entities sharing one identifier value before hub skipping.")
    confidence_weight: Optional[float] = Field(default=None, gt=0.0, le=1.0)
    fanout_threshold: Optional[int] = Field(default=None, ge=2)

    @field_validator("priority", mode="before")
    @classmethod
    def _clamp_priority(cls, v: Any) -> int:
        try:
            return min(max(int(float(v)), 1), 1000)
        except Exception:
            return 100

    @field_validator("max_group_size", mode="before")
    @classmethod
    def _clamp_max_group_size(cls, v: Any) -> int:
        try:
            return min(max(int(float(v)), 2), 100000)
        except Exception:
            return 500

    @field_validator("match_keys", mode="before")
    @classmethod
    def _coerce_match_keys(cls, v: Any) -> List[str]:
        if isinstance(v, str) and v.strip():
            return [v.strip()]
        if isinstance(v, list):
            return [str(x).strip() for x in v if str(x).strip()]
        return []


class ExternalEdgeSourceSpec(BaseModel):
    """External scored pair table ingested as governed IDR edges (e.g., Splink, Zingg, ML)."""

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    id: str = Field(..., validation_alias=AliasChoices("id", "edge_source_id"))
    table: str = Field(..., validation_alias=AliasChoices("table", "table_fqn"))
    edge_type: str = Field(default="EXT_ML")
    left_entity_key: str = Field(
        ..., validation_alias=AliasChoices("left_entity_key", "left_entity_key_expr")
    )
    right_entity_key: str = Field(
        ..., validation_alias=AliasChoices("right_entity_key", "right_entity_key_expr")
    )
    left_source: Optional[str] = Field(
        default=None, validation_alias=AliasChoices("left_source", "left_source_id_expr")
    )
    right_source: Optional[str] = Field(
        default=None, validation_alias=AliasChoices("right_source", "right_source_id_expr")
    )
    score_expr: Optional[str] = Field(default=None)
    min_score: float = Field(default=0.85, ge=0.0, le=1.0)
    max_degree: int = Field(default=25, ge=1, le=100000)
    match_reason_expr: Optional[str] = Field(default=None)
    is_active: bool = Field(default=True)


class SurvivorshipSpec(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    attribute: str = Field(..., description="Golden profile attribute name.")
    strategy: str = Field(..., description="Registered survivorship strategy (e.g., RECENCY, PRIORITY, PRIORITY_RECENCY, FREQUENCY, ANY_TRUE, ALL_TRUE).")
    source_priority: List[str] = Field(
        default_factory=list,
        validation_alias=AliasChoices("source_priority", "order", "source_priority_list"),
        description="Ordered list of source IDs for PRIORITY / PRIORITY_RECENCY / LATEST_FROM_SOURCE.",
    )
    recency_field: Optional[str] = Field(default=None, description="Optional recency column override.")
    row_group: Optional[str] = Field(default=None, description="Select related attributes from the same winning source row.")


class ExclusionSpec(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    identifier_type: str = Field(
        ...,
        validation_alias=AliasChoices("identifier_type", "type"),
    )
    value: str = Field(
        ...,
        validation_alias=AliasChoices("value", "identifier_value_pattern"),
    )
    match_type: Literal["EXACT", "LIKE", "REGEX"] = Field(
        default="EXACT",
        validation_alias=AliasChoices("match_type", "match"),
    )
    reason: str = Field(default="Config exclusion")


class LensSpec(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    id: str = Field(..., validation_alias=AliasChoices("id", "lens_id"))
    include_types: List[str] = Field(default_factory=list)
    exclude_types: List[str] = Field(default_factory=list)
    source_filter: List[str] = Field(default_factory=list)
    max_group_size: Optional[int] = Field(default=None, ge=2, le=100000)
    min_edge_score: Optional[float] = Field(default=None, ge=0.0, le=1.0)

    @field_validator("min_edge_score", mode="before")
    @classmethod
    def _clamp_lens_min_edge_score(cls, v: Any) -> Optional[float]:
        if v is None or v == "":
            return None
        try:
            fv = float(v)
            return min(max(fv, 0.0), 1.0)
        except Exception:
            return None

    @field_validator("max_group_size", mode="before")
    @classmethod
    def _clamp_lens_mgs(cls, v: Any) -> Optional[int]:
        if v is None or v == "":
            return None
        try:
            iv = int(float(v))
            if iv < 2:
                return None
            return min(iv, 100000)
        except Exception:
            return None


class IDRConfigSpec(BaseModel):
    """Canonical declarative IDR config model convertible directly to `config_to_sql()`."""

    model_config = ConfigDict(extra="ignore")

    use_default_exclusions: bool = True
    sources: List[SourceSpec] = Field(default_factory=list)
    rules: List[ExactRuleSpec] = Field(default_factory=list)
    external_edges: List[ExternalEdgeSourceSpec] = Field(default_factory=list)
    survivorship: List[SurvivorshipSpec] = Field(default_factory=list)
    exclusions: List[ExclusionSpec] = Field(default_factory=list)
    lenses: List[LensSpec] = Field(default_factory=list)

    def to_idr_config_dict(self) -> Dict[str, Any]:
        """Serialize into a clean YAML/JSON-ready dict matching `idr_core.config.config_to_sql()`."""
        sources_out: List[Dict[str, Any]] = []
        for s in self.sources:
            src_dict: Dict[str, Any] = {
                "id": s.id,
                "table": s.table,
                "entity_type": s.entity_type,
                "entity_key": s.entity_key,
                "identifiers": [
                    {
                        "type": i.type,
                        "expr": i.expr,
                        **({"source_is_hashed": True} if (i.source_is_hashed or i.is_hashed) else {}),
                        **({"issuer": i.issuer} if i.issuer else {}),
                    }
                    for i in s.identifiers
                ],
                "attributes": [{"name": a.name, "expr": a.expr} for a in s.attributes],
            }
            if s.entity_kind and s.entity_kind.strip().lower() != "person":
                src_dict["entity_kind"] = s.entity_kind.strip().lower()
            if s.key_columns:
                src_dict["key_columns"] = s.key_columns
            if s.watermark_lookback_minutes:
                src_dict["watermark_lookback_minutes"] = s.watermark_lookback_minutes
            if s.watermark_column:
                src_dict["watermark_column"] = s.watermark_column
            if s.deduplicate:
                src_dict["deduplicate"] = True
                if s.dedup_order_by:
                    src_dict["dedup_order_by"] = s.dedup_order_by
            if s.deleted_column:
                src_dict["deleted_column"] = s.deleted_column
            elif s.is_deleted_expr:
                src_dict["is_deleted_expr"] = s.is_deleted_expr
            sources_out.append(src_dict)

        rules_out: List[Dict[str, Any]] = [
            {
                "id": r.id,
                "type": r.type,
                **({"identifier_type": r.identifier_type} if r.identifier_type else {}),
                "match_keys": r.match_keys,
                **(
                    {"components": [c.model_dump() for c in r.components]}
                    if r.components
                    else {}
                ),
                **({"hash_token": r.hash_token} if r.hash_token is not None else {}),
                "canonicalize": r.canonicalize,
                "priority": r.priority,
                "max_group_size": r.max_group_size,
                **({"confidence_weight": r.confidence_weight} if r.confidence_weight is not None else {}),
                **({"fanout_threshold": r.fanout_threshold} if r.fanout_threshold is not None else {}),
            }
            for r in self.rules
        ]

        survivorship_out: List[Dict[str, Any]] = []
        for sv in self.survivorship:
            item: Dict[str, Any] = {
                "attribute": sv.attribute,
                "strategy": sv.strategy,
            }
            if sv.source_priority:
                item["source_priority"] = sv.source_priority
            if sv.recency_field:
                item["recency_field"] = sv.recency_field
            if sv.row_group:
                item["row_group"] = sv.row_group
            survivorship_out.append(item)

        out: Dict[str, Any] = {
            "use_default_exclusions": self.use_default_exclusions,
            "sources": sources_out,
            "rules": rules_out,
            "survivorship": survivorship_out,
        }
        if self.external_edges:
            out["external_edges"] = [
                {
                    "id": e.id,
                    "table": e.table,
                    "edge_type": e.edge_type,
                    "left_entity_key": e.left_entity_key,
                    "right_entity_key": e.right_entity_key,
                    **({"left_source": e.left_source} if e.left_source else {}),
                    **({"right_source": e.right_source} if e.right_source else {}),
                    **({"score_expr": e.score_expr} if e.score_expr else {}),
                    "min_score": e.min_score,
                    "max_degree": e.max_degree,
                    **({"match_reason_expr": e.match_reason_expr} if e.match_reason_expr else {}),
                    "is_active": e.is_active,
                }
                for e in self.external_edges
            ]
        if self.exclusions:
            out["exclusions"] = [
                {
                    "identifier_type": e.identifier_type,
                    "value": e.value,
                    "match_type": e.match_type,
                    "reason": e.reason,
                }
                for e in self.exclusions
            ]
        if self.lenses:
            out["lenses"] = [
                {
                    "id": ln.id,
                    "include_types": ln.include_types,
                    "exclude_types": ln.exclude_types,
                    "source_filter": ln.source_filter,
                    **({"max_group_size": ln.max_group_size} if ln.max_group_size else {}),
                    **(
                        {"min_edge_score": ln.min_edge_score}
                        if ln.min_edge_score is not None
                        else {}
                    ),
                }
                for ln in self.lenses
            ]
        return out


# =============================================================================
# Explainability & Steward Review Models
# =============================================================================


class ExplanationItem(BaseModel):
    model_config = ConfigDict(extra="ignore")

    target: str = Field(..., description="Table name, rule_id, attribute name, or lens_id.")
    summary: str = Field(..., description="Concise plain-English reasoning for this decision.")
    evidence: List[str] = Field(
        default_factory=list,
        description="Cited profile metrics (e.g., null_rate=0.02, overlap=0.84).",
    )
    risks: List[str] = Field(
        default_factory=list,
        description="Potential data-quality or over-merge risks.",
    )
    confidence: ConfidenceLevel = Field(default="high")
    needs_review: bool = Field(
        default=False,
        description="True when a human steward should double-check this choice.",
    )


class ExplanationBundle(BaseModel):
    model_config = ConfigDict(extra="ignore")

    tables: List[ExplanationItem] = Field(default_factory=list)
    rules: List[ExplanationItem] = Field(default_factory=list)
    survivorship: List[ExplanationItem] = Field(default_factory=list)
    lenses: List[ExplanationItem] = Field(default_factory=list)


# =============================================================================
# Two-Pass LLM Structured Output Contracts
# =============================================================================


class PassATableDecision(BaseModel):
    model_config = ConfigDict(extra="ignore")

    table: str = Field(..., description="Exact FQN from the input profile.")
    include_in_idr: bool = Field(..., description="True if this table participates in identity resolution.")
    source_id: str = Field(..., description="Short alphanumeric/underscore ID (e.g., crm_users).")
    entity_type: str = Field(default="PERSON")
    entity_key: Optional[str] = Field(default=None, description="Exact column name from this table, or 'AUTO'.")
    watermark_column: Optional[str] = Field(default=None, description="Exact temporal column name or null.")
    deduplicate: bool = Field(default=False)
    dedup_order_by: Optional[str] = Field(default=None)
    identifiers: List[IdentifierMappingSpec] = Field(default_factory=list)
    attributes: List[AttributeMappingSpec] = Field(default_factory=list)
    reasoning: str = Field(..., description="1-2 sentence explanation of why this table was included/excluded and how keys/identifiers were chosen.")
    confidence: ConfidenceLevel = Field(default="high")
    needs_review: bool = Field(default=False)
    risks: List[str] = Field(default_factory=list)


class PassAMappingOutput(BaseModel):
    """Structured output for Pass A (batched table & column metadata mapping)."""

    model_config = ConfigDict(extra="ignore")

    tables: List[PassATableDecision] = Field(default_factory=list)


class PassBRuleItem(BaseModel):
    model_config = ConfigDict(extra="ignore")

    rule: ExactRuleSpec
    reasoning: str = Field(..., description="Why this rule, canonicalizer, priority, and max_group_size were chosen.")
    evidence: List[str] = Field(default_factory=list)
    risks: List[str] = Field(default_factory=list)
    confidence: ConfidenceLevel = Field(default="high")
    needs_review: bool = Field(default=False)


class PassBSurvivorshipItem(BaseModel):
    model_config = ConfigDict(extra="ignore")

    rule: SurvivorshipSpec
    reasoning: str = Field(..., description="Why this survivorship strategy and source order fit this attribute.")
    confidence: ConfidenceLevel = Field(default="high")
    needs_review: bool = Field(default=False)


class PassBLensItem(BaseModel):
    model_config = ConfigDict(extra="ignore")

    lens: LensSpec
    reasoning: str = Field(..., description="Use case for this identity lens.")
    confidence: ConfidenceLevel = Field(default="high")
    needs_review: bool = Field(default=False)


class PassBRuleOutput(BaseModel):
    """Structured output for Pass B (global rules, survivorship & lenses)."""

    model_config = ConfigDict(extra="ignore")

    use_default_exclusions: bool = True
    rules: List[PassBRuleItem] = Field(default_factory=list)
    survivorship: List[PassBSurvivorshipItem] = Field(default_factory=list)
    lenses: List[PassBLensItem] = Field(default_factory=list)


# =============================================================================
# Validation & Final Envelope Models
# =============================================================================


class ValidationReport(BaseModel):
    model_config = ConfigDict(extra="ignore")

    valid: bool = True
    errors: List[str] = Field(default_factory=list)
    warnings: List[str] = Field(default_factory=list)
    repair_attempts: int = 0
    sql_verified: bool = False


class GeneratedIDRPlan(BaseModel):
    """Complete result returned by AIRuleGenerator (CLI, FastAPI, MCP)."""

    model_config = ConfigDict(extra="ignore")

    proposal_id: str = ""
    base_draft_hash: str = ""
    candidate_draft_hash: str = ""
    status: Literal["ready_for_preview", "needs_decisions", "invalid"] = "invalid"
    decisions: List[dict[str, Any]] = Field(default_factory=list)
    diff: List[dict[str, Any]] = Field(default_factory=list)
    generation_mode: GenerationMode
    provider: str = "deterministic"
    model: str = "profiler"
    pii_masked: bool = True
    suggested_config: Dict[str, Any] = Field(default_factory=dict)
    explanations: ExplanationBundle = Field(default_factory=ExplanationBundle)
    validation_report: ValidationReport = Field(default_factory=ValidationReport)
    profile_summary: Dict[str, Any] = Field(default_factory=dict)
    dry_run_preview: Optional[Dict[str, Any]] = None


ROW_GROUP_STRATEGIES = frozenset(
    {"RECENCY", "EARLIEST", "PRIORITY", "PRIORITY_RECENCY", "LATEST_FROM_SOURCE"}
)
_ROW_GROUP_STRATEGY_ORDER = (
    "LATEST_FROM_SOURCE",
    "PRIORITY_RECENCY",
    "RECENCY",
    "PRIORITY",
    "EARLIEST",
)


def _rule_attr(rule: Any, name: str, default: Any = None) -> Any:
    return rule.get(name, default) if isinstance(rule, dict) else getattr(rule, name, default)


def validate_survivorship_row_groups(rules: Sequence[Any]) -> List[str]:
    """Validate that row_group attributes use a row-selection strategy and share policy."""
    errors: List[str] = []
    groups: Dict[str, List[tuple[str, str, tuple[str, ...], Optional[str]]]] = {}
    for rule in rules:
        rg = str(_rule_attr(rule, "row_group") or "").strip()
        if not rg:
            continue
        attr = str(_rule_attr(rule, "attribute") or _rule_attr(rule, "attribute_name") or "?")
        strat = str(_rule_attr(rule, "strategy") or "").strip().upper()
        if strat not in ROW_GROUP_STRATEGIES:
            errors.append(
                f"Survivorship '{attr}': row_group '{rg}' requires a row-selection strategy "
                f"({', '.join(sorted(ROW_GROUP_STRATEGIES))})."
            )
            continue
        raw_prio = _rule_attr(rule, "source_priority")
        if raw_prio is None:
            raw_prio = _rule_attr(rule, "source_priority_list")
        prio = tuple(str(p) for p in (raw_prio or []))
        rec_raw = _rule_attr(rule, "recency_field")
        rec = str(rec_raw).strip() if rec_raw not in (None, "") else None
        groups.setdefault(rg, []).append((attr, strat, prio, rec))

    for rg, members in groups.items():
        if len({(m[1], m[2], m[3]) for m in members}) > 1:
            errors.append(
                f"Survivorship row_group '{rg}' attributes must share the same strategy, "
                "source_priority, and recency_field."
            )
    return errors


def harmonize_survivorship_row_groups(rules: List[SurvivorshipSpec]) -> List[SurvivorshipSpec]:
    """Unify compatible row_group policies and clear invalid or conflicting row_groups."""
    groups: Dict[str, List[SurvivorshipSpec]] = {}
    for sv in rules:
        rg = str(sv.row_group or "").strip()
        if not rg or str(sv.strategy or "").strip().upper() not in ROW_GROUP_STRATEGIES:
            sv.row_group = None
            continue
        sv.row_group = rg
        groups.setdefault(rg, []).append(sv)

    for members in groups.values():
        if len(members) < 2:
            for sv in members:
                sv.row_group = None
            continue
        signatures = {(tuple(sv.source_priority), sv.recency_field or None) for sv in members}
        if len(signatures) > 1:
            for sv in members:
                sv.row_group = None
            continue
        present = {sv.strategy.strip().upper() for sv in members}
        winner = next((s for s in _ROW_GROUP_STRATEGY_ORDER if s in present), members[0].strategy)
        for sv in members:
            sv.strategy = winner
    return rules

