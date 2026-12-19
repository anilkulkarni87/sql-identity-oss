"""Optional deterministic policy schema, verifier, and execution enforcer."""

from __future__ import annotations

import json
import secrets
import time
from pathlib import Path
from typing import Any, Collection, Dict, List, Literal, Optional, Set, Tuple

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator

from idr_core.config import validate_identifier
from idr_core.segment_sql import validate_prob, validate_segment_filter_sql
from idr_core.segments import (
    create_segment,
    get_segment,
)
from idr_core.segments import (
    materialize_segment as _core_materialize_segment,
)
from idr_core.segments import (
    preview_segment as _core_preview_segment,
)
from idr_core.semantic_layer import SemanticCatalog, build_semantic_catalog


class PolicyViolationError(ValueError):
    """Raised when a request violates deterministic ContextPolicy guardrails."""


class QualityFloors(BaseModel):
    model_config = ConfigDict(extra="forbid")

    min_completeness: Optional[float] = None
    min_confidence: Optional[float] = None
    exclude_conflicts: bool = False

    @field_validator("min_completeness", "min_confidence")
    @classmethod
    def _check_prob(cls, value: Optional[float], info) -> Optional[float]:
        return validate_prob(value, info.field_name)


class PrivacyPolicy(BaseModel):
    model_config = ConfigDict(extra="forbid")

    min_k_anonymity: int = Field(default=5, ge=1, le=10000)


class GovernancePolicy(BaseModel):
    model_config = ConfigDict(extra="forbid")

    require_materialize_confirmation: bool = True
    max_segment_entities: Optional[int] = Field(default=None, ge=1)


class ContextPolicy(BaseModel):
    """Optional deterministic guardrails enforced on top of SemanticCatalog and segments."""

    model_config = ConfigDict(extra="forbid")

    version: Literal[1] = 1
    pack_id: str = "default"
    name: str = "Default Domain Context"
    description: str = ""
    domain: str = "general"
    entity_kind: Optional[str] = None
    default_lens_id: str = "default"
    allowed_lenses: Optional[List[str]] = None
    mandatory_filters: List[str] = Field(default_factory=list)
    denied_columns: List[str] = Field(default_factory=list)
    quality_floors: QualityFloors = Field(default_factory=QualityFloors)
    privacy: PrivacyPolicy = Field(default_factory=PrivacyPolicy)
    governance: GovernancePolicy = Field(default_factory=GovernancePolicy)
    term_aliases: Dict[str, str] = Field(default_factory=dict)
    verified_questions: List[str] = Field(default_factory=list)

    @field_validator("pack_id")
    @classmethod
    def _check_pack_id(cls, value: str) -> str:
        return validate_identifier(value.strip().lower(), "pack_id")

    @field_validator("entity_kind")
    @classmethod
    def _check_entity_kind(cls, value: Optional[str]) -> Optional[str]:
        if value is None or not str(value).strip():
            return None
        return validate_identifier(str(value).strip().lower(), "entity_kind")

    @field_validator("default_lens_id")
    @classmethod
    def _check_default_lens(cls, value: str) -> str:
        clean = (value or "default").strip() or "default"
        if clean.lower() != "default":
            validate_identifier(clean, "default_lens_id")
        return clean

    @field_validator("allowed_lenses")
    @classmethod
    def _check_allowed_lenses(cls, value: Optional[List[str]]) -> Optional[List[str]]:
        if value is None:
            return None
        cleaned: List[str] = []
        for item in value:
            clean = str(item or "").strip()
            if not clean:
                continue
            if clean.lower() != "default":
                validate_identifier(clean, "allowed_lenses")
            cleaned.append(clean)
        return cleaned

    @field_validator("denied_columns")
    @classmethod
    def _normalize_denied_columns(cls, value: List[str]) -> List[str]:
        out: List[str] = []
        for col in value:
            clean = str(col or "").strip().lower()
            if clean:
                validate_identifier(clean, "denied_columns")
                if clean not in out:
                    out.append(clean)
        return out


def load_policy(path: str | Path | None) -> ContextPolicy:
    """Load `ContextPolicy` from YAML/JSON, or return default policy when `path` is None."""
    if path is None:
        return ContextPolicy()
    p = Path(path)
    if not p.exists():
        raise FileNotFoundError(f"Policy file does not exist: {p}")
    raw_text = p.read_text(encoding="utf-8")
    if p.suffix.lower() == ".json":
        data = json.loads(raw_text) if raw_text.strip() else {}
    else:
        data = yaml.safe_load(raw_text) or {}
    if not isinstance(data, dict):
        raise ValueError(f"Policy file '{p}' must contain a YAML/JSON object")
    return ContextPolicy.model_validate(data)


_STARTER_POLICIES: Dict[str, str] = {
    "marketing": """# Optional deterministic guardrails for Marketing & Growth teams
version: 1
pack_id: marketing_default
name: Marketing Audience & Analytics Policy
description: Enforces opt-in consent, profile quality floors, and k-anonymity for marketing teams.
domain: marketing
entity_kind: person
default_lens_id: default
allowed_lenses: [default]
mandatory_filters:
  - "marketing_opt_in = TRUE"
denied_columns: []
quality_floors:
  min_completeness: 0.70
  min_confidence: 0.80
  exclude_conflicts: true
privacy:
  min_k_anonymity: 10
governance:
  require_materialize_confirmation: true
  max_segment_entities: 500000
term_aliases:
  lapsed_vip: "loyalty_tier = 'PLATINUM' AND days_since_order >= 90"
verified_questions:
  - "Show eligible customers by loyalty_tier with average completeness and conflict rate."
  - "Size a win-back audience for lapsed VIPs excluding conflicted profiles."
""",
    "healthcare": """# Optional deterministic guardrails for Clinical Ops & Care Outreach teams
version: 1
pack_id: healthcare_default
name: Healthcare Care Outreach Policy
description: Isolates patient entity_kind, enforces quality gates, and protects small cells via k-anonymity.
domain: healthcare
entity_kind: patient
default_lens_id: default
allowed_lenses: [default]
mandatory_filters: []
denied_columns:
  - clinical_note
quality_floors:
  min_completeness: 0.75
  min_confidence: 0.85
  exclude_conflicts: true
privacy:
  min_k_anonymity: 11
governance:
  require_materialize_confirmation: true
  max_segment_entities: 250000
term_aliases:
  high_risk_cohort: "risk_tier = 'HIGH'"
verified_questions:
  - "Show patient counts by care_program and risk_tier with average claim cost."
""",
    "fintech": """# Optional deterministic guardrails for Fintech / Risk / KYC teams
version: 1
pack_id: fintech_default
name: Fintech Counterparty & Account Policy
description: Enforces high identity confidence and strict k-anonymity across financial entities.
domain: fintech
default_lens_id: default
mandatory_filters: []
denied_columns: []
quality_floors:
  min_completeness: 0.80
  min_confidence: 0.90
  exclude_conflicts: true
privacy:
  min_k_anonymity: 10
governance:
  require_materialize_confirmation: true
term_aliases: {}
verified_questions: []
""",
    "general": """# Optional deterministic guardrails for sql-identity-oss MCP wrapper
version: 1
pack_id: default
name: Default Domain Context Policy
description: Baseline zero-PII guardrails, quality floors, and confirmation rules.
domain: general
default_lens_id: default
mandatory_filters: []
denied_columns: []
quality_floors:
  min_completeness: 0.0
  min_confidence: 0.0
  exclude_conflicts: false
privacy:
  min_k_anonymity: 5
governance:
  require_materialize_confirmation: true
term_aliases: {}
verified_questions: []
""",
}


def render_starter_policy(domain: str = "general") -> str:
    """Return a clean starter `policy.yaml` string for the chosen domain."""
    key = (domain or "general").strip().lower()
    return _STARTER_POLICIES.get(key, _STARTER_POLICIES["general"])


def verify_policy(adapter: Any, policy: ContextPolicy) -> Dict[str, Any]:
    """Validate `policy` against the live Zero-PII `SemanticCatalog` without executing user data."""
    errors: List[str] = []
    warnings: List[str] = []

    if policy.allowed_lenses is not None and policy.default_lens_id not in policy.allowed_lenses:
        errors.append(
            f"default_lens_id '{policy.default_lens_id}' must be included in allowed_lenses {policy.allowed_lenses}."
        )

    try:
        catalog = build_semantic_catalog(adapter, lens_id=policy.default_lens_id)
    except ValueError as exc:
        errors.append(str(exc))
        return {
            "valid": False,
            "errors": errors,
            "warnings": warnings,
            "golden_table": None,
            "allowed_columns": [],
            "pii_protected_columns": [],
            "denied_columns": sorted(c.lower() for c in policy.denied_columns),
            "policy_summary": policy.model_dump(),
        }
    pii_cols = sorted(a.name.lower() for a in catalog.attributes if a.is_pii_protected)
    denied_set = {c.lower() for c in policy.denied_columns}
    non_pii = {a.name.lower() for a in catalog.attributes if not a.is_pii_protected}
    allowed_cols = sorted(non_pii - denied_set)

    known_kinds = {k.entity_kind.lower() for k in catalog.entity_kinds if k.entity_kind}
    if policy.entity_kind and known_kinds and policy.entity_kind.lower() not in known_kinds:
        errors.append(
            f"entity_kind '{policy.entity_kind}' not found in warehouse semantic catalog {sorted(known_kinds)}."
        )

    if policy.allowed_lenses is not None:
        known_lenses = {"default"} | {lens.lens_id for lens in catalog.lenses}
        for lens in policy.allowed_lenses:
            if lens not in known_lenses:
                warnings.append(f"allowed_lenses entry '{lens}' is not registered in idr_meta.lens_definition.")

    for col in sorted(denied_set):
        if col not in non_pii and col not in pii_cols:
            warnings.append(f"denied_columns entry '{col}' does not exist in {catalog.golden_table}.")

    for idx, expr in enumerate(policy.mandatory_filters):
        try:
            validate_segment_filter_sql(expr, allowed_columns=allowed_cols)
        except ValueError as exc:
            errors.append(f"mandatory_filters[{idx}] ('{expr}') invalid: {exc}")

    for alias_name, expr in policy.term_aliases.items():
        try:
            validate_segment_filter_sql(expr, allowed_columns=allowed_cols)
        except ValueError as exc:
            errors.append(f"term_aliases['{alias_name}'] ('{expr}') invalid: {exc}")

    return {
        "valid": len(errors) == 0,
        "errors": errors,
        "warnings": warnings,
        "golden_table": catalog.golden_table,
        "allowed_columns": allowed_cols,
        "pii_protected_columns": pii_cols,
        "denied_columns": sorted(denied_set),
        "policy_summary": policy.model_dump(),
    }


class PolicyEnforcer:
    """Deterministic middleware enforcing `ContextPolicy` on segments, queries, and catalogs."""

    def __init__(self, policy: Optional[ContextPolicy] = None, token_ttl_seconds: int = 300):
        self.policy = policy or ContextPolicy()
        self.token_ttl_seconds = max(30, int(token_ttl_seconds))
        self._tokens: Dict[str, Dict[str, Any]] = {}

    def _issue_token(self, action_key: str, summary: Dict[str, Any]) -> str:
        now = time.time()
        expired = [tok for tok, meta in self._tokens.items() if meta["expires_at"] < now]
        for tok in expired:
            self._tokens.pop(tok, None)
        token = f"idr_ctx_conf_{secrets.token_urlsafe(16)}"
        self._tokens[token] = {
            "action_key": action_key,
            "summary": summary,
            "expires_at": now + self.token_ttl_seconds,
        }
        return token

    def _consume_token(self, token: Optional[str], expected_action_key: str) -> None:
        if not token:
            raise PolicyViolationError(
                "Missing confirmation_token. Call with dry_run=True first to preview blast radius and obtain a confirmation_token."
            )
        meta = self._tokens.get(token)
        if not meta:
            raise PolicyViolationError(
                "Invalid or already-used confirmation_token. Run with dry_run=True to obtain a fresh token."
            )
        if time.time() > meta["expires_at"]:
            self._tokens.pop(token, None)
            raise PolicyViolationError(
                "confirmation_token expired. Run with dry_run=True to obtain a fresh token."
            )
        if meta["action_key"] != expected_action_key:
            raise PolicyViolationError(
                "confirmation_token does not match the target segment parameters."
            )
        self._tokens.pop(token, None)

    def resolve_lens(self, requested_lens: Optional[str] = None) -> str:
        lens = (requested_lens or "").strip() or self.policy.default_lens_id
        if lens.lower() != "default":
            validate_identifier(lens, "lens_id")
        if self.policy.allowed_lenses is not None and lens not in self.policy.allowed_lenses:
            raise PolicyViolationError(
                f"Lens '{lens}' is not permitted by policy (allowed_lenses={self.policy.allowed_lenses})."
            )
        return lens

    def resolve_entity_kind(self, requested_kind: Optional[str] = None) -> Optional[str]:
        req_clean: Optional[str] = None
        if requested_kind is not None and str(requested_kind).strip():
            req_clean = validate_identifier(str(requested_kind).strip().lower(), "entity_kind")
        if self.policy.entity_kind:
            if req_clean and req_clean != self.policy.entity_kind:
                raise PolicyViolationError(
                    f"entity_kind '{req_clean}' violates policy (pinned to '{self.policy.entity_kind}')."
                )
            return self.policy.entity_kind
        return req_clean

    def resolve_allowed_columns(self, catalog: SemanticCatalog) -> Set[str]:
        denied = {c.lower() for c in self.policy.denied_columns}
        return {
            attr.name.lower()
            for attr in catalog.attributes
            if not attr.is_pii_protected and attr.name.lower() not in denied
        }

    def scope_catalog(self, catalog: SemanticCatalog) -> SemanticCatalog:
        """Return a copy of `SemanticCatalog` with `denied_columns` stripped from `attributes`."""
        denied = {c.lower() for c in self.policy.denied_columns}
        if not denied:
            return catalog
        filtered_attrs = [a for a in catalog.attributes if a.name.lower() not in denied]
        return catalog.model_copy(update={"attributes": filtered_attrs})

    def compose_filter(
        self,
        requested_filter: Optional[str],
        allowed_columns: Collection[str],
    ) -> str:
        """Validate and parenthesize mandatory + requested filters so OR cannot bypass rules."""
        clauses: List[str] = []
        for mandatory in self.policy.mandatory_filters:
            clean_m = validate_segment_filter_sql(mandatory, allowed_columns=allowed_columns)
            if clean_m != "1 = 1":
                clauses.append(f"({clean_m})")

        if requested_filter is not None and str(requested_filter).strip():
            clean_r = validate_segment_filter_sql(requested_filter, allowed_columns=allowed_columns)
            if clean_r != "1 = 1":
                clauses.append(f"({clean_r})")

        return " AND ".join(clauses) if clauses else "1 = 1"

    def enforce_quality_floors(
        self,
        min_completeness: Optional[float] = None,
        min_confidence: Optional[float] = None,
        exclude_conflicts: bool = False,
    ) -> Tuple[Optional[float], Optional[float], bool]:
        """Apply monotonic tightening: callers can raise floors, never weaken them."""
        req_comp = validate_prob(min_completeness, "min_completeness")
        req_conf = validate_prob(min_confidence, "min_confidence")
        floor_comp = self.policy.quality_floors.min_completeness
        floor_conf = self.policy.quality_floors.min_confidence

        eff_comp = (
            max(v for v in (req_comp, floor_comp) if v is not None)
            if (req_comp is not None or floor_comp is not None)
            else None
        )
        eff_conf = (
            max(v for v in (req_conf, floor_conf) if v is not None)
            if (req_conf is not None or floor_conf is not None)
            else None
        )
        eff_excl = bool(exclude_conflicts) or bool(self.policy.quality_floors.exclude_conflicts)
        return eff_comp, eff_conf, eff_excl

    def audit_metadata(
        self,
        *,
        effective_lens: str,
        effective_kind: Optional[str],
        effective_filter: str,
        min_completeness: Optional[float],
        min_confidence: Optional[float],
        exclude_conflicts: bool,
    ) -> Dict[str, Any]:
        return {
            "pack_id": self.policy.pack_id,
            "lens_id": effective_lens,
            "entity_kind": effective_kind,
            "mandatory_filters_count": len(self.policy.mandatory_filters),
            "effective_filter_sql": effective_filter,
            "denied_columns": list(self.policy.denied_columns),
            "quality_floors": {
                "min_completeness": min_completeness,
                "min_confidence": min_confidence,
                "exclude_conflicts": exclude_conflicts,
            },
            "min_k_anonymity": self.policy.privacy.min_k_anonymity,
        }

    def _resolve_effective_segment_args(
        self,
        adapter: Any,
        *,
        segment_id: Optional[str],
        filter_sql: Optional[str],
        entity_kind: Optional[str],
        lens_id: Optional[str],
        min_completeness: Optional[float],
        exclude_conflicts: Optional[bool],
        min_confidence: Optional[float],
    ) -> Dict[str, Any]:
        saved: Dict[str, Any] = {}
        if segment_id and filter_sql is None:
            loaded = get_segment(adapter, segment_id)
            if not loaded:
                raise ValueError(f"Segment '{segment_id}' not found in idr_meta.segment_definition")
            saved = loaded

        eff_lens = self.resolve_lens(lens_id if lens_id is not None else saved.get("lens_id"))
        eff_kind = self.resolve_entity_kind(
            entity_kind if entity_kind is not None else saved.get("entity_kind")
        )
        catalog = build_semantic_catalog(adapter, lens_id=eff_lens)
        allowed_cols = self.resolve_allowed_columns(catalog)

        raw_filter = filter_sql if filter_sql is not None else saved.get("filter_sql")
        eff_filter = self.compose_filter(raw_filter, allowed_cols)

        raw_comp = min_completeness if min_completeness is not None else saved.get("min_completeness")
        raw_conf = min_confidence if min_confidence is not None else saved.get("min_confidence")
        raw_excl = (
            exclude_conflicts
            if exclude_conflicts is not None
            else bool(saved.get("exclude_conflicts", False))
        )
        eff_comp, eff_conf, eff_excl = self.enforce_quality_floors(raw_comp, raw_conf, raw_excl)

        return {
            "lens_id": eff_lens,
            "entity_kind": eff_kind,
            "filter_sql": eff_filter,
            "min_completeness": eff_comp,
            "min_confidence": eff_conf,
            "exclude_conflicts": eff_excl,
            "allowed_columns": sorted(allowed_cols),
        }

    def preview_segment(
        self,
        adapter: Any,
        *,
        segment_id: Optional[str] = None,
        filter_sql: Optional[str] = None,
        entity_kind: Optional[str] = None,
        lens_id: Optional[str] = None,
        min_completeness: Optional[float] = None,
        exclude_conflicts: Optional[bool] = None,
        min_confidence: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Dry-run a segment while deterministically enforcing `ContextPolicy`."""
        eff = self._resolve_effective_segment_args(
            adapter,
            segment_id=segment_id,
            filter_sql=filter_sql,
            entity_kind=entity_kind,
            lens_id=lens_id,
            min_completeness=min_completeness,
            exclude_conflicts=exclude_conflicts,
            min_confidence=min_confidence,
        )
        result = _core_preview_segment(
            adapter,
            segment_id=segment_id,
            filter_sql=eff["filter_sql"],
            entity_kind=eff["entity_kind"],
            lens_id=eff["lens_id"],
            min_completeness=eff["min_completeness"],
            exclude_conflicts=eff["exclude_conflicts"],
            min_confidence=eff["min_confidence"],
        )
        result["eligible_entities"] = int(result.get("matched_after_gates") or 0)
        result["policy_applied"] = self.audit_metadata(
            effective_lens=eff["lens_id"],
            effective_kind=eff["entity_kind"],
            effective_filter=eff["filter_sql"],
            min_completeness=eff["min_completeness"],
            min_confidence=eff["min_confidence"],
            exclude_conflicts=eff["exclude_conflicts"],
        )
        return result

    def materialize_segment(
        self,
        adapter: Any,
        *,
        segment_id: str,
        name: Optional[str] = None,
        filter_sql: Optional[str] = None,
        entity_kind: Optional[str] = None,
        lens_id: Optional[str] = None,
        min_completeness: Optional[float] = None,
        exclude_conflicts: Optional[bool] = None,
        min_confidence: Optional[float] = None,
        dry_run: bool = True,
        confirmation_token: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Enforce policy, entity caps, and 2-step confirmation before segment materialization."""
        safe_seg_id = validate_identifier(segment_id.strip().lower(), "segment_id")
        eff = self._resolve_effective_segment_args(
            adapter,
            segment_id=safe_seg_id if filter_sql is None and get_segment(adapter, safe_seg_id) else None,
            filter_sql=filter_sql,
            entity_kind=entity_kind,
            lens_id=lens_id,
            min_completeness=min_completeness,
            exclude_conflicts=exclude_conflicts,
            min_confidence=min_confidence,
        )
        preview = _core_preview_segment(
            adapter,
            filter_sql=eff["filter_sql"],
            entity_kind=eff["entity_kind"],
            lens_id=eff["lens_id"],
            min_completeness=eff["min_completeness"],
            exclude_conflicts=eff["exclude_conflicts"],
            min_confidence=eff["min_confidence"],
        )

        eligible = int(preview.get("matched_after_gates") or 0)
        preview["eligible_entities"] = eligible
        cap = self.policy.governance.max_segment_entities
        if cap is not None and eligible > cap:
            raise PolicyViolationError(
                f"Segment '{safe_seg_id}' has {eligible} eligible entities, exceeding max_segment_entities={cap}."
            )

        policy_meta = self.audit_metadata(
            effective_lens=eff["lens_id"],
            effective_kind=eff["entity_kind"],
            effective_filter=eff["filter_sql"],
            min_completeness=eff["min_completeness"],
            min_confidence=eff["min_confidence"],
            exclude_conflicts=eff["exclude_conflicts"],
        )
        action_key = json.dumps(
            {
                "segment_id": safe_seg_id,
                "lens_id": eff["lens_id"],
                "entity_kind": eff["entity_kind"],
                "filter_sql": eff["filter_sql"],
                "min_completeness": eff["min_completeness"],
                "min_confidence": eff["min_confidence"],
                "exclude_conflicts": eff["exclude_conflicts"],
            },
            sort_keys=True,
        )

        require_conf = self.policy.governance.require_materialize_confirmation
        if dry_run:
            token = self._issue_token(
                action_key,
                {"segment_id": safe_seg_id, "eligible_entities": eligible},
            )
            return {
                "status": "confirmation_required",
                "dry_run": True,
                "segment_id": safe_seg_id,
                "confirmation_token": token,
                "preview": preview,
                "policy_applied": policy_meta,
                "message": (
                    f"Dry-run complete ({eligible} eligible entities). "
                    "Re-run with dry_run=False and this confirmation_token to materialize."
                ),
            }

        if require_conf:
            self._consume_token(confirmation_token, action_key)

        create_segment(
            adapter,
            segment_id=safe_seg_id,
            name=name or safe_seg_id,
            filter_sql=eff["filter_sql"],
            entity_kind=eff["entity_kind"],
            lens_id=eff["lens_id"],
            min_completeness=eff["min_completeness"],
            exclude_conflicts=eff["exclude_conflicts"],
            min_confidence=eff["min_confidence"],
            allowed_columns=eff["allowed_columns"],
        )
        materialized = _core_materialize_segment(adapter, safe_seg_id)
        return {
            "status": "ok",
            "dry_run": False,
            "materialized": materialized,
            "policy_applied": policy_meta,
        }


def bootstrap_policy_from_warehouse(
    adapter: Any,
    *,
    pack_id: str = "default",
    domain: str = "general",
    entity_kind: Optional[str] = None,
    lens_id: str = "default",
    min_k_anonymity: int = 5,
) -> Dict[str, Any]:
    """Introspect the live Zero-PII `SemanticCatalog` and build a valid starter `ContextPolicy`."""
    clean_lens = (lens_id or "default").strip() or "default"
    if clean_lens.lower() != "default":
        validate_identifier(clean_lens, "lens_id")

    catalog = build_semantic_catalog(adapter, lens_id=clean_lens)
    entity_kinds = sorted({k.entity_kind.lower() for k in catalog.entity_kinds if k.entity_kind})

    eff_kind: Optional[str] = None
    if entity_kind is not None and str(entity_kind).strip():
        eff_kind = validate_identifier(str(entity_kind).strip().lower(), "entity_kind")
    elif len(entity_kinds) == 1:
        eff_kind = entity_kinds[0]

    allowed_lenses = ["default"] + sorted(
        {lens.lens_id for lens in catalog.lenses if lens.lens_id and lens.lens_id != "default"}
    )
    if clean_lens not in allowed_lenses:
        allowed_lenses.append(clean_lens)

    pii_cols = sorted(a.name.lower() for a in catalog.attributes if a.is_pii_protected)
    non_pii_attrs = [a for a in catalog.attributes if not a.is_pii_protected]
    allowed_cols = sorted(a.name.lower() for a in non_pii_attrs)
    dim_cols = sorted(a.name.lower() for a in non_pii_attrs if a.semantic_role == "dimension")
    bool_cols = sorted(a.name.lower() for a in non_pii_attrs if a.semantic_role == "boolean")
    measure_cols = sorted(a.name.lower() for a in non_pii_attrs if a.semantic_role == "measure")

    min_comp: Optional[float] = None
    if catalog.quality.has_quality_table and catalog.quality.avg_completeness is not None:
        min_comp = round(min(0.75, max(0.0, float(catalog.quality.avg_completeness) * 0.8)), 2)
    min_conf: Optional[float] = None
    if catalog.quality.avg_confidence is not None:
        min_conf = round(min(0.85, max(0.0, float(catalog.quality.avg_confidence) * 0.8)), 2)

    verified_questions: List[str] = []
    if dim_cols and measure_cols:
        verified_questions.append(
            f"Show entity_count, avg_completeness, and avg:{measure_cols[0]} grouped by {dim_cols[0]}."
        )
    elif dim_cols:
        verified_questions.append(
            f"Show entity_count, avg_completeness, and conflict_rate grouped by {dim_cols[0]}."
        )
    else:
        verified_questions.append(
            "Show total entity_count, avg_completeness, and conflict_rate grouped by _entity_kind."
        )
    if bool_cols:
        verified_questions.append(f"Check eligible counts where {bool_cols[0]} = TRUE.")
    elif len(dim_cols) >= 2:
        verified_questions.append(f"Preview a conflict-free segment filtered by {dim_cols[1]}.")

    policy = ContextPolicy(
        pack_id=pack_id,
        name=f"{domain.title()} Context Policy" if domain else "Bootstrapped Context Policy",
        description=f"Auto-bootstrapped from {catalog.golden_table} (Zero-PII SemanticCatalog).",
        domain=domain,
        entity_kind=eff_kind,
        default_lens_id=clean_lens,
        allowed_lenses=allowed_lenses,
        mandatory_filters=[],
        denied_columns=[],
        quality_floors=QualityFloors(
            min_completeness=min_comp,
            min_confidence=min_conf,
            exclude_conflicts=False,
        ),
        privacy=PrivacyPolicy(min_k_anonymity=min_k_anonymity),
        governance=GovernancePolicy(require_materialize_confirmation=True),
        term_aliases={},
        verified_questions=verified_questions,
    )
    return {
        "policy": policy,
        "golden_table": catalog.golden_table,
        "entity_kinds": entity_kinds,
        "allowed_columns": allowed_cols,
        "pii_protected_columns": pii_cols,
        "boolean_columns": bool_cols,
        "measure_columns": measure_cols,
    }


def render_bootstrapped_policy_yaml(bootstrapped: Dict[str, Any]) -> str:
    """Render a bootstrapped `ContextPolicy` with helpful schema discovery comments."""
    policy: ContextPolicy = bootstrapped["policy"]
    lines = [
        f"# Bootstrapped from {bootstrapped['golden_table']} (Zero-PII, $0, no LLM)",
        f"# Entity kinds discovered: {', '.join(bootstrapped['entity_kinds']) or 'none'}",
        f"# Allowed non-PII columns: {', '.join(bootstrapped['allowed_columns']) or 'none'}",
    ]
    if bootstrapped["boolean_columns"]:
        lines.append(
            f"# Boolean candidates for mandatory_filters: {', '.join(bootstrapped['boolean_columns'])}"
        )
    if bootstrapped["pii_protected_columns"]:
        lines.append(
            f"# Auto-shielded PII columns (never allowed): {', '.join(bootstrapped['pii_protected_columns'])}"
        )
    lines.append("")
    body = yaml.safe_dump(policy.model_dump(mode="json"), sort_keys=False)
    return "\n".join(lines) + body

