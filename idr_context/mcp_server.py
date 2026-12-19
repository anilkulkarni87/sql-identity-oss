"""Policy-enforcing MCP wrapper server (`idr_context.mcp_server`).

Combines unconstrained team Knowledge Base search/resources, optional `ContextPolicy`
enforcement, Zero-PII SemanticCatalog scoping, 4-dialect `query_golden_metrics`,
2-step segment materialization, and PII-masked Entity 360 / cluster explainability.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

try:
    from mcp.server.fastmcp import FastMCP
except ImportError:

    class FastMCP:  # type: ignore[no-redef]
        """Lightweight fallback when the optional 'mcp' extra is not installed."""

        def __init__(self, name: str):
            self.name = name

        def tool(self):
            def _decorator(fn):
                return fn

            return _decorator

        def resource(self, _uri: str):
            def _decorator(fn):
                return fn

            return _decorator

        def prompt(self):
            def _decorator(fn):
                return fn

            return _decorator

        def run(self, **_kwargs):
            raise RuntimeError(
                "The 'mcp' extra is required to run the MCP server. "
                "Install with: pip install 'sql-identity-resolution[context]'"
            )


from idr_core.semantic_layer import build_semantic_catalog

from .kb import KnowledgeStore
from .metrics import query_golden_metrics as _run_query_golden_metrics
from .policy import ContextPolicy, PolicyEnforcer, load_policy


def _default_get_adapter() -> Any:
    from idr_mcp.server import get_adapter

    return get_adapter()


def _resolve_policy(context_path: Path, policy_path: str | Path | None) -> ContextPolicy:
    if policy_path is not None:
        return load_policy(policy_path)
    default_yaml = context_path / "policy.yaml"
    if default_yaml.exists():
        return load_policy(default_yaml)
    default_yml = context_path / "policy.yml"
    if default_yml.exists():
        return load_policy(default_yml)
    return ContextPolicy()


def _strip_denied_profile_keys(result: Dict[str, Any], denied: set[str]) -> Dict[str, Any]:
    if not denied or not isinstance(result, dict):
        return result
    gp = result.get("golden_profile")
    if isinstance(gp, dict):
        if "attributes" in gp and isinstance(gp["attributes"], dict):
            gp["attributes"] = {
                k: v for k, v in gp["attributes"].items() if str(k).lower() not in denied
            }
        else:
            result["golden_profile"] = {
                k: v for k, v in gp.items() if str(k).lower() not in denied
            }
    return result


def build_context_mcp_server(
    context_dir: str | Path,
    policy_path: str | Path | None = None,
    get_adapter_fn: Optional[Callable[[], Any]] = None,
    name: str = "idr-context-mcp",
) -> Tuple[Any, Dict[str, Callable[..., Any]]]:
    """Build a policy-enforcing FastMCP server + registry dict for `(tools, resources, prompts)`."""
    root = Path(context_dir).resolve()
    store = KnowledgeStore(root)
    store.ensure_ingested()

    policy = _resolve_policy(root, policy_path)
    enforcer = PolicyEnforcer(policy)
    adapter_fn = get_adapter_fn or _default_get_adapter
    mcp = FastMCP(name)

    # --- MCP Resources ---

    @mcp.resource("idr://context/policy")
    def context_policy_resource() -> str:
        """Return active `ContextPolicy` configuration JSON."""
        return json.dumps(policy.model_dump(), indent=2, default=str)

    @mcp.resource("idr://context/knowledge-index")
    def context_knowledge_index_resource() -> str:
        """Return indexed documents available in the team Knowledge Base."""
        return json.dumps(
            {"root_dir": str(store.root_dir), "documents": store.list_documents()},
            indent=2,
            default=str,
        )

    @mcp.resource("idr://context/semantic-catalog")
    def context_semantic_catalog_resource() -> str:
        """Return policy-scoped Zero-PII SemanticCatalog JSON for Golden Layer v2."""
        adapter = adapter_fn()
        if not adapter:
            return json.dumps({"error": "Not connected to warehouse"})
        eff_lens = enforcer.resolve_lens(None)
        catalog = build_semantic_catalog(adapter, lens_id=eff_lens)
        scoped = enforcer.scope_catalog(catalog)
        return json.dumps(scoped.model_dump(), indent=2, default=str)

    # --- MCP Prompts ---

    @mcp.prompt()
    def build_governed_audience(goal: str) -> str:
        """Reusable workflow prompt for governed audience discovery and 2-step materialization."""
        return (
            "You are building a governed audience on top of sql-identity-oss.\n"
            f"Team Policy Pack: {policy.name} (pack_id={policy.pack_id}, domain={policy.domain})\n"
            f"Goal: {goal}\n\n"
            "Follow these steps strictly:\n"
            "1. Call `search_knowledge` to check team context, definitions, and non-data rules.\n"
            "2. Call `get_policy_summary` and `get_scoped_semantic_catalog` to inspect allowed columns and quality floors.\n"
            "3. Call `preview_governed_segment` (dry-run) to inspect eligible counts and exclusion breakdowns.\n"
            "4. Present the preview counts, applied policy filters, and confirmation token to the user. "
            "Never call `materialize_governed_segment(dry_run=False)` without explicit user approval."
        )

    @mcp.prompt()
    def analyze_cohorts(question: str) -> str:
        """Reusable workflow prompt for Zero-PII, k-anonymized cohort analytics."""
        return (
            "You are answering an analytics question over Golden Layer v2 profiles.\n"
            f"Team Policy Pack: {policy.name} (min_k_anonymity={policy.privacy.min_k_anonymity})\n"
            f"Question: {question}\n\n"
            "Follow these steps strictly:\n"
            "1. Check `search_knowledge` for any business definitions or metric conventions.\n"
            "2. Check `get_scoped_semantic_catalog` for valid non-PII dimensions and numeric measures.\n"
            "3. Use `query_golden_metrics` (never invent raw SQL). Respect k-anonymity suppression notices."
        )

    @mcp.prompt()
    def audit_entity_eligibility(identifier_value: str, identifier_type: str = "") -> str:
        """Reusable workflow prompt for auditing a single entity's 360 profile and cluster."""
        return (
            "Audit why an entity resolved and whether it meets team policy rules.\n"
            f"Identifier: {identifier_value} (type={identifier_type or 'auto'})\n\n"
            "1. Call `resolve_entity_360` and `explain_cluster` to inspect lineage and confidence.\n"
            "2. Call `get_policy_summary` and `search_knowledge` to verify domain eligibility."
        )

    # --- MCP Tools ---

    @mcp.tool()
    def search_knowledge(
        query: str,
        limit: int = 6,
        path_prefix: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Search the team Knowledge Base (playbooks, brand voice, SOPs, glossaries)."""
        hits = store.search(query=query, limit=limit, path_prefix=path_prefix)
        return {
            "query": query,
            "hit_count": len(hits),
            "hits": hits,
        }

    @mcp.tool()
    def get_knowledge_document(rel_path: str, max_chars: int = 16000) -> Dict[str, Any]:
        """Read a full or bounded document from the team Knowledge Base."""
        return store.get_document(rel_path=rel_path, max_chars=max_chars)

    @mcp.tool()
    def get_policy_summary() -> Dict[str, Any]:
        """Inspect active ContextPolicy guardrails (filters, quality floors, k-anonymity, aliases)."""
        return policy.model_dump()

    @mcp.tool()
    def get_scoped_semantic_catalog(
        lens_id: Optional[str] = None,
        max_categorical_values: int = 12,
    ) -> Dict[str, Any]:
        """Inspect the Zero-PII SemanticCatalog scoped by active policy (`denied_columns` & lens)."""
        adapter = adapter_fn()
        if not adapter:
            return {"error": "Not connected to warehouse"}
        eff_lens = enforcer.resolve_lens(lens_id)
        catalog = build_semantic_catalog(
            adapter,
            lens_id=eff_lens,
            max_categorical_values=max_categorical_values,
        )
        return enforcer.scope_catalog(catalog).model_dump()

    @mcp.tool()
    def query_golden_metrics(
        dimensions: Optional[List[str]] = None,
        metrics: Optional[List[str]] = None,
        filter_sql: Optional[str] = None,
        entity_kind: Optional[str] = None,
        lens_id: Optional[str] = None,
        min_completeness: Optional[float] = None,
        exclude_conflicts: bool = False,
        min_confidence: Optional[float] = None,
        order_by: Optional[str] = None,
        descending: bool = True,
        limit: int = 50,
    ) -> Dict[str, Any]:
        """Run structured Zero-PII cohort analytics enforcing policy filters and k-anonymity."""
        adapter = adapter_fn()
        if not adapter:
            return {"error": "Not connected to warehouse"}
        return _run_query_golden_metrics(
            adapter,
            enforcer=enforcer,
            dimensions=dimensions,
            metrics=metrics,
            filter_sql=filter_sql,
            entity_kind=entity_kind,
            lens_id=lens_id,
            min_completeness=min_completeness,
            exclude_conflicts=exclude_conflicts,
            min_confidence=min_confidence,
            order_by=order_by,
            descending=descending,
            limit=limit,
        )

    @mcp.tool()
    def preview_governed_segment(
        segment_id: Optional[str] = None,
        filter_sql: Optional[str] = None,
        entity_kind: Optional[str] = None,
        lens_id: Optional[str] = None,
        min_completeness: Optional[float] = None,
        exclude_conflicts: Optional[bool] = None,
        min_confidence: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Dry-run a segment with deterministic ContextPolicy filters and quality floors enforced."""
        adapter = adapter_fn()
        if not adapter:
            return {"error": "Not connected to warehouse"}
        return enforcer.preview_segment(
            adapter,
            segment_id=segment_id,
            filter_sql=filter_sql,
            entity_kind=entity_kind,
            lens_id=lens_id,
            min_completeness=min_completeness,
            exclude_conflicts=exclude_conflicts,
            min_confidence=min_confidence,
        )

    @mcp.tool()
    def materialize_governed_segment(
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
        """Preview or commit a governed segment using 2-step confirmation tokens and policy caps."""
        adapter = adapter_fn()
        if not adapter:
            return {"error": "Not connected to warehouse"}
        return enforcer.materialize_segment(
            adapter,
            segment_id=segment_id,
            name=name,
            filter_sql=filter_sql,
            entity_kind=entity_kind,
            lens_id=lens_id,
            min_completeness=min_completeness,
            exclude_conflicts=exclude_conflicts,
            min_confidence=min_confidence,
            dry_run=dry_run,
            confirmation_token=confirmation_token,
        )

    @mcp.tool()
    def resolve_entity_360(
        identifier_value: str,
        identifier_type: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Look up a single resolved entity (PII-masked by default; denied_columns stripped)."""
        from idr_core.connection_manager import ConnectionManager
        from idr_mcp import server as base_mcp

        adapter = adapter_fn()
        if adapter is not None and ConnectionManager.instance().get_adapter() is None:
            ConnectionManager.instance().set_adapter(adapter, {"platform": adapter.dialect})
        res = base_mcp.resolve_entity_360(identifier_value, identifier_type=identifier_type)
        return _strip_denied_profile_keys(res, {c.lower() for c in policy.denied_columns})

    @mcp.tool()
    def explain_cluster(resolved_id: str) -> Dict[str, Any]:
        """Explain how a resolved cluster formed (PII-masked by default; denied_columns stripped)."""
        from idr_core.connection_manager import ConnectionManager
        from idr_mcp import server as base_mcp

        adapter = adapter_fn()
        if adapter is not None and ConnectionManager.instance().get_adapter() is None:
            ConnectionManager.instance().set_adapter(adapter, {"platform": adapter.dialect})
        res = base_mcp.explain_cluster(resolved_id)
        return _strip_denied_profile_keys(res, {c.lower() for c in policy.denied_columns})

    registry: Dict[str, Callable[..., Any]] = {
        "search_knowledge": search_knowledge,
        "get_knowledge_document": get_knowledge_document,
        "get_policy_summary": get_policy_summary,
        "get_scoped_semantic_catalog": get_scoped_semantic_catalog,
        "query_golden_metrics": query_golden_metrics,
        "preview_governed_segment": preview_governed_segment,
        "materialize_governed_segment": materialize_governed_segment,
        "resolve_entity_360": resolve_entity_360,
        "explain_cluster": explain_cluster,
        "resource:policy": context_policy_resource,
        "resource:knowledge_index": context_knowledge_index_resource,
        "resource:semantic_catalog": context_semantic_catalog_resource,
        "prompt:build_governed_audience": build_governed_audience,
        "prompt:analyze_cohorts": analyze_cohorts,
        "prompt:audit_entity_eligibility": audit_entity_eligibility,
    }
    return mcp, registry
