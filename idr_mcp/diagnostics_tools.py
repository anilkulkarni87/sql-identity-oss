"""FastMCP tool registration for `why-not` diagnostics and Git-for-Identity-Graph diff/rollback."""

from __future__ import annotations

from typing import Any, Callable, Dict, Optional


def register_diagnostics_tools(mcp, get_adapter_fn: Callable[[], Any]) -> Dict[str, Any]:
    """Register `diagnose_entity_pair`, `diff_graph_runs`, and `rollback_identity_graph` on `mcp`."""

    @mcp.tool()
    def diagnose_entity_pair(
        entity_key_a: str,
        entity_key_b: str,
    ) -> Dict[str, Any]:
        """
        Deterministically explain why two entity keys are MERGED (shortest bridge path)
        or NOT_MERGED (exact gate checklist: overrides, RTBF, entity_kind, canonicalization,
        exclusions, supernodes, composite components, probabilistic thresholds).
        Respects IDR_PII_ACCESS=masked by default.
        """
        from idr_core.why_not import diagnose_entity_pair as _diagnose_pair

        adapter = get_adapter_fn()
        if not adapter:
            return {"error": "Not connected to warehouse"}
        try:
            return _diagnose_pair(adapter, entity_key_a, entity_key_b)
        except ValueError as exc:
            return {"error": str(exc)}

    @mcp.tool()
    def diff_graph_runs(
        run_a: Optional[str] = None,
        run_b: Optional[str] = None,
        limit: int = 50,
    ) -> Dict[str, Any]:
        """
        Compare two saved identity graph snapshots (`run_id`, `'previous'`, `'HEAD~1'`,
        or `'current'`). Returns entity moves, merges, splits, and cluster deltas (zero-PII).
        """
        from idr_core.graph_history import diff_graph_runs as _diff_graph

        adapter = get_adapter_fn()
        if not adapter:
            return {"error": "Not connected to warehouse"}
        try:
            return _diff_graph(adapter, run_a=run_a, run_b=run_b, limit=limit)
        except ValueError as exc:
            return {"error": str(exc)}

    @mcp.tool()
    def rollback_identity_graph(
        target_run_id: str,
        dry_run: bool = True,
        confirmation_token: Optional[str] = None,
        restore_config: bool = False,
    ) -> Dict[str, Any]:
        """
        Roll back current identity membership & clusters to a saved snapshot `target_run_id`.
        Requires a 2-step confirmation token when `dry_run=False`: call first with
        `dry_run=True` to receive `confirmation_token`, then re-call with `dry_run=False`.
        """
        from idr_core.graph_history import rollback_graph_to_run
        from idr_mcp.server import _consume_confirmation_token, _issue_confirmation_token

        adapter = get_adapter_fn()
        if not adapter:
            return {"error": "Not connected to warehouse"}

        action_key = f"rollback:{target_run_id}:{bool(restore_config)}"
        if dry_run:
            try:
                preview = rollback_graph_to_run(
                    adapter,
                    target_run_id,
                    dry_run=True,
                    restore_config=restore_config,
                )
            except ValueError as exc:
                return {"error": str(exc)}
            token = _issue_confirmation_token(action_key, preview)
            preview["confirmation_token"] = token
            preview["next_step"] = (
                "Re-call rollback_identity_graph with dry_run=False and this confirmation_token."
            )
            return preview

        err = _consume_confirmation_token(confirmation_token, action_key)
        if err:
            return {"status": "CONFIRMATION_REQUIRED", "error": err}

        try:
            return rollback_graph_to_run(
                adapter,
                target_run_id,
                dry_run=False,
                restore_config=restore_config,
            )
        except ValueError as exc:
            return {"error": str(exc)}

    return {
        "diagnose_entity_pair": diagnose_entity_pair,
        "diff_graph_runs": diff_graph_runs,
        "rollback_identity_graph": rollback_identity_graph,
    }
