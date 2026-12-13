"""AI and triage CLI command handlers extracted from idr_core.cli."""

from __future__ import annotations

import json
import sys
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from idr_core.llm import LLMClient


def _cli_get_adapter(args):
    from idr_core import cli as _cli

    return _cli.get_adapter(args)


def _cli_build_llm_client(args, adapter=None) -> "LLMClient":
    from idr_core import cli as _cli

    return _cli._build_llm_client_from_args(args, adapter=adapter)


def _build_llm_client_from_args(args, adapter=None) -> "LLMClient":
    """Construct an LLMClient from CLI flags, env config, and warehouse dialect."""
    from idr_core.llm import LLMClient, LLMConfig
    from idr_core.warehouse_ai import is_cloud_warehouse_dialect, validate_provider_for_dialect

    dialect = getattr(adapter, "dialect", None) if adapter is not None else None
    cfg = LLMConfig.from_env()
    explicit_prov = getattr(args, "provider", None)
    if explicit_prov:
        err = validate_provider_for_dialect(explicit_prov, dialect)
        if err:
            raise ValueError(err)
        cfg.provider = explicit_prov
    elif is_cloud_warehouse_dialect(dialect) and (
        not cfg.is_enabled or cfg.provider.strip().lower() != "warehouse"
    ):
        cfg.provider = "warehouse"
        cfg.api_key = None
        cfg.base_url = None
    elif not cfg.is_enabled:
        cfg.provider = "ollama"
    if getattr(args, "model", None):
        cfg.model = args.model
    if getattr(args, "base_url", None):
        cfg.base_url = args.base_url
    if getattr(args, "api_key", None):
        cfg.api_key = args.api_key
    if getattr(args, "mask_pii", False):
        cfg.mask_pii = True
    elif getattr(args, "no_mask_pii", False):
        cfg.mask_pii = False
    return LLMClient(cfg, adapter=adapter)


def handle_ai(args) -> int:
    """Handle `idr ai test|models|ask|generate-config|review|profile-preview|compare|purge-reviews|eval`."""
    from idr_core.ai_assistant import ask_identity_graph, test_llm_connection
    from idr_core.llm import list_ollama_models

    if args.ai_cmd == "models":
        models = list_ollama_models(getattr(args, "base_url", None))
        if not models:
            print("No local Ollama models found (is `ollama serve` running on localhost:11434?).")
            return 1
        print(f"Local Ollama Models ({len(models)}):")
        for m in models:
            print(f"  - {m}")
        return 0

    if args.ai_cmd in ("review", "compare", "purge-reviews", "profile-preview"):
        from idr_core.ai_review import AIReviewService
        from idr_core.config import load_config

        adapter = _cli_get_adapter(args)
        try:
            service = AIReviewService(adapter)
            if args.ai_cmd == "profile-preview":
                from idr_core.ai_config import draft_hash
                from idr_core.profile_preview import ProfilePreviewOptions, preview_profiles

                cfg = load_config(args.config)
                options = ProfilePreviewOptions(
                    mode=args.preview_mode,
                    attributes=[v.strip() for v in args.attributes.split(",") if v.strip()],
                    grouped_outputs=[v.strip() for v in args.grouped_outputs.split(",") if v.strip()],
                    max_clusters=args.max_clusters,
                    max_members=args.max_members,
                    timeout_seconds=args.timeout_seconds,
                    max_bytes_billed=args.max_bytes_billed,
                    allow_unknown_scan_cost=args.allow_source_scan,
                    allow_full_population=args.allow_full_population,
                )
                result = preview_profiles(service, cfg, args.run_id, draft_hash(cfg), args.lens, options)
                print(json.dumps(result, indent=2, default=str))
                return 0 if result["status"] in ("complete", "validated") else 1
            if args.ai_cmd == "purge-reviews":
                print(json.dumps({"purged": service.purge(all_owned=True, limit=100)}))
            elif args.ai_cmd == "review":
                print(json.dumps(service.get(args.run_id), indent=2))
            else:
                cfg = load_config(args.config)
                patch = service._patch(cfg, args.action, args.target, json.loads(args.value))
                print(json.dumps(service.compare(args.run_id, cfg, patch, args.lens), indent=2))
            return 0
        except ValueError as exc:
            print(str(exc), file=sys.stderr)
            return 1
        finally:
            adapter.close()

    if args.ai_cmd == "eval":
        from idr_core.prompt_eval import run_cli_ai_eval

        return run_cli_ai_eval(args, _cli_get_adapter, _cli_build_llm_client)

    if args.ai_cmd == "test":
        client = _cli_build_llm_client(args)
        res = test_llm_connection(client)
        print(
            f"✓ Connected to {res['provider']} ({res['model']}) in {res['latency_ms']}ms "
            f"[local={res['is_local']}, pii_masking={res['mask_pii']}]"
        )
        return 0

    if args.ai_cmd == "ask":
        adapter = _cli_get_adapter(args)
        try:
            client = _cli_build_llm_client(args, adapter=adapter)
            res = ask_identity_graph(adapter, args.question, client=client)
            print(f"[{res['provider']}:{res['model']} | pii_masked={res['pii_masked']}]\n")
            print(res["answer"])
            return 0
        finally:
            adapter.close()

    if args.ai_cmd == "generate-config":
        from idr_core.ai_config import AIConfigContext
        from idr_core.bootstrap import AutoBootstrapper
        from idr_core.config import load_config
        from idr_core.rule_generator import AIRuleGenerator, render_config_yaml_with_reasoning

        adapter = _cli_get_adapter(args)
        try:
            client = _cli_build_llm_client(args, adapter=adapter)
            current = load_config(args.current_config) if args.current_config else {}
            tables_arg = getattr(args, "tables", None)
            if args.rules_only and current:
                tables = [source["table"] for source in current.get("sources", [])]
            elif tables_arg:
                tables = [t.strip() for t in tables_arg.split(",") if t.strip()]
            else:
                tables = AutoBootstrapper(adapter)._discover_tables(getattr(args, "schema", None))

            if not tables:
                print("❌ No candidate tables found. Pass --tables schema.table1,schema.table2 explicitly.")
                return 1

            print("=" * 72)
            print("⚡ SQL Identity Resolution — AI Rule & Config Generator (Zero-PII · Beta)")
            print("=" * 72)
            print(f"Tables ({len(tables)}): {', '.join(tables)}")
            print(f"Model:  {client.config.provider}:{client.config.resolved_model(dialect=adapter.dialect)}")

            ctx = AIConfigContext.model_validate(current.get("ai_assistance") or {})
            ctx.grain = args.grain or ctx.grain
            ctx.event_policy = args.event_policy or ctx.event_policy
            ctx.system_of_record = args.system_of_record or ctx.system_of_record
            ctx.fuzzy = args.allow_fuzzy if args.allow_fuzzy is not None else ctx.fuzzy
            if args.allow_match is not None:
                ctx.allowed_matching_identifiers = [
                    k.strip() for k in args.allow_match.split(",") if k.strip()
                ]
            if args.rules_only and not current:
                print("--rules-only requires --current-config", file=sys.stderr)
                return 1

            def _cli_progress(evt: dict) -> None:
                print(
                    f"  [{evt.get('step', '?')}/{evt.get('total_steps', 5)}] {evt.get('message', '')}",
                    flush=True,
                )

            plan = AIRuleGenerator(adapter, client=client).generate(
                tables=tables,
                goal=getattr(args, "goal", ""),
                context=ctx,
                current_config=current,
                mode="rules" if args.rules_only else "config",
                sample_size=getattr(args, "sample_size", 2000),
                verify_sql=not getattr(args, "no_verify_sql", False),
                on_progress=_cli_progress,
            )

            yaml_text = render_config_yaml_with_reasoning(plan)
            out_path = getattr(args, "output", "idr_config.yaml")
            if plan.validation_report.valid:
                with open(out_path, "w", encoding="utf-8") as f:
                    f.write(yaml_text)

            reasoning_out = getattr(args, "reasoning_out", None)
            if reasoning_out:
                with open(reasoning_out, "w", encoding="utf-8") as f:
                    json.dump(plan.model_dump(), f, indent=2, default=str)

            cfg = plan.suggested_config or {}
            print(
                f"\n✓ Mode: {plan.generation_mode} | Validated: {plan.validation_report.valid} | "
                f"SQL Verified: {plan.validation_report.sql_verified}"
            )
            print(
                f"✓ Sources: {len(cfg.get('sources') or [])} | Rules: {len(cfg.get('rules') or [])} | "
                f"Survivorship: {len(cfg.get('survivorship') or [])} | Lenses: {len(cfg.get('lenses') or [])}"
            )

            overlaps = (plan.profile_summary or {}).get("cross_table_overlaps") or []
            if overlaps:
                print("\nCross-Table Key Overlaps Detected:")
                for ov in overlaps[:8]:
                    print(
                        f"  • {ov['table_a']}.{ov['column_a']} ↔ {ov['table_b']}.{ov['column_b']} "
                        f"[{ov['identifier_type']}]: {ov['overlap_a_in_b']:.0%} / {ov['overlap_b_in_a']:.0%}"
                    )

            if plan.explanations.rules:
                print("\nProposed Rules & Reasoning:")
                for item in plan.explanations.rules:
                    flag = " ⚠ NEEDS REVIEW" if item.needs_review else ""
                    print(f"  • {item.target} ({item.confidence}{flag}): {item.summary}")
                    for r in item.risks:
                        print(f"      Risk: {r}")

            if plan.validation_report.warnings:
                print("\nWarnings:")
                for w in plan.validation_report.warnings:
                    print(f"  ! {w}")

            if not plan.validation_report.valid:
                print("Invalid proposal; no usable config file written.", file=sys.stderr)
                for error in plan.validation_report.errors:
                    print(error, file=sys.stderr)
                return 1
            print(f"\n📁 Config written to: {out_path}")
            if reasoning_out:
                print(f"📄 Reasoning report written to: {reasoning_out}")
            print(f"💡 Next step: Review {out_path}, then run `idr config apply --config {out_path}`.")
            return 0
        finally:
            adapter.close()

    return 0


def handle_explain(args) -> int:
    """Handle `idr explain <resolved_id>`."""
    from idr_core.ai_assistant import explain_cluster_with_ai

    adapter = _cli_get_adapter(args)
    try:
        client = _cli_build_llm_client(args, adapter=adapter)
        inspect_mode = bool(getattr(args, "inspect_prompt", False))
        res = explain_cluster_with_ai(
            adapter,
            args.resolved_id,
            client=client,
            custom_prompt=getattr(args, "prompt", None),
            inspect_prompt=inspect_mode,
        )
        if inspect_mode:
            print(json.dumps(res, default=str, indent=2))
            return 0
        print(
            f"Cluster {res['resolved_id']} ({res['provider']}:{res['model']} | "
            f"pii_masked={res['pii_masked']})"
        )
        print("-" * 60)
        print(res["explanation"])
        return 0
    finally:
        adapter.close()


def handle_triage(args) -> int:
    """Handle `idr triage`."""
    from idr_core.ai_assistant import triage_with_ai

    adapter = _cli_get_adapter(args)
    try:
        client = _cli_build_llm_client(args, adapter=adapter)
        inspect_mode = bool(getattr(args, "inspect_prompt", False))
        res = triage_with_ai(
            adapter,
            client=client,
            max_confidence=getattr(args, "max_confidence", 0.75),
            limit=getattr(args, "limit", 8),
            escalate_provider=getattr(args, "escalate_provider", None),
            escalate_model=getattr(args, "escalate_model", None),
            escalation_threshold=getattr(args, "escalation_threshold", 0.80),
            min_subject_fanout=getattr(args, "min_subject_fanout", 4),
            inspect_prompt=inspect_mode,
        )
        if inspect_mode or getattr(args, "json_output", False):
            print(json.dumps(res, default=str, indent=2))
            return 0

        tier2_info = (
            f" -> Tier-2 {res.get('escalate_provider')}:{res.get('escalate_model')}"
            if res.get("escalate_model")
            else ""
        )
        print(
            f"3-Tier AI Triage ({res.get('provider', 'n/a')}:{res.get('model', 'n/a')}"
            f"{tier2_info} | pii_masked={res['pii_masked']})"
        )
        funnel = res.get("cascade_summary") or {}
        if funnel:
            print(
                f"  Tier 0 (SQL, $0) : {funnel.get('total_multi_entity_clusters', 0):,} multi-entity clusters -> "
                f"{funnel.get('tier0_auto_passed', 0):,} auto-passed ({funnel.get('sql_filter_savings_pct', 0)}%) | "
                f"{funnel.get('tier0_flagged', 0):,} flagged"
            )
            print(
                f"  Tier 1 (LLM)     : {funnel.get('tier1_reviewed', 0):,} judged | "
                f"Tier 2 escalated: {funnel.get('tier2_escalated', 0):,}"
            )
        print("-" * 72)
        proposals = res.get("proposals", [])
        if not proposals:
            print(res.get("message", "No proposals."))
            return 0
        for p in proposals:
            tier = str(p.get("judge_tier") or "tier1").upper()
            jconf = p.get("judge_confidence")
            conf_str = f" conf={jconf:.2f}" if isinstance(jconf, (int, float)) else ""
            fanout = p.get("subject_fanout")
            fanout_str = f" fanout={fanout}" if fanout is not None else ""
            print(
                f"- {p.get('resolved_id')}: [{p.get('action')}] ({tier}{conf_str}{fanout_str}) {p.get('reason')}"
            )
        return 0
    finally:
        adapter.close()
