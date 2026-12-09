"""Extracted operational CLI handlers (doctor, bootstrap, evaluate, plugins)."""

from __future__ import annotations

import contextlib
import json
import sys
from typing import Callable, Optional


def _resolve_get_adapter(get_adapter_fn: Optional[Callable] = None) -> Callable:
    if get_adapter_fn is not None:
        return get_adapter_fn
    from idr_core import cli as _cli

    return _cli.get_adapter


def handle_doctor(args, get_adapter_fn: Optional[Callable] = None) -> int:
    """Execute IDR Doctor production readiness diagnostics."""
    adapter = _resolve_get_adapter(get_adapter_fn)(args)
    from idr_core.doctor import CheckStatus, IDRDoctor

    doctor = IDRDoctor(adapter)
    print("=" * 70)
    print(f"🩺  SQL Identity Resolution — Production Doctor ({doctor.platform.upper()})")
    print("=" * 70)

    report = doctor.run_diagnostics(verbose=getattr(args, "verbose", False))

    current_cat = None
    for check in report.checks:
        if check.category != current_cat:
            current_cat = check.category
            print(f"\n[{current_cat}]")

        if check.status == CheckStatus.PASS:
            icon = "✓"
        elif check.status == CheckStatus.WARN:
            icon = "!"
        elif check.status == CheckStatus.INFO:
            icon = "ℹ"
        else:
            icon = "✗"

        print(f"  {icon} {check.name:<32} {check.message}")
        if check.remediation and (
            check.status in (CheckStatus.WARN, CheckStatus.FAIL)
            or getattr(args, "verbose", False)
        ):
            for line in check.remediation.split("\n"):
                print(f"    👉 {line}")

    print("\n" + "-" * 70)
    print(
        f"Status: {report.overall_status.value} "
        f"({report.passed_count} passed, {report.warn_count} warnings, {report.fail_count} failed)"
    )
    if report.overall_status == CheckStatus.PASS:
        print(f"🎉 {report.summary}")
        return 0
    if report.overall_status == CheckStatus.WARN:
        print(f"⚠️  {report.summary}")
        return 0
    print(f"❌ {report.summary}")
    return 1


def handle_bootstrap(args, get_adapter_fn: Optional[Callable] = None) -> int:
    """Execute autonomous dataset profiling and YAML manifest generation."""
    is_json = bool(getattr(args, "json_output", False))
    try:
        adapter = _resolve_get_adapter(get_adapter_fn)(args)
    except Exception as e:
        if is_json:
            print(json.dumps({"status": "error", "error": str(e)}))
        else:
            print(f"Error creating adapter: {e}")
        return 1

    try:
        from idr_core.bootstrap import AutoBootstrapper

        schema = getattr(args, "schema", None)
        tables_arg = getattr(args, "tables", None)
        candidate_tables = [t.strip() for t in tables_arg.split(",")] if tables_arg else None
        bootstrapper = AutoBootstrapper(adapter)

        if is_json:
            with contextlib.redirect_stdout(sys.stderr):
                res = bootstrapper.bootstrap(
                    schema=schema,
                    candidate_tables=candidate_tables,
                    sample_size=getattr(args, "sample_size", 500),
                    output_path=getattr(args, "output", "idr_config.yaml"),
                    apply_to_warehouse=getattr(args, "apply", False),
                )
            print(json.dumps(res, indent=2, default=str))
            return 0 if res.get("status") == "SUCCESS" else 1

        print("=" * 70)
        print("⚡  SQL Identity Resolution — Autonomous Bootstrapper")
        print("=" * 70)

        target_display = f"schema/dataset '{schema}'" if schema else "warehouse catalog"
        print(f"Profiling {target_display} via {getattr(adapter, 'dialect', 'warehouse').upper()}...")

        res = bootstrapper.bootstrap(
            schema=schema,
            candidate_tables=candidate_tables,
            sample_size=getattr(args, "sample_size", 500),
            output_path=getattr(args, "output", "idr_config.yaml"),
            apply_to_warehouse=getattr(args, "apply", False),
        )

        if res["status"] != "SUCCESS":
            print(f"\n❌ Bootstrap halted: {res.get('message', res['status'])}")
            return 1

        print(f"\n✓ Scanned {res['tables_scanned']} candidate tables")
        print(f"✓ Configured {res['sources_configured']} source tables with detected entity identifiers")
        print(f"✓ Synthesized {res['rules_generated']} deterministic matching rules")
        print(f"✓ Generated {res['survivorship_rules']} attribute survivorship rules")
        if res.get("exclusions_discovered"):
            print(f"✓ Discovered {res['exclusions_discovered']} high-frequency poison-pill exclusions")

        print(f"\n📁 Manifest written to: {res['output_path']}")
        if res.get("applied_to_warehouse"):
            print("🚀 Successfully applied configuration directly to idr_meta.* tables!")
        elif res.get("apply_error"):
            print(f"⚠️  Failed to apply to warehouse: {res['apply_error']}")
        else:
            print("💡 Next step: Run 'idr run --dry-run' to preview cluster resolutions.")

        return 0
    finally:
        adapter.close()


def handle_evaluate(args, get_adapter_fn: Optional[Callable] = None) -> int:
    """Execute entity resolution quality evaluation or stratified audit sampling."""
    adapter = _resolve_get_adapter(get_adapter_fn)(args)
    from idr_core.evaluator import IDREvaluator

    evaluator = IDREvaluator(adapter)
    print("=" * 70)
    print(f"📊  SQL Identity Resolution — Quality Evaluation ({evaluator.dialect_name.upper()})")
    print("=" * 70)

    if getattr(args, "evaluation_config", None):
        import uuid

        from idr_core.config import sql_to_config
        from idr_core.evaluation_config import EvaluationOptions, acceptance, materialize_labels

        target = "idr_work.eval_labels_" + uuid.uuid4().hex[:12]
        try:
            with open(args.evaluation_config) as file:
                options = EvaluationOptions.model_validate(json.load(file))
            normalized = materialize_labels(adapter, sql_to_config(adapter), options, target)
            result = evaluator.evaluate_ground_truth(**normalized)
            check = acceptance(result, options)
            print(json.dumps({"evaluation": result, "acceptance": check}, default=str, indent=2))
            return 0 if check["status"] == "passed" else 1
        except Exception as exc:
            print(f"Evaluation configuration failed: {exc}")
            return 1
        finally:
            adapter.execute(f"DROP TABLE IF EXISTS {target}")
            adapter.close()

    gt_table = getattr(args, "ground_truth_table", None)
    if gt_table:
        res = evaluator.evaluate_ground_truth(
            ground_truth_table=gt_table,
            entity_key_col=getattr(args, "entity_key_col", "entity_key"),
            truth_id_col=getattr(args, "truth_id_col", "truth_id"),
        )
        if res.get("status") != "SUCCESS":
            print(f"❌ Evaluation failed: {res.get('message')}")
            return 1

        print(f"Evaluated Entities : {res['evaluated_entities']:,}")
        print(f"Predicted Clusters : {res['predicted_clusters']:,}")
        print(f"True Clusters      : {res['true_clusters']:,}")
        print("-" * 70)
        prec_s = format(res["precision"], ".4f") if res["precision"] is not None else "N/A"
        rec_s = format(res["recall"], ".4f") if res["recall"] is not None else "N/A"
        f1_s = format(res["f1"], ".4f") if res["f1"] is not None else "N/A"
        print(f"Pairwise Precision : {prec_s}  (TP={res['tp_pairs']:,}, FP={res['fp_pairs']:,})")
        print(f"Pairwise Recall    : {rec_s}  (FN={res['fn_pairs']:,})")
        print(f"Pairwise F1 Score  : {f1_s}")
        if res.get("top_overmerged_clusters"):
            print(f"\n⚠️  Top Over-Merged Clusters ({len(res['top_overmerged_clusters'])} shown):")
            for c in res["top_overmerged_clusters"][:5]:
                print(
                    f"   - {c['resolved_id']}: {c['distinct_truth_ids']} truth IDs merged across "
                    f"{c['cluster_entities']} rows"
                )
        if res.get("top_split_entities"):
            print(f"\n⚠️  Top Split Entities ({len(res['top_split_entities'])} shown):")
            for s in res["top_split_entities"][:5]:
                print(f"   - {s['truth_id']}: fractured into {s['split_into_clusters']} clusters")
        return 0

    res = evaluator.audit_quality_and_sample(
        sample_per_stratum=getattr(args, "sample_size", 20),
        persist_sample=not getattr(args, "no_persist", False),
    )
    d = res["distribution"]
    print(f"Total Clusters             : {int(d.get('total_clusters') or 0):,}")
    print(
        f"Singleton Rate             : {float(d.get('singleton_rate') or 0) * 100:.1f}% "
        f"({int(d.get('singleton_clusters') or 0):,} singletons)"
    )
    print(f"Multi-Entity Clusters      : {int(d.get('multi_entity_clusters') or 0):,}")
    print(f"  ├─ Corroborated (2+ keys): {int(d.get('corroborated_clusters') or 0):,}")
    print(f"  ├─ Single-Key Deterministic: {int(d.get('single_key_clusters') or 0):,}")
    print(f"  └─ Low-Confidence Risk     : {int(d.get('low_confidence_risk_clusters') or 0):,}")
    print(f"Avg Multi-Entity Conf      : {d.get('avg_multi_entity_confidence') or 'N/A'}")
    print(f"Edge Evidence Rows         : {int(d.get('edge_evidence_rows') or 0):,}")
    print(f"Near-Miss Singletons Found : {res['near_miss_candidates_found']:,}")
    print("-" * 70)
    print(
        f"Stratified Audit Samples   : {res['samples_extracted']} pairs extracted "
        f"({res['samples_persisted']} saved to idr_out.evaluation_sample)"
    )
    return 0


def handle_plugins_list() -> int:
    """List registered canonicalizers, survivorship strategies, and warehouse adapters."""
    from idr_core.adapters import list_adapters
    from idr_core.canonicalizers import list_canonicalizers
    from idr_core.survivorship import list_survivorship_strategies

    print("Registered IDR Plugins & Extensions")
    print("=" * 50)
    print(f"Adapters ({len(list_adapters())}):")
    for a in list_adapters():
        print(f"  - {a}")
    print(f"\nCanonicalizers ({len(list_canonicalizers())}):")
    for c in list_canonicalizers():
        print(f"  - {c}")
    print(f"\nSurvivorship Strategies ({len(list_survivorship_strategies())}):")
    for s in list_survivorship_strategies():
        print(f"  - {s}")
    return 0
