"""Reproducible FEBRL3 & FEBRL4 benchmarks: Deterministic SQL vs. Splink vs. Hybrid + Golden Layer v2 + idr_context.

Runs identically with:
- Full stack (`uv run --with splink --with recordlinkage ...`): official FEBRL3/4 + Splink 4/5 EM
- Zero extra dependencies (offline/CI): deterministic FEBRL-schema datasets + DuckDB SQL Fellegi-Sunter
"""

from __future__ import annotations

import argparse
import inspect
import json
import platform
import statistics
import sys
import time
from collections import Counter
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import duckdb

EXAMPLE_DIR = Path(__file__).resolve().parent
REPO_ROOT = Path(__file__).resolve().parents[3]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
if str(EXAMPLE_DIR) not in sys.path:
    sys.path.insert(0, str(EXAMPLE_DIR))

from datasets import (  # noqa: E402, F401
    _build_synthetic_febrl3,
    _build_synthetic_febrl4,
    _clean_str,
    _corrupt_digits,
    _corrupt_string,
    _extract_truth_id,
    _load_csv_rows,
    _resolve_febrl4_pair,
    download_febrl3_csv,
    download_febrl4_csvs,
    load_febrl3_dataset,
    load_febrl4_dataset,
)
from idr_context import (  # noqa: E402
    KnowledgeStore,
    bootstrap_policy_from_warehouse,
    query_golden_metrics,
    verify_policy,
)
from idr_core.adapters.duckdb import DuckDBAdapter  # noqa: E402
from idr_core.config import apply_config_to_warehouse, load_config  # noqa: E402
from idr_core.evaluator import IDREvaluator  # noqa: E402
from idr_core.runner import IDRRunner, RunConfig  # noqa: E402
from idr_core.schema_manager import SchemaManager  # noqa: E402

DEFAULT_CONFIG_FEBRL4 = EXAMPLE_DIR / "config.yaml"
DEFAULT_CONFIG_FEBRL3 = EXAMPLE_DIR / "config_febrl3.yaml"
DEFAULT_KB_DIR = EXAMPLE_DIR / "kb"
DEFAULT_SWEEP_THRESHOLDS = [0.70, 0.80, 0.85, 0.90, 0.95]

_COLS_DDL = """
    rec_id VARCHAR,
    given_name VARCHAR,
    surname VARCHAR,
    address_1 VARCHAR,
    suburb VARCHAR,
    postcode VARCHAR,
    state VARCHAR,
    date_of_birth VARCHAR,
    soc_sec_id VARCHAR,
    customer_segment VARCHAR,
    marketing_opt_in BOOLEAN,
    updated_at TIMESTAMP
"""


def _row_tuples(items: List[Dict[str, Any]]) -> List[tuple]:
    return [
        (
            r["rec_id"], r["given_name"], r["surname"], r["address_1"],
            r["suburb"], r["postcode"], r["state"], r["date_of_birth"],
            r["soc_sec_id"], r["customer_segment"], r["marketing_opt_in"],
            r["updated_at"],
        )
        for r in items
    ]


def _seed_febrl4_tables(
    conn: duckdb.DuckDBPyConnection,
    rows_a: List[Dict[str, Any]],
    rows_b: List[Dict[str, Any]],
    truth: List[Tuple[str, str]],
) -> None:
    conn.execute("CREATE SCHEMA IF NOT EXISTS raw")
    conn.execute("CREATE SCHEMA IF NOT EXISTS ml_out")
    conn.execute(f"CREATE OR REPLACE TABLE raw.febrl4_a ({_COLS_DDL})")
    conn.execute(f"CREATE OR REPLACE TABLE raw.febrl4_b ({_COLS_DDL})")
    conn.execute("CREATE OR REPLACE TABLE raw.febrl_truth (entity_key VARCHAR, truth_id VARCHAR)")
    conn.executemany("INSERT INTO raw.febrl4_a VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", _row_tuples(rows_a))
    conn.executemany("INSERT INTO raw.febrl4_b VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", _row_tuples(rows_b))
    conn.executemany("INSERT INTO raw.febrl_truth VALUES (?, ?)", truth)


def _seed_febrl3_tables(
    conn: duckdb.DuckDBPyConnection,
    rows: List[Dict[str, Any]],
    truth: List[Tuple[str, str]],
) -> None:
    conn.execute("CREATE SCHEMA IF NOT EXISTS raw")
    conn.execute("CREATE SCHEMA IF NOT EXISTS ml_out")
    conn.execute(f"CREATE OR REPLACE TABLE raw.febrl3 ({_COLS_DDL})")
    conn.execute("CREATE OR REPLACE TABLE raw.febrl_truth (entity_key VARCHAR, truth_id VARCHAR)")
    conn.executemany("INSERT INTO raw.febrl3 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", _row_tuples(rows))
    conn.executemany("INSERT INTO raw.febrl_truth VALUES (?, ?)", truth)


def _evaluate_cluster_map(
    entity_to_cluster: Dict[str, str],
    truth_map: Dict[str, str],
) -> Dict[str, Any]:
    """Exact O(N) pairwise contingency metrics matching IDREvaluator.evaluate_ground_truth()."""
    pred_counts: Counter[str] = Counter()
    true_counts: Counter[str] = Counter()
    joint_counts: Counter[Tuple[str, str]] = Counter()
    for ek, tid in truth_map.items():
        cid = entity_to_cluster.get(ek, f"__singleton__{ek}")
        pred_counts[cid] += 1
        true_counts[tid] += 1
        joint_counts[(cid, tid)] += 1

    tp = sum(c * (c - 1) // 2 for c in joint_counts.values())
    pred_pairs = sum(c * (c - 1) // 2 for c in pred_counts.values())
    true_pairs = sum(c * (c - 1) // 2 for c in true_counts.values())
    fp = pred_pairs - tp
    fn = true_pairs - tp

    precision = tp / (tp + fp) if (tp + fp) > 0 else 1.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 1.0
    f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) > 0 else 0.0
    return {
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "f1": round(f1, 4),
        "tp_pairs": int(tp),
        "fp_pairs": int(fp),
        "fn_pairs": int(fn),
        "predicted_clusters": len(pred_counts),
        "true_clusters": len(true_counts),
        "max_predicted_cluster_size": max(pred_counts.values()) if pred_counts else 0,
        "max_true_cluster_size": max(true_counts.values()) if true_counts else 0,
    }


def generate_candidate_pairs(
    conn: duckdb.DuckDBPyConnection,
    *,
    link_mode: str = "link_only",
    matcher: str = "auto",
    demographic_only: bool = False,
    min_score: float = 0.85,
    truth_map: Optional[Dict[str, str]] = None,
) -> Tuple[str, Optional[str], int, float, Optional[Dict[str, Any]]]:
    """Generate `ml_out.splink_candidate_pairs` via Splink 4/5 or DuckDB Fellegi-Sunter SQL.

    Returns `(matcher_backend, splink_version, pair_count, runtime_seconds, splink_native_metrics)`.
    """
    t0 = time.perf_counter()
    use_splink = matcher in ("auto", "splink")
    if use_splink:
        try:
            import splink  # type: ignore[import-not-found]
            import splink.comparison_library as cl  # type: ignore[import-not-found]
            from splink import DuckDBAPI, Linker, SettingsCreator, block_on  # type: ignore[import-not-found]

            cols = [
                "unique_id", "given_name", "surname", "address_1",
                "suburb", "postcode", "state", "date_of_birth", "soc_sec_id",
            ]
            comparisons = [
                cl.JaroWinklerAtThresholds("given_name", [0.9, 0.8]),
                cl.JaroWinklerAtThresholds("surname", [0.9, 0.8]),
                cl.ExactMatch("date_of_birth").configure(term_frequency_adjustments=False),
                cl.ExactMatch("postcode"),
                cl.JaroWinklerAtThresholds("address_1", [0.9, 0.8]),
            ]
            if not demographic_only:
                comparisons.append(cl.ExactMatch("soc_sec_id"))

            settings = SettingsCreator(
                link_type=link_mode,
                comparisons=comparisons,
                blocking_rules_to_generate_predictions=[
                    block_on("surname", "state"),
                    block_on("date_of_birth"),
                    block_on("postcode"),
                ],
            )
            db_api = DuckDBAPI()
            has_db_api_kw = "db_api" in inspect.signature(Linker.__init__).parameters
            if link_mode == "link_only":
                df_a = conn.execute("SELECT * FROM raw.febrl4_a").df().rename(columns={"rec_id": "unique_id"})[cols].replace("", None).copy()
                df_b = conn.execute("SELECT * FROM raw.febrl4_b").df().rename(columns={"rec_id": "unique_id"})[cols].replace("", None).copy()
                if has_db_api_kw:
                    linker = Linker([df_a, df_b], settings, db_api=db_api, input_table_aliases=["febrl_a", "febrl_b"])
                else:
                    sdf_a = db_api.register(df_a, dataset_display_name="febrl_a", table_name="febrl_a")
                    sdf_b = db_api.register(df_b, dataset_display_name="febrl_b", table_name="febrl_b")
                    linker = Linker([sdf_a, sdf_b], settings)
            else:
                df_all = conn.execute("SELECT * FROM raw.febrl3").df().rename(columns={"rec_id": "unique_id"})[cols].replace("", None).copy()
                if has_db_api_kw:
                    linker = Linker(df_all, settings, db_api=db_api, input_table_aliases=["febrl3"])
                else:
                    sdf_all = db_api.register(df_all, dataset_display_name="febrl3", table_name="febrl3")
                    linker = Linker(sdf_all, settings)

            linker.training.estimate_probability_two_random_records_match(
                [block_on("given_name", "surname")], recall=0.7
            )
            linker.training.estimate_u_using_random_sampling(max_pairs=1_000_000)
            linker.training.estimate_parameters_using_expectation_maximisation(block_on("surname"))
            linker.training.estimate_parameters_using_expectation_maximisation(block_on("date_of_birth"))

            df_predict = linker.inference.predict(threshold_match_probability=0.50)
            preds = df_predict.as_pandas_dataframe()
            if "source_dataset_l" not in preds.columns:
                preds["source_dataset_l"] = "febrl_a" if link_mode == "link_only" else "febrl3"
            if "source_dataset_r" not in preds.columns:
                preds["source_dataset_r"] = "febrl_b" if link_mode == "link_only" else "febrl3"
            preds["match_key"] = "splink_em"
            conn.register(
                "_splink_preds",
                preds[["unique_id_l", "unique_id_r", "source_dataset_l", "source_dataset_r", "match_probability", "match_key"]],
            )
            conn.execute("CREATE OR REPLACE TABLE ml_out.splink_candidate_pairs AS SELECT * FROM _splink_preds")
            conn.unregister("_splink_preds")
            pair_count = int(conn.execute("SELECT COUNT(*) FROM ml_out.splink_candidate_pairs").fetchone()[0])

            native_metrics: Optional[Dict[str, Any]] = None
            if truth_map is not None:
                clusters_df = linker.clustering.cluster_pairwise_predictions_at_threshold(
                    df_predict, threshold_match_probability=float(min_score)
                ).as_pandas_dataframe()
                has_src_col = "source_dataset" in clusters_df.columns
                cluster_map: Dict[str, str] = {}
                for row in clusters_df.itertuples(index=False):
                    src = getattr(row, "source_dataset") if (link_mode == "link_only" and has_src_col) else "febrl3"
                    ek = f"{src}:{getattr(row, 'unique_id')}"
                    cluster_map[ek] = str(getattr(row, "cluster_id"))
                native_metrics = _evaluate_cluster_map(cluster_map, truth_map)

            splink_ver = getattr(splink, "__version__", None)
            major = str(splink_ver).split(".", 1)[0] if splink_ver else "4"
            return f"splink_{major}_em", splink_ver, pair_count, round(time.perf_counter() - t0, 3), native_metrics
        except Exception:
            if matcher == "splink":
                raise

    # Transparent DuckDB SQL Fellegi-Sunter log-odds scorer (same blocking & comparison signals)
    if link_mode == "link_only":
        from_clause = "FROM raw.febrl4_a a JOIN raw.febrl4_b b"
        src_l, src_r = "'febrl_a'", "'febrl_b'"
        id_guard = ""
    else:
        from_clause = "FROM raw.febrl3 a JOIN raw.febrl3 b"
        src_l, src_r = "'febrl3'", "'febrl3'"
        id_guard = "a.rec_id < b.rec_id AND "

    gov_id_expr = (
        "0 AS eq_gov_id"
        if demographic_only
        else "CASE WHEN a.soc_sec_id = b.soc_sec_id AND LENGTH(COALESCE(a.soc_sec_id, '')) > 0 THEN 1 ELSE 0 END AS eq_gov_id"
    )
    conn.execute(
        f"""
        CREATE OR REPLACE TABLE ml_out.splink_candidate_pairs AS
        WITH candidates AS (
            SELECT DISTINCT
                a.rec_id AS unique_id_l,
                b.rec_id AS unique_id_r,
                {src_l} AS source_dataset_l,
                {src_r} AS source_dataset_r,
                jaro_winkler_similarity(COALESCE(a.given_name, ''), COALESCE(b.given_name, '')) AS jw_given,
                jaro_winkler_similarity(COALESCE(a.surname, ''), COALESCE(b.surname, '')) AS jw_surname,
                jaro_winkler_similarity(COALESCE(a.address_1, ''), COALESCE(b.address_1, '')) AS jw_addr,
                jaro_winkler_similarity(COALESCE(a.suburb, ''), COALESCE(b.suburb, '')) AS jw_suburb,
                CASE WHEN a.date_of_birth = b.date_of_birth AND LENGTH(COALESCE(a.date_of_birth, '')) > 0 THEN 1 ELSE 0 END AS eq_dob,
                CASE WHEN a.postcode = b.postcode AND LENGTH(COALESCE(a.postcode, '')) > 0 THEN 1 ELSE 0 END AS eq_zip,
                {gov_id_expr}
            {from_clause}
              ON {id_guard}(
                  (a.date_of_birth = b.date_of_birth AND LENGTH(COALESCE(a.date_of_birth, '')) > 0)
                  OR (a.postcode = b.postcode AND LENGTH(COALESCE(a.postcode, '')) > 0)
                  OR (a.surname = b.surname AND a.state = b.state AND LENGTH(COALESCE(a.surname, '')) > 0)
              )
        ),
        scored AS (
            SELECT
                unique_id_l,
                unique_id_r,
                source_dataset_l,
                source_dataset_r,
                (
                    -7.5
                    + CASE WHEN eq_gov_id = 1 THEN 9.0 ELSE 0.0 END
                    + CASE WHEN eq_dob = 1 THEN 3.6 ELSE -0.8 END
                    + CASE WHEN eq_zip = 1 THEN 2.4 ELSE -0.4 END
                    + CASE WHEN jw_given >= 0.92 THEN 2.5 WHEN jw_given >= 0.80 THEN 1.4 ELSE -1.2 END
                    + CASE WHEN jw_surname >= 0.92 THEN 2.6 WHEN jw_surname >= 0.80 THEN 1.4 ELSE -1.2 END
                    + CASE WHEN jw_addr >= 0.85 THEN 1.8 ELSE -0.4 END
                    + CASE WHEN jw_suburb >= 0.85 THEN 1.2 ELSE -0.2 END
                ) AS logit_score,
                CASE
                    WHEN eq_gov_id = 1 THEN 'fs_id+fields'
                    WHEN eq_dob = 1 AND jw_surname >= 0.80 THEN 'fs_dob_fuzzy_name'
                    ELSE 'fs_multi_field'
                END AS match_key
            FROM candidates
        )
        SELECT
            unique_id_l,
            unique_id_r,
            source_dataset_l,
            source_dataset_r,
            ROUND(1.0 / (1.0 + EXP(-logit_score)), 6) AS match_probability,
            match_key
        FROM scored
        WHERE 1.0 / (1.0 + EXP(-logit_score)) >= 0.50
        """
    )
    pair_count = int(conn.execute("SELECT COUNT(*) FROM ml_out.splink_candidate_pairs").fetchone()[0])
    return "duckdb_fellegi_sunter_fallback", None, pair_count, round(time.perf_counter() - t0, 3), None


def _analyze_errors(conn: duckdb.DuckDBPyConnection, min_score: float) -> Dict[str, Any]:
    """Compute exact, zero-PII FP/FN root-cause breakdown and cluster-size stats on current hybrid output."""
    cluster_rows = conn.execute(
        """
        SELECT m.resolved_id, t.truth_id
        FROM idr_out.identity_resolved_membership_current m
        JOIN raw.febrl_truth t ON m.entity_key = t.entity_key
        """
    ).fetchall()
    pred_sizes: Counter[str] = Counter()
    true_sizes: Counter[str] = Counter()
    pred_truths: Dict[str, set] = {}
    true_preds: Dict[str, set] = {}
    for cid, tid in cluster_rows:
        pred_sizes[cid] += 1
        true_sizes[tid] += 1
        pred_truths.setdefault(cid, set()).add(tid)
        true_preds.setdefault(tid, set()).add(cid)

    overmerged_clusters_total = sum(1 for tids in pred_truths.values() if len(tids) > 1)
    split_entities_total = sum(1 for cids in true_preds.values() if len(cids) > 1)

    # Exact edge lookup (canonical unordered key pair)
    edge_rows = conn.execute(
        "SELECT left_entity_key, right_entity_key, identifier_type FROM idr_out.identity_edges_current"
    ).fetchall()
    edge_types: Dict[Tuple[str, str], set] = {}
    for lk, rk, itype in edge_rows:
        pair = (lk, rk) if lk <= rk else (rk, lk)
        edge_types.setdefault(pair, set()).add(itype)

    # Candidate score lookup
    cand_rows = conn.execute(
        """
        SELECT source_dataset_l || ':' || unique_id_l, source_dataset_r || ':' || unique_id_r, match_probability
        FROM ml_out.splink_candidate_pairs
        """
    ).fetchall()
    cand_scores: Dict[Tuple[str, str], float] = {}
    for lk, rk, prob in cand_rows:
        pair = (lk, rk) if lk <= rk else (rk, lk)
        cand_scores[pair] = max(cand_scores.get(pair, 0.0), float(prob))

    fp_rows = conn.execute(
        """
        SELECT m1.entity_key, m2.entity_key
        FROM idr_out.identity_resolved_membership_current m1
        JOIN raw.febrl_truth t1 ON m1.entity_key = t1.entity_key
        JOIN idr_out.identity_resolved_membership_current m2
          ON m1.resolved_id = m2.resolved_id AND m1.entity_key < m2.entity_key
        JOIN raw.febrl_truth t2 ON m2.entity_key = t2.entity_key
        WHERE t1.truth_id != t2.truth_id
        """
    ).fetchall()
    det_exact_fp = splink_direct_fp = transitive_chain_fp = 0
    for lk, rk in fp_rows:
        etypes = edge_types.get((lk, rk), set())
        if any(t != "SPLINK_PROB" for t in etypes):
            det_exact_fp += 1
        elif "SPLINK_PROB" in etypes:
            splink_direct_fp += 1
        else:
            transitive_chain_fp += 1

    fn_rows = conn.execute(
        """
        SELECT t1.entity_key, t2.entity_key
        FROM raw.febrl_truth t1
        JOIN idr_out.identity_resolved_membership_current m1 ON t1.entity_key = m1.entity_key
        JOIN raw.febrl_truth t2
          ON t1.truth_id = t2.truth_id AND t1.entity_key < t2.entity_key
        JOIN idr_out.identity_resolved_membership_current m2 ON t2.entity_key = m2.entity_key
        WHERE m1.resolved_id != m2.resolved_id
        """
    ).fetchall()
    below_threshold_scores: List[float] = []
    degree_capped_fn = unblocked_or_below_0_50_fn = 0
    for lk, rk in fn_rows:
        score = cand_scores.get((lk, rk))
        if score is None:
            unblocked_or_below_0_50_fn += 1
        elif score < min_score:
            below_threshold_scores.append(score)
        else:
            degree_capped_fn += 1

    return {
        "fp_pairs_total": len(fp_rows),
        "fp_breakdown": {
            "deterministic_exact_fp": det_exact_fp,
            "splink_direct_fp": splink_direct_fp,
            "transitive_chain_fp": transitive_chain_fp,
        },
        "fn_pairs_total": len(fn_rows),
        "fn_breakdown": {
            "below_threshold_fn": len(below_threshold_scores),
            "below_threshold_max_score": round(max(below_threshold_scores), 4) if below_threshold_scores else None,
            "below_threshold_median_score": round(statistics.median(below_threshold_scores), 4) if below_threshold_scores else None,
            "degree_capped_fn": degree_capped_fn,
            "unblocked_or_below_0_50_fn": unblocked_or_below_0_50_fn,
        },
        "max_true_cluster_size": max(true_sizes.values()) if true_sizes else 0,
        "max_predicted_cluster_size": max(pred_sizes.values()) if pred_sizes else 0,
        "overmerged_clusters_total": overmerged_clusters_total,
        "split_entities_total": split_entities_total,
    }


def _eval_mode(runner: IDRRunner, evaluator: IDREvaluator, *, strict: bool, emit_gl2: bool) -> Dict[str, Any]:
    t0 = time.perf_counter()
    run_res = runner.run(
        RunConfig(
            run_mode="FULL",
            strict=strict,
            emit_profile_provenance=emit_gl2,
            emit_profile_quality=emit_gl2,
        )
    )
    runtime_s = round(time.perf_counter() - t0, 3)
    if run_res.status != "SUCCESS":
        raise RuntimeError(f"IDR run failed (strict={strict}): {run_res.error_message}")
    ev = evaluator.evaluate_ground_truth("raw.febrl_truth")
    return {
        "precision": round(float(ev["precision"]), 4) if ev.get("precision") is not None else None,
        "recall": round(float(ev["recall"]), 4) if ev.get("recall") is not None else None,
        "f1": round(float(ev["f1"]), 4) if ev.get("f1") is not None else None,
        "tp_pairs": int(ev.get("tp_pairs") or 0),
        "fp_pairs": int(ev.get("fp_pairs") or 0),
        "fn_pairs": int(ev.get("fn_pairs") or 0),
        "predicted_clusters": int(ev.get("predicted_clusters") or 0),
        "true_clusters": int(ev.get("true_clusters") or 0),
        "overmerged_clusters": len(ev.get("top_overmerged_clusters") or []),
        "split_entities": len(ev.get("top_split_entities") or []),
        "edges_created": int(run_res.edges_created or 0),
        "runtime_seconds": runtime_s,
    }


def _run_sweep(
    adapter: DuckDBAdapter,
    runner: IDRRunner,
    evaluator: IDREvaluator,
    *,
    thresholds: List[float],
    demographic_only: bool,
) -> List[Dict[str, Any]]:
    """Sweep `external_edges.min_score` without re-running Splink."""
    results: List[Dict[str, Any]] = []
    compact_keys = ("precision", "recall", "f1", "tp_pairs", "fp_pairs", "fn_pairs", "predicted_clusters")
    for thresh in thresholds:
        t = float(thresh)
        adapter.execute(f"UPDATE idr_meta.external_edge_source SET min_score = {t}")
        adapter.execute(f"UPDATE idr_meta.lens_definition SET min_edge_score = {t} WHERE lens_id = 'hybrid_splink'")

        adapter.execute("UPDATE idr_meta.rule SET is_active = FALSE")
        prob = _eval_mode(runner, evaluator, strict=False, emit_gl2=False)

        if demographic_only:
            adapter.execute("UPDATE idr_meta.rule SET is_active = (rule_id != 'R_SSN_EXACT')")
        else:
            adapter.execute("UPDATE idr_meta.rule SET is_active = TRUE")
        hyb = _eval_mode(runner, evaluator, strict=False, emit_gl2=False)

        results.append(
            {
                "min_score": t,
                "probabilistic_only": {k: prob[k] for k in compact_keys},
                "hybrid": {k: hyb[k] for k in compact_keys},
            }
        )
    return results


def _run_pipeline(
    conn: duckdb.DuckDBPyConnection,
    *,
    dataset_source: str,
    config_path: Path,
    link_mode: str,
    records_a: int,
    records_b: int,
    truth_map: Dict[str, str],
    matcher: str,
    min_score: float,
    demographic_only: bool,
    sweep_thresholds: Optional[List[float]],
) -> Dict[str, Any]:
    adapter = DuckDBAdapter(conn)
    try:
        matcher_backend, splink_version, candidate_pairs, matcher_runtime_s, splink_native = generate_candidate_pairs(
            conn,
            link_mode=link_mode,
            matcher=matcher,
            demographic_only=demographic_only,
            min_score=min_score,
            truth_map=truth_map,
        )

        cfg = load_config(str(config_path))
        for ext in cfg.get("external_edges") or []:
            ext["min_score"] = float(min_score)
        for lens in cfg.get("lenses") or []:
            if lens.get("id") == "hybrid_splink":
                lens["min_edge_score"] = float(min_score)
        apply_config_to_warehouse(adapter, cfg)

        runner = IDRRunner(adapter)
        evaluator = IDREvaluator(adapter)

        def _restore_det_rules() -> None:
            if demographic_only:
                adapter.execute("UPDATE idr_meta.rule SET is_active = (rule_id != 'R_SSN_EXACT')")
            else:
                adapter.execute("UPDATE idr_meta.rule SET is_active = TRUE")

        # 1. Deterministic SQL only (--strict ignores external_edges)
        _restore_det_rules()
        det_res = _eval_mode(runner, evaluator, strict=True, emit_gl2=False)

        # 2. Probabilistic edges only
        adapter.execute("UPDATE idr_meta.rule SET is_active = FALSE")
        prob_res = _eval_mode(runner, evaluator, strict=False, emit_gl2=False)
        prob_res["total_with_scoring_seconds"] = round(prob_res["runtime_seconds"] + matcher_runtime_s, 3)

        # 3. Optional threshold sweep (reuses scored pairs)
        sweep_results: Optional[List[Dict[str, Any]]] = None
        if sweep_thresholds:
            sweep_results = _run_sweep(
                adapter, runner, evaluator, thresholds=sweep_thresholds, demographic_only=demographic_only
            )
            adapter.execute(f"UPDATE idr_meta.external_edge_source SET min_score = {float(min_score)}")
            adapter.execute(f"UPDATE idr_meta.lens_definition SET min_edge_score = {float(min_score)} WHERE lens_id = 'hybrid_splink'")

        # 4. Primary Hybrid run + Golden Layer v2 + Multi-Lens + Error Anatomy
        _restore_det_rules()
        hybrid_res = _eval_mode(runner, evaluator, strict=False, emit_gl2=True)
        hybrid_res["total_with_scoring_seconds"] = round(hybrid_res["runtime_seconds"] + matcher_runtime_s, 3)
        error_anatomy = _analyze_errors(conn, min_score=float(min_score))

        # 5. idr_context smoke (KB search + policy bootstrap/verify + k-anonymized metrics)
        store = KnowledgeStore(DEFAULT_KB_DIR)
        store.ingest()
        kb_hits = store.search("outreach k-anonymity lens")
        boot = bootstrap_policy_from_warehouse(
            adapter, pack_id=f"{dataset_source}_demo", domain="general", min_k_anonymity=10
        )
        pol = boot["policy"]
        pol_report = verify_policy(adapter, pol)
        metrics_res = query_golden_metrics(
            adapter,
            policy=pol,
            dimensions=["state"],
            metrics=["entity_count", "avg_completeness", "conflict_rate"],
            order_by="entity_count",
        )

        report: Dict[str, Any] = {
            "dataset_source": dataset_source,
            "link_mode": link_mode,
            "demographic_only": demographic_only,
            "matcher_backend": matcher_backend,
            "splink_version": splink_version,
            "duckdb_version": duckdb.__version__,
            "python_version": platform.python_version(),
            "records_a": records_a,
            "records_b": records_b,
            "total_records": records_a + records_b,
            "candidate_pairs_scored": candidate_pairs,
            "matcher_runtime_seconds": matcher_runtime_s,
            "min_score": float(min_score),
            "modes": {
                "deterministic_only": det_res,
                "probabilistic_only": prob_res,
                "hybrid": hybrid_res,
            },
            "splink_native_clustering": splink_native,
            "error_anatomy": error_anatomy,
            "golden_layer_v2": {
                "golden_profiles_rows": int(adapter.query_one("SELECT COUNT(*) FROM idr_out.golden_profiles") or 0),
                "provenance_rows": int(adapter.query_one("SELECT COUNT(*) FROM idr_out.golden_profile_provenance") or 0),
                "quality_rows": int(adapter.query_one("SELECT COUNT(*) FROM idr_out.golden_profile_quality") or 0),
                "strict_lens_exists": adapter.table_exists("idr_out.golden_profiles_strict_deterministic"),
                "hybrid_lens_exists": adapter.table_exists("idr_out.golden_profiles_hybrid_splink"),
            },
            "idr_context": {
                "kb_hit_count": len(kb_hits),
                "policy_valid": bool(pol_report["valid"]),
                "allowed_columns": boot["allowed_columns"],
                "pii_protected_columns": boot["pii_protected_columns"],
                "metrics_total_entities": int(metrics_res["total_matching_entities"]),
                "metrics_rows": len(metrics_res["rows"]),
                "k_anonymity_floor": int(metrics_res["k_anonymity_floor"]),
                "suppressed_buckets": int(metrics_res["suppressed_buckets"]),
            },
        }
        if sweep_results is not None:
            report["threshold_sweep"] = sweep_results
        return report
    finally:
        adapter.close()


def run_febrl4_benchmark(
    *,
    n_entities: int = 5000,
    seed: int = 42,
    febrl4_dir: Optional[str | Path] = None,
    download_febrl4: bool = False,
    matcher: str = "auto",
    min_score: float = 0.85,
    demographic_only: bool = False,
    sweep_thresholds: Optional[List[float]] = None,
    db_path: str = ":memory:",
) -> Dict[str, Any]:
    """Run the 3-way FEBRL4 1:1 linkage benchmark + Golden Layer v2 + idr_context verification."""
    rows_a, rows_b, truth, dataset_source = load_febrl4_dataset(
        febrl4_dir=febrl4_dir,
        n_entities=n_entities,
        seed=seed,
        download_febrl4=download_febrl4,
    )
    conn = duckdb.connect(db_path)
    SchemaManager(DuckDBAdapter(conn)).initialize(reset=True)
    _seed_febrl4_tables(conn, rows_a, rows_b, truth)
    return _run_pipeline(
        conn,
        dataset_source=dataset_source,
        config_path=DEFAULT_CONFIG_FEBRL4,
        link_mode="link_only",
        records_a=len(rows_a),
        records_b=len(rows_b),
        truth_map=dict(truth),
        matcher=matcher,
        min_score=min_score,
        demographic_only=demographic_only,
        sweep_thresholds=sweep_thresholds,
    )


def run_febrl3_benchmark(
    *,
    n_entities: int = 2000,
    seed: int = 42,
    febrl_dir: Optional[str | Path] = None,
    download_febrl: bool = False,
    matcher: str = "auto",
    min_score: float = 0.85,
    demographic_only: bool = False,
    sweep_thresholds: Optional[List[float]] = None,
    db_path: str = ":memory:",
) -> Dict[str, Any]:
    """Run the 3-way FEBRL3 multi-duplicate deduplication benchmark + Golden Layer v2 + idr_context."""
    rows, truth, dataset_source = load_febrl3_dataset(
        febrl_dir=febrl_dir,
        n_entities=n_entities,
        seed=seed,
        download_febrl=download_febrl,
    )
    conn = duckdb.connect(db_path)
    SchemaManager(DuckDBAdapter(conn)).initialize(reset=True)
    _seed_febrl3_tables(conn, rows, truth)
    return _run_pipeline(
        conn,
        dataset_source=dataset_source,
        config_path=DEFAULT_CONFIG_FEBRL3,
        link_mode="dedupe_only",
        records_a=len(rows),
        records_b=0,
        truth_map=dict(truth),
        matcher=matcher,
        min_score=min_score,
        demographic_only=demographic_only,
        sweep_thresholds=sweep_thresholds,
    )


def run_full_suite(
    *,
    matcher: str = "auto",
    min_score: float = 0.85,
    febrl_dir: Optional[str | Path] = None,
    download_febrl: bool = False,
    seed: int = 42,
) -> Dict[str, Any]:
    """Run the full benchmark suite: FEBRL4 & FEBRL3 (full ID and demographic-only), sweeps & parity."""
    sweep = list(DEFAULT_SWEEP_THRESHOLDS)
    return {
        "febrl4_full": run_febrl4_benchmark(
            seed=seed, febrl4_dir=febrl_dir, download_febrl4=download_febrl,
            matcher=matcher, min_score=min_score, demographic_only=False, sweep_thresholds=sweep,
        ),
        "febrl4_demographic_only": run_febrl4_benchmark(
            seed=seed, febrl4_dir=febrl_dir, download_febrl4=download_febrl,
            matcher=matcher, min_score=min_score, demographic_only=True, sweep_thresholds=sweep,
        ),
        "febrl3_full": run_febrl3_benchmark(
            seed=seed, febrl_dir=febrl_dir, download_febrl=download_febrl,
            matcher=matcher, min_score=min_score, demographic_only=False, sweep_thresholds=sweep,
        ),
        "febrl3_demographic_only": run_febrl3_benchmark(
            seed=seed, febrl_dir=febrl_dir, download_febrl=download_febrl,
            matcher=matcher, min_score=min_score, demographic_only=True, sweep_thresholds=sweep,
        ),
    }


def format_markdown_summary(report: Dict[str, Any]) -> str:
    """Render benchmark results as a concise Markdown table."""
    m = report["modes"]
    regime_label = "Demographic-only (ID excluded)" if report.get("demographic_only") else "Full IDs"
    lines = [
        f"Dataset: `{report['dataset_source']}` ({report['total_records']:,} records, {regime_label})",
        f"Matcher backend: `{report['matcher_backend']}` ({report['candidate_pairs_scored']:,} scored pairs >= 0.50 in {report['matcher_runtime_seconds']}s, `min_score={report['min_score']}`)",
        "",
        "| Mode | Precision | Recall | F1 | TP | FP | FN | Predicted Clusters | True Clusters | Engine Runtime | Total Runtime |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    labels = [
        ("deterministic_only", "Deterministic SQL (`--strict`)"),
        ("probabilistic_only", "Probabilistic (`external_edges` only)"),
        ("hybrid", "Hybrid (Deterministic + Probabilistic)"),
    ]
    for key, label in labels:
        r = m[key]
        total_rt = r.get("total_with_scoring_seconds", r["runtime_seconds"])
        lines.append(
            f"| {label} | {r['precision']:.4f} | {r['recall']:.4f} | {r['f1']:.4f} | "
            f"{r['tp_pairs']:,} | {r['fp_pairs']:,} | {r['fn_pairs']:,} | "
            f"{r['predicted_clusters']:,} | {r['true_clusters']:,} | {r['runtime_seconds']:.3f}s | {total_rt:.3f}s |"
        )
    sn = report.get("splink_native_clustering")
    if sn:
        lines.append(
            f"| Splink Native Clustering (parity check) | {sn['precision']:.4f} | {sn['recall']:.4f} | {sn['f1']:.4f} | "
            f"{sn['tp_pairs']:,} | {sn['fp_pairs']:,} | {sn['fn_pairs']:,} | "
            f"{sn['predicted_clusters']:,} | {sn['true_clusters']:,} | - | {report['matcher_runtime_seconds']:.3f}s |"
        )
    return "\n".join(lines)


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Run FEBRL3/FEBRL4 3-way hybrid identity resolution benchmarks.")
    parser.add_argument("--dataset", choices=["febrl4", "febrl3", "suite"], default="febrl4", help="Dataset or full suite")
    parser.add_argument("--n-entities", type=int, default=None, help="Entities for synthetic fallback (default: 5000 FEBRL4, 2000 FEBRL3)")
    parser.add_argument("--seed", type=int, default=42, help="Random seed")
    parser.add_argument("--febrl-dir", "--febrl4-dir", dest="febrl_dir", default=None, help="Optional folder containing official FEBRL CSVs")
    parser.add_argument("--download-febrl", "--download-febrl4", dest="download_febrl", action="store_true", help="Download official FEBRL CSVs if not cached")
    parser.add_argument("--matcher", choices=["auto", "splink", "duckdb"], default="auto", help="Pair scoring backend")
    parser.add_argument("--min-score", type=float, default=0.85, help="Minimum external edge match_probability")
    parser.add_argument("--no-ssn", "--demographic-only", dest="demographic_only", action="store_true", help="Exclude soc_sec_id / R_SSN_EXACT (demographic-only CRM regime)")
    parser.add_argument("--sweep", action="store_true", help="Run min_score threshold sweep (0.70..0.95)")
    parser.add_argument("--db", default=":memory:", help="DuckDB path (default: :memory:)")
    parser.add_argument("--json", dest="json_output", action="store_true", help="Emit JSON report")
    parser.add_argument("--markdown-out", default=None, help="Optional path to write Markdown table")
    args = parser.parse_args(argv)

    sweep = list(DEFAULT_SWEEP_THRESHOLDS) if args.sweep else None
    if args.dataset == "suite":
        report = run_full_suite(
            matcher=args.matcher,
            min_score=args.min_score,
            febrl_dir=args.febrl_dir,
            download_febrl=args.download_febrl,
            seed=args.seed,
        )
        md = "\n\n".join(f"### {name}\n\n{format_markdown_summary(sub)}" for name, sub in report.items())
    elif args.dataset == "febrl3":
        report = run_febrl3_benchmark(
            n_entities=args.n_entities if args.n_entities is not None else 2000,
            seed=args.seed,
            febrl_dir=args.febrl_dir,
            download_febrl=args.download_febrl,
            matcher=args.matcher,
            min_score=args.min_score,
            demographic_only=args.demographic_only,
            sweep_thresholds=sweep,
            db_path=args.db,
        )
        md = format_markdown_summary(report)
    else:
        report = run_febrl4_benchmark(
            n_entities=args.n_entities if args.n_entities is not None else 5000,
            seed=args.seed,
            febrl4_dir=args.febrl_dir,
            download_febrl4=args.download_febrl,
            matcher=args.matcher,
            min_score=args.min_score,
            demographic_only=args.demographic_only,
            sweep_thresholds=sweep,
            db_path=args.db,
        )
        md = format_markdown_summary(report)

    if args.markdown_out:
        Path(args.markdown_out).write_text(md + "\n", encoding="utf-8")

    if args.json_output:
        print(json.dumps(report, indent=2))
    else:
        print(md)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
