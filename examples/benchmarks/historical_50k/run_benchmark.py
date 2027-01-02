"""Reproducible Splink `historical_50k` benchmark: COMPOSITE_EXACT vs. Splink EM vs. Hybrid.

Includes:
- First-class `COMPOSITE_EXACT` rules + `confidence_weight`
- Splink 4/5 EM probabilistic `external_edges` + native clustering parity check
- Threshold (`min_score`) sweep and `max_degree` tail-cluster ablation
- Pure-SQL O(N) contingency metrics & zero-PII FP/FN error anatomy
- Golden Layer v2 + Multi-Lens + `idr_context` governance checks
- Optional 50k real-time SQLite WAL `ServingStore` sync & lookup benchmark
"""

from __future__ import annotations

import argparse
import inspect
import json
import platform
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import duckdb

EXAMPLE_DIR = Path(__file__).resolve().parent
REPO_ROOT = Path(__file__).resolve().parents[3]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
if str(EXAMPLE_DIR) not in sys.path:
    sys.path.insert(0, str(EXAMPLE_DIR))

from historical_datasets import seed_historical_50k_duckdb  # noqa: E402
from idr_context import (  # noqa: E402
    KnowledgeStore,
    bootstrap_policy_from_warehouse,
    query_golden_metrics,
    verify_policy,
)
from idr_core.adapters.duckdb import DuckDBAdapter  # noqa: E402
from idr_core.config import apply_config_to_warehouse, load_config  # noqa: E402
from idr_core.realtime import RealtimeConfig, RealtimeIdentityEngine  # noqa: E402
from idr_core.runner import IDRRunner, RunConfig  # noqa: E402
from idr_core.schema_manager import SchemaManager  # noqa: E402

DEFAULT_CONFIG = EXAMPLE_DIR / "config.yaml"
DEFAULT_KB_DIR = EXAMPLE_DIR / "kb"
DEFAULT_SWEEP_THRESHOLDS = [0.75, 0.85, 0.90, 0.95, 0.99]
DEFAULT_MAX_DEGREE_SWEEP: List[Optional[int]] = [10, 25, 50, None]
SCORE_FLOOR = 0.50


def _evaluate_sql_cluster_table(conn: duckdb.DuckDBPyConnection, cluster_sql: str) -> Dict[str, Any]:
    """Exact O(N) DuckDB SQL pairwise contingency evaluation."""
    row = conn.execute(
        f"""
        WITH mapped AS (
            SELECT
                t.entity_key,
                t.truth_id,
                COALESCE(c.cluster_id, '__singleton__' || t.entity_key) AS cid
            FROM raw.historical_50k_truth t
            LEFT JOIN ({cluster_sql}) c ON t.entity_key = c.entity_key
        ),
        pred_grp AS (SELECT cid, COUNT(*)::HUGEINT AS n FROM mapped GROUP BY cid),
        true_grp AS (SELECT truth_id, COUNT(*)::HUGEINT AS n FROM mapped GROUP BY truth_id),
        joint_grp AS (SELECT cid, truth_id, COUNT(*)::HUGEINT AS n FROM mapped GROUP BY cid, truth_id)
        SELECT
            (SELECT COALESCE(SUM(n * (n - 1) / 2), 0) FROM joint_grp),
            (SELECT COALESCE(SUM(n * (n - 1) / 2), 0) FROM pred_grp),
            (SELECT COALESCE(SUM(n * (n - 1) / 2), 0) FROM true_grp),
            (SELECT COUNT(*) FROM pred_grp),
            (SELECT COUNT(*) FROM true_grp),
            (SELECT COALESCE(MAX(n), 0) FROM pred_grp),
            (SELECT COALESCE(MAX(n), 0) FROM true_grp)
        """
    ).fetchone()
    tp, pred_pairs, true_pairs = int(row[0]), int(row[1]), int(row[2])
    fp = pred_pairs - tp
    fn = true_pairs - tp
    precision = tp / (tp + fp) if (tp + fp) > 0 else 1.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) > 0 else 0.0
    return {
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "f1": round(f1, 4),
        "tp_pairs": tp,
        "fp_pairs": fp,
        "fn_pairs": fn,
        "predicted_clusters": int(row[3]),
        "true_clusters": int(row[4]),
        "max_predicted_cluster_size": int(row[5]),
        "max_true_cluster_size": int(row[6]),
    }


def _evaluate_membership(conn: duckdb.DuckDBPyConnection) -> Dict[str, Any]:
    return _evaluate_sql_cluster_table(
        conn,
        "SELECT entity_key, resolved_id AS cluster_id FROM idr_out.identity_resolved_membership_current",
    )


def _eval_mode(
    conn: duckdb.DuckDBPyConnection,
    runner: IDRRunner,
    *,
    strict: bool,
    emit_gl2: bool = False,
    max_iters: int = 30,
) -> Dict[str, Any]:
    t0 = time.perf_counter()
    res = runner.run(
        RunConfig(
            run_mode="FULL",
            strict=strict,
            max_iters=max_iters,
            emit_profile_provenance=emit_gl2,
            emit_profile_quality=emit_gl2,
        )
    )
    elapsed = round(time.perf_counter() - t0, 3)
    if "SUCCESS" not in str(res.status):
        raise RuntimeError(f"IDR run failed: {res.status} — {res.error}")
    metrics = _evaluate_membership(conn)
    metrics["lp_iterations"] = int(res.lp_iterations or 0)
    metrics["engine_runtime_seconds"] = elapsed
    return metrics


def generate_candidate_pairs(
    conn: duckdb.DuckDBPyConnection,
    *,
    matcher: str = "auto",
    min_score: float = 0.85,
    sweep_thresholds: Optional[Sequence[float]] = None,
) -> Tuple[str, Optional[str], int, float, Optional[Dict[str, Any]], Dict[float, Dict[str, Any]]]:
    """Generate `ml_out.splink_candidate_pairs` via Splink 4/5 EM or DuckDB Fellegi-Sunter SQL."""
    t0 = time.perf_counter()
    native_by_threshold: Dict[float, Dict[str, Any]] = {}

    if matcher in ("auto", "splink"):
        try:
            import splink  # type: ignore[import-not-found]
            import splink.comparison_library as cl  # type: ignore[import-not-found]
            from splink import DuckDBAPI, Linker, SettingsCreator, block_on  # type: ignore[import-not-found]

            cols = [
                "unique_id", "first_name", "surname", "dob",
                "birth_place", "postcode_fake", "occupation",
            ]
            df = conn.execute(f"SELECT {', '.join(cols)} FROM raw.historical_50k").df()
            comparisons = [
                cl.JaroWinklerAtThresholds("first_name", [0.9, 0.7]).configure(term_frequency_adjustments=True),
                cl.JaroWinklerAtThresholds("surname", [0.9, 0.7]).configure(term_frequency_adjustments=True),
                cl.LevenshteinAtThresholds("dob", [1, 2]).configure(term_frequency_adjustments=True),
                cl.JaroWinklerAtThresholds("postcode_fake", [0.9, 0.7]),
                cl.ExactMatch("birth_place").configure(term_frequency_adjustments=True),
                cl.ExactMatch("occupation").configure(term_frequency_adjustments=True),
            ]
            settings = SettingsCreator(
                link_type="dedupe_only",
                comparisons=comparisons,
                blocking_rules_to_generate_predictions=[
                    block_on("first_name", "surname"),
                    block_on("surname", "dob"),
                    block_on("first_name", "dob"),
                    block_on("postcode_fake", "dob"),
                    block_on("first_name", "birth_place"),
                    block_on("surname", "postcode_fake"),
                ],
            )
            db_api = DuckDBAPI()
            has_db_api_kw = "db_api" in inspect.signature(Linker.__init__).parameters
            if has_db_api_kw:
                linker = Linker(df, settings, db_api=db_api, input_table_aliases=["historical_50k"])
            else:
                sdf = db_api.register(df, dataset_display_name="historical_50k", table_name="historical_50k")
                linker = Linker(sdf, settings)

            linker.training.estimate_probability_two_random_records_match(
                [block_on("first_name", "surname", "dob")], recall=0.5
            )
            linker.training.estimate_u_using_random_sampling(max_pairs=2_000_000)
            linker.training.estimate_parameters_using_expectation_maximisation(block_on("first_name", "surname"))
            linker.training.estimate_parameters_using_expectation_maximisation(block_on("dob"))

            df_predict = linker.inference.predict(threshold_match_probability=SCORE_FLOOR)
            preds = df_predict.as_pandas_dataframe()
            preds["source_dataset_l"] = "historical_50k"
            preds["source_dataset_r"] = "historical_50k"
            preds["match_key"] = "splink_em"
            conn.register(
                "_hist_splink_preds",
                preds[
                    ["unique_id_l", "unique_id_r", "source_dataset_l", "source_dataset_r", "match_probability", "match_key"]
                ],
            )
            conn.execute("CREATE OR REPLACE TABLE ml_out.splink_candidate_pairs AS SELECT * FROM _hist_splink_preds")
            conn.unregister("_hist_splink_preds")
            pair_count = int(conn.execute("SELECT COUNT(*) FROM ml_out.splink_candidate_pairs").fetchone()[0])

            # Native Splink clustering parity check at default + sweep thresholds
            check_thresholds = sorted({float(min_score), *[float(t) for t in (sweep_thresholds or [])]})
            for thr in check_thresholds:
                cdf = linker.clustering.cluster_pairwise_predictions_at_threshold(
                    df_predict, threshold_match_probability=thr
                ).as_pandas_dataframe()
                cdf = cdf[["unique_id", "cluster_id"]].copy()
                cdf["entity_key"] = "historical_50k:" + cdf["unique_id"].astype(str)
                cdf["cluster_id"] = cdf["cluster_id"].astype(str)
                conn.register("_splink_nat", cdf[["entity_key", "cluster_id"]])
                native_by_threshold[thr] = _evaluate_sql_cluster_table(
                    conn, "SELECT entity_key, cluster_id FROM _splink_nat"
                )
                conn.unregister("_splink_nat")

            splink_ver = getattr(splink, "__version__", None)
            major = str(splink_ver).split(".", 1)[0] if splink_ver else "5"
            return (
                f"splink_{major}_em",
                splink_ver,
                pair_count,
                round(time.perf_counter() - t0, 3),
                native_by_threshold.get(float(min_score)),
                native_by_threshold,
            )
        except Exception:
            if matcher == "splink":
                raise

    # Offline DuckDB SQL Fellegi-Sunter fallback (same 6 blocking rules & signals)
    conn.execute(
        f"""
        CREATE OR REPLACE TABLE ml_out.splink_candidate_pairs AS
        WITH candidates AS (
            SELECT DISTINCT
                a.unique_id AS unique_id_l,
                b.unique_id AS unique_id_r,
                'historical_50k' AS source_dataset_l,
                'historical_50k' AS source_dataset_r,
                jaro_winkler_similarity(COALESCE(a.first_name, ''), COALESCE(b.first_name, '')) AS jw_fn,
                jaro_winkler_similarity(COALESCE(a.surname, ''), COALESCE(b.surname, '')) AS jw_sn,
                jaro_winkler_similarity(COALESCE(a.postcode_fake, ''), COALESCE(b.postcode_fake, '')) AS jw_pc,
                CASE WHEN a.dob = b.dob AND a.dob IS NOT NULL THEN 1 ELSE 0 END AS eq_dob,
                CASE WHEN a.birth_place = b.birth_place AND a.birth_place IS NOT NULL THEN 1 ELSE 0 END AS eq_bp,
                CASE WHEN a.occupation = b.occupation AND a.occupation IS NOT NULL THEN 1 ELSE 0 END AS eq_occ,
                CASE WHEN a.first_name IS NULL OR b.first_name IS NULL THEN 1 ELSE 0 END AS miss_fn,
                CASE WHEN a.surname IS NULL OR b.surname IS NULL THEN 1 ELSE 0 END AS miss_sn,
                CASE WHEN a.postcode_fake IS NULL OR b.postcode_fake IS NULL THEN 1 ELSE 0 END AS miss_pc,
                CASE WHEN a.birth_place IS NULL OR b.birth_place IS NULL THEN 1 ELSE 0 END AS miss_bp,
                CASE WHEN a.occupation IS NULL OR b.occupation IS NULL THEN 1 ELSE 0 END AS miss_occ
            FROM raw.historical_50k a
            JOIN raw.historical_50k b
              ON a.unique_id < b.unique_id
             AND (
                 (a.first_name = b.first_name AND a.surname = b.surname AND a.first_name IS NOT NULL AND a.surname IS NOT NULL)
                 OR (a.surname = b.surname AND a.dob = b.dob AND a.surname IS NOT NULL AND a.dob IS NOT NULL)
                 OR (a.first_name = b.first_name AND a.dob = b.dob AND a.first_name IS NOT NULL AND a.dob IS NOT NULL)
                 OR (a.postcode_fake = b.postcode_fake AND a.dob = b.dob AND a.postcode_fake IS NOT NULL AND a.dob IS NOT NULL)
                 OR (a.first_name = b.first_name AND a.birth_place = b.birth_place AND a.first_name IS NOT NULL AND a.birth_place IS NOT NULL)
                 OR (a.surname = b.surname AND a.postcode_fake = b.postcode_fake AND a.surname IS NOT NULL AND a.postcode_fake IS NOT NULL)
             )
        ),
        scored AS (
            SELECT
                unique_id_l,
                unique_id_r,
                source_dataset_l,
                source_dataset_r,
                (
                    -7.0
                    + CASE WHEN miss_fn = 1 THEN 0.0 WHEN jw_fn >= 0.90 THEN 3.0 WHEN jw_fn >= 0.70 THEN 1.3 ELSE -1.6 END
                    + CASE WHEN miss_sn = 1 THEN 0.0 WHEN jw_sn >= 0.90 THEN 3.2 WHEN jw_sn >= 0.70 THEN 1.4 ELSE -1.6 END
                    + CASE WHEN eq_dob = 1 THEN 4.0 ELSE -1.2 END
                    + CASE WHEN miss_pc = 1 THEN 0.0 WHEN jw_pc >= 0.90 THEN 2.6 WHEN jw_pc >= 0.70 THEN 1.0 ELSE -0.8 END
                    + CASE WHEN miss_bp = 1 THEN 0.0 WHEN eq_bp = 1 THEN 2.2 ELSE -0.6 END
                    + CASE WHEN miss_occ = 1 THEN 0.0 WHEN eq_occ = 1 THEN 1.4 ELSE -0.2 END
                ) AS logit_score,
                CASE WHEN eq_dob = 1 AND jw_sn >= 0.90 THEN 'fs_dob_name' ELSE 'fs_multi_field' END AS match_key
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
        WHERE 1.0 / (1.0 + EXP(-logit_score)) >= {SCORE_FLOOR}
        """
    )
    pair_count = int(conn.execute("SELECT COUNT(*) FROM ml_out.splink_candidate_pairs").fetchone()[0])
    return "duckdb_fellegi_sunter_fallback", None, pair_count, round(time.perf_counter() - t0, 3), None, {}


def _analyze_errors_sql(conn: duckdb.DuckDBPyConnection, min_score: float) -> Dict[str, Any]:
    """Exact, pure-SQL, zero-PII FP/FN root-cause breakdown on the active hybrid output."""
    stats_row = conn.execute(
        """
        WITH m AS (
            SELECT mem.resolved_id, t.truth_id
            FROM idr_out.identity_resolved_membership_current mem
            JOIN raw.historical_50k_truth t ON mem.entity_key = t.entity_key
        ),
        pred_stats AS (SELECT resolved_id, COUNT(*)::BIGINT AS sz, COUNT(DISTINCT truth_id) AS n_truth FROM m GROUP BY resolved_id),
        true_stats AS (SELECT truth_id, COUNT(*)::BIGINT AS sz, COUNT(DISTINCT resolved_id) AS n_pred FROM m GROUP BY truth_id)
        SELECT
            (SELECT COUNT(*) FROM pred_stats WHERE n_truth > 1),
            (SELECT COUNT(*) FROM true_stats WHERE n_pred > 1),
            (SELECT COALESCE(MAX(sz), 0) FROM pred_stats),
            (SELECT COALESCE(MAX(sz), 0) FROM true_stats)
        """
    ).fetchone()

    conn.execute(
        """
        CREATE OR REPLACE TEMP TABLE _ea_edges AS
        SELECT
            LEAST(left_entity_key, right_entity_key) AS ek_l,
            GREATEST(left_entity_key, right_entity_key) AS ek_r,
            BOOL_OR(identifier_type != 'SPLINK_PROB') AS has_det,
            BOOL_OR(identifier_type = 'SPLINK_PROB') AS has_splink
        FROM idr_out.identity_edges_current
        GROUP BY 1, 2
        """
    )
    conn.execute(
        """
        CREATE OR REPLACE TEMP TABLE _ea_cands AS
        SELECT
            LEAST(source_dataset_l || ':' || unique_id_l, source_dataset_r || ':' || unique_id_r) AS ek_l,
            GREATEST(source_dataset_l || ':' || unique_id_l, source_dataset_r || ':' || unique_id_r) AS ek_r,
            MAX(match_probability) AS max_prob
        FROM ml_out.splink_candidate_pairs
        GROUP BY 1, 2
        """
    )
    fp_row = conn.execute(
        """
        WITH mapped AS (
            SELECT t.entity_key, t.truth_id, mem.resolved_id
            FROM raw.historical_50k_truth t
            JOIN idr_out.identity_resolved_membership_current mem ON t.entity_key = mem.entity_key
        ),
        fp_pairs AS (
            SELECT a.entity_key AS ek_l, b.entity_key AS ek_r
            FROM mapped a
            JOIN mapped b
              ON a.resolved_id = b.resolved_id
             AND a.entity_key < b.entity_key
             AND a.truth_id != b.truth_id
        )
        SELECT
            COUNT(*),
            COALESCE(SUM(CASE WHEN COALESCE(e.has_det, FALSE) THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN NOT COALESCE(e.has_det, FALSE) AND COALESCE(e.has_splink, FALSE) THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN NOT COALESCE(e.has_det, FALSE) AND NOT COALESCE(e.has_splink, FALSE) THEN 1 ELSE 0 END), 0)
        FROM fp_pairs p
        LEFT JOIN _ea_edges e ON p.ek_l = e.ek_l AND p.ek_r = e.ek_r
        """
    ).fetchone()
    fn_row = conn.execute(
        f"""
        WITH mapped AS (
            SELECT t.entity_key, t.truth_id, COALESCE(mem.resolved_id, '__singleton__' || t.entity_key) AS resolved_id
            FROM raw.historical_50k_truth t
            LEFT JOIN idr_out.identity_resolved_membership_current mem ON t.entity_key = mem.entity_key
        ),
        fn_pairs AS (
            SELECT a.entity_key AS ek_l, b.entity_key AS ek_r
            FROM mapped a
            JOIN mapped b
              ON a.truth_id = b.truth_id
             AND a.entity_key < b.entity_key
             AND a.resolved_id != b.resolved_id
        )
        SELECT
            COUNT(*),
            COALESCE(SUM(CASE WHEN c.max_prob IS NOT NULL AND c.max_prob < {float(min_score)} THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN c.max_prob IS NOT NULL AND c.max_prob >= {float(min_score)} THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN c.max_prob IS NULL THEN 1 ELSE 0 END), 0)
        FROM fn_pairs p
        LEFT JOIN _ea_cands c ON p.ek_l = c.ek_l AND p.ek_r = c.ek_r
        """
    ).fetchone()
    conn.execute("DROP TABLE IF EXISTS _ea_edges")
    conn.execute("DROP TABLE IF EXISTS _ea_cands")

    return {
        "fp_pairs_total": int(fp_row[0]),
        "fp_breakdown": {
            "deterministic_exact_fp": int(fp_row[1]),
            "splink_direct_fp": int(fp_row[2]),
            "transitive_chain_fp": int(fp_row[3]),
        },
        "fn_pairs_total": int(fn_row[0]),
        "fn_breakdown": {
            "below_threshold_fn": int(fn_row[1]),
            "degree_capped_fn": int(fn_row[2]),
            "unblocked_or_below_0_50_fn": int(fn_row[3]),
        },
        "overmerged_clusters": int(stats_row[0]),
        "split_entities": int(stats_row[1]),
        "max_predicted_cluster_size": int(stats_row[2]),
        "max_true_cluster_size": int(stats_row[3]),
    }


def _pct(samples: List[float], p: float) -> float:
    s = sorted(samples)
    idx = min(len(s) - 1, max(0, int(round((p / 100.0) * (len(s) - 1)))))
    return round(s[idx], 3)


def _bench_realtime_sqlite(adapter: DuckDBAdapter, n_lookups: int = 500) -> Dict[str, Any]:
    """Sync resolved entities into on-disk SQLite WAL ServingStore and benchmark lookups."""
    with tempfile.TemporaryDirectory(prefix="idr_h50k_rt_") as tmpdir:
        db_file = str(Path(tmpdir) / "serving.db")
        cfg = RealtimeConfig(
            enabled=True,
            backend="sqlite",
            sqlite_path=db_file,
            sync_batch_size=10000,
        )
        engine = RealtimeIdentityEngine(adapter=adapter, config=cfg)
        try:
            t_sync = time.perf_counter()
            sync_res = engine.sync(full=True)
            sync_ms = round((time.perf_counter() - t_sync) * 1000.0, 2)

            sample_rows = adapter.query(
                f"""
                SELECT unique_id, first_name, surname, dob, postcode_fake, birth_place
                FROM raw.historical_50k
                WHERE first_name IS NOT NULL AND surname IS NOT NULL AND dob IS NOT NULL
                LIMIT {int(n_lookups)}
                """
            )
            cold_map = {
                r["entity_key"]: r["resolved_id"]
                for r in adapter.query(
                    "SELECT entity_key, resolved_id FROM idr_out.identity_resolved_membership_current"
                )
            }
            latencies: List[float] = []
            mismatches = 0
            t0 = time.perf_counter()
            for r in sample_rows:
                ek = f"historical_50k:{r['unique_id']}"
                res = engine.resolve(
                    ek,
                    {
                        "FIRST_NAME": r["first_name"],
                        "SURNAME": r["surname"],
                        "DOB": r["dob"],
                        "POSTCODE": r["postcode_fake"],
                        "BIRTH_PLACE": r["birth_place"],
                    },
                    update_index=False,
                    include_profile=True,
                )
                latencies.append(res.latency_ms)
                if cold_map.get(ek) != res.resolved_id:
                    mismatches += 1
            total_s = time.perf_counter() - t0
            return {
                "backend": "sqlite_wal",
                "sync_batch_size": 10000,
                "sync_ms": sync_ms,
                "memberships_synced": sync_res["memberships_synced"],
                "clusters_synced": sync_res["clusters_synced"],
                "identifiers_synced": sync_res["identifiers_synced"],
                "profiles_synced": sync_res["profiles_synced"],
                "lookups": len(sample_rows),
                "throughput_rps": round(len(sample_rows) / total_s, 1) if total_s > 0 else 0.0,
                "p50_ms": _pct(latencies, 50) if latencies else 0.0,
                "p95_ms": _pct(latencies, 95) if latencies else 0.0,
                "p99_ms": _pct(latencies, 99) if latencies else 0.0,
                "parity_mismatches": mismatches,
            }
        finally:
            engine.close()


def run_historical_50k_benchmark(
    *,
    parquet_path: Optional[str] = None,
    synthetic_entities: Optional[int] = None,
    seed: int = 42,
    matcher: str = "auto",
    min_score: float = 0.85,
    max_degree: Optional[int] = 50,
    sweep_thresholds: Optional[Sequence[float]] = None,
    max_degree_values: Optional[Sequence[Optional[int]]] = None,
    bench_realtime: bool = False,
    db_path: str = ":memory:",
    config_path: Path = DEFAULT_CONFIG,
) -> Dict[str, Any]:
    """Execute the full `historical_50k` benchmark pipeline and return a zero-PII JSON report."""
    conn = duckdb.connect(db_path)
    adapter = DuckDBAdapter(conn)
    try:
        total_records, dataset_source = seed_historical_50k_duckdb(
            conn,
            parquet_path=parquet_path,
            synthetic_entities=synthetic_entities,
            seed=seed,
            require_official=(matcher == "splink" and parquet_path is None and synthetic_entities is None),
        )
        matcher_backend, splink_version, pair_count, matcher_s, splink_native, native_by_thr = (
            generate_candidate_pairs(
                conn,
                matcher=matcher,
                min_score=min_score,
                sweep_thresholds=sweep_thresholds,
            )
        )

        cfg = load_config(str(config_path))
        for ext in cfg.get("external_edges") or []:
            ext["min_score"] = float(min_score)
            ext["max_degree"] = max_degree
        for lens in cfg.get("lenses") or []:
            if lens.get("id") == "hybrid_splink":
                lens["min_edge_score"] = float(min_score)
        SchemaManager(adapter).initialize(reset=True)
        apply_config_to_warehouse(adapter, cfg)
        runner = IDRRunner(adapter)

        # 1. Deterministic SQL (COMPOSITE_EXACT only)
        adapter.execute("UPDATE idr_meta.rule SET is_active = TRUE")
        det_res = _eval_mode(conn, runner, strict=True, emit_gl2=False)

        # 2. Probabilistic only (external_edges)
        adapter.execute("UPDATE idr_meta.rule SET is_active = FALSE")
        prob_res = _eval_mode(conn, runner, strict=False, emit_gl2=False)
        prob_res["total_with_scoring_seconds"] = round(prob_res["engine_runtime_seconds"] + matcher_s, 3)

        # 3. Optional threshold sweep
        threshold_sweep: Optional[List[Dict[str, Any]]] = None
        if sweep_thresholds:
            threshold_sweep = []
            for thr in sweep_thresholds:
                adapter.execute(f"UPDATE idr_meta.external_edge_source SET min_score = {float(thr)}")
                adapter.execute("UPDATE idr_meta.rule SET is_active = FALSE")
                p_m = _eval_mode(conn, runner, strict=False, emit_gl2=False)
                adapter.execute("UPDATE idr_meta.rule SET is_active = TRUE")
                h_m = _eval_mode(conn, runner, strict=False, emit_gl2=False)
                row: Dict[str, Any] = {
                    "min_score": float(thr),
                    "probabilistic_only": p_m,
                    "hybrid": h_m,
                }
                if float(thr) in native_by_thr:
                    row["splink_native"] = native_by_thr[float(thr)]
                threshold_sweep.append(row)
            adapter.execute(f"UPDATE idr_meta.external_edge_source SET min_score = {float(min_score)}")

        # 4. Optional max_degree ablation
        max_degree_sweep: Optional[List[Dict[str, Any]]] = None
        if max_degree_values:
            max_degree_sweep = []
            adapter.execute("UPDATE idr_meta.rule SET is_active = TRUE")
            adapter.execute(f"UPDATE idr_meta.external_edge_source SET min_score = {float(min_score)}")
            for deg in max_degree_values:
                sql_deg = "NULL" if deg is None else str(int(deg))
                adapter.execute(f"UPDATE idr_meta.external_edge_source SET max_degree = {sql_deg}")
                h_m = _eval_mode(conn, runner, strict=False, emit_gl2=False)
                max_degree_sweep.append({"max_degree": deg, "hybrid": h_m})
            restore_deg = "NULL" if max_degree is None else str(int(max_degree))
            adapter.execute(f"UPDATE idr_meta.external_edge_source SET max_degree = {restore_deg}")

        # 5. Primary Hybrid run + Golden Layer v2 + Multi-Lens + pure-SQL error anatomy
        adapter.execute("UPDATE idr_meta.rule SET is_active = TRUE")
        hybrid_res = _eval_mode(conn, runner, strict=False, emit_gl2=True)
        hybrid_res["total_with_scoring_seconds"] = round(hybrid_res["engine_runtime_seconds"] + matcher_s, 3)
        error_anatomy = _analyze_errors_sql(conn, min_score=float(min_score))

        # 6. idr_context governance smoke check
        store = KnowledgeStore(DEFAULT_KB_DIR)
        store.ingest()
        kb_hits = store.search("composite occupation k-anonymity lens")
        boot = bootstrap_policy_from_warehouse(
            adapter, pack_id="historical_50k_bench", domain="general", min_k_anonymity=10
        )
        pol = boot["policy"]
        pol_report = verify_policy(adapter, pol)
        metrics_res = query_golden_metrics(
            adapter,
            policy=pol,
            dimensions=["occupation"],
            metrics=["entity_count", "avg_completeness", "conflict_rate"],
            order_by="entity_count",
        )

        # 7. Optional 50k real-time SQLite WAL benchmark
        realtime_bench = _bench_realtime_sqlite(adapter) if bench_realtime else None

        return {
            "dataset_source": dataset_source,
            "link_mode": "dedupe_only",
            "matcher_backend": matcher_backend,
            "splink_version": splink_version,
            "duckdb_version": duckdb.__version__,
            "python_version": platform.python_version(),
            "total_records": total_records,
            "candidate_pairs_scored": pair_count,
            "matcher_runtime_seconds": matcher_s,
            "min_score": float(min_score),
            "max_degree": max_degree,
            "modes": {
                "deterministic_only": det_res,
                "probabilistic_only": prob_res,
                "hybrid": hybrid_res,
            },
            "splink_native_clustering": splink_native,
            "error_anatomy": error_anatomy,
            "threshold_sweep": threshold_sweep,
            "max_degree_sweep": max_degree_sweep,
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
                "allowed_columns": sorted(boot["allowed_columns"]),
                "pii_protected_columns": sorted(boot["pii_protected_columns"]),
                "metrics_total_entities": int(metrics_res["total_matching_entities"]),
                "k_anonymity_floor": int(metrics_res["k_anonymity_floor"]),
                "occupation_buckets_returned": len(metrics_res["rows"]),
                "suppressed_buckets": int(metrics_res["suppressed_buckets"]),
            },
            "realtime_sqlite_wal": realtime_bench,
        }
    finally:
        adapter.close()


def format_markdown_summary(report: Dict[str, Any]) -> str:
    """Format a clean Markdown summary table from a benchmark report."""
    lines = [
        f"### `historical_50k` Benchmark (`{report['dataset_source']}`, `{report['matcher_backend']}`)",
        f"- **Records:** {report['total_records']:,} | **Scored pairs >= 0.50:** {report['candidate_pairs_scored']:,} "
        f"({report['matcher_runtime_seconds']}s) | **min_score:** {report['min_score']} | **max_degree:** {report['max_degree']}",
        "",
        "| Mode | Precision | Recall | F1 | TP | FP | FN | Pred Clusters | Max Cluster | LP Iters | Engine (s) |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    labels = [
        ("deterministic_only", "Deterministic SQL (`COMPOSITE_EXACT`)"),
        ("probabilistic_only", "Probabilistic (`external_edges`)"),
        ("hybrid", "Hybrid (`COMPOSITE_EXACT` + Splink)"),
    ]
    for key, label in labels:
        m = report["modes"][key]
        lines.append(
            f"| {label} | {m['precision']:.4f} | {m['recall']:.4f} | {m['f1']:.4f} | "
            f"{m['tp_pairs']:,} | {m['fp_pairs']:,} | {m['fn_pairs']:,} | "
            f"{m['predicted_clusters']:,} | {m['max_predicted_cluster_size']} | "
            f"{m['lp_iterations']} | {m['engine_runtime_seconds']:.3f} |"
        )
    nat = report.get("splink_native_clustering")
    if nat:
        lines.append(
            f"| Splink Native Clustering (parity) | {nat['precision']:.4f} | {nat['recall']:.4f} | {nat['f1']:.4f} | "
            f"{nat['tp_pairs']:,} | {nat['fp_pairs']:,} | {nat['fn_pairs']:,} | "
            f"{nat['predicted_clusters']:,} | {nat['max_predicted_cluster_size']} | — | {report['matcher_runtime_seconds']:.3f} |"
        )
    return "\n".join(lines)


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Run Splink historical_50k benchmark.")
    parser.add_argument("--parquet", help="Optional local path to historical_50k parquet")
    parser.add_argument("--synthetic-entities", type=int, help="Run offline synthetic mode with N entities")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--matcher", choices=["auto", "splink", "duckdb"], default="auto")
    parser.add_argument("--min-score", type=float, default=0.85)
    parser.add_argument("--max-degree", type=int, default=50)
    parser.add_argument("--sweep", action="store_true", help="Run min_score threshold sweep")
    parser.add_argument("--max-degree-sweep", action="store_true", help="Run max_degree ablation")
    parser.add_argument("--bench-realtime", action="store_true", help="Benchmark SQLite WAL ServingStore")
    parser.add_argument("--db", default=":memory:", help="DuckDB path (default: :memory:)")
    parser.add_argument("--json", action="store_true", help="Emit JSON report")
    args = parser.parse_args(argv)

    report = run_historical_50k_benchmark(
        parquet_path=args.parquet,
        synthetic_entities=args.synthetic_entities,
        seed=args.seed,
        matcher=args.matcher,
        min_score=args.min_score,
        max_degree=args.max_degree,
        sweep_thresholds=DEFAULT_SWEEP_THRESHOLDS if args.sweep else None,
        max_degree_values=DEFAULT_MAX_DEGREE_SWEEP if args.max_degree_sweep else None,
        bench_realtime=args.bench_realtime,
        db_path=args.db,
    )
    if args.json:
        print(json.dumps(report, indent=2))
    else:
        print(format_markdown_summary(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
