"""Reproducible Magellan Abt-Buy product catalog benchmark (`entity_kind: product`).

Proves two architectural properties beyond person linkage:
1. Domain-neutrality: resolves products (`entity_kind: product`), not just people.
2. Matcher-agnosticism: ingests unsupervised TF-IDF cosine similarity scores via
   `external_edges` alongside deterministic SKU/model-token SQL rules.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import math
import platform
import random
import re
import sys
import tempfile
import time
import urllib.request
import zipfile
from collections import Counter
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import duckdb

EXAMPLE_DIR = Path(__file__).resolve().parent
REPO_ROOT = Path(__file__).resolve().parents[3]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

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

DEFAULT_CONFIG = EXAMPLE_DIR / "config.yaml"
DEFAULT_KB_DIR = EXAMPLE_DIR / "kb"
DEFAULT_SWEEP_THRESHOLDS = [0.35, 0.40, 0.45, 0.50, 0.55, 0.60, 0.65]
ABT_BUY_ZIP_URL = "https://dbs.uni-leipzig.de/file/Abt-Buy.zip"

_TOKEN_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9\-/]*")
_MODEL_CAND_RE = re.compile(r"\b([A-Za-z]{1,6}[-/]?\d{2,6}[A-Za-z0-9\-]*|\d{2,5}[A-Za-z]{1,5}\d*)\b")
_UNIT_SUFFIX_RE = re.compile(
    r"^\d+(?:MP|P|I|IN|INCH|HZ|GB|MB|TB|KB|KBPS|MBPS|BIT|V|W|MA|MAH|FT|CM|MM|KG|LB|LBS|OZ|PK|PACK|PC|PCS|YR|YRS|HR|HRS|MIN|SEC|X|DB|BTU|CU|SQ|RPM|CFM|FPS|DPI|G|GHZ|MHZ|K)$",
    re.IGNORECASE,
)
_GENERIC_BRAND_STOP = {"the", "new", "refurbished", "black", "white", "silver", "blue", "red", "mini", "pro", "digital"}
_GENERIC_MODEL_TOKENS = {
    "MP3", "MP4", "3D", "4K", "2D", "HDTV", "LCD", "LED", "USB2", "USB3",
    "WIFI", "HDMI", "DVD", "CD", "AM", "FM", "WIN", "MAC", "PC", "TV",
    "H264", "MPEG2", "MPEG4", "1080P", "1080I", "720P", "480P", "480I",
    "XGA", "SXGA", "WXGA", "QVGA", "VGA", "IEEE1394", "RS232", "SATA2",
}


def _clean_text(val: Any) -> str:
    if val is None:
        return ""
    s = str(val).strip()
    return "" if s.lower() in {"nan", "none", "null"} else s


def _parse_price(val: Any) -> Optional[float]:
    s = _clean_text(val).replace("$", "").replace(",", "").strip()
    if not s:
        return None
    try:
        return round(float(s), 2)
    except ValueError:
        return None


def _extract_brand(name: str) -> Optional[str]:
    for tok in _TOKEN_RE.findall(name):
        if tok.isalpha() and len(tok) >= 2 and tok.lower() not in _GENERIC_BRAND_STOP:
            return tok.lower()
    return None


def _extract_model_token(name: str) -> Optional[str]:
    """Extract the most specific alphanumeric manufacturer model/SKU token from a product title."""
    candidates: List[str] = []
    for raw in _MODEL_CAND_RE.findall(name):
        cleaned = raw.upper().strip("-/")
        compact = re.sub(r"[^A-Z0-9]", "", cleaned)
        if len(compact) < 4:
            continue
        if not (any(ch.isalpha() for ch in compact) and any(ch.isdigit() for ch in compact)):
            continue
        if compact in _GENERIC_MODEL_TOKENS or _UNIT_SUFFIX_RE.match(compact):
            continue
        # Skip plain measurement formats like "16X9", "32X", "100MM"
        if re.match(r"^\d+X\d+$", compact):
            continue
        candidates.append(compact)
    if not candidates:
        return None
    # Prefer longest token with higher specificity (usually the actual manufacturer SKU)
    candidates.sort(key=lambda t: (len(t), sum(c.isdigit() for c in t)), reverse=True)
    return candidates[0]


def _price_band(price: Optional[float]) -> str:
    if price is None:
        return "unknown"
    if price < 100.0:
        return "budget"
    if price < 500.0:
        return "mid"
    return "premium"


def _normalize_row(product_id: str, name: str, description: str, price_raw: Any, updated_at: str) -> Dict[str, Any]:
    clean_name = _clean_text(name)
    clean_desc = _clean_text(description)
    price = _parse_price(price_raw)
    return {
        "product_id": str(product_id).strip(),
        "name": clean_name,
        "description": clean_desc,
        "brand": _extract_brand(clean_name),
        "model_token": _extract_model_token(clean_name),
        "price_usd": price,
        "price_band": _price_band(price),
        "category": "consumer_electronics",
        "updated_at": updated_at,
    }


def download_abt_buy_csvs(dest_dir: Path) -> Path:
    """Download and extract official Magellan Abt-Buy CSVs into `dest_dir` if not cached."""
    dest_dir.mkdir(parents=True, exist_ok=True)
    required = ("Abt.csv", "Buy.csv", "abt_buy_perfectMapping.csv")
    if all((dest_dir / f).exists() and (dest_dir / f).stat().st_size > 0 for f in required):
        return dest_dir

    req = urllib.request.Request(ABT_BUY_ZIP_URL, headers={"User-Agent": "sql-identity-oss-benchmark/1.0"})
    with urllib.request.urlopen(req, timeout=60) as resp:
        payload = resp.read()
    with zipfile.ZipFile(io.BytesIO(payload)) as zf:
        for member in zf.namelist():
            base = Path(member).name
            if base in required:
                (dest_dir / base).write_bytes(zf.read(member))
    return dest_dir


def _read_leipzig_csv(path: Path) -> List[Dict[str, str]]:
    for enc in ("utf-8-sig", "latin-1", "cp1252"):
        try:
            with path.open("r", encoding=enc, newline="") as fh:
                return list(csv.DictReader(fh))
        except UnicodeDecodeError:
            continue
    raise RuntimeError(f"Could not decode {path}")


def _build_synthetic_abt_buy(
    n_products: int = 250, seed: int = 42
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], List[Tuple[str, str]]]:
    """Deterministic Abt-Buy-schema product catalog for offline CI testing."""
    rng = random.Random(seed)
    brands = ["Sony", "Samsung", "Canon", "Nikon", "Panasonic", "Bosch", "Philips", "LG", "Toshiba", "JBL"]
    nouns = [
        "Digital Camera", "LCD HDTV", "Blu-ray Player", "Portable Speaker",
        "Dishwasher", "Noise Canceling Headphones", "Camcorder", "Home Theater Receiver",
    ]
    adjs = ["Compact", "Wireless", "Black", "Silver", "1080p", "Ultra", "Pro", "Series"]
    features = [
        "Titanium", "Brushed", "OLED", "Surround", "DualZone", "Quiet", "Precision", "Optical",
        "Cinema", "Studio", "Marine", "Ceramic", "Carbon", "Acoustic", "Thermal", "Turbo",
        "Graphite", "Emerald", "Sapphire", "Bronze", "Platinum", "Quartz", "Amber", "Cobalt",
    ]
    prefixes = ["DSC", "KDL", "SD", "DMR", "LN", "SHX", "BDP", "HDR", "TX", "EL"]

    rows_abt: List[Dict[str, Any]] = []
    rows_buy: List[Dict[str, Any]] = []
    truth: List[Tuple[str, str]] = []

    for i in range(n_products):
        brand = brands[i % len(brands)]
        noun = nouns[i % len(nouns)]
        adj = adjs[(i // len(brands)) % len(adjs)]
        feat = features[(i // (len(brands) % 7 + 1) + i) % len(features)]
        model = f"{prefixes[i % len(prefixes)]}-{100 + i * 7}{rng.choice(['A', 'B', 'S', 'X', ''])}"
        price = round(rng.uniform(49.0, 1499.0), 2)
        abt_id = f"abt_{i}"
        buy_id = f"buy_{i}"
        truth_id = f"prod_{i}"

        abt_name = f"{brand} {feat} {adj} {noun} - {model}"
        abt_desc = f"{brand} {model} {feat} {adj} {noun} with warranty and accessories"
        rows_abt.append(_normalize_row(abt_id, abt_name, abt_desc, price, "2026-01-01 00:00:00"))
        truth.append((f"abt:{abt_id}", truth_id))

        # ~45% keep brand + model code; ~55% omit or reformat title so exact SKU misses them
        if rng.random() < 0.45:
            buy_name = f"{brand} {feat} {noun} {adj} ({model})"
        else:
            buy_name = f"{feat} {adj} {noun} {brand} edition {rng.choice(['new', 'retail', 'bundle'])}"
        buy_desc = f"{noun} from {brand} {adj} feature line {model if rng.random() < 0.65 else ''}".strip()
        buy_price = round(price * rng.uniform(0.92, 1.08), 2)
        rows_buy.append(_normalize_row(buy_id, buy_name, buy_desc, buy_price, "2026-01-02 00:00:00"))
        truth.append((f"buy:{buy_id}", truth_id))

    return rows_abt, rows_buy, truth


def load_abt_buy_dataset(
    abt_buy_dir: Optional[str | Path] = None,
    n_products: int = 250,
    seed: int = 42,
    download_abt_buy: bool = False,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], List[Tuple[str, str]], str]:
    """Load official Magellan Abt-Buy CSVs or deterministic offline synthetic catalog."""
    target_dir: Optional[Path] = None
    if download_abt_buy:
        target_dir = Path(abt_buy_dir) if abt_buy_dir else Path(tempfile.gettempdir()) / "idr_abt_buy"
        download_abt_buy_csvs(target_dir)
    elif abt_buy_dir:
        target_dir = Path(abt_buy_dir)

    if target_dir is not None:
        abt_csv = target_dir / "Abt.csv"
        buy_csv = target_dir / "Buy.csv"
        map_csv = target_dir / "abt_buy_perfectMapping.csv"
        if abt_csv.exists() and buy_csv.exists() and map_csv.exists():
            rows_abt = [
                _normalize_row(r["id"], r.get("name", ""), r.get("description", ""), r.get("price"), "2026-01-01 00:00:00")
                for r in _read_leipzig_csv(abt_csv)
            ]
            rows_buy = [
                _normalize_row(r["id"], r.get("name", ""), r.get("description", ""), r.get("price"), "2026-01-02 00:00:00")
                for r in _read_leipzig_csv(buy_csv)
            ]
            # Build connected components over ground-truth mapping (handles any 1:many cases cleanly)
            parent: Dict[str, str] = {}

            def _find(x: str) -> str:
                parent.setdefault(x, x)
                while parent[x] != x:
                    parent[x] = parent[parent[x]]
                    x = parent[x]
                return x

            def _union(a: str, b: str) -> None:
                ra, rb = _find(a), _find(b)
                if ra != rb:
                    parent[rb] = ra

            for r in rows_abt:
                _find(f"abt:{r['product_id']}")
            for r in rows_buy:
                _find(f"buy:{r['product_id']}")
            for m in _read_leipzig_csv(map_csv):
                id_a = _clean_text(m.get("idAbt"))
                id_b = _clean_text(m.get("idBuy"))
                if id_a and id_b:
                    _union(f"abt:{id_a}", f"buy:{id_b}")

            truth = [(ek, f"prod_{_find(ek)}") for ek in sorted(parent)]
            return rows_abt, rows_buy, truth, "magellan_abt_buy_official"

    rows_abt, rows_buy, truth = _build_synthetic_abt_buy(n_products=n_products, seed=seed)
    return rows_abt, rows_buy, truth, "abt_buy_schema_synthetic"


def _seed_tables(
    conn: duckdb.DuckDBPyConnection,
    rows_abt: List[Dict[str, Any]],
    rows_buy: List[Dict[str, Any]],
    truth: List[Tuple[str, str]],
) -> None:
    ddl = """
        product_id VARCHAR,
        name VARCHAR,
        description VARCHAR,
        brand VARCHAR,
        model_token VARCHAR,
        price_usd DOUBLE,
        price_band VARCHAR,
        category VARCHAR,
        updated_at TIMESTAMP
    """
    conn.execute("CREATE SCHEMA IF NOT EXISTS raw")
    conn.execute("CREATE SCHEMA IF NOT EXISTS ml_out")
    conn.execute(f"CREATE OR REPLACE TABLE raw.abt_products ({ddl})")
    conn.execute(f"CREATE OR REPLACE TABLE raw.buy_products ({ddl})")
    conn.execute("CREATE OR REPLACE TABLE raw.abt_buy_truth (entity_key VARCHAR, truth_id VARCHAR)")

    def _to_tuples(items: List[Dict[str, Any]]) -> List[tuple]:
        return [
            (r["product_id"], r["name"], r["description"], r["brand"], r["model_token"], r["price_usd"], r["price_band"], r["category"], r["updated_at"])
            for r in items
        ]

    conn.executemany("INSERT INTO raw.abt_products VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", _to_tuples(rows_abt))
    conn.executemany("INSERT INTO raw.buy_products VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", _to_tuples(rows_buy))
    conn.executemany("INSERT INTO raw.abt_buy_truth VALUES (?, ?)", truth)


def _python_tfidf_pairs(
    rows_abt: List[Dict[str, Any]],
    rows_buy: List[Dict[str, Any]],
    score_floor: float = 0.30,
) -> List[Tuple[str, str, str, str, float, str]]:
    """Zero-dependency name-only word TF-IDF cosine fallback with top-1-per-side filtering."""
    all_docs = [r["name"].lower() for r in rows_abt + rows_buy]
    tok_lists = [re.findall(r"[a-z0-9]+", d) for d in all_docs]
    df: Counter[str] = Counter()
    for toks in tok_lists:
        for t in set(toks):
            df[t] += 1
    n_docs = len(all_docs)
    idf = {t: math.log((1.0 + n_docs) / (1.0 + c)) + 1.0 for t, c in df.items()}

    def _vec(toks: List[str]) -> Dict[str, float]:
        tf = Counter(toks)
        raw = {t: (1.0 + math.log(c)) * idf[t] for t, c in tf.items()}
        norm = math.sqrt(sum(v * v for v in raw.values())) or 1.0
        return {t: v / norm for t, v in raw.items()}

    n_a = len(rows_abt)
    vecs_a = [_vec(t) for t in tok_lists[:n_a]]
    vecs_b = [_vec(t) for t in tok_lists[n_a:]]

    inv_b: Dict[str, List[int]] = {}
    for j, vb in enumerate(vecs_b):
        for tok in vb:
            inv_b.setdefault(tok, []).append(j)

    best_for_a: Dict[int, Tuple[int, float]] = {}
    best_for_b: Dict[int, Tuple[int, float]] = {}
    for i, va in enumerate(vecs_a):
        scores: Dict[int, float] = {}
        for tok, wa in va.items():
            for j in inv_b.get(tok, ()):
                scores[j] = scores.get(j, 0.0) + wa * vecs_b[j][tok]
        for j, sc in scores.items():
            if sc < score_floor:
                continue
            if i not in best_for_a or sc > best_for_a[i][1]:
                best_for_a[i] = (j, sc)
            if j not in best_for_b or sc > best_for_b[j][1]:
                best_for_b[j] = (i, sc)

    kept: Dict[Tuple[int, int], float] = {}
    for i, (j, sc) in best_for_a.items():
        kept[(i, j)] = sc
    for j, (i, sc) in best_for_b.items():
        kept[(i, j)] = max(kept.get((i, j), 0.0), sc)

    return [
        (rows_abt[i]["product_id"], rows_buy[j]["product_id"], "abt", "buy", round(float(sc), 6), "py_tfidf_name_top1")
        for (i, j), sc in sorted(kept.items())
    ]


def generate_product_pairs(
    conn: duckdb.DuckDBPyConnection,
    rows_abt: List[Dict[str, Any]],
    rows_buy: List[Dict[str, Any]],
    *,
    matcher: str = "auto",
    score_floor: float = 0.30,
) -> Tuple[str, Optional[str], int, float]:
    """Generate `ml_out.product_candidate_pairs` via unsupervised name-only TF-IDF cosine similarity."""
    t0 = time.perf_counter()
    use_sklearn = matcher in ("auto", "tfidf")
    pairs: List[Tuple[str, str, str, str, float, str]] = []
    backend = "python_tfidf_fallback"
    sklearn_version: Optional[str] = None

    if use_sklearn:
        try:
            import numpy as np  # type: ignore[import-not-found]
            import sklearn  # type: ignore[import-not-found]
            from sklearn.feature_extraction.text import TfidfVectorizer  # type: ignore[import-not-found]

            # Name-only avoids Buy.com's 40.4% missing description column dragging down cosine similarity.
            all_texts = [r["name"].lower() for r in rows_abt + rows_buy]
            n_a = len(rows_abt)

            word_vec = TfidfVectorizer(ngram_range=(1, 2), sublinear_tf=True, min_df=1, token_pattern=r"[a-z0-9][a-z0-9\-]*")
            char_vec = TfidfVectorizer(analyzer="char_wb", ngram_range=(3, 5), sublinear_tf=True, min_df=2)
            mw = word_vec.fit_transform(all_texts)
            mc = char_vec.fit_transform(all_texts)
            sim = 0.55 * (mw[:n_a] @ mw[n_a:].T).toarray() + 0.45 * (mc[:n_a] @ mc[n_a:].T).toarray()

            # Unsupervised top-1-per-side pruning prevents product-family cliques without touching labels.
            best_j = np.argmax(sim, axis=1)
            best_i = np.argmax(sim, axis=0)
            kept: Dict[Tuple[int, int], float] = {}
            for i, j in enumerate(best_j.tolist()):
                sc = float(sim[i, j])
                if sc >= score_floor:
                    kept[(i, j)] = sc
            for j, i in enumerate(best_i.tolist()):
                sc = float(sim[i, j])
                if sc >= score_floor:
                    kept[(i, j)] = max(kept.get((i, j), 0.0), sc)

            for (i, j), sc in sorted(kept.items()):
                pairs.append(
                    (
                        rows_abt[i]["product_id"],
                        rows_buy[j]["product_id"],
                        "abt",
                        "buy",
                        round(sc, 6),
                        "sklearn_tfidf_name_top1",
                    )
                )
            backend = "sklearn_tfidf_name_top1"
            sklearn_version = getattr(sklearn, "__version__", None)
        except Exception:
            if matcher == "tfidf":
                raise
            pairs = _python_tfidf_pairs(rows_abt, rows_buy, score_floor=score_floor)
    else:
        pairs = _python_tfidf_pairs(rows_abt, rows_buy, score_floor=score_floor)

    conn.execute(
        """
        CREATE OR REPLACE TABLE ml_out.product_candidate_pairs (
            product_id_l VARCHAR,
            product_id_r VARCHAR,
            source_l VARCHAR,
            source_r VARCHAR,
            similarity_score DOUBLE,
            match_method VARCHAR
        )
        """
    )
    if pairs:
        conn.executemany("INSERT INTO ml_out.product_candidate_pairs VALUES (?, ?, ?, ?, ?, ?)", pairs)
    return backend, sklearn_version, len(pairs), round(time.perf_counter() - t0, 3)


def _eval_mode(runner: IDRRunner, evaluator: IDREvaluator, *, strict: bool, emit_gl2: bool) -> Dict[str, Any]:
    t0 = time.perf_counter()
    res = runner.run(RunConfig(run_mode="FULL", strict=strict, emit_profile_provenance=emit_gl2, emit_profile_quality=emit_gl2))
    rt = round(time.perf_counter() - t0, 3)
    if res.status != "SUCCESS":
        raise RuntimeError(f"IDR run failed (strict={strict}): {res.error_message}")
    ev = evaluator.evaluate_ground_truth("raw.abt_buy_truth")
    return {
        "precision": round(float(ev["precision"]), 4) if ev.get("precision") is not None else None,
        "recall": round(float(ev["recall"]), 4) if ev.get("recall") is not None else None,
        "f1": round(float(ev["f1"]), 4) if ev.get("f1") is not None else None,
        "tp_pairs": int(ev.get("tp_pairs") or 0),
        "fp_pairs": int(ev.get("fp_pairs") or 0),
        "fn_pairs": int(ev.get("fn_pairs") or 0),
        "predicted_clusters": int(ev.get("predicted_clusters") or 0),
        "true_clusters": int(ev.get("true_clusters") or 0),
        "edges_created": int(res.edges_created or 0),
        "runtime_seconds": rt,
    }


def _analyze_errors(conn: duckdb.DuckDBPyConnection, min_score: float) -> Dict[str, Any]:
    edge_rows = conn.execute("SELECT left_entity_key, right_entity_key, identifier_type FROM idr_out.identity_edges_current").fetchall()
    edge_types: Dict[Tuple[str, str], set] = {}
    for lk, rk, itype in edge_rows:
        pair = (lk, rk) if lk <= rk else (rk, lk)
        edge_types.setdefault(pair, set()).add(itype)

    cand_rows = conn.execute(
        "SELECT source_l || ':' || product_id_l, source_r || ':' || product_id_r, similarity_score FROM ml_out.product_candidate_pairs"
    ).fetchall()
    cand_scores: Dict[Tuple[str, str], float] = {}
    for lk, rk, sc in cand_rows:
        pair = (lk, rk) if lk <= rk else (rk, lk)
        cand_scores[pair] = max(cand_scores.get(pair, 0.0), float(sc))

    fp_rows = conn.execute(
        """
        SELECT m1.entity_key, m2.entity_key
        FROM idr_out.identity_resolved_membership_current m1
        JOIN raw.abt_buy_truth t1 ON m1.entity_key = t1.entity_key
        JOIN idr_out.identity_resolved_membership_current m2
          ON m1.resolved_id = m2.resolved_id AND m1.entity_key < m2.entity_key
        JOIN raw.abt_buy_truth t2 ON m2.entity_key = t2.entity_key
        WHERE t1.truth_id != t2.truth_id
        """
    ).fetchall()
    det_fp = text_fp = chain_fp = 0
    for lk, rk in fp_rows:
        etypes = edge_types.get((lk, rk), set())
        if any(t != "TEXT_SIM" for t in etypes):
            det_fp += 1
        elif "TEXT_SIM" in etypes:
            text_fp += 1
        else:
            chain_fp += 1

    fn_rows = conn.execute(
        """
        SELECT t1.entity_key, t2.entity_key
        FROM raw.abt_buy_truth t1
        JOIN idr_out.identity_resolved_membership_current m1 ON t1.entity_key = m1.entity_key
        JOIN raw.abt_buy_truth t2
          ON t1.truth_id = t2.truth_id AND t1.entity_key < t2.entity_key
        JOIN idr_out.identity_resolved_membership_current m2 ON t2.entity_key = m2.entity_key
        WHERE m1.resolved_id != m2.resolved_id
        """
    ).fetchall()
    below_thresh = degree_cap = below_floor = 0
    for lk, rk in fn_rows:
        sc = cand_scores.get((lk, rk))
        if sc is None:
            below_floor += 1
        elif sc < min_score:
            below_thresh += 1
        else:
            degree_cap += 1

    return {
        "fp_pairs_total": len(fp_rows),
        "fp_breakdown": {
            "deterministic_exact_fp": det_fp,
            "text_sim_direct_fp": text_fp,
            "transitive_chain_fp": chain_fp,
        },
        "fn_pairs_total": len(fn_rows),
        "fn_breakdown": {
            "below_threshold_fn": below_thresh,
            "degree_capped_fn": degree_cap,
            "below_floor_fn": below_floor,
        },
    }


def run_abt_buy_benchmark(
    *,
    n_products: int = 250,
    seed: int = 42,
    abt_buy_dir: Optional[str | Path] = None,
    download_abt_buy: bool = False,
    matcher: str = "auto",
    min_score: float = 0.50,
    sweep_thresholds: Optional[List[float]] = None,
    db_path: str = ":memory:",
) -> Dict[str, Any]:
    """Run the 3-way Magellan Abt-Buy product resolution benchmark + Golden Layer v2 + idr_context."""
    rows_abt, rows_buy, truth, dataset_source = load_abt_buy_dataset(
        abt_buy_dir=abt_buy_dir,
        n_products=n_products,
        seed=seed,
        download_abt_buy=download_abt_buy,
    )
    conn = duckdb.connect(db_path)
    adapter = DuckDBAdapter(conn)
    try:
        SchemaManager(adapter).initialize(reset=True)
        _seed_tables(conn, rows_abt, rows_buy, truth)

        matcher_backend, sklearn_version, cand_pairs, matcher_rt = generate_product_pairs(
            conn, rows_abt, rows_buy, matcher=matcher, score_floor=0.30
        )

        cfg = load_config(str(DEFAULT_CONFIG))
        for ext in cfg.get("external_edges") or []:
            ext["min_score"] = float(min_score)
        for lens in cfg.get("lenses") or []:
            if lens.get("id") == "hybrid_text_sim":
                lens["min_edge_score"] = float(min_score)
        apply_config_to_warehouse(adapter, cfg)

        runner = IDRRunner(adapter)
        evaluator = IDREvaluator(adapter)

        det_res = _eval_mode(runner, evaluator, strict=True, emit_gl2=False)

        adapter.execute("UPDATE idr_meta.rule SET is_active = FALSE")
        text_res = _eval_mode(runner, evaluator, strict=False, emit_gl2=False)
        text_res["total_with_scoring_seconds"] = round(text_res["runtime_seconds"] + matcher_rt, 3)

        sweep_out: Optional[List[Dict[str, Any]]] = None
        if sweep_thresholds:
            sweep_out = []
            keys = ("precision", "recall", "f1", "tp_pairs", "fp_pairs", "fn_pairs", "predicted_clusters")
            for th in sweep_thresholds:
                t = float(th)
                adapter.execute(f"UPDATE idr_meta.external_edge_source SET min_score = {t}")
                adapter.execute(f"UPDATE idr_meta.lens_definition SET min_edge_score = {t} WHERE lens_id = 'hybrid_text_sim'")
                adapter.execute("UPDATE idr_meta.rule SET is_active = FALSE")
                tm = _eval_mode(runner, evaluator, strict=False, emit_gl2=False)
                adapter.execute("UPDATE idr_meta.rule SET is_active = TRUE")
                hm = _eval_mode(runner, evaluator, strict=False, emit_gl2=False)
                sweep_out.append(
                    {
                        "min_score": t,
                        "text_sim_only": {k: tm[k] for k in keys},
                        "hybrid": {k: hm[k] for k in keys},
                    }
                )
            adapter.execute(f"UPDATE idr_meta.external_edge_source SET min_score = {float(min_score)}")
            adapter.execute(f"UPDATE idr_meta.lens_definition SET min_edge_score = {float(min_score)} WHERE lens_id = 'hybrid_text_sim'")

        adapter.execute("UPDATE idr_meta.rule SET is_active = TRUE")
        hybrid_res = _eval_mode(runner, evaluator, strict=False, emit_gl2=True)
        hybrid_res["total_with_scoring_seconds"] = round(hybrid_res["runtime_seconds"] + matcher_rt, 3)
        error_anatomy = _analyze_errors(conn, min_score=float(min_score))

        store = KnowledgeStore(DEFAULT_KB_DIR)
        store.ingest()
        kb_hits = store.search("strict_sku entity_kind product")
        boot = bootstrap_policy_from_warehouse(adapter, pack_id="abt_buy_product", domain="general", min_k_anonymity=5)
        pol = boot["policy"]
        pol_report = verify_policy(adapter, pol)
        metrics_res = query_golden_metrics(
            adapter,
            policy=pol,
            dimensions=["price_band"],
            metrics=["entity_count", "avg_completeness", "conflict_rate"],
            order_by="entity_count",
        )

        report: Dict[str, Any] = {
            "dataset_source": dataset_source,
            "entity_kind": "product",
            "matcher_backend": matcher_backend,
            "sklearn_version": sklearn_version,
            "duckdb_version": duckdb.__version__,
            "python_version": platform.python_version(),
            "records_abt": len(rows_abt),
            "records_buy": len(rows_buy),
            "total_records": len(rows_abt) + len(rows_buy),
            "candidate_pairs_scored": cand_pairs,
            "matcher_runtime_seconds": matcher_rt,
            "min_score": float(min_score),
            "modes": {
                "deterministic_only": det_res,
                "text_sim_only": text_res,
                "hybrid": hybrid_res,
            },
            "error_anatomy": error_anatomy,
            "golden_layer_v2": {
                "golden_profiles_rows": int(adapter.query_one("SELECT COUNT(*) FROM idr_out.golden_profiles") or 0),
                "provenance_rows": int(adapter.query_one("SELECT COUNT(*) FROM idr_out.golden_profile_provenance") or 0),
                "quality_rows": int(adapter.query_one("SELECT COUNT(*) FROM idr_out.golden_profile_quality") or 0),
                "strict_lens_exists": adapter.table_exists("idr_out.golden_profiles_strict_sku"),
                "hybrid_lens_exists": adapter.table_exists("idr_out.golden_profiles_hybrid_text_sim"),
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
        if sweep_out is not None:
            report["threshold_sweep"] = sweep_out
        return report
    finally:
        adapter.close()


def format_markdown_summary(report: Dict[str, Any]) -> str:
    m = report["modes"]
    lines = [
        f"Dataset: `{report['dataset_source']}` (`entity_kind: {report['entity_kind']}`, {report['total_records']:,} records)",
        f"Matcher backend: `{report['matcher_backend']}` ({report['candidate_pairs_scored']:,} scored pairs >= 0.30 in {report['matcher_runtime_seconds']}s, `min_score={report['min_score']}`)",
        "",
        "| Mode | Precision | Recall | F1 | TP | FP | FN | Predicted Clusters | True Clusters | Engine Runtime | Total Runtime |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for key, label in (
        ("deterministic_only", "Deterministic SKU SQL (`--strict`)"),
        ("text_sim_only", "Text Similarity (`external_edges` only)"),
        ("hybrid", "Hybrid (SKU SQL + Text Similarity)"),
    ):
        r = m[key]
        tot = r.get("total_with_scoring_seconds", r["runtime_seconds"])
        lines.append(
            f"| {label} | {r['precision']:.4f} | {r['recall']:.4f} | {r['f1']:.4f} | "
            f"{r['tp_pairs']:,} | {r['fp_pairs']:,} | {r['fn_pairs']:,} | "
            f"{r['predicted_clusters']:,} | {r['true_clusters']:,} | {r['runtime_seconds']:.3f}s | {tot:.3f}s |"
        )
    return "\n".join(lines)


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Run Magellan Abt-Buy product entity resolution benchmark.")
    parser.add_argument("--n-products", type=int, default=250, help="Products per source for synthetic fallback")
    parser.add_argument("--seed", type=int, default=42, help="Random seed")
    parser.add_argument("--abt-buy-dir", default=None, help="Optional folder containing Abt.csv, Buy.csv, abt_buy_perfectMapping.csv")
    parser.add_argument("--download-abt-buy", action="store_true", help="Download official Magellan Abt-Buy CSVs if not cached")
    parser.add_argument("--matcher", choices=["auto", "tfidf", "sql"], default="auto", help="Similarity scoring backend")
    parser.add_argument("--min-score", type=float, default=0.50, help="Minimum external edge similarity_score")
    parser.add_argument("--sweep", action="store_true", help="Run min_score threshold sweep (0.35..0.65)")
    parser.add_argument("--db", default=":memory:", help="DuckDB path")
    parser.add_argument("--json", dest="json_output", action="store_true", help="Emit JSON report")
    args = parser.parse_args(argv)

    report = run_abt_buy_benchmark(
        n_products=args.n_products,
        seed=args.seed,
        abt_buy_dir=args.abt_buy_dir,
        download_abt_buy=args.download_abt_buy,
        matcher=args.matcher,
        min_score=args.min_score,
        sweep_thresholds=list(DEFAULT_SWEEP_THRESHOLDS) if args.sweep else None,
        db_path=args.db,
    )
    if args.json_output:
        print(json.dumps(report, indent=2))
    else:
        print(format_markdown_summary(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
