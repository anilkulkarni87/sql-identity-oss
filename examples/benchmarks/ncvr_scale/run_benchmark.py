"""Reproducible 1M+ scale temporal linkage benchmark on official NCVR snapshots.

Links two real North Carolina State Board of Elections (NCSBE) snapshots
(`VR_Snapshot_20201103.zip` vs. `ncvoter_Statewide.zip`) across a full multi-county
cohort (default: `GUILFORD,FORSYTH`, ~1.25M+ active/inactive voter records) using:
- Disk-backed DuckDB (zero pandas full-table copies in Splink 5)
- Held-out `ncid` ground truth stored strictly inside `raw.ncvr_truth`
- Compound blocking rules mandatory at 1M+ scale
- Exact SQL-only $O(N)$ contingency evaluation, Splink native clustering parity,
  threshold sweep (`0.80`..`0.98`), zero-PII error anatomy, Golden Layer v2, and
  `idr_context` (k-anonymized county aggregates, PII auto-shielded).

STRICT PRIVACY RULE: Never print, log, or save individual voter rows/names/addresses/ncids.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import platform
import random
import re
import sys
import tempfile
import time
import urllib.request
import zipfile
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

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
DEFAULT_COUNTIES = ("GUILFORD", "FORSYTH")
DEFAULT_SWEEP_THRESHOLDS = [0.90, 0.95, 0.98, 0.99, 0.999]

SNAPSHOT_2020_URL = "https://s3.amazonaws.com/dl.ncsbe.gov/data/Snapshots/VR_Snapshot_20201103.zip"
SNAPSHOT_CUR_URL = "https://s3.amazonaws.com/dl.ncsbe.gov/data/ncvoter_Statewide.zip"
SNAPSHOT_2020_NAME = "VR_Snapshot_20201103.zip"
SNAPSHOT_CUR_NAME = "ncvoter_Statewide.zip"

_WS_RE = re.compile(r"\s+")
_BATCH_SIZE = 50_000

_TABLE_DDL = """
    rec_id VARCHAR,
    first_name VARCHAR,
    middle_name VARCHAR,
    last_name VARCHAR,
    birth_year VARCHAR,
    res_street_address VARCHAR,
    zip_code VARCHAR,
    county VARCHAR,
    party VARCHAR,
    gender VARCHAR,
    updated_at TIMESTAMP
"""


def _norm_str(val: Optional[str]) -> Optional[str]:
    if val is None:
        return None
    s = _WS_RE.sub(" ", val.strip()).lower()
    return s if s else None


def _norm_zip(val: Optional[str]) -> Optional[str]:
    if val is None:
        return None
    digits = re.sub(r"[^0-9]", "", val)
    return digits[:5] if len(digits) >= 5 else None


def _norm_birth_year_from_age(age_str: Optional[str], ref_year: int = 2020) -> Optional[str]:
    if not age_str:
        return None
    try:
        age = int(age_str.strip())
    except ValueError:
        return None
    if 17 <= age <= 120:
        return str(ref_year - age)
    return None


def _norm_birth_year(val: Optional[str]) -> Optional[str]:
    if not val:
        return None
    s = val.strip()
    if len(s) == 4 and s.isdigit():
        yr = int(s)
        if 1900 <= yr <= 2010:
            return s
    return None


def _detect_zip_encoding(zf: zipfile.ZipFile, member: str) -> str:
    with zf.open(member) as raw:
        head = raw.read(4)
    return "utf-16" if head[:2] in (b"\xff\xfe", b"\xfe\xff") else "latin-1"


def download_ncvr_snapshots(dest_dir: Path) -> Tuple[Path, Path]:
    """Download official NCSBE NCVR snapshots into `dest_dir` if not already cached."""
    dest_dir.mkdir(parents=True, exist_ok=True)
    p2020 = dest_dir / SNAPSHOT_2020_NAME
    pcur = dest_dir / SNAPSHOT_CUR_NAME
    for url, target in ((SNAPSHOT_2020_URL, p2020), (SNAPSHOT_CUR_URL, pcur)):
        if not target.exists() or target.stat().st_size == 0:
            urllib.request.urlretrieve(url, target)
    return p2020, pcur


def _stream_snapshot_into_staging(
    conn: duckdb.DuckDBPyConnection,
    zip_path: Path,
    staging_table: str,
    *,
    counties: Sequence[str],
    updated_at: str,
    is_2020_snapshot: bool,
) -> int:
    county_set = {c.strip().upper() for c in counties if c.strip()}
    conn.execute(
        f"""
        CREATE OR REPLACE TABLE {staging_table} (
            ncid VARCHAR,
            status_rank INTEGER,
            registr_dt VARCHAR,
            rec_id VARCHAR,
            first_name VARCHAR,
            middle_name VARCHAR,
            last_name VARCHAR,
            birth_year VARCHAR,
            res_street_address VARCHAR,
            zip_code VARCHAR,
            county VARCHAR,
            party VARCHAR,
            gender VARCHAR,
            updated_at TIMESTAMP
        )
        """
    )

    with zipfile.ZipFile(zip_path) as zf:
        member = next(n for n in zf.namelist() if n.lower().endswith((".txt", ".csv")))
        enc = _detect_zip_encoding(zf, member)
        with zf.open(member) as raw:
            text = io.TextIOWrapper(raw, encoding=enc, errors="replace", newline="")
            reader = csv.reader(text, delimiter="\t")
            header = [h.strip().lower() for h in next(reader)]
            idx = {col: i for i, col in enumerate(header)}

            def _get(row: List[str], col: str) -> str:
                pos = idx.get(col, -1)
                return row[pos] if 0 <= pos < len(row) else ""

            with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", suffix=".tsv", delete=False, newline="") as tmp:
                tmp_path = Path(tmp.name)
                writer = csv.writer(tmp, delimiter="\t")
                loaded = 0
                for row in reader:
                    if len(row) < 10:
                        continue
                    county = _get(row, "county_desc").strip().upper()
                    if county_set and county not in county_set:
                        continue
                    if _get(row, "confidential_ind").strip().upper() == "Y":
                        continue
                    status = _get(row, "status_cd").strip().upper()
                    if status not in ("A", "I"):
                        continue
                    ncid = _get(row, "ncid").strip().upper()
                    if not ncid:
                        continue
                    reg_num = _get(row, "voter_reg_num").strip()
                    rec_id = f"{county}_{reg_num}" if reg_num else ncid

                    first = _norm_str(_get(row, "first_name")) or ""
                    last = _norm_str(_get(row, "last_name")) or ""
                    if is_2020_snapshot:
                        middle = _norm_str(_get(row, "midl_name")) or ""
                        byear = _norm_birth_year_from_age(_get(row, "age"), ref_year=2020) or ""
                        addr_parts = [
                            _get(row, "house_num").strip(),
                            _get(row, "street_dir").strip(),
                            _get(row, "street_name").strip(),
                            _get(row, "street_type_cd").strip(),
                        ]
                        addr = _norm_str(" ".join(p for p in addr_parts if p)) or ""
                        gender = _norm_str(_get(row, "sex_code")) or ""
                    else:
                        middle = _norm_str(_get(row, "middle_name")) or ""
                        byear = _norm_birth_year(_get(row, "birth_year")) or ""
                        addr = _norm_str(_get(row, "res_street_address")) or ""
                        gender = _norm_str(_get(row, "gender_code")) or ""

                    zip5 = _norm_zip(_get(row, "zip_code")) or ""
                    party = _norm_str(_get(row, "party_cd")) or ""
                    reg_dt = _get(row, "registr_dt").strip()
                    status_rank = 0 if status == "A" else 1
                    writer.writerow([
                        ncid, status_rank, reg_dt, rec_id,
                        first, middle, last, byear, addr, zip5,
                        county.lower(), party, gender, updated_at,
                    ])
                    loaded += 1

    try:
        conn.execute(
            f"""
            INSERT INTO {staging_table}
            SELECT
                column00,
                CAST(column01 AS INTEGER),
                column02,
                column03,
                NULLIF(column04, ''),
                NULLIF(column05, ''),
                NULLIF(column06, ''),
                NULLIF(column07, ''),
                NULLIF(column08, ''),
                NULLIF(column09, ''),
                NULLIF(column10, ''),
                NULLIF(column11, ''),
                NULLIF(column12, ''),
                CAST(column13 AS TIMESTAMP)
            FROM read_csv('{str(tmp_path).replace("'", "''")}', delim='\\t', header=false, all_varchar=true)
            """
        )
    finally:
        tmp_path.unlink(missing_ok=True)
    return loaded


def _load_official_ncvr(
    conn: duckdb.DuckDBPyConnection,
    p2020: Path,
    pcur: Path,
    counties: Sequence[str],
) -> Tuple[int, int]:
    conn.execute("CREATE SCHEMA IF NOT EXISTS raw")
    conn.execute("CREATE SCHEMA IF NOT EXISTS ml_out")
    _stream_snapshot_into_staging(
        conn, p2020, "raw._stg_2020", counties=counties, updated_at="2020-11-03 00:00:00", is_2020_snapshot=True
    )
    _stream_snapshot_into_staging(
        conn, pcur, "raw._stg_cur", counties=counties, updated_at="2026-12-01 00:00:00", is_2020_snapshot=False
    )

    # Deduplicate within each snapshot on ncid (prefer Active, then latest registration date)
    for stg, target in (("raw._stg_2020", "raw._dedup_2020"), ("raw._stg_cur", "raw._dedup_cur")):
        conn.execute(
            f"""
            CREATE OR REPLACE TABLE {target} AS
            SELECT ncid, rec_id, first_name, middle_name, last_name, birth_year,
                   res_street_address, zip_code, county, party, gender, updated_at
            FROM (
                SELECT *, ROW_NUMBER() OVER (
                    PARTITION BY ncid ORDER BY status_rank ASC, registr_dt DESC, rec_id DESC
                ) AS rn
                FROM {stg}
            )
            WHERE rn = 1
            """
        )
        conn.execute(f"DROP TABLE IF EXISTS {stg}")

    # Strip `ncid` completely out of feature tables; store ground truth ONLY in `raw.ncvr_truth`.
    conn.execute(
        """
        CREATE OR REPLACE TABLE raw.ncvr_2020 AS
        SELECT rec_id, first_name, middle_name, last_name, birth_year,
               res_street_address, zip_code, county, party, gender, updated_at
        FROM raw._dedup_2020
        """
    )
    conn.execute(
        """
        CREATE OR REPLACE TABLE raw.ncvr_current AS
        SELECT rec_id, first_name, middle_name, last_name, birth_year,
               res_street_address, zip_code, county, party, gender, updated_at
        FROM raw._dedup_cur
        """
    )
    conn.execute(
        """
        CREATE OR REPLACE TABLE raw.ncvr_truth AS
        SELECT 'ncvr_2020:' || rec_id AS entity_key, ncid AS truth_id FROM raw._dedup_2020
        UNION ALL
        SELECT 'ncvr_current:' || rec_id AS entity_key, ncid AS truth_id FROM raw._dedup_cur
        """
    )
    conn.execute("DROP TABLE IF EXISTS raw._dedup_2020")
    conn.execute("DROP TABLE IF EXISTS raw._dedup_cur")

    n_a = int(conn.execute("SELECT COUNT(*) FROM raw.ncvr_2020").fetchone()[0])
    n_b = int(conn.execute("SELECT COUNT(*) FROM raw.ncvr_current").fetchone()[0])
    print(f"[ncvr] Loaded {n_a:,} (2020) + {n_b:,} (current) = {n_a + n_b:,} records", file=sys.stderr, flush=True)
    return n_a, n_b


def _seed_synthetic_ncvr(conn: duckdb.DuckDBPyConnection, n_voters: int = 250, seed: int = 42) -> Tuple[int, int]:
    """Deterministic temporal voter generator for fast offline CI tests (moves, marriage, household negatives)."""
    rng = random.Random(seed)
    firsts = [
        "james", "mary", "john", "patricia", "robert", "jennifer", "michael", "linda",
        "david", "elizabeth", "william", "barbara", "richard", "susan", "joseph", "jessica",
        "thomas", "sarah", "charles", "karen", "daniel", "nancy", "matthew", "lisa",
    ]
    middles = ["a", "b", "c", "d", "e", "j", "l", "m", "r", "s", "t", "w"]
    lasts = [
        "smith", "johnson", "williams", "brown", "jones", "garcia", "miller", "davis",
        "rodriguez", "martinez", "hernandez", "lopez", "wilson", "anderson", "thomas", "taylor",
        "moore", "jackson", "martin", "lee", "perez", "thompson", "white", "harris",
    ]
    streets = ["oak", "maple", "pine", "elm", "cedar", "main", "church", "spring", "lake", "hill"]
    counties = ["guilford", "forsyth"]
    parties = ["dem", "rep", "una"]
    zips = [f"27{i:03d}" for i in range(100, 140)]

    rows_2020: List[tuple] = []
    rows_cur: List[tuple] = []
    truth: List[tuple] = []

    for i in range(n_voters):
        ncid = f"NC{100000 + i}"
        first = rng.choice(firsts)
        middle = rng.choice(middles)
        last = rng.choice(lasts)
        byear = str(rng.randint(1945, 2002))
        street_num = rng.randint(10, 9999)
        addr = f"{street_num} {rng.choice(streets)} st"
        zip5 = rng.choice(zips)
        county = counties[i % 2]
        party = rng.choice(parties)
        gender = rng.choice(["m", "f"])

        rid_a = f"{county.upper()}_{i:06d}"
        rows_2020.append((rid_a, first, middle, last, byear, addr, zip5, county, party, gender, "2020-11-03 00:00:00"))
        truth.append((f"ncvr_2020:{rid_a}", ncid))

        # 85% persist to current snapshot with realistic temporal drift
        if rng.random() < 0.85:
            rid_b = f"{county.upper()}_{500000 + i:06d}"
            cur_last = rng.choice([x for x in lasts if x != last]) if rng.random() < 0.08 else last
            cur_addr = f"{rng.randint(10, 9999)} {rng.choice(streets)} ave" if rng.random() < 0.16 else addr
            cur_zip = rng.choice(zips) if cur_addr != addr and rng.random() < 0.70 else zip5
            cur_byear = str(int(byear) + 1) if rng.random() < 0.12 else byear
            rows_cur.append((rid_b, first, middle, cur_last, cur_byear, cur_addr, cur_zip, county, party, gender, "2026-12-01 00:00:00"))
            truth.append((f"ncvr_current:{rid_b}", ncid))

        # 10% hard negative: household family member sharing surname + address + zip
        if rng.random() < 0.10:
            neg_ncid = f"NC{900000 + i}"
            neg_first = rng.choice([x for x in firsts if x != first])
            neg_byear = str(min(2002, int(byear) + rng.choice([-25, -2, 2, 24])))
            neg_rid = f"{county.upper()}_{800000 + i:06d}"
            rows_cur.append((neg_rid, neg_first, middle, last, neg_byear, addr, zip5, county, party, gender, "2026-12-01 00:00:00"))
            truth.append((f"ncvr_current:{neg_rid}", neg_ncid))

    conn.execute("CREATE SCHEMA IF NOT EXISTS raw")
    conn.execute("CREATE SCHEMA IF NOT EXISTS ml_out")
    conn.execute(f"CREATE OR REPLACE TABLE raw.ncvr_2020 ({_TABLE_DDL})")
    conn.execute(f"CREATE OR REPLACE TABLE raw.ncvr_current ({_TABLE_DDL})")
    conn.execute("CREATE OR REPLACE TABLE raw.ncvr_truth (entity_key VARCHAR, truth_id VARCHAR)")
    conn.executemany("INSERT INTO raw.ncvr_2020 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows_2020)
    conn.executemany("INSERT INTO raw.ncvr_current VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows_cur)
    conn.executemany("INSERT INTO raw.ncvr_truth VALUES (?, ?)", truth)
    return len(rows_2020), len(rows_cur)


def _evaluate_sql_cluster_table(conn: duckdb.DuckDBPyConnection, cluster_table_sql: str) -> Dict[str, Any]:
    """Exact O(N) SQL pairwise contingency evaluation (scales to millions without Python dicts)."""
    row = conn.execute(
        f"""
        WITH mapped AS (
            SELECT
                t.entity_key,
                t.truth_id,
                COALESCE(c.cluster_id, '__singleton__' || t.entity_key) AS cid
            FROM raw.ncvr_truth t
            LEFT JOIN ({cluster_table_sql}) c ON t.entity_key = c.entity_key
        ),
        pred_grp AS (
            SELECT cid, COUNT(*)::HUGEINT AS n FROM mapped GROUP BY cid
        ),
        true_grp AS (
            SELECT truth_id, COUNT(*)::HUGEINT AS n FROM mapped GROUP BY truth_id
        ),
        joint_grp AS (
            SELECT cid, truth_id, COUNT(*)::HUGEINT AS n FROM mapped GROUP BY cid, truth_id
        )
        SELECT
            (SELECT COALESCE(SUM(n * (n - 1) / 2), 0) FROM joint_grp) AS tp,
            (SELECT COALESCE(SUM(n * (n - 1) / 2), 0) FROM pred_grp) AS pred_pairs,
            (SELECT COALESCE(SUM(n * (n - 1) / 2), 0) FROM true_grp) AS true_pairs,
            (SELECT COUNT(*) FROM pred_grp) AS pred_clusters,
            (SELECT COUNT(*) FROM true_grp) AS true_clusters,
            (SELECT COALESCE(MAX(n), 0) FROM pred_grp) AS max_pred,
            (SELECT COALESCE(MAX(n), 0) FROM true_grp) AS max_true
        """
    ).fetchone()
    tp = int(row[0])
    pred_pairs = int(row[1])
    true_pairs = int(row[2])
    fp = pred_pairs - tp
    fn = true_pairs - tp
    precision = tp / (tp + fp) if (tp + fp) > 0 else 1.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 1.0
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


def generate_ncvr_pairs(
    conn: duckdb.DuckDBPyConnection,
    *,
    matcher: str = "auto",
    min_score: float = 0.98,
) -> Tuple[str, Optional[str], int, float, Optional[Dict[str, Any]]]:
    """Generate `ml_out.ncvr_splink_pairs` directly inside DuckDB via Splink 4/5 or SQL Fellegi-Sunter."""
    t0 = time.perf_counter()
    if matcher in ("auto", "splink"):
        try:
            import inspect

            import splink  # type: ignore[import-not-found]
            import splink.comparison_library as cl  # type: ignore[import-not-found]
            from splink import DuckDBAPI, Linker, SettingsCreator, block_on  # type: ignore[import-not-found]

            # Build clean SQL views with `unique_id` (zero pandas full-table copies!)
            cols_sql = """
                rec_id AS unique_id,
                first_name,
                middle_name,
                last_name,
                birth_year,
                res_street_address,
                zip_code,
                gender
            """
            conn.execute(f"CREATE OR REPLACE TABLE ml_out._splink_in_2020 AS SELECT {cols_sql} FROM raw.ncvr_2020")
            conn.execute(f"CREATE OR REPLACE TABLE ml_out._splink_in_cur AS SELECT {cols_sql} FROM raw.ncvr_current")

            settings = SettingsCreator(
                link_type="link_only",
                comparisons=[
                    cl.JaroWinklerAtThresholds("first_name", [0.92, 0.85]),
                    cl.JaroWinklerAtThresholds("last_name", [0.92, 0.85]),
                    cl.JaroWinklerAtThresholds("middle_name", [0.90]),
                    cl.ExactMatch("birth_year").configure(term_frequency_adjustments=False),
                    cl.JaroWinklerAtThresholds("res_street_address", [0.90, 0.80]),
                    cl.ExactMatch("zip_code"),
                    cl.ExactMatch("gender").configure(term_frequency_adjustments=False),
                ],
                blocking_rules_to_generate_predictions=[
                    block_on("last_name", "birth_year"),
                    block_on("first_name", "birth_year", "zip_code"),
                    block_on("first_name", "birth_year", "res_street_address"),
                    block_on("first_name", "last_name", "res_street_address"),
                ],
            )
            db_api = DuckDBAPI(connection=conn)
            has_db_api_kw = "db_api" in inspect.signature(Linker.__init__).parameters
            if has_db_api_kw:
                linker = Linker(
                    ["ml_out._splink_in_2020", "ml_out._splink_in_cur"],
                    settings,
                    db_api=db_api,
                    input_table_aliases=["ncvr_2020", "ncvr_current"],
                )
            else:
                conn.execute("DROP TABLE IF EXISTS main.ncvr_2020")
                conn.execute("DROP VIEW IF EXISTS main.ncvr_2020")
                conn.execute("DROP TABLE IF EXISTS main.ncvr_current")
                conn.execute("DROP VIEW IF EXISTS main.ncvr_current")
                sdf_a = db_api.register(conn.table("ml_out._splink_in_2020"), dataset_display_name="ncvr_2020", table_name="splink_in_2020")
                sdf_b = db_api.register(conn.table("ml_out._splink_in_cur"), dataset_display_name="ncvr_current", table_name="splink_in_cur")
                linker = Linker([sdf_a, sdf_b], settings)

            linker.training.estimate_probability_two_random_records_match(
                [block_on("first_name", "last_name", "birth_year", "zip_code")], recall=0.6
            )
            linker.training.estimate_u_using_random_sampling(max_pairs=5_000_000)
            linker.training.estimate_parameters_using_expectation_maximisation(block_on("last_name", "birth_year"))
            linker.training.estimate_parameters_using_expectation_maximisation(block_on("first_name", "res_street_address"))

            df_predict = linker.inference.predict(threshold_match_probability=0.50)
            pred_tbl = df_predict.physical_name
            pred_cols = {r[1] for r in conn.execute(f"PRAGMA table_info('{pred_tbl}')").fetchall()}
            src_l = "source_dataset_l" if "source_dataset_l" in pred_cols else "'ncvr_2020'"
            src_r = "source_dataset_r" if "source_dataset_r" in pred_cols else "'ncvr_current'"
            conn.execute(
                f"""
                CREATE OR REPLACE TABLE ml_out.ncvr_splink_pairs AS
                SELECT
                    unique_id_l,
                    unique_id_r,
                    {src_l} AS source_dataset_l,
                    {src_r} AS source_dataset_r,
                    match_probability,
                    'splink_em' AS match_key
                FROM {pred_tbl}
                """
            )
            pair_count = int(conn.execute("SELECT COUNT(*) FROM ml_out.ncvr_splink_pairs").fetchone()[0])

            # Native Splink clustering parity check directly in SQL (zero pandas copy!)
            df_clusters = linker.clustering.cluster_pairwise_predictions_at_threshold(
                df_predict, threshold_match_probability=float(min_score)
            )
            ctbl = df_clusters.physical_name
            ccols = {r[1] for r in conn.execute(f"PRAGMA table_info('{ctbl}')").fetchall()}
            src_col = "source_dataset" if "source_dataset" in ccols else "'ncvr_2020'"
            native_metrics = _evaluate_sql_cluster_table(
                conn,
                f"SELECT {src_col} || ':' || unique_id AS entity_key, CAST(cluster_id AS VARCHAR) AS cluster_id FROM {ctbl}",
            )

            conn.execute("DROP TABLE IF EXISTS ml_out._splink_in_2020")
            conn.execute("DROP TABLE IF EXISTS ml_out._splink_in_cur")
            splink_ver = getattr(splink, "__version__", None)
            major = str(splink_ver).split(".", 1)[0] if splink_ver else "4"
            return f"splink_{major}_em", splink_ver, pair_count, round(time.perf_counter() - t0, 3), native_metrics
        except Exception:
            if matcher == "splink":
                raise

    # DuckDB SQL Fellegi-Sunter fallback with identical compound blocking rules
    conn.execute(
        """
        CREATE OR REPLACE TABLE ml_out.ncvr_splink_pairs AS
        WITH candidates AS (
            SELECT DISTINCT
                a.rec_id AS unique_id_l,
                b.rec_id AS unique_id_r,
                'ncvr_2020' AS source_dataset_l,
                'ncvr_current' AS source_dataset_r,
                jaro_winkler_similarity(COALESCE(a.first_name, ''), COALESCE(b.first_name, '')) AS jw_first,
                jaro_winkler_similarity(COALESCE(a.middle_name, ''), COALESCE(b.middle_name, '')) AS jw_mid,
                jaro_winkler_similarity(COALESCE(a.last_name, ''), COALESCE(b.last_name, '')) AS jw_last,
                jaro_winkler_similarity(COALESCE(a.res_street_address, ''), COALESCE(b.res_street_address, '')) AS jw_addr,
                CASE WHEN a.birth_year = b.birth_year AND a.birth_year IS NOT NULL THEN 1 ELSE 0 END AS eq_yob,
                CASE WHEN a.zip_code = b.zip_code AND a.zip_code IS NOT NULL THEN 1 ELSE 0 END AS eq_zip,
                CASE WHEN a.gender = b.gender AND a.gender IS NOT NULL THEN 1 ELSE 0 END AS eq_gender
            FROM raw.ncvr_2020 a
            JOIN raw.ncvr_current b
              ON (
                  (a.last_name = b.last_name AND a.birth_year = b.birth_year AND a.last_name IS NOT NULL AND a.birth_year IS NOT NULL)
                  OR (a.first_name = b.first_name AND a.birth_year = b.birth_year AND a.zip_code = b.zip_code AND a.first_name IS NOT NULL AND a.zip_code IS NOT NULL)
                  OR (a.first_name = b.first_name AND a.birth_year = b.birth_year AND a.res_street_address = b.res_street_address AND a.res_street_address IS NOT NULL)
                  OR (a.first_name = b.first_name AND a.last_name = b.last_name AND a.res_street_address = b.res_street_address AND a.res_street_address IS NOT NULL)
              )
        ),
        scored AS (
            SELECT
                unique_id_l, unique_id_r, source_dataset_l, source_dataset_r,
                (
                    -8.0
                    + CASE WHEN jw_first >= 0.92 THEN 2.8 WHEN jw_first >= 0.85 THEN 1.5 ELSE -2.5 END
                    + CASE WHEN jw_last >= 0.92 THEN 3.0 WHEN jw_last >= 0.85 THEN 1.6 ELSE -1.2 END
                    + CASE WHEN jw_mid >= 0.90 THEN 1.4 ELSE -0.2 END
                    + CASE WHEN eq_yob = 1 THEN 3.5 ELSE -1.2 END
                    + CASE WHEN jw_addr >= 0.90 THEN 4.2 WHEN jw_addr >= 0.80 THEN 2.4 ELSE -0.5 END
                    + CASE WHEN eq_zip = 1 THEN 2.0 ELSE -0.4 END
                    + CASE WHEN eq_gender = 1 THEN 0.8 ELSE -2.0 END
                ) AS logit_score
            FROM candidates
        )
        SELECT
            unique_id_l, unique_id_r, source_dataset_l, source_dataset_r,
            ROUND(1.0 / (1.0 + EXP(-logit_score)), 6) AS match_probability,
            'fs_sql_compound' AS match_key
        FROM scored
        WHERE 1.0 / (1.0 + EXP(-logit_score)) >= 0.50
        """
    )
    pair_count = int(conn.execute("SELECT COUNT(*) FROM ml_out.ncvr_splink_pairs").fetchone()[0])
    return "duckdb_fellegi_sunter_fallback", None, pair_count, round(time.perf_counter() - t0, 3), None


def _analyze_errors_sql(conn: duckdb.DuckDBPyConnection, min_score: float) -> Dict[str, Any]:
    """Pure DuckDB SQL zero-PII error anatomy scaling cleanly to 1M+ rows."""
    sizes = conn.execute(
        """
        WITH pred_g AS (
            SELECT m.resolved_id, COUNT(*) AS sz, COUNT(DISTINCT t.truth_id) AS n_truth
            FROM idr_out.identity_resolved_membership_current m
            JOIN raw.ncvr_truth t ON m.entity_key = t.entity_key
            GROUP BY m.resolved_id
        ),
        true_g AS (
            SELECT t.truth_id, COUNT(*) AS sz, COUNT(DISTINCT m.resolved_id) AS n_pred
            FROM raw.ncvr_truth t
            JOIN idr_out.identity_resolved_membership_current m ON t.entity_key = m.entity_key
            GROUP BY t.truth_id
        )
        SELECT
            (SELECT COALESCE(MAX(sz), 0) FROM pred_g),
            (SELECT COALESCE(MAX(sz), 0) FROM true_g),
            (SELECT COUNT(*) FROM pred_g WHERE n_truth > 1),
            (SELECT COUNT(*) FROM true_g WHERE n_pred > 1)
        """
    ).fetchone()

    fp_row = conn.execute(
        """
        WITH norm_edges AS (
            SELECT
                CASE WHEN left_entity_key <= right_entity_key THEN left_entity_key ELSE right_entity_key END AS k1,
                CASE WHEN left_entity_key <= right_entity_key THEN right_entity_key ELSE left_entity_key END AS k2,
                MAX(CASE WHEN identifier_type != 'SPLINK_PROB' THEN 1 ELSE 0 END) AS has_det,
                MAX(CASE WHEN identifier_type = 'SPLINK_PROB' THEN 1 ELSE 0 END) AS has_splink
            FROM idr_out.identity_edges_current
            GROUP BY 1, 2
        ),
        fp_pairs AS (
            SELECT m1.entity_key AS k1, m2.entity_key AS k2
            FROM idr_out.identity_resolved_membership_current m1
            JOIN raw.ncvr_truth t1 ON m1.entity_key = t1.entity_key
            JOIN idr_out.identity_resolved_membership_current m2
              ON m1.resolved_id = m2.resolved_id AND m1.entity_key < m2.entity_key
            JOIN raw.ncvr_truth t2 ON m2.entity_key = t2.entity_key
            WHERE t1.truth_id != t2.truth_id
        )
        SELECT
            COUNT(*) AS total,
            COALESCE(SUM(CASE WHEN COALESCE(e.has_det, 0) = 1 THEN 1 ELSE 0 END), 0) AS det_fp,
            COALESCE(SUM(CASE WHEN COALESCE(e.has_det, 0) = 0 AND COALESCE(e.has_splink, 0) = 1 THEN 1 ELSE 0 END), 0) AS splink_fp,
            COALESCE(SUM(CASE WHEN COALESCE(e.has_det, 0) = 0 AND COALESCE(e.has_splink, 0) = 0 THEN 1 ELSE 0 END), 0) AS chain_fp
        FROM fp_pairs f
        LEFT JOIN norm_edges e ON f.k1 = e.k1 AND f.k2 = e.k2
        """
    ).fetchone()

    fn_row = conn.execute(
        f"""
        WITH norm_cand AS (
            SELECT
                CASE WHEN (source_dataset_l || ':' || unique_id_l) <= (source_dataset_r || ':' || unique_id_r)
                     THEN (source_dataset_l || ':' || unique_id_l)
                     ELSE (source_dataset_r || ':' || unique_id_r) END AS k1,
                CASE WHEN (source_dataset_l || ':' || unique_id_l) <= (source_dataset_r || ':' || unique_id_r)
                     THEN (source_dataset_r || ':' || unique_id_r)
                     ELSE (source_dataset_l || ':' || unique_id_l) END AS k2,
                MAX(match_probability) AS max_prob
            FROM ml_out.ncvr_splink_pairs
            GROUP BY 1, 2
        ),
        fn_pairs AS (
            SELECT t1.entity_key AS k1, t2.entity_key AS k2
            FROM raw.ncvr_truth t1
            JOIN idr_out.identity_resolved_membership_current m1 ON t1.entity_key = m1.entity_key
            JOIN raw.ncvr_truth t2 ON t1.truth_id = t2.truth_id AND t1.entity_key < t2.entity_key
            JOIN idr_out.identity_resolved_membership_current m2 ON t2.entity_key = m2.entity_key
            WHERE m1.resolved_id != m2.resolved_id
        )
        SELECT
            COUNT(*) AS total,
            COALESCE(SUM(CASE WHEN c.max_prob IS NOT NULL AND c.max_prob < {float(min_score)} THEN 1 ELSE 0 END), 0) AS below_thresh,
            COALESCE(SUM(CASE WHEN c.max_prob IS NOT NULL AND c.max_prob >= {float(min_score)} THEN 1 ELSE 0 END), 0) AS degree_cap,
            COALESCE(SUM(CASE WHEN c.max_prob IS NULL THEN 1 ELSE 0 END), 0) AS unblocked
        FROM fn_pairs f
        LEFT JOIN norm_cand c ON f.k1 = c.k1 AND f.k2 = c.k2
        """
    ).fetchone()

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
        "max_predicted_cluster_size": int(sizes[0]),
        "max_true_cluster_size": int(sizes[1]),
        "overmerged_clusters_total": int(sizes[2]),
        "split_entities_total": int(sizes[3]),
    }


def _eval_mode(runner: IDRRunner, evaluator: IDREvaluator, *, strict: bool, emit_gl2: bool, label: str = "") -> Tuple[Dict[str, Any], str]:
    t0 = time.perf_counter()
    res = runner.run(
        RunConfig(
            run_mode="FULL",
            strict=strict,
            skip_lenses=not emit_gl2,
            emit_profile_provenance=emit_gl2,
            emit_profile_quality=emit_gl2,
        )
    )
    rt = round(time.perf_counter() - t0, 3)
    if res.status != "SUCCESS":
        raise RuntimeError(f"IDR run failed (strict={strict}): {res.error_message}")
    ev = evaluator.evaluate_ground_truth("raw.ncvr_truth")
    if label:
        print(
            f"[ncvr] {label}: P={ev.get('precision'):.4f} R={ev.get('recall'):.4f} F1={ev.get('f1'):.4f} "
            f"edges={res.edges_created:,} in {rt:.2f}s",
            file=sys.stderr,
            flush=True,
        )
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
    }, res.run_id


def run_ncvr_benchmark(
    *,
    ncvr_dir: Optional[str | Path] = None,
    download_ncvr: bool = False,
    reuse_db: bool = False,
    counties: Sequence[str] = DEFAULT_COUNTIES,
    synthetic_voters: int = 250,
    seed: int = 42,
    matcher: str = "auto",
    min_score: float = 0.98,
    sweep_thresholds: Optional[List[float]] = None,
    db_path: str = ":memory:",
) -> Dict[str, Any]:
    """Run the 3-way NCVR temporal linkage benchmark + Splink parity + Golden Layer v2 + idr_context."""
    conn = duckdb.connect(db_path)
    adapter = DuckDBAdapter(conn)
    try:
        t_load = time.perf_counter()
        if reuse_db and adapter.table_exists("raw.ncvr_2020") and adapter.table_exists("raw.ncvr_current") and adapter.table_exists("raw.ncvr_truth"):
            SchemaManager(adapter).initialize(reset=True)
            n_a = int(conn.execute("SELECT COUNT(*) FROM raw.ncvr_2020").fetchone()[0])
            n_b = int(conn.execute("SELECT COUNT(*) FROM raw.ncvr_current").fetchone()[0])
            dataset_source = "ncvr_official_snapshots"
            print(f"[ncvr] Reusing cached DB: {n_a:,} (2020) + {n_b:,} (current) = {n_a + n_b:,} records", file=sys.stderr, flush=True)
        else:
            SchemaManager(adapter).initialize(reset=True)
            target_dir: Optional[Path] = None
            if download_ncvr:
                target_dir = Path(ncvr_dir) if ncvr_dir else Path(tempfile.gettempdir()) / "idr_ncvr"
                download_ncvr_snapshots(target_dir)
            elif ncvr_dir:
                target_dir = Path(ncvr_dir)

            if target_dir is not None and (target_dir / SNAPSHOT_2020_NAME).exists() and (target_dir / SNAPSHOT_CUR_NAME).exists():
                n_a, n_b = _load_official_ncvr(
                    conn, target_dir / SNAPSHOT_2020_NAME, target_dir / SNAPSHOT_CUR_NAME, counties=counties
                )
                dataset_source = "ncvr_official_snapshots"
            else:
                n_a, n_b = _seed_synthetic_ncvr(conn, n_voters=synthetic_voters, seed=seed)
                dataset_source = "ncvr_schema_synthetic"
        ingest_rt = round(time.perf_counter() - t_load, 3)

        matcher_backend, splink_ver, cand_pairs, matcher_rt, splink_native = generate_ncvr_pairs(
            conn, matcher=matcher, min_score=min_score
        )
        print(f"[ncvr] Scored {cand_pairs:,} pairs via {matcher_backend} in {matcher_rt:.2f}s", file=sys.stderr, flush=True)

        cfg = load_config(str(DEFAULT_CONFIG))
        for ext in cfg.get("external_edges") or []:
            ext["min_score"] = float(min_score)
        for lens in cfg.get("lenses") or []:
            if lens.get("id") == "hybrid_splink":
                lens["min_edge_score"] = float(min_score)
        apply_config_to_warehouse(adapter, cfg)

        runner = IDRRunner(adapter)
        evaluator = IDREvaluator(adapter)

        det_res, _ = _eval_mode(runner, evaluator, strict=True, emit_gl2=False, label="deterministic_only")

        adapter.execute("UPDATE idr_meta.rule SET is_active = FALSE")
        prob_res, _ = _eval_mode(runner, evaluator, strict=False, emit_gl2=False, label="probabilistic_only")
        prob_res["total_with_scoring_seconds"] = round(prob_res["runtime_seconds"] + matcher_rt, 3)

        sweep_out: Optional[List[Dict[str, Any]]] = None
        if sweep_thresholds:
            sweep_out = []
            keys = ("precision", "recall", "f1", "tp_pairs", "fp_pairs", "fn_pairs", "predicted_clusters")
            for th in sweep_thresholds:
                t = float(th)
                adapter.execute(f"UPDATE idr_meta.external_edge_source SET min_score = {t}")
                adapter.execute(f"UPDATE idr_meta.lens_definition SET min_edge_score = {t} WHERE lens_id = 'hybrid_splink'")
                adapter.execute("UPDATE idr_meta.rule SET is_active = FALSE")
                pm, _ = _eval_mode(runner, evaluator, strict=False, emit_gl2=False, label=f"sweep t={t:.2f} prob")
                adapter.execute("UPDATE idr_meta.rule SET is_active = TRUE")
                hm, _ = _eval_mode(runner, evaluator, strict=False, emit_gl2=False, label=f"sweep t={t:.2f} hyb")
                sweep_out.append(
                    {
                        "min_score": t,
                        "probabilistic_only": {k: pm[k] for k in keys},
                        "hybrid": {k: hm[k] for k in keys},
                    }
                )
            adapter.execute(f"UPDATE idr_meta.external_edge_source SET min_score = {float(min_score)}")
            adapter.execute(f"UPDATE idr_meta.lens_definition SET min_edge_score = {float(min_score)} WHERE lens_id = 'hybrid_splink'")

        adapter.execute("UPDATE idr_meta.rule SET is_active = TRUE")
        hybrid_res, hybrid_run_id = _eval_mode(runner, evaluator, strict=False, emit_gl2=True, label="hybrid_final")
        hybrid_res["total_with_scoring_seconds"] = round(hybrid_res["runtime_seconds"] + matcher_rt, 3)
        error_anatomy = _analyze_errors_sql(conn, min_score=float(min_score))

        stage_rows = conn.execute(
            "SELECT stage_name, duration_seconds_precise, rows_out FROM idr_out.stage_metrics WHERE run_id = ? ORDER BY stage_order",
            [hybrid_run_id],
        ).fetchall()
        stage_timing = [
            {"stage": str(r[0]), "duration_seconds": round(float(r[1] or 0.0), 3), "rows_out": int(r[2] or 0)}
            for r in stage_rows
        ]

        store = KnowledgeStore(DEFAULT_KB_DIR)
        store.ingest()
        kb_hits = store.search("hybrid_splink k-anonymity PII")
        boot = bootstrap_policy_from_warehouse(adapter, pack_id="ncvr_scale", domain="general", min_k_anonymity=25)
        pol = boot["policy"]
        pol_report = verify_policy(adapter, pol)
        metrics_res = query_golden_metrics(
            adapter,
            policy=pol,
            dimensions=["county"],
            metrics=["entity_count", "avg_completeness", "conflict_rate"],
            order_by="entity_count",
        )

        report: Dict[str, Any] = {
            "dataset_source": dataset_source,
            "counties": list(counties) if dataset_source == "ncvr_official_snapshots" else ["synthetic_2_counties"],
            "matcher_backend": matcher_backend,
            "splink_version": splink_ver,
            "duckdb_version": duckdb.__version__,
            "python_version": platform.python_version(),
            "records_2020": n_a,
            "records_current": n_b,
            "total_records": n_a + n_b,
            "ingest_runtime_seconds": ingest_rt,
            "candidate_pairs_scored": cand_pairs,
            "matcher_runtime_seconds": matcher_rt,
            "min_score": float(min_score),
            "modes": {
                "deterministic_only": det_res,
                "probabilistic_only": prob_res,
                "hybrid": hybrid_res,
            },
            "splink_native_clustering": splink_native,
            "error_anatomy": error_anatomy,
            "hybrid_stage_timing": stage_timing,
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
        if sweep_out is not None:
            report["threshold_sweep"] = sweep_out
        return report
    finally:
        adapter.close()


def format_markdown_summary(report: Dict[str, Any]) -> str:
    m = report["modes"]
    lines = [
        f"Dataset: `{report['dataset_source']}` ({report['total_records']:,} records: {report['records_2020']:,} + {report['records_current']:,})",
        f"Matcher backend: `{report['matcher_backend']}` ({report['candidate_pairs_scored']:,} scored pairs >= 0.50 in {report['matcher_runtime_seconds']}s, `min_score={report['min_score']}`)",
        "",
        "| Mode | Precision | Recall | F1 | TP | FP | FN | Predicted Clusters | True Clusters | Engine Runtime | Total Runtime |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for key, label in (
        ("deterministic_only", "Deterministic SQL (`--strict`)"),
        ("probabilistic_only", "Probabilistic (`external_edges` only)"),
        ("hybrid", "Hybrid (Deterministic + Probabilistic)"),
    ):
        r = m[key]
        tot = r.get("total_with_scoring_seconds", r["runtime_seconds"])
        lines.append(
            f"| {label} | {r['precision']:.4f} | {r['recall']:.4f} | {r['f1']:.4f} | "
            f"{r['tp_pairs']:,} | {r['fp_pairs']:,} | {r['fn_pairs']:,} | "
            f"{r['predicted_clusters']:,} | {r['true_clusters']:,} | {r['runtime_seconds']:.3f}s | {tot:.3f}s |"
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
    parser = argparse.ArgumentParser(description="Run 1M+ NCVR temporal identity resolution benchmark.")
    parser.add_argument("--ncvr-dir", default=None, help="Directory containing VR_Snapshot_20201103.zip and ncvoter_Statewide.zip")
    parser.add_argument("--download-ncvr", action="store_true", help="Download official NCSBE NCVR snapshots into --ncvr-dir or temp dir")
    parser.add_argument("--reuse-db", action="store_true", help="Reuse raw.ncvr_* tables already loaded in --db")
    parser.add_argument("--counties", default=",".join(DEFAULT_COUNTIES), help="Comma-separated NC county names (default: GUILFORD,FORSYTH)")
    parser.add_argument("--synthetic-voters", type=int, default=250, help="Voter count when using offline synthetic fallback")
    parser.add_argument("--seed", type=int, default=42, help="Random seed")
    parser.add_argument("--matcher", choices=["auto", "splink", "duckdb"], default="auto", help="Pair scoring backend")
    parser.add_argument("--min-score", type=float, default=0.98, help="Minimum external edge match_probability")
    parser.add_argument("--sweep", action="store_true", help="Run min_score threshold sweep (0.90..0.999)")
    parser.add_argument("--db", default=":memory:", help="DuckDB path (use disk-backed path for 1M+ runs)")
    parser.add_argument("--json", dest="json_output", action="store_true", help="Emit JSON report")
    args = parser.parse_args(argv)

    counties = [c.strip().upper() for c in args.counties.split(",") if c.strip()]
    report = run_ncvr_benchmark(
        ncvr_dir=args.ncvr_dir,
        download_ncvr=args.download_ncvr,
        reuse_db=args.reuse_db,
        counties=counties,
        synthetic_voters=args.synthetic_voters,
        seed=args.seed,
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
