"""Dataset loading and deterministic synthetic generator for Splink `historical_50k`.

Strictly separates ground-truth `cluster` IDs into `raw.historical_50k_truth` so zero
labels ever leak into `raw.historical_50k`, deterministic rules, or Splink training.
"""

from __future__ import annotations

import random
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import duckdb

EXPECTED_COLUMNS = (
    "unique_id",
    "full_name",
    "first_and_surname",
    "first_name",
    "surname",
    "dob",
    "birth_place",
    "postcode_fake",
    "occupation",
    "cluster",
)

SOURCE_TABLE_DDL = """
    unique_id VARCHAR,
    full_name VARCHAR,
    first_and_surname VARCHAR,
    first_name VARCHAR,
    surname VARCHAR,
    dob VARCHAR,
    birth_place VARCHAR,
    postcode_fake VARCHAR,
    occupation VARCHAR,
    updated_at TIMESTAMP
"""


def _corrupt_token(text: str, rng: random.Random) -> str:
    if len(text) < 4:
        return text
    mode = rng.choice(["transpose", "drop", "replace"])
    idx = rng.randint(1, len(text) - 2)
    if mode == "transpose":
        return text[:idx] + text[idx + 1] + text[idx] + text[idx + 2 :]
    if mode == "drop":
        return text[:idx] + text[idx + 1 :]
    return text[:idx] + rng.choice("aeiourstln") + text[idx + 1 :]


def _corrupt_dob(dob: str, rng: random.Random) -> str:
    parts = dob.split("-")
    if len(parts) != 3:
        return dob
    y, m, d = parts
    mode = rng.choice(["day", "month", "year"])
    if mode == "day":
        new_d = max(1, min(28, int(d) + rng.choice([-1, 1, 2])))
        return f"{y}-{m}-{new_d:02d}"
    if mode == "month":
        new_m = max(1, min(12, int(m) + rng.choice([-1, 1])))
        return f"{y}-{new_m:02d}-{d}"
    return f"{int(y) + rng.choice([-1, 1])}-{m}-{d}"


def _build_synthetic_historical_50k(
    n_entities: int = 200,
    seed: int = 42,
) -> List[Dict[str, Any]]:
    """Generate deterministic `historical_50k`-schema records with skewed cluster sizes."""
    rng = random.Random(seed)
    first_names = [
        "william", "henry", "thomas", "charles", "george", "john", "james", "edward",
        "robert", "richard", "mary", "elizabeth", "margaret", "anne", "catherine",
        "sarah", "jane", "alice", "helen", "clara", "arthur", "frederick", "albert",
        "francis", "walter", "joseph", "samuel", "alexander", "david", "daniel",
    ]
    surnames = [
        "smith", "wright", "taylor", "carter", "baker", "clark", "walker", "turner",
        "adams", "parker", "collins", "edwards", "stewart", "morris", "rogers",
        "cook", "morgan", "bell", "murphy", "bailey", "cooper", "richardson",
        "howard", "ward", "watson", "brooks", "kelly", "sanders", "price", "bennett",
    ]
    places = [
        "london", "manchester", "edinburgh", "dublin", "oxford", "cambridge",
        "bristol", "york", "birmingham", "glasgow", "leeds", "liverpool",
    ]
    occupations = [
        "writer", "politician", "painter", "physician", "composer", "scientist",
        "historian", "architect", "poet", "jurist", "merchant", "astronomer",
    ]
    base_ts = datetime(2026, 1, 1, 0, 0, 0)
    rows: List[Dict[str, Any]] = []

    for idx in range(1, n_entities + 1):
        cluster_id = f"Q{100000 + idx}"
        fn = rng.choice(first_names)
        sn = rng.choice(surnames)
        year = rng.randint(1720, 1945)
        month = rng.randint(1, 12)
        day = rng.randint(1, 28)
        dob = f"{year:04d}-{month:02d}-{day:02d}"
        place = rng.choice(places)
        pc_area = f"{chr(65 + rng.randint(0, 25))}{chr(65 + rng.randint(0, 25))}{rng.randint(1, 9)}"
        pc_in = f"{rng.randint(1, 9)}{chr(65 + rng.randint(0, 25))}{chr(65 + rng.randint(0, 25))}"
        postcode = f"{pc_area} {pc_in}"
        occupation = rng.choice(occupations)

        # Skewed multi-duplicate distribution: mostly 2..6, tail up to 12
        roll = rng.random()
        if roll < 0.15:
            size = 1
        elif roll < 0.65:
            size = rng.randint(2, 5)
        elif roll < 0.90:
            size = rng.randint(6, 8)
        else:
            size = rng.randint(9, 12)

        for dup in range(size):
            rec_fn = _corrupt_token(fn, rng) if (dup > 0 and rng.random() < 0.28) else fn
            rec_sn = _corrupt_token(sn, rng) if (dup > 0 and rng.random() < 0.25) else sn
            rec_dob = _corrupt_dob(dob, rng) if (dup > 0 and rng.random() < 0.22) else dob
            rec_place = None if (dup > 0 and rng.random() < 0.22) else place
            rec_pc = None if (dup > 0 and rng.random() < 0.24) else postcode
            if rec_pc and dup > 0 and rng.random() < 0.15:
                rec_pc = rec_pc[:-1] + chr(65 + rng.randint(0, 25))
            rec_occ = None if (dup > 0 and rng.random() < 0.18) else occupation
            if dup > 0 and rng.random() < 0.08:
                rec_fn = None

            full_name = " ".join(p for p in (rec_fn, rec_sn) if p) or None
            rows.append(
                {
                    "unique_id": f"{cluster_id}-{dup + 1}",
                    "full_name": full_name,
                    "first_and_surname": full_name,
                    "first_name": rec_fn,
                    "surname": rec_sn,
                    "dob": rec_dob,
                    "birth_place": rec_place,
                    "postcode_fake": rec_pc,
                    "occupation": rec_occ,
                    "cluster": cluster_id,
                    "updated_at": base_ts + timedelta(minutes=idx * 15 + dup),
                }
            )
    rng.shuffle(rows)
    return rows


def _load_official_splink_dataframe():
    """Load official `historical_50k` dataset from Splink 4 or Splink 5 APIs."""
    try:
        from splink import splink_datasets  # type: ignore[import-not-found]
    except ImportError:
        from splink.datasets import splink_datasets  # type: ignore[import-not-found]
    return splink_datasets.historical_50k


def seed_historical_50k_duckdb(
    conn: duckdb.DuckDBPyConnection,
    *,
    parquet_path: Optional[str] = None,
    synthetic_entities: Optional[int] = None,
    seed: int = 42,
    require_official: bool = False,
) -> Tuple[int, str]:
    """Populate `raw.historical_50k` (no label!) and `raw.historical_50k_truth`.

    Returns `(total_records, dataset_source_label)`.
    """
    conn.execute("CREATE SCHEMA IF NOT EXISTS raw")
    conn.execute("CREATE SCHEMA IF NOT EXISTS ml_out")

    if parquet_path is not None:
        p = Path(parquet_path).expanduser().resolve()
        if not p.is_file():
            raise FileNotFoundError(f"historical_50k parquet not found: {p}")
        esc = str(p).replace("'", "''")
        conn.execute(f"CREATE OR REPLACE TEMP TABLE _hist_raw AS SELECT * FROM read_parquet('{esc}')")
        source_label = f"parquet:{p.name}"
    elif synthetic_entities is not None:
        rows = _build_synthetic_historical_50k(n_entities=int(synthetic_entities), seed=seed)
        conn.execute(
            f"CREATE OR REPLACE TEMP TABLE _hist_raw ({SOURCE_TABLE_DDL}, cluster VARCHAR)"
        )
        conn.executemany(
            "INSERT INTO _hist_raw VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                (
                    r["unique_id"], r["full_name"], r["first_and_surname"],
                    r["first_name"], r["surname"], r["dob"], r["birth_place"],
                    r["postcode_fake"], r["occupation"], r["updated_at"], r["cluster"],
                )
                for r in rows
            ],
        )
        source_label = f"synthetic_historical_50k_{synthetic_entities}"
    else:
        try:
            df = _load_official_splink_dataframe()
            conn.register("_hist_df", df)
            conn.execute("CREATE OR REPLACE TEMP TABLE _hist_raw AS SELECT * FROM _hist_df")
            conn.unregister("_hist_df")
            source_label = "official_splink_historical_50k"
        except Exception:
            if require_official:
                raise
            rows = _build_synthetic_historical_50k(n_entities=200, seed=seed)
            conn.execute(
                f"CREATE OR REPLACE TEMP TABLE _hist_raw ({SOURCE_TABLE_DDL}, cluster VARCHAR)"
            )
            conn.executemany(
                "INSERT INTO _hist_raw VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (
                        r["unique_id"], r["full_name"], r["first_and_surname"],
                        r["first_name"], r["surname"], r["dob"], r["birth_place"],
                        r["postcode_fake"], r["occupation"], r["updated_at"], r["cluster"],
                    )
                    for r in rows
                ],
            )
            source_label = "synthetic_historical_50k_200"

    # Zero-leakage split: strictly strip `cluster` from source table
    cols = {r[0].lower() for r in conn.execute("DESCRIBE _hist_raw").fetchall()}
    updated_expr = (
        "COALESCE(CAST(updated_at AS TIMESTAMP), TIMESTAMP '2026-01-01 00:00:00')"
        if "updated_at" in cols
        else "TIMESTAMP '2026-01-01 00:00:00'"
    )
    conn.execute(
        f"""
        CREATE OR REPLACE TABLE raw.historical_50k AS
        SELECT
            CAST(unique_id AS VARCHAR) AS unique_id,
            NULLIF(TRIM(CAST(full_name AS VARCHAR)), '') AS full_name,
            NULLIF(TRIM(CAST(first_and_surname AS VARCHAR)), '') AS first_and_surname,
            NULLIF(TRIM(CAST(first_name AS VARCHAR)), '') AS first_name,
            NULLIF(TRIM(CAST(surname AS VARCHAR)), '') AS surname,
            NULLIF(TRIM(CAST(dob AS VARCHAR)), '') AS dob,
            NULLIF(TRIM(CAST(birth_place AS VARCHAR)), '') AS birth_place,
            NULLIF(TRIM(CAST(postcode_fake AS VARCHAR)), '') AS postcode_fake,
            NULLIF(TRIM(CAST(occupation AS VARCHAR)), '') AS occupation,
            {updated_expr} AS updated_at
        FROM _hist_raw
        """
    )
    conn.execute(
        """
        CREATE OR REPLACE TABLE raw.historical_50k_truth AS
        SELECT
            'historical_50k:' || CAST(unique_id AS VARCHAR) AS entity_key,
            CAST(cluster AS VARCHAR) AS truth_id
        FROM _hist_raw
        WHERE cluster IS NOT NULL
        """
    )
    conn.execute("DROP TABLE IF EXISTS _hist_raw")
    total = int(conn.execute("SELECT COUNT(*) FROM raw.historical_50k").fetchone()[0])
    return total, source_label
