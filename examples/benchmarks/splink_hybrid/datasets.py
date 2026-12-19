"""Dataset loaders and deterministic offline fallback generators for FEBRL3 and FEBRL4."""

from __future__ import annotations

import csv
import math
import random
import re
import tempfile
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

_GIVEN_NAMES = [
    "amelia", "oliver", "charlotte", "liam", "isabella", "noah", "sophia", "lucas",
    "mia", "ethan", "harper", "mason", "evelyn", "logan", "abigail", "james",
    "emily", "benjamin", "elizabeth", "jacob", "avery", "michael", "ella", "elijah",
    "scarlett", "daniel", "grace", "henry", "chloe", "jackson", "victoria", "sebastian",
]
_SURNAMES = [
    "smith", "jones", "williams", "brown", "wilson", "taylor", "johnson", "white",
    "martin", "anderson", "thompson", "nguyen", "thomas", "walker", "harris", "lee",
    "ryan", "robinson", "kelly", "king", "patel", "chen", "davis", "miller",
    "moore", "jackson", "clark", "lewis", "young", "hall", "allen", "wright",
]
_STATES = ["nsw", "vic", "qld", "wa", "sa", "tas"]
_SUBURBS = [
    "parramatta", "geelong", "brisbane", "fremantle", "adelaide", "hobart",
    "newcastle", "ballarat", "goldcoast", "perth", "glenelg", "launceston",
]
_SEGMENTS = ["core", "growth", "enterprise"]
_FEBRL_ID_RE = re.compile(r"^rec-(\d+)-")
_FEBRL_BASE_URL = "https://raw.githubusercontent.com/J535D165/recordlinkage/master/recordlinkage/datasets/febrl"
_FEBRL4_FILES = ("dataset4a.csv", "dataset4b.csv")
_FEBRL3_FILE = "dataset3.csv"


def _extract_truth_id(rec_id: str) -> str:
    match = _FEBRL_ID_RE.match(rec_id.strip())
    return f"truth_{match.group(1)}" if match else rec_id.strip()


def _clean_str(val: Any, *, lower: bool = False) -> Optional[str]:
    """Normalize None, NaN, and blank/sentinel strings to SQL NULL (None)."""
    if val is None:
        return None
    if isinstance(val, float) and math.isnan(val):
        return None
    s = str(val).strip()
    if not s or s.lower() in {"nan", "none", "null"}:
        return None
    return s.lower() if lower else s


def _corrupt_string(val: str, rng: random.Random) -> str:
    if len(val) < 3:
        return val
    mode = rng.choice(["sub", "swap", "drop", "insert"])
    i = rng.randrange(1, len(val) - 1)
    if mode == "sub":
        repl = rng.choice("abcdefghijklmnopqrstuvwxyz")
        return val[:i] + repl + val[i + 1 :]
    if mode == "swap":
        return val[:i] + val[i + 1] + val[i] + val[i + 2 :]
    if mode == "drop":
        return val[:i] + val[i + 1 :]
    return val[:i] + rng.choice("aeiou") + val[i:]


def _corrupt_digits(val: str, rng: random.Random) -> str:
    if not val:
        return val
    idx = rng.randrange(len(val))
    alt = rng.choice([d for d in "0123456789" if d != val[idx]])
    return val[:idx] + alt + val[idx + 1 :]


def _make_base_record(i: int, rng: random.Random) -> Dict[str, Any]:
    given = rng.choice(_GIVEN_NAMES)
    surname = rng.choice(_SURNAMES)
    year = rng.randint(1950, 2002)
    month = rng.randint(1, 12)
    day = rng.randint(1, 28)
    dob = f"{year:04d}{month:02d}{day:02d}"
    postcode = f"{rng.randint(2000, 7999):04d}"
    state_idx = i % len(_STATES)
    state = _STATES[state_idx]
    suburb = _SUBURBS[state_idx + (6 if rng.random() < 0.5 else 0)]
    street_num = str(rng.randint(1, 250))
    address_1 = f"{street_num} {rng.choice(['main', 'high', 'park', 'george'])} st"
    gov_id = f"{1000000 + i * 101 + rng.randint(0, 9):07d}"
    return {
        "given_name": given,
        "surname": surname,
        "address_1": address_1,
        "suburb": suburb,
        "postcode": postcode,
        "state": state,
        "date_of_birth": dob,
        "soc_sec_id": gov_id,
        "customer_segment": _SEGMENTS[i % len(_SEGMENTS)],
        "marketing_opt_in": rng.random() < 0.80,
    }


def _corrupt_record(base: Dict[str, Any], rec_id: str, rng: random.Random, updated_at: str) -> Dict[str, Any]:
    p_id = rng.random()
    gov_id = base["soc_sec_id"]
    if p_id < 0.50:
        dup_gov_id: Optional[str] = gov_id
    elif p_id < 0.70:
        dup_gov_id = _corrupt_digits(gov_id, rng)
    else:
        dup_gov_id = None

    return {
        "rec_id": rec_id,
        "given_name": _corrupt_string(base["given_name"], rng) if rng.random() < 0.45 else base["given_name"],
        "surname": _corrupt_string(base["surname"], rng) if rng.random() < 0.35 else base["surname"],
        "address_1": _corrupt_string(base["address_1"], rng) if rng.random() < 0.30 else base["address_1"],
        "suburb": _corrupt_string(base["suburb"], rng) if rng.random() < 0.25 else base["suburb"],
        "postcode": _corrupt_digits(base["postcode"], rng) if rng.random() < 0.20 else base["postcode"],
        "state": base["state"],
        "date_of_birth": _corrupt_digits(base["date_of_birth"], rng) if rng.random() < 0.25 else base["date_of_birth"],
        "soc_sec_id": dup_gov_id,
        "customer_segment": base["customer_segment"],
        "marketing_opt_in": base["marketing_opt_in"],
        "updated_at": updated_at,
    }


def _build_synthetic_febrl4(
    n_entities: int, seed: int
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], List[Tuple[str, str]]]:
    """Generate deterministic FEBRL4-schema originals + realistically noisy duplicates."""
    rng = random.Random(seed)
    rows_a: List[Dict[str, Any]] = []
    rows_b: List[Dict[str, Any]] = []
    truth: List[Tuple[str, str]] = []

    for i in range(n_entities):
        base = _make_base_record(i, rng)
        rec_a = f"rec-{i}-org"
        rec_b = f"rec-{i}-dup-0"
        truth_id = f"truth_{i}"
        rows_a.append({"rec_id": rec_a, **base, "updated_at": "2026-01-01 00:00:00"})
        rows_b.append(_corrupt_record(base, rec_b, rng, "2026-01-02 00:00:00"))
        truth.append((f"febrl_a:{rec_a}", truth_id))
        truth.append((f"febrl_b:{rec_b}", truth_id))

    return rows_a, rows_b, truth


def _build_synthetic_febrl3(
    n_entities: int, seed: int
) -> Tuple[List[Dict[str, Any]], List[Tuple[str, str]]]:
    """Generate deterministic FEBRL3-schema multi-duplicate records (1..5 records per entity)."""
    rng = random.Random(seed)
    rows: List[Dict[str, Any]] = []
    truth: List[Tuple[str, str]] = []

    for i in range(n_entities):
        base = _make_base_record(i, rng)
        rec_org = f"rec-{i}-org"
        truth_id = f"truth_{i}"
        rows.append({"rec_id": rec_org, **base, "updated_at": "2026-01-01 00:00:00"})
        truth.append((f"febrl3:{rec_org}", truth_id))

        n_dups = rng.randint(0, 4)
        for d in range(n_dups):
            rec_dup = f"rec-{i}-dup-{d}"
            day = 2 + d
            rows.append(_corrupt_record(base, rec_dup, rng, f"2026-01-{day:02d} 00:00:00"))
            truth.append((f"febrl3:{rec_dup}", truth_id))

    return rows, truth


def download_febrl4_csvs(dest_dir: Path) -> Path:
    """Download official FEBRL4 CSVs (`dataset4a.csv`, `dataset4b.csv`) if not cached."""
    dest_dir.mkdir(parents=True, exist_ok=True)
    for fname in _FEBRL4_FILES:
        target = dest_dir / fname
        if not target.exists() or target.stat().st_size == 0:
            urllib.request.urlretrieve(f"{_FEBRL_BASE_URL}/{fname}", target)
    return dest_dir


def download_febrl3_csv(dest_dir: Path) -> Path:
    """Download official FEBRL3 CSV (`dataset3.csv`) if not cached."""
    dest_dir.mkdir(parents=True, exist_ok=True)
    target = dest_dir / _FEBRL3_FILE
    if not target.exists() or target.stat().st_size == 0:
        urllib.request.urlretrieve(f"{_FEBRL_BASE_URL}/{_FEBRL3_FILE}", target)
    return target


def _load_csv_rows(
    path: Path, source_prefix: str, default_ts: str, seed: int
) -> Tuple[List[Dict[str, Any]], List[Tuple[str, str]]]:
    rng = random.Random(seed)
    rows: List[Dict[str, Any]] = []
    truth: List[Tuple[str, str]] = []
    with path.open("r", encoding="utf-8", newline="") as fh:
        for idx, raw_row in enumerate(csv.DictReader(fh, skipinitialspace=True)):
            raw = {str(k).strip(): v for k, v in raw_row.items() if k is not None}
            rec_id = _clean_str(raw.get("rec_id"))
            if not rec_id:
                continue
            rows.append(
                {
                    "rec_id": rec_id,
                    "given_name": _clean_str(raw.get("given_name"), lower=True),
                    "surname": _clean_str(raw.get("surname"), lower=True),
                    "address_1": _clean_str(raw.get("address_1"), lower=True),
                    "suburb": _clean_str(raw.get("suburb"), lower=True),
                    "postcode": _clean_str(raw.get("postcode")),
                    "state": _clean_str(raw.get("state"), lower=True),
                    "date_of_birth": _clean_str(raw.get("date_of_birth")),
                    "soc_sec_id": _clean_str(raw.get("soc_sec_id")),
                    "customer_segment": _SEGMENTS[idx % len(_SEGMENTS)],
                    "marketing_opt_in": rng.random() < 0.80,
                    "updated_at": default_ts,
                }
            )
            truth.append((f"{source_prefix}:{rec_id}", _extract_truth_id(rec_id)))
    return rows, truth


def _dataframe_to_rows(
    df: Any, source_prefix: str, default_ts: str, seed: int
) -> Tuple[List[Dict[str, Any]], List[Tuple[str, str]]]:
    rng = random.Random(seed)
    rows: List[Dict[str, Any]] = []
    truth: List[Tuple[str, str]] = []
    for idx, (rec_id, rec) in enumerate(df.iterrows()):
        rid = _clean_str(rec_id)
        if not rid:
            continue
        rows.append(
            {
                "rec_id": rid,
                "given_name": _clean_str(rec.get("given_name"), lower=True),
                "surname": _clean_str(rec.get("surname"), lower=True),
                "address_1": _clean_str(rec.get("address_1"), lower=True),
                "suburb": _clean_str(rec.get("suburb"), lower=True),
                "postcode": _clean_str(rec.get("postcode")),
                "state": _clean_str(rec.get("state"), lower=True),
                "date_of_birth": _clean_str(rec.get("date_of_birth")),
                "soc_sec_id": _clean_str(rec.get("soc_sec_id")),
                "customer_segment": _SEGMENTS[idx % len(_SEGMENTS)],
                "marketing_opt_in": rng.random() < 0.80,
                "updated_at": default_ts,
            }
        )
        truth.append((f"{source_prefix}:{rid}", _extract_truth_id(rid)))
    return rows, truth


def _resolve_febrl4_pair(directory: Path) -> Optional[Tuple[Path, Path]]:
    for a_name, b_name in (("dataset4a.csv", "dataset4b.csv"), ("dataset_a.csv", "dataset_b.csv")):
        fa, fb = directory / a_name, directory / b_name
        if fa.exists() and fb.exists():
            return fa, fb
    return None


def load_febrl4_dataset(
    febrl4_dir: Optional[str | Path] = None,
    n_entities: int = 5000,
    seed: int = 42,
    download_febrl4: bool = False,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], List[Tuple[str, str]], str]:
    """Load official FEBRL4 via downloaded/local CSVs or `recordlinkage`, else synthetic fallback."""
    if download_febrl4:
        target_dir = Path(febrl4_dir) if febrl4_dir else Path(tempfile.gettempdir()) / "idr_febrl4"
        download_febrl4_csvs(target_dir)
        pair = _resolve_febrl4_pair(target_dir)
        if pair is None:
            raise RuntimeError(f"Downloaded FEBRL4 CSVs not found in {target_dir}")
        rows_a, tr_a = _load_csv_rows(pair[0], "febrl_a", "2026-01-01 00:00:00", seed)
        rows_b, tr_b = _load_csv_rows(pair[1], "febrl_b", "2026-01-02 00:00:00", seed + 1)
        return rows_a, rows_b, tr_a + tr_b, "febrl4_official_csv"

    if febrl4_dir:
        pair = _resolve_febrl4_pair(Path(febrl4_dir))
        if pair is not None:
            rows_a, tr_a = _load_csv_rows(pair[0], "febrl_a", "2026-01-01 00:00:00", seed)
            rows_b, tr_b = _load_csv_rows(pair[1], "febrl_b", "2026-01-02 00:00:00", seed + 1)
            return rows_a, rows_b, tr_a + tr_b, "febrl4_official_csv"

    if febrl4_dir is None and n_entities == 5000:
        try:
            from recordlinkage.datasets import load_febrl4  # type: ignore[import-not-found]

            df_a, df_b = load_febrl4()
            rows_a, tr_a = _dataframe_to_rows(df_a, "febrl_a", "2026-01-01 00:00:00", seed)
            rows_b, tr_b = _dataframe_to_rows(df_b, "febrl_b", "2026-01-02 00:00:00", seed + 1)
            return rows_a, rows_b, tr_a + tr_b, "febrl4_official_recordlinkage"
        except Exception:
            pass

    rows_a, rows_b, truth = _build_synthetic_febrl4(n_entities=n_entities, seed=seed)
    return rows_a, rows_b, truth, "febrl4_schema_synthetic"


def load_febrl3_dataset(
    febrl_dir: Optional[str | Path] = None,
    n_entities: int = 2000,
    seed: int = 42,
    download_febrl: bool = False,
) -> Tuple[List[Dict[str, Any]], List[Tuple[str, str]], str]:
    """Load official FEBRL3 via downloaded/local CSV or `recordlinkage`, else synthetic fallback."""
    if download_febrl:
        target_dir = Path(febrl_dir) if febrl_dir else Path(tempfile.gettempdir()) / "idr_febrl3"
        csv_path = download_febrl3_csv(target_dir)
        rows, truth = _load_csv_rows(csv_path, "febrl3", "2026-01-01 00:00:00", seed)
        return rows, truth, "febrl3_official_csv"

    if febrl_dir:
        csv_path = Path(febrl_dir) / _FEBRL3_FILE
        if csv_path.exists():
            rows, truth = _load_csv_rows(csv_path, "febrl3", "2026-01-01 00:00:00", seed)
            return rows, truth, "febrl3_official_csv"

    if febrl_dir is None and n_entities == 2000:
        try:
            from recordlinkage.datasets import load_febrl3  # type: ignore[import-not-found]

            df = load_febrl3()
            rows, truth = _dataframe_to_rows(df, "febrl3", "2026-01-01 00:00:00", seed)
            return rows, truth, "febrl3_official_recordlinkage"
        except Exception:
            pass

    rows, truth = _build_synthetic_febrl3(n_entities=n_entities, seed=seed)
    return rows, truth, "febrl3_schema_synthetic"
