"""Fail the monthly clean pipeline if outputs are empty, undated, or lose rows."""

from __future__ import annotations

import json
import os
import sys

import pandas as pd

REQUIRED_COLUMNS = {
    "biometric_full.csv": {
        "date",
        "state",
        "district",
        "pincode",
        "bio_age_5_17",
        "bio_age_17_",
        "total_biometric_updates",
        "source_dataset",
    },
    "enrollment_full.csv": {
        "date",
        "state",
        "district",
        "pincode",
        "age_0_5",
        "age_5_17",
        "age_18_greater",
        "total_enrolment",
        "source_dataset",
    },
    "demographic_full.csv": {
        "date",
        "state",
        "district",
        "pincode",
        "demo_age_5_17",
        "demo_age_17_",
        "total_demographic_updates",
        "source_dataset",
    },
}

MASTER_REQUIRED = {
    "date",
    "state",
    "district",
    "pincode",
    "source_dataset",
    "total_activity",
}


def _fail(msg: str) -> None:
    print(f"DATA QUALITY FAIL: {msg}", file=sys.stderr)
    sys.exit(1)


def _parse_dates(series: pd.Series) -> pd.Series:
    """Parse output dates as ISO first, then day-first, without month-first guessing."""
    raw = series.astype(str).str.strip()
    parsed = pd.to_datetime(raw, format="%Y-%m-%d", errors="coerce")
    missing = parsed.isna()
    if missing.any():
        parsed.loc[missing] = pd.to_datetime(raw[missing], format="%d-%m-%Y", errors="coerce")
    missing = parsed.isna()
    if missing.any():
        parsed.loc[missing] = pd.to_datetime(raw[missing], format="ISO8601", errors="coerce")
    return parsed


def _check_dates(df: pd.DataFrame, label: str) -> None:
    if "date" not in df.columns:
        _fail(f"{label} missing date column")
    raw = df["date"]
    empty = raw.isna() | raw.astype(str).str.strip().isin({"", "nan", "NaT", "None", "<NA>"})
    if empty.any():
        _fail(f"{label} has {int(empty.sum())} missing or empty date(s)")
    parsed = _parse_dates(raw)
    invalid = parsed.isna()
    if invalid.any():
        _fail(f"{label} has {int(invalid.sum())} invalid date(s)")


def check_csv(path: str, required: set[str], label: str) -> int:
    if not os.path.exists(path):
        _fail(f"{label} missing at {path}")
    try:
        df = pd.read_csv(path)
    except pd.errors.EmptyDataError:
        _fail(f"{label} has zero rows (empty file)")
    if len(df) == 0:
        _fail(f"{label} has zero rows")
    missing = required - set(df.columns)
    if missing:
        _fail(f"{label} missing columns: {sorted(missing)}")
    _check_dates(df, label)
    print(f"OK {label}: {len(df)} rows, columns present")
    return len(df)


def _load_counts(datasets_dir: str) -> dict | None:
    path = os.path.join(datasets_dir, "processing_counts.json")
    if not os.path.exists(path):
        return None
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, json.JSONDecodeError) as exc:
        _fail(f"processing_counts.json is unreadable: {exc}")
    return None


def main() -> None:
    datasets_dir = os.environ.get("CLEAN_DATASETS_DIR", "public/datasets")
    master_path = os.environ.get("MASTER_DATASET_PATH", "public/master_dataset_final.csv")

    source_rows = 0
    for filename, required in REQUIRED_COLUMNS.items():
        path = os.path.join(datasets_dir, filename)
        source_rows += check_csv(path, required, filename)

    master_rows = check_csv(master_path, MASTER_REQUIRED, "master_dataset_final.csv")

    if source_rows == 0 or master_rows == 0:
        _fail("all outputs empty")

    if master_rows != source_rows:
        _fail(
            f"row-count loss: master has {master_rows} rows but source outputs sum to {source_rows}"
        )

    counts = _load_counts(datasets_dir)
    if counts is not None:
        input_rows = int(counts.get("input_rows", -1))
        kept_rows = int(counts.get("kept_rows", -1))
        quarantined_rows = int(counts.get("quarantined_rows", -1))
        recorded_master = int(counts.get("master_rows", kept_rows))
        if kept_rows + quarantined_rows != input_rows:
            _fail(
                "row-count loss: kept "
                f"{kept_rows} + quarantined {quarantined_rows} != input {input_rows}"
            )
        if recorded_master != master_rows or kept_rows != master_rows:
            _fail(
                f"row-count loss: master has {master_rows} rows but processing kept {kept_rows}"
            )
        quarantine_path = os.path.join(datasets_dir, "quarantine_invalid_states.csv")
        if quarantined_rows > 0:
            if not os.path.exists(quarantine_path):
                _fail("quarantine_invalid_states.csv missing while quarantined_rows > 0")
            quarantine_df = pd.read_csv(quarantine_path)
            if len(quarantine_df) != quarantined_rows:
                _fail(
                    "row-count loss: quarantine file has "
                    f"{len(quarantine_df)} rows but processing recorded {quarantined_rows}"
                )

    print(
        f"Data quality checks passed ({master_rows} master rows, {source_rows} source rows)."
    )


if __name__ == "__main__":
    main()
