"""Fail the monthly clean pipeline if outputs are empty or missing columns."""

from __future__ import annotations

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
    print(f"OK {label}: {len(df)} rows, columns present")
    return len(df)


def main() -> None:
    datasets_dir = os.environ.get("CLEAN_DATASETS_DIR", "public/datasets")
    master_path = os.environ.get("MASTER_DATASET_PATH", "public/master_dataset_final.csv")

    total_rows = 0
    for filename, required in REQUIRED_COLUMNS.items():
        path = os.path.join(datasets_dir, filename)
        total_rows += check_csv(path, required, filename)

    total_rows += check_csv(master_path, MASTER_REQUIRED, "master_dataset_final.csv")

    if total_rows == 0:
        _fail("all outputs empty")

    print(f"Data quality checks passed ({total_rows} total rows across outputs).")


if __name__ == "__main__":
    main()
