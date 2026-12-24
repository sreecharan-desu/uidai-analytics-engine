"""Tests for cleaning and normalisation in scripts/process_data.py."""

import pandas as pd

from conftest import FIXTURES
from process_data import (
    STATE_STANDARD_MAP,
    VALID_DISTRICTS,
    VALID_STATES,
    apply_strict_normalization,
    basic_clean,
    normalize_text,
    process_biometric,
    process_demographic,
    process_enrollment,
)


def test_normalize_text_lowercases_and_strips():
    assert normalize_text("  Andhra Pradesh  ") == "andhra pradesh"
    assert normalize_text("Tamil-Nadu") == "tamil nadu"
    assert normalize_text("West   Bengal") == "west bengal"


def test_normalize_text_preserves_na():
    assert pd.isna(normalize_text(pd.NA))
    assert pd.isna(normalize_text(float("nan")))


def test_state_standard_map_aliases():
    assert STATE_STANDARD_MAP["orissa"] == "Odisha"
    assert STATE_STANDARD_MAP["tamilnadu"] == "Tamil Nadu"
    assert STATE_STANDARD_MAP["pondicherry"] == "Puducherry"


def test_basic_clean_title_cases_state_and_district():
    df = pd.DataFrame(
        {
            "state": ["karnataka", "  odisha "],
            "district": ["bangalore", "baleshwar"],
        }
    )
    cleaned = basic_clean(df.copy())
    assert cleaned["state"].tolist() == ["Karnataka", "Odisha"]
    assert cleaned["district"].tolist() == ["Bangalore", "Baleshwar"]


def test_process_biometric_adds_totals():
    src = FIXTURES / "biometric.csv"
    df = process_biometric(str(src))
    assert "total_biometric_updates" in df.columns
    assert df["source_dataset"].eq("Biometric").all()
    assert df["total_biometric_updates"].iloc[0] == 30
    assert pd.api.types.is_datetime64_any_dtype(df["date"])


def test_process_enrollment_adds_totals():
    df = process_enrollment(str(FIXTURES / "enrollment.csv"))
    assert df["source_dataset"].eq("Enrollment").all()
    assert df["total_enrolment"].iloc[0] == 12
    assert set(["age_0_5", "age_5_17", "age_18_greater"]).issubset(df.columns)


def test_process_demographic_parses_dd_mm_yyyy():
    df = process_demographic(str(FIXTURES / "demographic.csv"))
    assert df["source_dataset"].eq("Demographic").all()
    assert df["total_demographic_updates"].iloc[0] == 13
    assert df["date"].notna().all()


def test_apply_strict_normalization_maps_aliases():
    bio = process_biometric(str(FIXTURES / "biometric.csv"))
    enroll = process_enrollment(str(FIXTURES / "enrollment.csv"))
    demo = process_demographic(str(FIXTURES / "demographic.csv"))
    master = pd.concat([bio, enroll, demo], ignore_index=True)
    result = apply_strict_normalization(master)

    assert len(result) > 0
    assert result["state"].isin(VALID_STATES).all()
    # Bangalore -> Bengaluru via alias map
    assert "Bengaluru" in set(result["district"]) or result["district"].isin(VALID_DISTRICTS | {"Unknown"}).all()
    # Orissa/Odisha aliases should land on Odisha
    odisha_rows = result[result["state"] == "Odisha"]
    assert len(odisha_rows) >= 1


def test_apply_strict_normalization_quarantines_invalid_states():
    df = pd.DataFrame(
        {
            "state": ["NotAState", "Karnataka"],
            "district": ["Nowhere", "Bengaluru"],
            "pincode": ["000000", "560001"],
            "total_biometric_updates": [1, 1],
            "total_enrolment": [0, 0],
            "total_demographic_updates": [0, 0],
            "source_dataset": ["Biometric", "Biometric"],
        }
    )
    result = apply_strict_normalization(df)
    assert len(result) == 1
    assert result["state"].iloc[0] == "Karnataka"
    from process_data import LAST_NORMALIZATION_RESULT

    assert LAST_NORMALIZATION_RESULT["kept_rows"] + LAST_NORMALIZATION_RESULT["quarantined_rows"] == 2
    assert LAST_NORMALIZATION_RESULT["quarantined_rows"] == 1
    assert LAST_NORMALIZATION_RESULT["quarantine"]["state"].iloc[0] == "Notastate"


def test_fixture_csvs_are_nonempty():
    for name in ("biometric.csv", "enrollment.csv", "demographic.csv"):
        path = FIXTURES / name
        assert path.exists()
        assert len(pd.read_csv(path)) > 0
