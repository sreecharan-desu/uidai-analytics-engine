"""Pipeline-level tests: date fallback, end-to-end merge, data-quality gate, retry helper."""

import subprocess

import pandas as pd
import pytest

import check_data_quality
import github_utils
from conftest import FIXTURES
from process_data import (
    apply_strict_normalization,
    integrate_datasets,
    process_demographic,
)


def test_demographic_iso_dates_fall_back_to_generic_parser(tmp_path):
    src = tmp_path / "demographic.csv"
    src.write_text(
        "date,state,district,pincode,demo_age_5_17,demo_age_17_\n"
        "2025-03-01,Karnataka,Bengaluru,560001,1,2\n"
        "2025-03-02,Karnataka,Bengaluru,560001,3,4\n"
    )
    df = process_demographic(str(src))
    assert df["date"].notna().all()
    assert df["date"].iloc[0] == pd.Timestamp("2025-03-01")


def test_missing_metric_columns_default_to_zero(tmp_path):
    src = tmp_path / "demographic.csv"
    src.write_text("date,state,district,pincode\n01-03-2025,Karnataka,Bengaluru,560001\n")
    df = process_demographic(str(src))
    assert df["total_demographic_updates"].iloc[0] == 0


def test_unmapped_state_keeps_title_cased_value_and_is_then_dropped():
    df = pd.DataFrame(
        {
            "state": ["atlantis"],
            "district": ["nowhere"],
            "pincode": ["000000"],
            "total_biometric_updates": [1],
            "total_enrolment": [0],
            "total_demographic_updates": [0],
            "source_dataset": ["Biometric"],
        }
    )
    assert apply_strict_normalization(df).empty


def test_integrate_datasets_builds_master(tmp_path, monkeypatch):
    data_dir = tmp_path / "public" / "datasets"
    data_dir.mkdir(parents=True)
    for name in ("biometric.csv", "enrollment.csv", "demographic.csv"):
        (data_dir / name).write_text((FIXTURES / name).read_text())
    monkeypatch.chdir(tmp_path)

    master = integrate_datasets()

    assert set(master["source_dataset"]) == {"Biometric", "Enrollment", "Demographic"}
    expected = (
        master["total_biometric_updates"] + master["total_enrolment"] + master["total_demographic_updates"]
    )
    assert (master["total_activity"] == expected).all()
    assert not master[["total_activity"]].isna().any().any()


def _write_outputs(tmp_path, drop_column=None, empty=None, master_rows=3, empty_date=False, invalid_date=False):
    for name, cols in check_data_quality.REQUIRED_COLUMNS.items():
        _write_csv(
            tmp_path / name,
            cols,
            drop_column if name == "biometric_full.csv" else None,
            name == empty,
            rows=1,
            empty_date=empty_date and name == "biometric_full.csv",
            invalid_date=invalid_date and name == "biometric_full.csv",
        )
    _write_csv(
        tmp_path / "master.csv",
        check_data_quality.MASTER_REQUIRED,
        None,
        False,
        rows=master_rows,
        empty_date=empty_date,
        invalid_date=invalid_date,
    )


def _write_csv(path, cols, drop, empty, rows=1, empty_date=False, invalid_date=False):
    cols = sorted(c for c in cols if c != drop)
    if empty:
        path.write_text(",".join(cols) + "\n")
        return
    written = []
    for _ in range(rows):
        values = []
        for col in cols:
            if col == "date":
                if empty_date:
                    values.append("")
                elif invalid_date:
                    values.append("not-a-date")
                else:
                    values.append("2024-01-15")
            elif col in {"state", "district", "source_dataset"}:
                values.append("Karnataka" if col == "state" else "Bengaluru" if col == "district" else "Biometric")
            else:
                values.append("1")
        written.append(",".join(values))
    path.write_text(",".join(cols) + "\n" + "\n".join(written) + "\n")


def _run_check(tmp_path, monkeypatch):
    monkeypatch.setenv("CLEAN_DATASETS_DIR", str(tmp_path))
    monkeypatch.setenv("MASTER_DATASET_PATH", str(tmp_path / "master.csv"))
    check_data_quality.main()


def test_data_quality_passes_on_valid_outputs(tmp_path, monkeypatch, capsys):
    _write_outputs(tmp_path)
    _run_check(tmp_path, monkeypatch)
    assert "Data quality checks passed" in capsys.readouterr().out


def test_data_quality_fails_on_missing_column(tmp_path, monkeypatch, capsys):
    _write_outputs(tmp_path, drop_column="pincode")
    with pytest.raises(SystemExit) as exc:
        _run_check(tmp_path, monkeypatch)
    assert exc.value.code == 1
    assert "pincode" in capsys.readouterr().err


def test_data_quality_fails_on_empty_output(tmp_path, monkeypatch):
    _write_outputs(tmp_path, empty="enrollment_full.csv")
    with pytest.raises(SystemExit):
        _run_check(tmp_path, monkeypatch)


def test_data_quality_fails_on_missing_file(tmp_path, monkeypatch):
    with pytest.raises(SystemExit):
        _run_check(tmp_path, monkeypatch)


def test_retry_command_retries_then_succeeds(monkeypatch):
    calls = []

    def fake_run(cmd, check):
        calls.append(cmd)
        if len(calls) < 3:
            raise subprocess.CalledProcessError(1, cmd)

    monkeypatch.setattr(github_utils.subprocess, "run", fake_run)
    monkeypatch.setattr(github_utils.time, "sleep", lambda _: None)
    assert github_utils.retry_command(["gh", "x"], max_retries=3) is True
    assert len(calls) == 3


def test_retry_command_gives_up(monkeypatch):
    def fake_run(cmd, check):
        raise subprocess.CalledProcessError(1, cmd)

    monkeypatch.setattr(github_utils.subprocess, "run", fake_run)
    monkeypatch.setattr(github_utils.time, "sleep", lambda _: None)
    assert github_utils.retry_command(["gh", "x"], max_retries=2) is False


def test_upload_to_release_skips_missing_file(tmp_path):
    assert github_utils.upload_to_release(str(tmp_path / "nope.csv")) is False
