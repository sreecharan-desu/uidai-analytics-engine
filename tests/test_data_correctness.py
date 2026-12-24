"""Regression tests for reproduced public-data correctness defects.

All rows are synthetic. Tests never call data.gov.in or write GitHub releases.
"""

from __future__ import annotations

import importlib
import sys

import pandas as pd
import pytest
from fastapi.testclient import TestClient

from app.api.v1.endpoints import datasets
from app.core.config import settings
from process_data import LAST_NORMALIZATION_RESULT, apply_strict_normalization
import check_data_quality
import upload_to_github


def _row(state, district, pincode, **extra):
    payload = {
        "state": state,
        "district": district,
        "pincode": pincode,
        "total_biometric_updates": 1,
        "total_enrolment": 0,
        "total_demographic_updates": 0,
        "source_dataset": "Biometric",
    }
    payload.update(extra)
    return payload


def test_shared_district_keeps_valid_original_state():
    rows = [_row("Himachal Pradesh", "Bilaspur", "174001") for _ in range(5)]
    rows.append(_row("Chhattisgarh", "Bilaspur", "495001"))
    result = apply_strict_normalization(pd.DataFrame(rows))
    cg = result[result["pincode"].astype(str) == "495001"]
    assert len(cg) == 1
    assert cg["state"].iloc[0] == "Chhattisgarh"
    assert set(result["state"]) == {"Himachal Pradesh", "Chhattisgarh"}


def test_ambiguous_district_does_not_guess_invalid_state():
    rows = [
        _row("Himachal Pradesh", "Bilaspur", "174001"),
        _row("Chhattisgarh", "Bilaspur", "495001"),
        _row("NotAState", "Bilaspur", "999999"),
    ]
    result = apply_strict_normalization(pd.DataFrame(rows))
    assert "Notastate" not in set(result["state"])
    assert LAST_NORMALIZATION_RESULT["quarantined_rows"] == 1
    assert LAST_NORMALIZATION_RESULT["kept_rows"] + LAST_NORMALIZATION_RESULT["quarantined_rows"] == 3


def test_aurangabad_alias_is_scoped_to_maharashtra():
    df = pd.DataFrame(
        [
            _row("Maharashtra", "Aurangabad", "431001"),
            _row("Bihar", "Aurangabad", "824101"),
        ]
    )
    result = apply_strict_normalization(df)
    mh = result[result["state"] == "Maharashtra"]
    br = result[result["state"] == "Bihar"]
    assert len(mh) == 1 and len(br) == 1
    assert mh["district"].iloc[0] == "Chhatrapati Sambhajinagar"
    assert br["district"].iloc[0] == "Aurangabad"


def test_ambiguous_pincode_is_not_used_for_recovery():
    df = pd.DataFrame(
        [
            _row("Karnataka", "Bengaluru", "560001"),
            _row("Karnataka", "Bengaluru", "560001"),
            _row("Kerala", "Ernakulam", "560001"),
            _row("Unknown", "Unknown", "560001"),
        ]
    )
    result = apply_strict_normalization(df)
    assert len(result) == 3
    assert set(result["state"]) == {"Karnataka", "Kerala"}
    assert LAST_NORMALIZATION_RESULT["quarantined_rows"] == 1
    quarantined = LAST_NORMALIZATION_RESULT["quarantine"]
    assert quarantined["state"].iloc[0] != "Karnataka"
    assert quarantined["district"].iloc[0] != "Bengaluru"


def test_invalid_states_are_quarantined_and_counts_reconcile():
    df = pd.DataFrame(
        [
            _row("Atlantis", "Nowhere", "000000"),
            _row("Karnataka", "Bengaluru", "560001"),
        ]
    )
    result = apply_strict_normalization(df)
    assert len(result) == 1
    assert LAST_NORMALIZATION_RESULT["input_rows"] == 2
    assert LAST_NORMALIZATION_RESULT["kept_rows"] == 1
    assert LAST_NORMALIZATION_RESULT["quarantined_rows"] == 1
    assert (
        LAST_NORMALIZATION_RESULT["kept_rows"] + LAST_NORMALIZATION_RESULT["quarantined_rows"]
        == LAST_NORMALIZATION_RESULT["input_rows"]
    )


def _write_quality_outputs(tmp_path, master_rows=3, empty_date=False, invalid_date=False):
    from test_pipeline import _write_outputs

    _write_outputs(tmp_path, master_rows=master_rows, empty_date=empty_date, invalid_date=invalid_date)


def _run_quality(tmp_path, monkeypatch):
    monkeypatch.setenv("CLEAN_DATASETS_DIR", str(tmp_path))
    monkeypatch.setenv("MASTER_DATASET_PATH", str(tmp_path / "master.csv"))
    check_data_quality.main()


def test_quality_fails_on_empty_master_date(tmp_path, monkeypatch, capsys):
    _write_quality_outputs(tmp_path, empty_date=True)
    with pytest.raises(SystemExit) as exc:
        _run_quality(tmp_path, monkeypatch)
    assert exc.value.code == 1
    assert "date" in capsys.readouterr().err.lower()


def test_quality_fails_on_invalid_date(tmp_path, monkeypatch, capsys):
    _write_quality_outputs(tmp_path, invalid_date=True)
    with pytest.raises(SystemExit) as exc:
        _run_quality(tmp_path, monkeypatch)
    assert exc.value.code == 1
    assert "invalid date" in capsys.readouterr().err.lower()


def test_quality_fails_on_row_count_loss(tmp_path, monkeypatch, capsys):
    _write_quality_outputs(tmp_path, master_rows=1)
    with pytest.raises(SystemExit) as exc:
        _run_quality(tmp_path, monkeypatch)
    assert exc.value.code == 1
    assert "row-count loss" in capsys.readouterr().err


class _FakeResponse:
    def __init__(self, status_code=200, json_data=None, headers=None, body=b"col\n1\n"):
        self.status_code = status_code
        self._json = json_data
        self.headers = headers or {}
        self._body = body
        self.text = body.decode("utf-8", errors="replace") if isinstance(body, (bytes, bytearray)) else str(body)

    def json(self):
        return self._json

    async def aiter_bytes(self):
        if self._body:
            yield self._body

    async def aclose(self):
        return None


class _FakeAsyncClient:
    def __init__(self, handler, *args, **kwargs):
        self.handler = handler

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return None

    async def aclose(self):
        return None

    async def get(self, url, headers=None, timeout=None, params=None):
        return self.handler("GET", url, params)

    def build_request(self, method, url, headers=None):
        return {"method": method, "url": url, "headers": headers}

    async def send(self, request, stream=False):
        return self.handler(request["method"], request["url"], None)


def _install_fake_httpx(monkeypatch, handler):
    monkeypatch.setattr(datasets, "GH_PAT", "test-token")
    monkeypatch.setattr(datasets.httpx, "AsyncClient", lambda *args, **kwargs: _FakeAsyncClient(handler))


def test_master_download_returns_error_when_upstream_is_500(monkeypatch):
    monkeypatch.setattr(settings, "CLIENT_API_KEY", "expected-value")

    def handler(method, url, params):
        if "/releases/tags/" in url:
            return _FakeResponse(
                json_data={
                    "id": 1,
                    "assets_url": "https://api.github.com/repos/example/releases/1/assets",
                    "assets": [{"name": "master_dataset_final.csv", "url": "https://api.github.com/assets/1"}],
                }
            )
        if url.endswith("/assets/1") or url == "https://api.github.com/assets/1":
            return _FakeResponse(status_code=500, body=b"upstream failed")
        return _FakeResponse(status_code=404, body=b"missing")

    _install_fake_httpx(monkeypatch, handler)
    from app.main import app

    client = TestClient(app)
    response = client.get("/api/datasets/master", headers={"x-api-key": "expected-value"})
    assert response.status_code != 200
    assert response.status_code >= 400
    assert response.content != b""
    assert b"col" not in response.content


def test_asset_lookup_follows_pagination(monkeypatch):
    monkeypatch.setattr(settings, "CLIENT_API_KEY", "expected-value")
    page_one = [{"name": f"other-{i}.csv", "url": f"https://api.github.com/assets/other-{i}"} for i in range(100)]

    def handler(method, url, params):
        if "/releases/tags/" in url:
            return _FakeResponse(
                json_data={
                    "id": 9,
                    "assets_url": "https://api.github.com/repos/example/releases/9/assets",
                    "assets": page_one[:30],
                }
            )
        if url.endswith("/assets") or "/releases/9/assets" in url:
            page = int((params or {}).get("page", 1))
            if page == 1:
                return _FakeResponse(
                    json_data=page_one,
                    headers={"Link": '<https://api.github.com/repos/example/releases/9/assets?page=2>; rel="next"'},
                )
            return _FakeResponse(
                json_data=[{"name": "master_dataset_final.csv", "url": "https://api.github.com/assets/master"}]
            )
        if url == "https://api.github.com/assets/master":
            return _FakeResponse(status_code=200, body=b"date,state\n2024-01-15,Karnataka\n")
        return _FakeResponse(status_code=404, body=b"missing")

    _install_fake_httpx(monkeypatch, handler)
    from app.main import app

    client = TestClient(app)
    response = client.get("/api/datasets/master", headers={"x-api-key": "expected-value"})
    assert response.status_code == 200
    assert b"Karnataka" in response.content


def _load_download_full(monkeypatch, tmp_path):
    monkeypatch.setenv("DATA_GOV_API_KEY", "x")
    monkeypatch.chdir(tmp_path)
    sys.modules.pop("scripts.download_full_data", None)
    return importlib.import_module("scripts.download_full_data")


def test_short_download_page_fails_and_does_not_report_completion(monkeypatch, tmp_path, capsys):
    mod = _load_download_full(monkeypatch, tmp_path)
    monkeypatch.setattr(mod, "upload_to_release", lambda *args, **kwargs: True)

    def fake_fetch(session, rid, offset, limit=10000, sort_order="asc"):
        if offset == 0:
            records = [{"date": "01-01-2025", "state": "Karnataka", "district": "Bengaluru", "pincode": 560001}] * 10
            return records, 25
        records = [{"date": "01-01-2025", "state": "Karnataka", "district": "Bengaluru", "pincode": 560001}] * 5
        return records, 25

    monkeypatch.setattr(mod, "fetch_chunk", fake_fetch)
    with pytest.raises(Exception, match="Short download page|incomplete"):
        mod.download_resource(None, "enrollment", "rid")
    output = tmp_path / "public" / "datasets" / "enrollment.csv"
    assert not output.exists()
    assert "Download complete" not in capsys.readouterr().out


def test_upload_missing_files_exits_nonzero(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(upload_to_github, "upload_to_release", lambda *args, **kwargs: True)
    assert upload_to_github.upload_processed_data() is False


def test_query_param_api_key_is_rejected_on_master_route(monkeypatch):
    monkeypatch.setattr(settings, "CLIENT_API_KEY", "expected-value")
    from app.main import app

    client = TestClient(app)
    response = client.get("/api/datasets/master", params={"api_key": "expected-value"})
    assert response.status_code == 401
