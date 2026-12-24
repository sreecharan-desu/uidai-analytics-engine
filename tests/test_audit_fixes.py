"""Regression tests for bugs found in the code audit (no network, no secrets)."""

import asyncio
import importlib
import os
import sys

import pandas as pd
import pytest
from fastapi import HTTPException

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(__file__)), "scripts"))

from app.api.v1.endpoints import datasets, integration  # noqa: E402
from app.core.config import settings  # noqa: E402
from app.dependencies import validate_api_key  # noqa: E402
from scripts.process_data import parse_dates  # noqa: E402


class _Req:
    def __init__(self, headers=None):
        self.headers = headers or {}
        self.query_params = {}


def test_raw_enrollment_maps_to_published_filename():
    # download_full_data.py uploads enrollment.csv, so the raw endpoint must ask for that name
    assert datasets.RAW_DATASET_MAP["enrollment"] == "enrollment.csv"
    assert datasets.RAW_DATASET_MAP["enrolment"] == "enrollment.csv"


def test_non_ascii_key_is_401_not_500(monkeypatch):
    monkeypatch.setattr(settings, "CLIENT_API_KEY", "expected-value")
    with pytest.raises(HTTPException) as exc:
        asyncio.run(validate_api_key(_Req(headers={"x-api-key": "café"})))
    assert exc.value.status_code == 401


def test_empty_server_key_never_authenticates(monkeypatch):
    monkeypatch.setattr(settings, "CLIENT_API_KEY", "")
    with pytest.raises(HTTPException):
        asyncio.run(validate_api_key(_Req(headers={"x-api-key": ""})))


def test_powerbi_endpoint_streams_private_master(monkeypatch):
    calls = []

    async def fake_stream(filename, tag):
        calls.append((filename, tag))
        return "ok"

    monkeypatch.setattr(integration, "stream_from_github", fake_stream)
    assert asyncio.run(integration.get_powerbi_master_data()) == "ok"
    assert calls == [("master_dataset_final.csv", "dataset-latest")]


def test_parse_dates_is_day_first_and_handles_mixed_formats():
    raw = pd.Series(["02-03-2025", "2025-03-04", "garbage", None])
    out = parse_dates(raw)
    assert out.iloc[0] == pd.Timestamp("2025-03-02")
    assert out.iloc[1] == pd.Timestamp("2025-03-04")
    assert out.iloc[2:].isna().all()


def _load_download_full(monkeypatch, tmp_path):
    monkeypatch.setenv("DATA_GOV_API_KEY", "x")
    monkeypatch.chdir(tmp_path)
    sys.modules.pop("scripts.download_full_data", None)
    return importlib.import_module("scripts.download_full_data")


def test_existing_file_not_complete_when_total_lookup_failed(monkeypatch, tmp_path):
    mod = _load_download_full(monkeypatch, tmp_path)
    f = tmp_path / "a.csv"
    f.write_text("a,b\n1,2\n")
    assert mod.check_existing_file(str(f), 0) is False
    assert mod.check_existing_file(str(f), 1) is True
    assert mod.check_existing_file(str(f), 5) is False


def test_large_download_raises_on_incomplete_phase(monkeypatch, tmp_path):
    mod = _load_download_full(monkeypatch, tmp_path)
    first = [{"date": "01-01-2025", "state": "a", "district": "b", "pincode": 1}]

    first_page = first * 10000

    def fake_fetch(session, rid, offset, limit=10000, sort_order="asc"):
        return (first_page, 6_000_000) if offset == 0 and sort_order == "asc" else ([], 0)

    monkeypatch.setattr(mod, "fetch_chunk", fake_fetch)
    with pytest.raises(Exception, match="incomplete"):
        mod.download_resource(None, "enrollment", "rid")
