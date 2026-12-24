"""API key dependency tests (no network, no external services)."""

import asyncio

import pytest
from fastapi import HTTPException

from app.core.config import settings
from app.dependencies import validate_api_key


class _Req:
    def __init__(self, headers=None, query=None):
        self.headers = headers or {}
        self.query_params = query or {}


def test_missing_key_is_rejected(monkeypatch):
    monkeypatch.setattr(settings, "CLIENT_API_KEY", "expected-value")
    with pytest.raises(HTTPException) as exc:
        asyncio.run(validate_api_key(_Req()))
    assert exc.value.status_code == 401


def test_wrong_key_is_rejected(monkeypatch):
    monkeypatch.setattr(settings, "CLIENT_API_KEY", "expected-value")
    with pytest.raises(HTTPException):
        asyncio.run(validate_api_key(_Req(headers={"x-api-key": "other"})))


def test_header_key_accepted_and_query_key_rejected(monkeypatch):
    monkeypatch.setattr(settings, "CLIENT_API_KEY", "expected-value")
    assert asyncio.run(validate_api_key(_Req(headers={"x-api-key": "expected-value"}))) == "expected-value"
    with pytest.raises(HTTPException) as exc:
        asyncio.run(validate_api_key(_Req(query={"api_key": "expected-value"})))
    assert exc.value.status_code == 401


def test_unset_server_key_rejects_empty_request(monkeypatch):
    monkeypatch.setattr(settings, "CLIENT_API_KEY", None)
    with pytest.raises(HTTPException):
        asyncio.run(validate_api_key(_Req()))
