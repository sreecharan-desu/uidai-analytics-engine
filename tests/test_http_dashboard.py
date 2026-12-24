"""Dashboard routing and CORS policy. No network, no credentials, no release writes."""

from fastapi.testclient import TestClient

from app.core.config import DEFAULT_CORS_ORIGINS, get_cors_origins
from app.main import app

DASHBOARD_MARKERS = (b"UIDAI Ecosystem", b"Live Intelligence Report")


def _client() -> TestClient:
    return TestClient(app)


def test_dashboard_and_trailing_slash_serve_the_same_page():
    client = _client()
    plain = client.get("/dashboard")
    slash = client.get("/dashboard/")

    assert plain.status_code == 200
    assert slash.status_code == 200
    assert plain.content == slash.content
    for marker in DASHBOARD_MARKERS:
        assert marker in slash.content


def test_local_dashboard_does_not_need_api_keys(monkeypatch):
    monkeypatch.delenv("DATA_GOV_API_KEY", raising=False)
    monkeypatch.delenv("GH_PAT", raising=False)
    monkeypatch.delenv("CLIENT_API_KEY", raising=False)
    response = _client().get("/dashboard")
    assert response.status_code == 200
    assert b"Live Intelligence Report" in response.content


def test_cors_allows_documented_local_and_deployed_origins():
    client = _client()
    for origin in DEFAULT_CORS_ORIGINS:
        preflight = client.options(
            "/api/datasets/master",
            headers={
                "Origin": origin,
                "Access-Control-Request-Method": "GET",
                "Access-Control-Request-Headers": "x-api-key",
            },
        )
        assert preflight.status_code == 200
        assert preflight.headers.get("access-control-allow-origin") == origin
        assert preflight.headers.get("access-control-allow-credentials") != "true"

        page = client.get("/dashboard", headers={"Origin": origin})
        assert page.status_code == 200
        assert page.headers.get("access-control-allow-origin") == origin


def test_cors_rejects_unknown_origin_and_never_uses_wildcard():
    client = _client()
    origin = "https://evil.example"
    preflight = client.options(
        "/api/datasets/master",
        headers={
            "Origin": origin,
            "Access-Control-Request-Method": "GET",
            "Access-Control-Request-Headers": "x-api-key",
        },
    )
    assert preflight.headers.get("access-control-allow-origin") not in {"*", origin}

    page = client.get("/dashboard", headers={"Origin": origin})
    assert page.status_code == 200
    assert page.headers.get("access-control-allow-origin") not in {"*", origin}


def test_cors_origins_env_drops_wildcard(monkeypatch):
    monkeypatch.setenv("CORS_ORIGINS", "*, https://preview.example, *")
    assert get_cors_origins() == ["https://preview.example"]

    monkeypatch.setenv("CORS_ORIGINS", "*")
    assert get_cors_origins() == list(DEFAULT_CORS_ORIGINS)
