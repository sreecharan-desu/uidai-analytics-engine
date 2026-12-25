"""Public pages, CORS policy, and demo-mode boot. No network, no credentials."""

from fastapi.testclient import TestClient

from app.core.config import DEFAULT_CORS_ORIGINS, get_cors_origins
from app.main import app

HOME_MARKERS = (b"Civicflow", b"District-level Aadhaar figures")
DASHBOARD_MARKERS = (b"Enrolment and update report", b"Civicflow Power BI report")
DOCS_MARKERS = (b"How the monthly tables are made", b"does not run on Vercel")


def _client() -> TestClient:
    return TestClient(app)


def test_homepage_dashboard_and_docs_are_public():
    client = _client()
    home = client.get("/")
    dashboard = client.get("/dashboard")
    slash = client.get("/dashboard/")
    docs = client.get("/docs")

    assert home.status_code == 200
    assert dashboard.status_code == 200
    assert slash.status_code == 200
    assert docs.status_code == 200
    assert dashboard.content == slash.content
    for marker in HOME_MARKERS:
        assert marker in home.content
    for marker in DASHBOARD_MARKERS:
        assert marker in dashboard.content
    for marker in DOCS_MARKERS:
        assert marker in docs.content


def test_public_pages_do_not_need_api_keys(monkeypatch):
    monkeypatch.delenv("DATA_GOV_API_KEY", raising=False)
    monkeypatch.delenv("GH_PAT", raising=False)
    monkeypatch.delenv("CLIENT_API_KEY", raising=False)
    client = _client()
    assert client.get("/").status_code == 200
    assert client.get("/dashboard").status_code == 200
    health = client.get("/api/health")
    head = client.head("/api/health")
    assert health.status_code == 200
    assert head.status_code == 200
    assert client.head("/dashboard").status_code == 200
    assert health.json()["status"] == "ok"
    assert health.json()["mode"] == "demo"


def test_dataset_route_without_storage_token_is_closed_not_crashed(monkeypatch):
    from app.core import config
    from app.api.v1.endpoints import datasets

    monkeypatch.setattr(config.settings, "CLIENT_API_KEY", "expected-value")
    monkeypatch.setattr(datasets, "GH_PAT", None)
    monkeypatch.delenv("GH_PAT", raising=False)
    monkeypatch.delenv("GH_TOKEN", raising=False)

    response = _client().get("/api/datasets/master", headers={"x-api-key": "expected-value"})
    assert response.status_code == 503
    assert b"dashboard remains available" in response.content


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
    monkeypatch.delenv("VERCEL_URL", raising=False)
    assert get_cors_origins() == ["https://preview.example"]

    monkeypatch.setenv("CORS_ORIGINS", "*")
    monkeypatch.delenv("VERCEL_URL", raising=False)
    assert get_cors_origins() == list(DEFAULT_CORS_ORIGINS)


def test_vercel_functions_key_matches_the_api_entrypoint():
    import json

    config = json.loads(open("vercel.json", encoding="utf-8").read())
    assert "api/index.py" in config["functions"]
    sources = {item["source"] for item in config["rewrites"]}
    assert "/" not in sources
    assert "/dashboard" in sources


def test_pyproject_declares_the_fastapi_runtime():
    text = open("pyproject.toml", encoding="utf-8").read()
    assert "fastapi" in text
    assert "pandas" not in text
    assert "numpy" not in text


def test_runtime_requirements_exclude_the_etl_stack():
    packages = []
    for line in open("requirements.txt", encoding="utf-8"):
        stripped = line.strip()
        if stripped and not stripped.startswith("#"):
            packages.append(stripped.split(">", 1)[0].split("=", 1)[0].split("[", 1)[0])
    assert "pandas" not in packages
    assert "numpy" not in packages
    assert "fastapi" in packages
