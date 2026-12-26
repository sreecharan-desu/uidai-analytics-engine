"""The public file route must only ever serve page assets from public/."""

import pytest
from fastapi.testclient import TestClient

from app import main


@pytest.mark.parametrize(
    "url",
    [
        "//etc/passwd",
        "/%2Fetc%2Fpasswd",
        "/..%2Frequirements.txt",
        "/%2e%2e/README.md",
        "/datasets/enrollment_full.csv",
    ],
)
def test_nothing_outside_public_is_served(url):
    response = TestClient(main.app).get(url)
    assert response.status_code == 404
    assert "root:" not in response.text


def test_data_files_and_links_out_of_public_are_refused(tmp_path, monkeypatch):
    public = tmp_path / "public"
    public.mkdir()
    (public / "page.html").write_text("ok")
    (public / "leak.csv").write_text("private")
    (tmp_path / "secret.txt").write_text("private")
    (public / "link.txt").symlink_to(tmp_path / "secret.txt")
    monkeypatch.setattr(main, "PUBLIC_DIR", str(public))

    assert main._existing_public_path("page.html")
    assert main._existing_public_path("leak.csv") is None
    assert main._existing_public_path("link.txt") is None
    assert main._existing_public_path(str(tmp_path / "secret.txt")) is None
