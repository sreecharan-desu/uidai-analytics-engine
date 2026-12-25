from fastapi import APIRouter

from app.core.config import client_api_key, github_token, is_demo_mode

router = APIRouter()


@router.api_route("/health", methods=["GET", "HEAD"])
def health():
    """Liveness probe. Never requires credentials and never contacts storage."""
    storage_ready = bool(github_token())
    key_ready = bool(client_api_key())
    return {
        "status": "ok",
        "service": "civicflow",
        "mode": "demo" if is_demo_mode() else "ready",
        "public_site": True,
        "dataset_api": storage_ready and key_ready,
        "storage_configured": storage_ready,
        "client_key_configured": key_ready,
    }
