import os
from typing import List, Optional

from dotenv import load_dotenv
from pydantic import BaseModel

load_dotenv()

# Same-origin dashboard hosts: local uvicorn/Docker and the live site.
DEFAULT_CORS_ORIGINS = (
    "http://localhost:8000",
    "http://127.0.0.1:8000",
    "https://uidai.sreecharandesu.in",
)


def get_cors_origins() -> List[str]:
    """Return allowed browser origins. Wildcard and credentialed CORS are rejected."""
    raw = os.getenv("CORS_ORIGINS", "").strip()
    origins: List[str] = []
    if raw:
        for part in raw.split(","):
            origin = part.strip().rstrip("/")
            if not origin or origin == "*":
                continue
            origins.append(origin)
    else:
        origins = list(DEFAULT_CORS_ORIGINS)

    vercel_url = os.getenv("VERCEL_URL", "").strip().rstrip("/")
    if vercel_url:
        preview = vercel_url if vercel_url.startswith("http") else f"https://{vercel_url}"
        if preview not in origins:
            origins.append(preview)
    return origins or list(DEFAULT_CORS_ORIGINS)


def github_token() -> Optional[str]:
    return os.getenv("GH_PAT") or os.getenv("GH_TOKEN") or None


def client_api_key() -> Optional[str]:
    value = os.getenv("CLIENT_API_KEY")
    return value or None


def is_demo_mode() -> bool:
    """Public pages stay up when storage or the client key is absent."""
    return not (github_token() and client_api_key())


class Settings(BaseModel):
    """Application configuration. Missing secrets never abort process start."""

    DATA_GOV_API_KEY: Optional[str] = os.getenv("DATA_GOV_API_KEY")
    CLIENT_API_KEY: Optional[str] = os.getenv("CLIENT_API_KEY")
    UPSTASH_REDIS_REST_URL: Optional[str] = os.getenv("UPSTASH_REDIS_REST_URL")
    UPSTASH_REDIS_REST_TOKEN: Optional[str] = os.getenv("UPSTASH_REDIS_REST_TOKEN")
    NODE_ENV: str = os.getenv("NODE_ENV", "development")

    RESOURCES: dict[str, str] = {
        "enrolment": "ecd49b12-3084-4521-8f7e-ca8bf72069ba",
        "demographic": "19eac040-0b94-49fa-b239-4f2fd8677d53",
        "biometric": "65454dab-1517-40a3-ac1d-47d4dfe6891c",
    }

    def validate_keys(self):
        required = ("DATA_GOV_API_KEY", "CLIENT_API_KEY", "UPSTASH_REDIS_REST_URL", "UPSTASH_REDIS_REST_TOKEN")
        missing = [name for name in required if not getattr(self, name)]

        if missing and self.NODE_ENV != "development":
            print(f"CRITICAL WARNING: Missing env vars: {', '.join(missing)}")


settings = Settings()
