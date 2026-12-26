import os

from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse

from app.api.v1.api import api_router
from app.core.config import get_cors_origins
from app.utils.logger import get_logger

logger = get_logger()

app = FastAPI(
    title="Civicflow API",
    description="Authenticated access to cleaned Aadhaar enrolment and update tables.",
    docs_url=None,
    redoc_url=None,
)

# Public pages are static. Cross-origin reads stay limited to documented hosts.
# Credentials stay off; this is not a cookie-authenticated API.
app.add_middleware(
    CORSMiddleware,
    allow_origins=get_cors_origins(),
    allow_credentials=False,
    allow_methods=["GET", "HEAD", "OPTIONS"],
    allow_headers=["Accept", "Content-Type", "x-api-key"],
)


@app.middleware("http")
async def kill_switch_middleware(request: Request, call_next):
    if os.getenv("KILL_SWITCH") == "true":
        return JSONResponse(
            status_code=503,
            content={
                "error": "Service temporarily suspended",
                "message": "Civicflow is paused. The public pages will return when the service is restored.",
            },
        )
    return await call_next(request)


@app.middleware("http")
async def add_security_headers(request: Request, call_next):
    response = await call_next(request)
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
    response.headers["Content-Security-Policy"] = (
        "default-src 'self'; "
        "script-src 'self'; "
        "style-src 'self' 'unsafe-inline'; "
        "img-src 'self' data:; "
        "connect-src 'self'; "
        "frame-src 'self' https://app.powerbi.com; "
        "base-uri 'self'; "
        "form-action 'self'"
    )
    return response


app.include_router(api_router, prefix="/api")

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PUBLIC_DIR = os.path.join(BASE_DIR, "public")

# Only page assets are served. Data files such as CSV or JSON never are.
PUBLIC_EXTENSIONS = {".html", ".css", ".js", ".svg", ".png", ".ico", ".txt", ".xml", ".webmanifest"}


def _existing_public_path(name: str) -> str | None:
    """Resolve a file inside public/, or None. Rejects anything that lands outside it."""
    if os.path.splitext(name)[1].lower() not in PUBLIC_EXTENSIONS or "\x00" in name:
        return None
    root = os.path.realpath(PUBLIC_DIR)
    # realpath collapses "..", follows links, and an absolute name replaces root entirely.
    path = os.path.realpath(os.path.join(root, name))
    if path.startswith(root + os.sep) and os.path.isfile(path):
        return path
    return None


def _public_file(name: str):
    path = _existing_public_path(name)
    if path:
        return FileResponse(path)
    return RedirectResponse(url=f"/{name}")


@app.api_route("/", methods=["GET", "HEAD"], response_class=HTMLResponse)
def read_root():
    return _public_file("index.html")


@app.api_route("/dashboard", methods=["GET", "HEAD"])
@app.api_route("/dashboard/", methods=["GET", "HEAD"])
def dashboard():
    return _public_file("dashboard.html")


@app.api_route("/docs", methods=["GET", "HEAD"])
@app.api_route("/docs/", methods=["GET", "HEAD"])
def docs():
    return _public_file("docs.html")


@app.api_route("/favicon.ico", methods=["GET", "HEAD"], include_in_schema=False)
def favicon():
    return RedirectResponse(url="/favicon.svg", status_code=307)


@app.api_route("/{file_path:path}", methods=["GET", "HEAD"], include_in_schema=False)
def public_asset(file_path: str):
    """Serve public files locally. On Vercel the CDN already publishes public/."""
    if file_path.startswith("api/"):
        raise HTTPException(status_code=404, detail="Not Found")
    path = _existing_public_path(file_path)
    if path:
        return FileResponse(path)
    missing = _existing_public_path("404.html")
    if missing:
        return FileResponse(missing, status_code=404)
    raise HTTPException(status_code=404, detail="Not Found")


if not os.path.isdir(PUBLIC_DIR):
    logger.warning("Public directory not found. Static files will not be served via FastAPI.")
