from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, FileResponse, RedirectResponse, HTMLResponse
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
import os

from app.core.config import get_cors_origins
from app.utils.logger import get_logger
from app.api.v1.api import api_router

logger = get_logger()

app = FastAPI(
    title="UIDAI Insights API",
    docs_url=None, 
    redoc_url=None
)

# The dashboard HTML is same-origin and does not call the API from the browser.
# Cross-origin reads are limited to the documented local and deployed hosts.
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
    # Check if Kill Switch is active via Env Var
    if os.getenv("KILL_SWITCH") == "true":
        return JSONResponse(
            status_code=503,
            content={
                "error": "Service Temporarily Suspended",
                "message": "The project has been paused to prevent excessive usage. Please contact the administrator."
            }
        )
    return await call_next(request)

@app.middleware("http")
async def add_security_headers(request: Request, call_next):
    response = await call_next(request)
    response.headers["X-Content-Type-Options"] = "nosniff"
    # response.headers["X-Frame-Options"] = "SAMEORIGIN" # Relaxed for better social preview compatibility
    response.headers["Content-Security-Policy"] = (
         "default-src 'self'; "
         "script-src 'self' 'unsafe-inline' https://cdn.jsdelivr.net https://cdnjs.cloudflare.com; "
         "style-src 'self' 'unsafe-inline' https://fonts.googleapis.com https://cdnjs.cloudflare.com; "
         "font-src 'self' https://fonts.gstatic.com https://cdnjs.cloudflare.com; "
         "img-src 'self' data: https:; "
         "connect-src 'self' https://*.vercel-analytics.com;"
         "frame-src 'self' https://app.powerbi.com;"
    )
    return response

# Routes
app.include_router(api_router, prefix="/api")

@app.get("/", response_class=HTMLResponse)
def read_root():
    return """
    <!DOCTYPE html>
    <html lang="en" prefix="og: http://ogp.me/ns#">
    <head>
        <meta charset="UTF-8">
        <title>UIDAI Ecosystem - Intelligence Hub</title>
        <meta property="og:type" content="website">
        <meta property="og:url" content="https://uidai.sreecharandesu.in/">
        <meta property="og:title" content="UIDAI Ecosystem - Intelligence Hub">
        <meta property="og:description" content="Policy-ready analysis of Aadhaar enrolment and update trends across India.">
        <meta property="og:image" content="https://uidai.sreecharandesu.in/og-image.png">
        <meta property="og:image:secure_url" content="https://uidai.sreecharandesu.in/og-image.png">
        <meta property="og:image:width" content="1200">
        <meta property="og:image:height" content="630">
        <meta property="og:site_name" content="UIDAI Data Bridge">
        <meta name="twitter:card" content="summary_large_image">
        <meta name="twitter:title" content="UIDAI Ecosystem - Intelligence Hub">
        <meta name="twitter:description" content="Policy-ready analysis of Aadhaar enrolment and update trends across India.">
        <meta name="twitter:image" content="https://uidai.sreecharandesu.in/og-image.png">
        <meta http-equiv="refresh" content="0; url=/dashboard">
        <script>window.location.href = "/dashboard";</script>
        <style>body { background: #0a0a0c; font-family: 'Courier Prime', monospace; color: #f2f2f3; display: flex; align-items: center; justify-content: center; height: 100vh; margin: 0; }</style>
    </head>
    <body>
        <div style="text-align: center;">
            <p>Initializing Secure Connection...</p>
        </div>
    </body>
    </html>
    """

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PUBLIC_DIR = os.path.join(BASE_DIR, "public")

def _dashboard_file():
    # On Vercel, static files in 'public' are often not available to the function
    # but are served by Vercel's CDN.
    # Try finding it locally first (for local dev).
    path = os.path.join(PUBLIC_DIR, "dashboard.html")
    if not os.path.exists(path):
        path = os.path.join("public", "dashboard.html")

    if os.path.exists(path):
        return FileResponse(path)

    # Fallback: Redirect to the static file hosted by Vercel
    return RedirectResponse(url="/dashboard.html")


@app.get("/dashboard")
@app.get("/dashboard/")
def dashboard():
    return _dashboard_file()

@app.get("/docs")
def custom_docs():
    path = os.path.join(PUBLIC_DIR, "docs.html")
    if not os.path.exists(path):
         path = os.path.join("public", "docs.html")
    if os.path.exists(path):
        return FileResponse(path)
    return RedirectResponse(url="/docs.html")

# Mount Public folder for /datasets/ downloads or other assets
if os.path.isdir(PUBLIC_DIR):
    app.mount("/", StaticFiles(directory=PUBLIC_DIR, html=True), name="public")
else:
    logger.warning("Public directory not found. Static files will not be served via FastAPI mount.")
