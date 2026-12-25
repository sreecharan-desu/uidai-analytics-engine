"""Vercel Python function entry point for the existing project runtime.

This deployment currently builds `api/index.py`. Keep this file even when the
FastAPI preset can also load `app.main:app` or the root `main.py`.
"""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.main import app  # noqa: E402, F401
