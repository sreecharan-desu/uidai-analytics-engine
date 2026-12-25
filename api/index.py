"""Legacy Vercel entry point.

The FastAPI preset loads ``app.main:app``. This module remains so older
file-based ``/api`` routing can still import the same application.
"""

import os
import sys

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.main import app  # noqa: E402, F401
