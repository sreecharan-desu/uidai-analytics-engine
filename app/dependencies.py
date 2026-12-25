import hmac

from fastapi import HTTPException, Request, status

from app.core.config import settings
from app.utils.logger import get_logger

logger = get_logger()


def _keys_match(provided: str, expected: str) -> bool:
    try:
        return hmac.compare_digest(provided.encode("utf-8"), expected.encode("utf-8"))
    except (TypeError, ValueError):
        return False


async def validate_api_key(request: Request):
    api_key = request.headers.get("x-api-key")
    expected = settings.CLIENT_API_KEY

    if not api_key or not expected or not _keys_match(api_key, expected):
        logger.warning("Unauthorized API access attempt")
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Unauthorized: Invalid or missing API Key")
    return api_key
