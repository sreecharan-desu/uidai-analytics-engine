import hmac

from fastapi import Request, HTTPException, status
from app.core.config import settings
from app.utils.logger import get_logger

logger = get_logger()

async def validate_api_key(request: Request):
    api_key = request.headers.get("x-api-key") or request.query_params.get("api_key")
    
    expected = settings.CLIENT_API_KEY
    if not api_key or not expected or not hmac.compare_digest(api_key.encode(), expected.encode()):
        logger.warning("Unauthorized API access attempt")
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED, 
            detail="Unauthorized: Invalid or missing API Key"
        )
    return api_key
