from fastapi import APIRouter, HTTPException, Depends
from fastapi.responses import StreamingResponse
import httpx

from app.core.config import github_token
from app.dependencies import validate_api_key

router = APIRouter()

# Config
STORAGE_REPO = "sreecharan-desu/uidai-data-storage"
GH_PAT = github_token()

# Dataset Maps
PROCESSED_DATASET_MAP = {
    "biometric": "biometric_full.csv",
    "enrollment": "enrollment_full.csv",
    "enrolment": "enrollment_full.csv",
    "demographic": "demographic_full.csv",
    "master": "master_dataset_final.csv",
}

RAW_DATASET_MAP = {
    "biometric": "biometric.csv",
    "enrollment": "enrollment.csv",
    "enrolment": "enrollment.csv",
    "demographic": "demographic.csv",
}

ASSET_PAGE_SIZE = 100


def _next_link(link_header: str | None) -> str | None:
    if not link_header:
        return None
    for part in link_header.split(","):
        section = part.strip()
        if 'rel="next"' not in section and "rel=next" not in section:
            continue
        start = section.find("<")
        end = section.find(">")
        if start != -1 and end != -1 and end > start:
            return section[start + 1 : end]
    return None


async def _find_release_asset_url(client: httpx.AsyncClient, headers: dict, release: dict, filename: str) -> str | None:
    """Find an asset by name, following GitHub asset pagination."""
    for asset in release.get("assets") or []:
        if asset.get("name") == filename:
            return asset.get("url")

    assets_url = release.get("assets_url")
    if not assets_url:
        release_id = release.get("id")
        if not release_id:
            return None
        assets_url = f"https://api.github.com/repos/{STORAGE_REPO}/releases/{release_id}/assets"

    page = 1
    while True:
        resp = await client.get(
            assets_url,
            headers=headers,
            params={"per_page": ASSET_PAGE_SIZE, "page": page},
            timeout=30.0,
        )
        if resp.status_code != 200:
            print(f"GitHub API Error listing assets: {resp.text}")
            raise HTTPException(status_code=502, detail="Failed to list release assets.")
        payload = resp.json()
        assets = payload if isinstance(payload, list) else payload.get("assets", [])
        for asset in assets:
            if asset.get("name") == filename:
                return asset.get("url")
        next_url = _next_link(resp.headers.get("Link") or resp.headers.get("link"))
        if not assets:
            return None
        if next_url or len(assets) == ASSET_PAGE_SIZE:
            page += 1
            continue
        return None


async def stream_from_github(filename: str, tag: str):
    """Streams a file from a private GitHub release using async httpx."""
    token = GH_PAT or github_token()
    if not token:
        raise HTTPException(
            status_code=503,
            detail="Dataset storage is not configured on this deployment. The public dashboard remains available.",
        )

    headers = {"Authorization": f"token {token}", "Accept": "application/vnd.github.v3+json"}

    async with httpx.AsyncClient() as client:
        api_url = f"https://api.github.com/repos/{STORAGE_REPO}/releases/tags/{tag}"
        resp = await client.get(api_url, headers=headers, timeout=30.0)

        if resp.status_code != 200:
            print(f"GitHub API Error: {resp.text}")
            raise HTTPException(status_code=404, detail="Release not found.")

        release = resp.json()
        asset_url = await _find_release_asset_url(client, headers, release, filename)

        if not asset_url:
            raise HTTPException(status_code=404, detail=f"File '{filename}' not found in release '{tag}'.")

    stream_headers = headers.copy()
    stream_headers["Accept"] = "application/octet-stream"
    stream_client = httpx.AsyncClient(follow_redirects=True, timeout=httpx.Timeout(30.0, read=120.0))
    upstream = await stream_client.send(
        stream_client.build_request("GET", asset_url, headers=stream_headers),
        stream=True,
    )
    if upstream.status_code != 200:
        await upstream.aclose()
        await stream_client.aclose()
        raise HTTPException(
            status_code=502,
            detail=f"Upstream download failed with HTTP {upstream.status_code}.",
        )

    async def iterfile():
        try:
            async for chunk in upstream.aiter_bytes():
                yield chunk
        finally:
            await upstream.aclose()
            await stream_client.aclose()

    return StreamingResponse(
        iterfile(), media_type="text/csv", headers={"Content-Disposition": f'attachment; filename="{filename}"'}
    )


@router.get("/raw/{dataset_name}", dependencies=[Depends(validate_api_key)])
async def get_raw_dataset(dataset_name: str):
    """
    Streams the RAW (unprocessed) version of the requested dataset from Private GitHub Release.
    """
    clean_name = dataset_name.lower().replace(".csv", "")

    if clean_name not in RAW_DATASET_MAP:
        raise HTTPException(status_code=404, detail=f"Raw dataset '{dataset_name}' not found.")

    return await stream_from_github(RAW_DATASET_MAP[clean_name], tag="dataset-raw")


@router.get("/{dataset_name}", dependencies=[Depends(validate_api_key)])
async def get_processed_dataset(dataset_name: str):
    """
    Streams the LATEST PROCESSED version of the requested dataset from Private GitHub Release.
    """
    clean_name = dataset_name.lower().replace(".csv", "")

    if clean_name not in PROCESSED_DATASET_MAP:
        raise HTTPException(status_code=404, detail=f"Processed dataset '{dataset_name}' not found.")

    return await stream_from_github(PROCESSED_DATASET_MAP[clean_name], tag="dataset-latest")
