from fastapi import APIRouter, Depends

from app.api.v1.endpoints.datasets import PROCESSED_DATASET_MAP, stream_from_github
from app.dependencies import validate_api_key

router = APIRouter()

@router.get("/powerbi", dependencies=[Depends(validate_api_key)])
async def get_powerbi_master_data():
    """
    Serves the pre-processed Master Dataset for PowerBI.
    
    Instead of processing 500MB+ of raw data on-the-fly (which timeouts),
    this endpoint streams the 'master_dataset_final.csv' which is 
    generated and verified by the Jupyter Notebook.
    """
    return await stream_from_github(PROCESSED_DATASET_MAP["master"], tag="dataset-latest")
