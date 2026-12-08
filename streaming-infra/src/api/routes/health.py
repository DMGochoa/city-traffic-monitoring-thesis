from fastapi import APIRouter
from ..models import APIResponse

router = APIRouter()

@router.get("/health")
async def health_check():
    """Verificar el estado de la API"""
    return APIResponse(status="success", message="API is running")