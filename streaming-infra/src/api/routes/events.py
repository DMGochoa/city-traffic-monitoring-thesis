from fastapi import APIRouter, Query, HTTPException
from typing import Optional
from datetime import datetime, timedelta
from pyspark.sql.functions import col
from delta import DeltaTable
from ..models import APIResponse
from . import spark, RAW_EVENTS_PATH, SUSPICIOUS_EVENTS_PATH

router = APIRouter()

@router.get("/recent", response_model=APIResponse)
async def get_recent_events(
    minutes: int = Query(default=5, ge=1, le=60),
    camera_id: Optional[str] = None
):
    """Obtener eventos recientes"""
    try:
        time_limit = datetime.now() - timedelta(minutes=minutes)
        
        df = DeltaTable.forPath(spark, RAW_EVENTS_PATH).toDF()
        
        query = df.filter(col("timestamp") >= time_limit)
        if camera_id:
            query = query.filter(col("camera_id") == camera_id)
            
        events = [row.asDict() for row in query.collect()]
        
        return APIResponse(
            status="success",
            data={"events": events}
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/suspicious", response_model=APIResponse)
async def get_suspicious_events(
    minutes: int = Query(default=60, ge=1, le=1440),
    camera_id: Optional[str] = None
):
    """Obtener eventos sospechosos"""
    try:
        time_limit = datetime.now() - timedelta(minutes=minutes)
        
        df = DeltaTable.forPath(spark, SUSPICIOUS_EVENTS_PATH).toDF()
        
        query = df.filter(col("timestamp") >= time_limit)
        if camera_id:
            query = query.filter(col("camera_id") == camera_id)
            
        suspicious_events = [row.asDict() for row in query.collect()]
        
        return APIResponse(
            status="success",
            data={"suspicious_events": suspicious_events}
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))