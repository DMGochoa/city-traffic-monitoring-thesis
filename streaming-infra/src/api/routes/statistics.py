from fastapi import APIRouter, Query, HTTPException
from typing import Optional
from datetime import datetime, timedelta
from pyspark.sql.functions import col, count, avg, when
from delta import DeltaTable
from ..models import APIResponse
from . import spark, RAW_EVENTS_PATH, STATISTICS_PATH

router = APIRouter()

@router.get("/window", response_model=APIResponse)
async def get_statistics(
    minutes: int = Query(default=60, ge=1, le=1440),
    camera_id: Optional[str] = None
):
    """Obtener estadísticas por ventana de tiempo"""
    try:
        time_limit = datetime.now() - timedelta(minutes=minutes)
        
        df = DeltaTable.forPath(spark, STATISTICS_PATH).toDF()
        
        query = df.filter(col("window.start") >= time_limit)
        if camera_id:
            query = query.filter(col("camera_id") == camera_id)
            
        stats = [
            {
                "window_start": row.window.start,
                "window_end": row.window.end,
                "camera_id": row.camera_id,
                "total_events": row.total_events,
                "avg_confidence": row.avg_confidence,
                "suspicious_events": row.suspicious_events
            }
            for row in query.collect()
        ]
        
        return APIResponse(
            status="success",
            data={"statistics": stats}
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/summary", response_model=APIResponse)
async def get_statistics_summary(
    minutes: int = Query(default=60, ge=1, le=1440)
):
    """Obtener resumen de estadísticas"""
    try:
        time_limit = datetime.now() - timedelta(minutes=minutes)
        
        df = DeltaTable.forPath(spark, RAW_EVENTS_PATH).toDF()
        
        summary = df.filter(col("timestamp") >= time_limit).agg(
            count("*").alias("total_events"),
            count(when(col("confidence") < 0.7, True)).alias("suspicious_events"),
            avg("confidence").alias("avg_confidence")
        ).collect()[0]
        
        cameras = df.filter(col("timestamp") >= time_limit) \
            .select("camera_id") \
            .distinct() \
            .rdd.flatMap(lambda x: x) \
            .collect()
        
        stats = {
            "start_time": time_limit,
            "end_time": datetime.now(),
            "total_events": summary.total_events,
            "suspicious_events": summary.suspicious_events,
            "cameras": cameras,
            "avg_confidence": float(summary.avg_confidence)
        }
        
        return APIResponse(
            status="success",
            data={"summary": stats}
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))