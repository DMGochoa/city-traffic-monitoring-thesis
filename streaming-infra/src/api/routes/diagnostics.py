from fastapi import APIRouter
import os
import glob
from pprint import pformat
from delta import DeltaTable
from ..models import APIResponse
from . import spark, logger, RAW_EVENTS_PATH

router = APIRouter()

@router.get("/read", response_model=APIResponse)
async def test_read():
    """Endpoint de prueba para verificar la lectura de Delta Lake"""
    try:
        df = spark.read.format("parquet").load(RAW_EVENTS_PATH)
        
        sample_data = [row.asDict() for row in df.limit(5).collect()]
        total_rows = df.count()
        schema = str(df.schema)
        
        return APIResponse(
            status="success",
            data={
                "sample_data": sample_data,
                "total_rows": total_rows,
                "schema": schema,
                "path": RAW_EVENTS_PATH
            },
            message="Lectura exitosa del parquet"
        )
    except Exception as e:
        dir_exists = os.path.exists(RAW_EVENTS_PATH)
        dir_contents = os.listdir(RAW_EVENTS_PATH) if dir_exists else []
        
        return APIResponse(
            status="error",
            message=f"Error al leer parquet: {str(e)}",
            data={
                "error_type": type(e).__name__,
                "dir_exists": dir_exists,
                "dir_contents": dir_contents
            }
        )

@router.get("/files")
async def test_files():
    """Endpoint de prueba para verificar acceso al sistema de archivos"""
    try:
        raw_events_info = {
            "exists": os.path.exists(RAW_EVENTS_PATH),
            "is_dir": os.path.isdir(RAW_EVENTS_PATH),
            "permissions": oct(os.stat(RAW_EVENTS_PATH).st_mode)[-3:] if os.path.exists(RAW_EVENTS_PATH) else None,
            "owner": os.stat(RAW_EVENTS_PATH).st_uid if os.path.exists(RAW_EVENTS_PATH) else None
        }
        
        parquet_files = []
        if raw_events_info["exists"] and raw_events_info["is_dir"]:
            parquet_files = glob.glob(os.path.join(RAW_EVENTS_PATH, "*.parquet"))
        
        return APIResponse(
            status="success",
            data={
                "directory_info": raw_events_info,
                "parquet_files": [os.path.basename(f) for f in parquet_files],
                "absolute_path": os.path.abspath(RAW_EVENTS_PATH)
            }
        )
    except Exception as e:
        return APIResponse(
            status="error",
            message=str(e),
            data={"error_type": type(e).__name__}
        )

@router.get("/diagnose")
async def test_diagnose():
    """Endpoint de diagnóstico para verificar el acceso a datos"""
    try:
        logger.info(f"Iniciando diagnóstico para ruta: {RAW_EVENTS_PATH}")
        
        dir_exists = os.path.exists(RAW_EVENTS_PATH)
        logger.info(f"¿El directorio existe? {dir_exists}")
        
        if dir_exists:
            stats = os.stat(RAW_EVENTS_PATH)
            permissions = oct(stats.st_mode)[-3:]
            logger.info(f"Permisos del directorio: {permissions}")
            logger.info(f"Usuario propietario: {stats.st_uid}")
            logger.info(f"Grupo propietario: {stats.st_gid}")
            
            contents = os.listdir(RAW_EVENTS_PATH)
            logger.info(f"Contenido del directorio:\n{pformat(contents)}")
            
            parquet_files = glob.glob(os.path.join(RAW_EVENTS_PATH, "*.parquet"))
            logger.info(f"Número de archivos parquet encontrados: {len(parquet_files)}")
            
            delta_log_path = os.path.join(RAW_EVENTS_PATH, "_delta_log")
            if os.path.exists(delta_log_path):
                logger.info("Directorio _delta_log encontrado")
                delta_contents = os.listdir(delta_log_path)
                logger.info(f"Contenido de _delta_log:\n{pformat(delta_contents)}")
            
            if parquet_files:
                test_file = parquet_files[0]
                try:
                    with open(test_file, 'rb') as f:
                        f.read(1024)
                    logger.info(f"Prueba de lectura exitosa para: {os.path.basename(test_file)}")
                except Exception as e:
                    logger.error(f"Error al leer archivo parquet: {str(e)}")
            
            logger.info("Intentando leer con Spark...")
            df = spark.read.format("delta").load(RAW_EVENTS_PATH)
            count = df.count()
            logger.info(f"Lectura con Spark exitosa. Número de registros: {count}")
            sample = df.limit(1).collect()
            logger.info(f"Muestra de datos:\n{pformat(sample)}")
            
            return APIResponse(
                status="success",
                data={
                    "directory_exists": True,
                    "permissions": permissions,
                    "file_count": len(contents),
                    "parquet_count": len(parquet_files),
                    "record_count": count,
                    "sample_data": [row.asDict() for row in sample]
                }
            )
        else:
            logger.error(f"El directorio no existe: {RAW_EVENTS_PATH}")
            return APIResponse(
                status="error",
                message="El directorio no existe",
                data={"path": RAW_EVENTS_PATH}
            )
            
    except Exception as e:
        logger.error(f"Error en diagnóstico: {str(e)}", exc_info=True)
        return APIResponse(
            status="error",
            message=str(e),
            data={"error_type": type(e).__name__}
        )