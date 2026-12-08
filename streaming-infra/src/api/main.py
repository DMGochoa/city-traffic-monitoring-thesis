from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from .routes import router

app = FastAPI(
    title="Plate Recognition API",
    description="API para consultar eventos y estadísticas del sistema de reconocimiento de placas",
    version="1.0.0"
)

# Configurar CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # En producción, especificar los orígenes permitidos
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Incluir las rutas
app.include_router(router, prefix="/api/v1")

@app.get("/")
async def root():
    return {
        "message": "Plate Recognition API",
        "version": "1.0.0",
        "docs_url": "/docs"
    }