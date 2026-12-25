"""Esquemas de petición y respuesta (Pydantic v2).

La predicción es el precio por m² ajustado al trimestre base del SHF (precios
comparables entre fechas). La respuesta incluye el precio total estimado, el m² y
un aviso cuando la colonia no estaba en el entrenamiento.
"""

from __future__ import annotations

from pydantic import BaseModel, Field


class PredictionRequest(BaseModel):
    colonia: str = Field(
        ..., description="Nombre de la colonia; si no se reconoce, se usa la alcaldía"
    )
    municipio: str = Field(..., description="Alcaldía (p. ej. 'Benito Juárez')")
    property_type: str = Field("departamento", description="departamento o casa")
    superficie_m2: float = Field(..., gt=0, le=20000, description="Superficie construida en m²")
    bedrooms: float | None = Field(None, ge=0, le=20)
    bathrooms: float | None = Field(None, ge=0, le=20)
    parking_spaces: float | None = Field(None, ge=0, le=20)
    latitude: float | None = Field(None, ge=-90, le=90)
    longitude: float | None = Field(None, ge=-180, le=180)

    model_config = {
        "json_schema_extra": {
            "example": {
                "colonia": "Roma Norte",
                "municipio": "Cuauhtémoc",
                "property_type": "departamento",
                "superficie_m2": 90,
                "bedrooms": 2,
                "bathrooms": 2,
                "parking_spaces": 1,
                "latitude": 19.41,
                "longitude": -99.16,
            }
        }
    }


class PredictionResponse(BaseModel):
    colonia: str
    municipio: str
    property_type: str
    superficie_m2: float
    precio_estimado_m2: float
    precio_estimado_total: float
    moneda: str = "MXN"
    base_temporal: str = Field(..., description="Trimestre base al que está referido el precio")
    modelo: str
    version_modelo: str
    advertencias: list[str] = Field(default_factory=list)


class HealthResponse(BaseModel):
    status: str
    modelo: str
    version_modelo: str
    target: str
