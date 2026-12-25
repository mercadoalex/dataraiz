"""API FastAPI del estimador de precio por m² en CDMX.

Diferencias con el app.py del spec original, que lo hacían frágil:
- una colonia desconocida no revienta con 500: el modelo la trata como categoría
  nueva y la respuesta avisa que se usó el nivel de alcaldía;
- valida la superficie (> 0) vía Pydantic;
- expone /health y la versión del modelo;
- carga el mejor modelo (LightGBM o PyTorch) según el model_card, no uno fijo.

Config por entorno:
    HOUSING_MODEL_DIR   carpeta con los artefactos de housing-train (por defecto 'models')
"""

from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException

from housing_api import __version__
from housing_api.schemas import HealthResponse, PredictionRequest, PredictionResponse
from housing_model.predict import Predictor, load_predictor

log = logging.getLogger(__name__)

_state: dict[str, Predictor | None] = {"predictor": None}


@asynccontextmanager
async def lifespan(app: FastAPI):
    model_dir = os.environ.get("HOUSING_MODEL_DIR", "models")
    try:
        _state["predictor"] = load_predictor(model_dir)
        card = _state["predictor"].model_card
        log.info("modelo cargado: %s v%s", card["best_model"], card["model_version"])
    except (FileNotFoundError, ValueError) as exc:
        # La API arranca sin modelo: /health y /predict responden 503 hasta que
        # haya artefactos. Útil si el contenedor se despliega antes de entrenar.
        log.warning("no se pudo cargar el modelo desde %s: %s", model_dir, exc)
        _state["predictor"] = None
    yield


app = FastAPI(
    title="CDMX Housing Price Estimator API",
    version=__version__,
    description="Estimación de precio por m² de inmuebles en la Ciudad de México.",
    lifespan=lifespan,
)


def _require_model() -> Predictor:
    predictor = _state["predictor"]
    if predictor is None:
        raise HTTPException(
            status_code=503, detail="Modelo no disponible; entrena con housing-train"
        )
    return predictor


@app.get("/health", response_model=HealthResponse)
def health() -> HealthResponse:
    predictor = _require_model()
    return HealthResponse(
        status="ok",
        modelo=predictor.model_name,
        version_modelo=predictor.model_version,
        target=predictor.target,
    )


@app.post("/predict", response_model=PredictionResponse)
def predict(req: PredictionRequest) -> PredictionResponse:
    predictor = _require_model()
    if req.property_type not in predictor.model_card["property_types"]:
        allowed = ", ".join(predictor.model_card["property_types"])
        raise HTTPException(status_code=422, detail=f"property_type debe ser uno de: {allowed}")

    from housing_ingestion import normalize as nz

    colonia_key = nz.colonia_key(req.colonia)
    row = {
        "property_type": req.property_type,
        "municipio": req.municipio,
        "colonia_key": colonia_key,
        "area_built_m2": req.superficie_m2,
        "area_land_m2": None,
        "bedrooms": req.bedrooms,
        "bathrooms": req.bathrooms,
        "parking_spaces": req.parking_spaces,
        "latitude": req.latitude,
        "longitude": req.longitude,
        "ref_vus_median_mxn_m2": None,
    }
    price_m2 = float(predictor.predict_price_m2([row])[0])

    advertencias: list[str] = []
    known_colonias = predictor.model_card.get("known_colonias")
    if known_colonias is not None and colonia_key not in known_colonias:
        advertencias.append(
            "La colonia no estaba en los datos de entrenamiento; la estimación se "
            "basa en la alcaldía y las demás características."
        )
    if req.latitude is None or req.longitude is None:
        advertencias.append("Sin coordenadas: la estimación es menos precisa.")

    base = predictor.model_card.get("shf_base_periodo", "trimestre base del SHF")
    return PredictionResponse(
        colonia=req.colonia,
        municipio=req.municipio,
        property_type=req.property_type,
        superficie_m2=req.superficie_m2,
        precio_estimado_m2=round(price_m2, 2),
        precio_estimado_total=round(price_m2 * req.superficie_m2, 2),
        base_temporal=base,
        modelo=predictor.model_name,
        version_modelo=predictor.model_version,
        advertencias=advertencias,
    )
