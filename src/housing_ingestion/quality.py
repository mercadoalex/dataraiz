"""Reglas de calidad comunes a todas las fuentes (nivel nacional).

Las filas no se borran en silver: se marcan con columnas `qc_*` y `qc_ok`.
Así se puede auditar qué se descartó y por qué, y cambiar umbrales sin
volver a descargar nada. El filtrado ocurre al construir el set de entrenamiento.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from housing_ingestion.config import FxConfig, QualityConfig

# Para terrenos el precio por m2 se calcula sobre la superficie del terreno.
_LAND_BASED_TYPES = {"terreno"}

# Banderas informativas: se reportan pero no invalidan la fila (`qc_ok`).
# Sin coordenadas, la colonia sigue sirviendo para ubicar el inmueble.
INFORMATIONAL_FLAGS = {"qc_missing_coords"}


def price_m2_out_of_range(
    df: pd.DataFrame, ranges: dict[str, tuple[float, float]]
) -> pd.Series:
    """True donde el precio por m2 existe y cae fuera del rango de su operación."""
    bad = pd.Series(False, index=df.index)
    value = df["price_m2_mxn"]
    for operation, (lo, hi) in ranges.items():
        bad |= (df["operation"] == operation) & value.notna() & ~value.between(lo, hi)
    return bad.astype(bool)


def apply_quality(df: pd.DataFrame, quality: QualityConfig, fx: FxConfig) -> pd.DataFrame:
    out = df.copy()

    rate = out["currency"].map(fx.rates_to_mxn).astype("float64")
    has_price = out["price"].notna() & (out["price"] > 1)
    out["price_mxn"] = (out["price"] * rate).where(has_price).astype("float64")

    area = out["area_built_m2"].where(
        ~out["property_type"].isin(_LAND_BASED_TYPES), out["area_land_m2"]
    )
    lo_area, hi_area = quality.area_m2_range
    has_area = area.notna() & (area > 0)
    out["price_m2_mxn"] = (out["price_mxn"] / area.where(has_area)).astype("float64")

    out["qc_missing_price"] = ~has_price
    out["qc_missing_area"] = ~has_area
    out["qc_currency_unsupported"] = has_price & rate.isna()
    out["qc_area_out_of_range"] = has_area & ~area.between(lo_area, hi_area)

    out["qc_price_m2_out_of_range"] = price_m2_out_of_range(
        out, quality.price_m2_range_by_operation
    )

    lat, lon = out["latitude"], out["longitude"]
    has_coords = lat.notna() & lon.notna()
    b = quality.bbox
    inside = lat.between(b["lat_min"], b["lat_max"]) & lon.between(b["lon_min"], b["lon_max"])
    out["qc_missing_coords"] = ~has_coords
    out["qc_outside_bbox"] = has_coords & ~inside

    qc_cols = [c for c in out.columns if c.startswith("qc_")]
    blocking = [c for c in qc_cols if c not in INFORMATIONAL_FLAGS]
    out["qc_ok"] = ~np.logical_or.reduce([out[c].to_numpy(dtype=bool) for c in blocking])
    for c in [*qc_cols, "qc_ok"]:
        out[c] = out[c].astype(bool)
    return out
