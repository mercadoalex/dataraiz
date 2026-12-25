"""Carga el conjunto de entrenamiento desde la tabla gold y define las features.

Qué filas entran (población del modelo):
- operación = venta (el modelo de precio de venta por m²),
- tipo = departamento o casa (lo que tiene volumen),
- `qc_ok` y sin duplicados (`duplicate_of` vacío),
- precio por m² ajustado por SHF disponible.

Target: `ref_price_m2_mxn_base` si existe (precio ajustado al trimestre base),
si no `price_m2_mxn`. Se entrena en escala logarítmica porque el precio tiene cola
larga y el error relativo importa más que el absoluto.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

TARGET_RAW = "price_m2_mxn"
TARGET_ADJUSTED = "ref_price_m2_mxn_base"

# Features numéricas (se imputan nulos) y categóricas (entran como categoría).
NUMERIC_FEATURES = [
    "area_built_m2",
    "area_land_m2",
    "bedrooms",
    "bathrooms",
    "parking_spaces",
    "latitude",
    "longitude",
    "ref_vus_median_mxn_m2",  # valor de suelo del catastro, si está
]
CATEGORICAL_FEATURES = ["property_type", "municipio", "colonia_key"]

ALLOWED_TYPES = ["departamento", "casa"]


@dataclass
class Dataset:
    X: pd.DataFrame
    y: np.ndarray  # log del precio por m²
    price_m2: np.ndarray  # precio por m² en MXN (sin log), para métricas legibles
    feature_names: list[str]
    numeric: list[str]
    categorical: list[str]
    target_col: str


def load_training_frame(gold_parquet: str) -> pd.DataFrame:
    df = pd.read_parquet(gold_parquet)
    mask = (
        (df["operation"] == "venta")
        & df["property_type"].isin(ALLOWED_TYPES)
        & df["qc_ok"]
        & df["duplicate_of"].isna()
    )
    return df[mask].reset_index(drop=True)


def build_dataset(df: pd.DataFrame) -> Dataset:
    target_col = TARGET_ADJUSTED if TARGET_ADJUSTED in df.columns else TARGET_RAW
    price = pd.to_numeric(df[target_col], errors="coerce")
    valid = price.notna() & (price > 0)
    df = df[valid].reset_index(drop=True)
    price = price[valid].to_numpy()

    numeric = [c for c in NUMERIC_FEATURES if c in df.columns]
    categorical = [c for c in CATEGORICAL_FEATURES if c in df.columns]

    X = pd.DataFrame(index=df.index)
    for col in numeric:
        X[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")
    for col in categorical:
        X[col] = df[col].astype("string").fillna("DESCONOCIDO").astype("category")

    return Dataset(
        X=X,
        y=np.log(price),
        price_m2=price,
        feature_names=numeric + categorical,
        numeric=numeric,
        categorical=categorical,
        target_col=target_col,
    )
