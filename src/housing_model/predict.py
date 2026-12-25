"""Carga de artefactos y predicción, compartida por la API y por scripts.

Lee el `model_card.json` que deja `housing-train`, carga el modelo elegido (el
"best_model") y expone `predict_price_m2` sobre un DataFrame con las mismas
features del entrenamiento. Garantiza que la inferencia use exactamente la misma
preparación de datos que el entrenamiento.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd

from housing_model.data import CATEGORICAL_FEATURES, NUMERIC_FEATURES


@dataclass
class Predictor:
    model_card: dict
    numeric: list[str]
    categorical: list[str]
    _predict_fn: object  # callable(DataFrame) -> np.ndarray (precio/m²)

    @property
    def model_name(self) -> str:
        return self.model_card["best_model"]

    @property
    def model_version(self) -> str:
        return self.model_card["model_version"]

    @property
    def target(self) -> str:
        return self.model_card["target"]

    def feature_frame(self, rows: list[dict]) -> pd.DataFrame:
        """Arma el DataFrame de features con todas las columnas del entrenamiento.

        Las columnas ausentes en la petición quedan nulas; cada modelo sabe
        imputarlas (LightGBM nativamente, PyTorch con la media del entrenamiento).
        """
        df = pd.DataFrame(rows)
        for col in self.numeric:
            df[col] = pd.to_numeric(df.get(col), errors="coerce").astype("float64")
        for col in self.categorical:
            values = df[col] if col in df.columns else pd.Series(pd.NA, index=df.index)
            df[col] = values.astype("string").fillna("DESCONOCIDO").astype("category")
        return df[self.numeric + self.categorical]

    def predict_price_m2(self, rows: list[dict]) -> np.ndarray:
        return self._predict_fn(self.feature_frame(rows))


def load_predictor(model_dir: str | Path) -> Predictor:
    model_dir = Path(model_dir)
    card = json.loads((model_dir / "model_card.json").read_text("utf-8"))
    numeric = card["features"]["numeric"]
    categorical = card["features"]["categorical"]
    best = card["best_model"]

    if best == "lgbm":
        import lightgbm as lgb

        booster = lgb.Booster(model_file=str(model_dir / "model_lgbm.txt"))
        names = booster.feature_name()

        def predict_fn(X: pd.DataFrame) -> np.ndarray:
            return np.exp(booster.predict(X[names]))

    elif best == "torch":
        import joblib
        import torch

        from housing_model.torch_model import HousingPriceNet, TorchModel

        pp = joblib.load(model_dir / "preprocessor_torch.pkl")
        net = HousingPriceNet(pp.cardinalities(), len(pp.numeric))
        net.load_state_dict(torch.load(model_dir / "model_torch.pt", map_location="cpu"))
        net.eval()
        model = TorchModel(net=net, pp=pp)

        def predict_fn(X: pd.DataFrame) -> np.ndarray:
            return model.predict_price_m2(X)

    else:
        raise ValueError(f"best_model desconocido en model_card: {best!r}")

    # Verifica que el entrenamiento usó las mismas listas de features que el código.
    if set(numeric) - set(NUMERIC_FEATURES) or set(categorical) - set(CATEGORICAL_FEATURES):
        raise ValueError("model_card tiene features que el código no reconoce")

    return Predictor(
        model_card=card, numeric=numeric, categorical=categorical, _predict_fn=predict_fn
    )
