"""Baseline con LightGBM. Objetivo en log(precio/m²).

LightGBM es un buen primer modelo para datos tabulares: maneja nulos y columnas
categóricas sin preprocesarlas, y entrena rápido. El PyTorch con embeddings debe
superar a este baseline para justificar su complejidad.
"""

from __future__ import annotations

from dataclasses import dataclass

import lightgbm as lgb
import numpy as np
import pandas as pd

from housing_model.data import Dataset


@dataclass
class LgbmModel:
    booster: lgb.Booster
    feature_names: list[str]
    categorical: list[str]

    def predict_log(self, X: pd.DataFrame) -> np.ndarray:
        return self.booster.predict(X[self.feature_names])

    def predict_price_m2(self, X: pd.DataFrame) -> np.ndarray:
        return np.exp(self.predict_log(X))


def _as_lgb(X: pd.DataFrame, categorical: list[str]) -> pd.DataFrame:
    out = X.copy()
    for col in categorical:
        out[col] = out[col].astype("category")
    return out


def train_lgbm(
    ds: Dataset,
    train_idx: np.ndarray,
    val_idx: np.ndarray,
    seed: int = 42,
    num_boost_round: int = 2000,
) -> LgbmModel:
    X = _as_lgb(ds.X, ds.categorical)
    train_set = lgb.Dataset(
        X.iloc[train_idx], label=ds.y[train_idx], categorical_feature=ds.categorical
    )
    val_set = lgb.Dataset(X.iloc[val_idx], label=ds.y[val_idx], reference=train_set)
    params = {
        "objective": "regression",
        "metric": "l2",
        "learning_rate": 0.03,
        "num_leaves": 31,
        "min_data_in_leaf": 20,
        "feature_fraction": 0.8,
        "bagging_fraction": 0.8,
        "bagging_freq": 1,
        "seed": seed,
        "verbose": -1,
    }
    booster = lgb.train(
        params,
        train_set,
        num_boost_round=num_boost_round,
        valid_sets=[val_set],
        callbacks=[lgb.early_stopping(100, verbose=False), lgb.log_evaluation(0)],
    )
    return LgbmModel(booster=booster, feature_names=ds.feature_names, categorical=ds.categorical)


def feature_importance(model: LgbmModel) -> dict[str, int]:
    gains = model.booster.feature_importance(importance_type="gain")
    names = model.booster.feature_name()
    pairs = sorted(zip(names, (int(g) for g in gains), strict=True), key=lambda kv: -kv[1])
    return dict(pairs)
