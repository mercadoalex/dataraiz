"""División train/val/test reproducible y estratificada por alcaldía.

Estratificar por alcaldía asegura que el conjunto de prueba cubra toda la ciudad y
no, por azar, solo las colonias caras. Alcaldías con muy pocas filas caen al grupo
que les toque sin estratos vacíos.
"""

from __future__ import annotations

import numpy as np
import pandas as pd


def train_val_test_split(
    df: pd.DataFrame,
    stratify_col: str = "municipio",
    val_frac: float = 0.15,
    test_frac: float = 0.15,
    seed: int = 42,
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Devuelve índices (posicionales) de train, val y test."""
    rng = np.random.default_rng(seed)
    n = len(df)
    train_idx, val_idx, test_idx = [], [], []
    strata = df[stratify_col].astype("string").fillna("NA").to_numpy()
    positions = np.arange(n)
    for value in pd.unique(strata):
        group = positions[strata == value]
        rng.shuffle(group)
        n_test = int(round(len(group) * test_frac))
        n_val = int(round(len(group) * val_frac))
        test_idx.extend(group[:n_test])
        val_idx.extend(group[n_test : n_test + n_val])
        train_idx.extend(group[n_test + n_val :])
    return (
        np.sort(np.array(train_idx, dtype=int)),
        np.sort(np.array(val_idx, dtype=int)),
        np.sort(np.array(test_idx, dtype=int)),
    )
