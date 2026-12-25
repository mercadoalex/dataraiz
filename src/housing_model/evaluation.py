"""Métricas de regresión legibles para precio por m²."""

from __future__ import annotations

import numpy as np


def regression_metrics(y_true_mxn: np.ndarray, y_pred_mxn: np.ndarray) -> dict[str, float]:
    """Métricas en pesos por m² (no en log), que es lo que entiende el negocio.

    - MAE: error absoluto medio, en MXN/m².
    - MAPE: error porcentual absoluto medio; "me equivoco X% en promedio".
    - median_APE: la mediana del error porcentual, menos sensible a casos raros.
    - R2: fracción de la varianza explicada (en log, como se entrena).
    """
    y_true = np.asarray(y_true_mxn, dtype=float)
    y_pred = np.asarray(y_pred_mxn, dtype=float)
    ape = np.abs(y_pred - y_true) / y_true
    log_true, log_pred = np.log(y_true), np.log(y_pred)
    ss_res = np.sum((log_true - log_pred) ** 2)
    ss_tot = np.sum((log_true - log_true.mean()) ** 2)
    cutoff = np.quantile(ape, 0.95)
    return {
        "n": int(len(y_true)),
        "mae_mxn_m2": float(np.mean(np.abs(y_pred - y_true))),
        "mape": float(np.mean(ape)),
        "mape_trim95": float(ape[ape <= cutoff].mean()),
        "median_ape": float(np.median(ape)),
        "r2_log": float(1 - ss_res / ss_tot) if ss_tot > 0 else 0.0,
    }


def trimmed_mape(y_true_mxn: np.ndarray, y_pred_mxn: np.ndarray, trim: float = 0.05) -> float:
    """MAPE excluyendo el `trim` superior de errores.

    El MAPE normal lo dominan unos pocos anuncios con datos erróneos (superficie o
    precio mal capturados). El recortado refleja el desempeño en el grueso del
    mercado, que es donde un agente usará la estimación.
    """
    ape = np.abs(np.asarray(y_pred_mxn) - np.asarray(y_true_mxn)) / np.asarray(y_true_mxn)
    cutoff = np.quantile(ape, 1 - trim)
    return float(ape[ape <= cutoff].mean())


def format_metrics(name: str, m: dict[str, float]) -> str:
    return (
        f"{name:10s} n={m['n']:5d}  MAE={m['mae_mxn_m2']:9,.0f} MXN/m²  "
        f"MAPE={m['mape']:.1%}  MAPE95={m['mape_trim95']:.1%}  "
        f"medAPE={m['median_ape']:.1%}  R²(log)={m['r2_log']:.3f}"
    )
