"""Entrena y compara los modelos sobre la tabla gold, y guarda los artefactos.

Uso:
    housing-train --gold data/gold/listings/version=.../data.parquet --out models/

Entrena tres cosas sobre el mismo split:
- baseline: mediana de precio/m² por (alcaldía, tipo), como piso de comparación;
- LightGBM;
- PyTorch con embeddings.
Imprime métricas en test y guarda el mejor (por MAPE) más un reporte JSON.
"""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path

import joblib
import numpy as np
import pandas as pd

from housing_model import __version__
from housing_model.data import build_dataset, load_training_frame
from housing_model.evaluation import format_metrics, regression_metrics
from housing_model.lgbm_model import feature_importance, train_lgbm
from housing_model.split import train_val_test_split
from housing_model.torch_model import train_torch

log = logging.getLogger(__name__)


def _baseline_predict(df: pd.DataFrame, train_idx, eval_idx, price_m2) -> np.ndarray:
    """Mediana de precio/m² por (alcaldía, tipo), con respaldo a la mediana global."""
    tr = df.iloc[train_idx]
    key = tr["municipio"].astype("string").fillna("NA") + "|" + tr["property_type"].astype("string")
    medians = pd.Series(price_m2[train_idx]).groupby(key.to_numpy()).median()
    global_median = float(np.median(price_m2[train_idx]))
    ev = df.iloc[eval_idx]
    ev_muni = ev["municipio"].astype("string").fillna("NA")
    ev_key = ev_muni + "|" + ev["property_type"].astype("string")
    return ev_key.map(lambda k: medians.get(k, global_median)).to_numpy()


def run(gold_parquet: str, out_dir: str, seed: int = 42) -> dict:
    df = load_training_frame(gold_parquet)
    ds = build_dataset(df)
    df = df.iloc[: len(ds.X)].reset_index(drop=True)  # build_dataset puede filtrar
    log.info("Entrenamiento: %d filas, target=%s", len(ds.X), ds.target_col)

    train_idx, val_idx, test_idx = train_val_test_split(df, seed=seed)
    log.info("split: train=%d val=%d test=%d", len(train_idx), len(val_idx), len(test_idx))

    results: dict[str, dict] = {}

    base_pred = _baseline_predict(df, train_idx, test_idx, ds.price_m2)
    results["baseline"] = regression_metrics(ds.price_m2[test_idx], base_pred)

    lgbm = train_lgbm(ds, train_idx, val_idx, seed=seed)
    results["lgbm"] = regression_metrics(
        ds.price_m2[test_idx], lgbm.predict_price_m2(ds.X.iloc[test_idx])
    )

    torch_model = train_torch(ds, train_idx, val_idx, seed=seed)
    results["torch"] = regression_metrics(
        ds.price_m2[test_idx], torch_model.predict_price_m2(ds.X.iloc[test_idx])
    )

    for name in ["baseline", "lgbm", "torch"]:
        print(format_metrics(name, results[name]))

    best = min(["lgbm", "torch"], key=lambda m: results[m]["mape_trim95"])
    print(f"\nMejor modelo: {best} (MAPE95 {results[best]['mape_trim95']:.1%})")

    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    # Siempre se guardan ambos modelos, para poder comparar o cambiar sin reentrenar.
    import torch as _torch

    lgbm.booster.save_model(str(out / "model_lgbm.txt"))
    _torch.save(torch_model.net.state_dict(), out / "model_torch.pt")
    joblib.dump(torch_model.pp, out / "preprocessor_torch.pkl")

    # model_card.json: contrato entre el entrenamiento y la API. La API lee de aquí
    # qué modelo servir, qué features espera, el target y las métricas en test.
    model_card = {
        "model_version": __version__,
        "trained_at": pd.Timestamp.now(tz="UTC").isoformat(),
        "gold_parquet": gold_parquet,
        "target": ds.target_col,
        "n_rows": len(ds.X),
        "features": {"numeric": ds.numeric, "categorical": ds.categorical},
        "property_types": sorted(df["property_type"].unique().tolist()),
        "known_colonias": sorted(df["colonia_key"].dropna().astype(str).unique().tolist())
        if "colonia_key" in df.columns
        else None,
        "shf_base_periodo": (
            str(df["ref_shf_base_periodo"].dropna().iloc[0])
            if "ref_shf_base_periodo" in df.columns and df["ref_shf_base_periodo"].notna().any()
            else "sin ajuste SHF"
        ),
        "split": {"train": len(train_idx), "val": len(val_idx), "test": len(test_idx)},
        "metrics": results,
        "best_model": best,
        "lgbm_feature_importance": feature_importance(lgbm),
    }
    (out / "model_card.json").write_text(
        json.dumps(model_card, indent=2, ensure_ascii=False), "utf-8"
    )
    log.info("artefactos y model_card en %s", out)
    return model_card


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="housing-train", description=__doc__)
    parser.add_argument("--gold", required=True, help="Ruta al data.parquet de gold")
    parser.add_argument("--out", default="models", help="Carpeta de salida")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run(args.gold, args.out, args.seed)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
