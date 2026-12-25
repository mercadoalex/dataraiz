"""Pruebas del entrenamiento: datos sintéticos con señal conocida.

No se prueba la exactitud sobre datos reales (eso es el reporte de `housing-train`),
sino que el pipeline arma el dataset, divide, entrena y que cada modelo aprende una
relación que existe de verdad en los datos.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("lightgbm")
pytest.importorskip("torch")

from housing_model.data import build_dataset, load_training_frame  # noqa: E402
from housing_model.evaluation import regression_metrics, trimmed_mape  # noqa: E402
from housing_model.lgbm_model import feature_importance, train_lgbm  # noqa: E402
from housing_model.split import train_val_test_split  # noqa: E402
from housing_model.torch_model import Preprocessor, train_torch  # noqa: E402


def _synthetic_gold(n: int = 600, seed: int = 0) -> pd.DataFrame:
    """Gold sintético: precio/m² depende de alcaldía y superficie, con ruido."""
    rng = np.random.default_rng(seed)
    municipios = np.array(["Benito Juárez", "Iztapalapa", "Miguel Hidalgo"])
    base = {"Benito Juárez": 55000, "Iztapalapa": 20000, "Miguel Hidalgo": 70000}
    muni = rng.choice(municipios, n)
    area = rng.uniform(50, 250, n)
    ptype = rng.choice(["departamento", "casa"], n)
    price_m2 = np.array([base[m] for m in muni]) * (1 + 0.1 * rng.standard_normal(n))
    price_m2 *= np.where(area > 150, 0.9, 1.0)  # inmuebles grandes, algo más baratos por m²
    return pd.DataFrame(
        {
            "operation": "venta",
            "property_type": ptype,
            "municipio": muni,
            # colonia_key normalizada, como la produce el pipeline real
            "colonia_key": pd.Series(muni).str.upper().to_numpy(),
            "area_built_m2": area,
            "area_land_m2": np.nan,
            "bedrooms": rng.integers(1, 5, n).astype(float),
            "bathrooms": rng.integers(1, 4, n).astype(float),
            "parking_spaces": rng.integers(0, 3, n).astype(float),
            "latitude": 19.4 + 0.05 * rng.standard_normal(n),
            "longitude": -99.16 + 0.05 * rng.standard_normal(n),
            "price_m2_mxn": price_m2,
            "ref_price_m2_mxn_base": price_m2,
            "qc_ok": True,
            "duplicate_of": pd.Series([pd.NA] * n, dtype="string"),
        }
    )


def test_load_training_frame_filters_population(tmp_path):
    df = _synthetic_gold(50)
    df.loc[0, "operation"] = "renta"
    df.loc[1, "property_type"] = "terreno"
    df.loc[2, "qc_ok"] = False
    df.loc[3, "duplicate_of"] = "otra"
    path = tmp_path / "gold.parquet"
    df.to_parquet(path)
    out = load_training_frame(str(path))
    assert len(out) == 46  # se descartan las 4 filas marcadas
    assert (out["operation"] == "venta").all()


def test_split_is_reproducible_and_disjoint():
    df = _synthetic_gold(300)
    a = train_val_test_split(df, seed=1)
    b = train_val_test_split(df, seed=1)
    for x, y in zip(a, b, strict=True):
        assert np.array_equal(x, y)
    all_idx = np.concatenate(a)
    assert len(all_idx) == len(np.unique(all_idx)) == 300


def test_lgbm_learns_location_signal():
    ds = build_dataset(_synthetic_gold(600))
    tr, va, te = train_val_test_split(_synthetic_gold(600), seed=0)
    model = train_lgbm(ds, tr, va, num_boost_round=200)
    metrics = regression_metrics(ds.price_m2[te], model.predict_price_m2(ds.X.iloc[te]))
    # Con señal clara, el error medio recortado debe ser bajo.
    assert metrics["mape_trim95"] < 0.15
    # La alcaldía debe estar entre las variables más usadas.
    assert "municipio" in feature_importance(model)


def test_torch_trains_and_predicts_in_sane_range():
    ds = build_dataset(_synthetic_gold(600))
    tr, va, _ = train_val_test_split(_synthetic_gold(600), seed=0)
    model = train_torch(ds, tr, va, epochs=30)
    preds = model.predict_price_m2(ds.X.iloc[va])
    # El recorte en log garantiza predicciones finitas y en un rango físicamente
    # posible. Tolerancia 1% por el redondeo float32 en la frontera del recorte.
    assert np.isfinite(preds).all()
    assert (preds >= np.exp(model.LOG_CLIP[0]) * 0.99).all()
    assert (preds <= np.exp(model.LOG_CLIP[1]) * 1.01).all()


def test_preprocessor_handles_unseen_categories():
    ds = build_dataset(_synthetic_gold(100))
    pp = Preprocessor.fit(ds.X, ds.categorical, ds.numeric)
    new = ds.X.iloc[:3].copy()
    new["municipio"] = new["municipio"].cat.add_categories("Zacatecas")
    new.iloc[0, new.columns.get_loc("municipio")] = "Zacatecas"  # no vista en fit
    cat, num = pp.transform(new)
    assert cat[0, pp.categorical.index("municipio")].item() == 0  # índice de desconocido
    assert np.isfinite(num.numpy()).all()


def test_trimmed_mape_ignores_worst_tail():
    y = np.array([100.0, 100, 100, 100])
    pred = np.array([110.0, 110, 110, 1000])  # el último es un error enorme
    assert trimmed_mape(y, pred, trim=0.25) == pytest.approx(0.1)
