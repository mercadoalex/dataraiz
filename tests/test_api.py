"""API de inferencia: se prueba contra un modelo LightGBM entrenado en el momento.

Entrenar un modelo diminuto con señal sintética es más fiel que simular el
predictor, porque ejercita el model_card real, el cargador y el manejo de
categorías desconocidas de punta a punta.
"""

from __future__ import annotations

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("lightgbm")

from fastapi.testclient import TestClient  # noqa: E402

from housing_model.data import build_dataset  # noqa: E402
from housing_model.lgbm_model import train_lgbm  # noqa: E402
from housing_model.split import train_val_test_split  # noqa: E402
from tests.test_model import _synthetic_gold  # noqa: E402


@pytest.fixture
def model_dir(tmp_path):
    """Entrena un LightGBM sobre datos sintéticos y escribe los artefactos + model_card."""
    import json

    df = _synthetic_gold(500)
    ds = build_dataset(df)
    tr, va, _ = train_val_test_split(df, seed=0)
    model = train_lgbm(ds, tr, va, num_boost_round=150)
    out = tmp_path / "models"
    out.mkdir()
    model.booster.save_model(str(out / "model_lgbm.txt"))
    card = {
        "model_version": "test",
        "best_model": "lgbm",
        "target": "ref_price_m2_mxn_base",
        "features": {"numeric": ds.numeric, "categorical": ds.categorical},
        "property_types": ["casa", "departamento"],
        "known_colonias": sorted(df["colonia_key"].unique().tolist()),
        "shf_base_periodo": "2026Q3",
    }
    (out / "model_card.json").write_text(json.dumps(card), "utf-8")
    return out


@pytest.fixture
def client(model_dir, monkeypatch):
    monkeypatch.setenv("HOUSING_MODEL_DIR", str(model_dir))
    from housing_api import app as app_module

    with TestClient(app_module.app) as c:
        yield c


def test_health_reports_loaded_model(client):
    r = client.get("/health")
    assert r.status_code == 200
    assert r.json()["modelo"] == "lgbm"


def test_predict_returns_total_and_per_m2(client):
    r = client.post(
        "/predict",
        json={
            "colonia": "Miguel Hidalgo",
            "municipio": "Miguel Hidalgo",
            "property_type": "departamento",
            "superficie_m2": 100,
        },
    )
    assert r.status_code == 200
    body = r.json()
    assert body["precio_estimado_m2"] > 0
    assert body["precio_estimado_total"] == pytest.approx(
        body["precio_estimado_m2"] * 100, rel=1e-6
    )
    assert body["base_temporal"] == "2026Q3"
    assert body["modelo"] == "lgbm"


def test_unknown_colonia_warns_but_does_not_fail(client):
    r = client.post(
        "/predict",
        json={
            "colonia": "Colonia Que No Existe 123",
            "municipio": "Iztapalapa",
            "property_type": "casa",
            "superficie_m2": 120,
        },
    )
    assert r.status_code == 200
    assert any("colonia" in w.lower() for w in r.json()["advertencias"])


def test_invalid_property_type_returns_422(client):
    r = client.post(
        "/predict",
        json={"colonia": "X", "municipio": "Y", "property_type": "bodega", "superficie_m2": 100},
    )
    assert r.status_code == 422
    assert "property_type" in r.json()["detail"]


def test_non_positive_area_returns_422(client):
    r = client.post(
        "/predict",
        json={"colonia": "X", "municipio": "Y", "property_type": "casa", "superficie_m2": 0},
    )
    assert r.status_code == 422


def test_missing_coordinates_adds_warning(client):
    r = client.post(
        "/predict",
        json={
            "colonia": "Miguel Hidalgo",
            "municipio": "Miguel Hidalgo",
            "property_type": "departamento",
            "superficie_m2": 80,
        },
    )
    assert any("coordenadas" in w.lower() for w in r.json()["advertencias"])


def test_returns_503_when_model_absent(tmp_path, monkeypatch):
    empty = tmp_path / "vacio"
    empty.mkdir()
    monkeypatch.setenv("HOUSING_MODEL_DIR", str(empty))
    from housing_api import app as app_module

    with TestClient(app_module.app) as c:
        assert c.get("/health").status_code == 503
        r = c.post(
            "/predict",
            json={"colonia": "X", "municipio": "Y", "property_type": "casa", "superficie_m2": 100},
        )
        assert r.status_code == 503
