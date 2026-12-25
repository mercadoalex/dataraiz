"""Adaptadores de Noctivel con filas mínimas que imitan cada esquema (sin red)."""

import pandas as pd
import pytest

from housing_ingestion.sources.base import SourceConfig, build_source
from housing_ingestion.storage import Lake

REV = "a" * 40


def _write(lake: Lake, df: pd.DataFrame) -> list[str]:
    path = f"{lake.root}/raw.parquet"
    lake.fs.makedirs(lake.root, exist_ok=True)
    with lake.fs.open(path, "wb") as fh:
        df.to_parquet(fh, index=False)
    return [path]


def _source(kind, **options):
    return build_source(
        SourceConfig(
            name=f"t_{kind}",
            kind=kind,
            license_tag="eval",
            options={"repo_id": "x/y", "revision": REV, **options},
        )
    )


def test_portal_a_mapping(tmp_path):
    raw = pd.DataFrame(
        {
            "id": ["NV-1", "NV-2"],
            "operation_type": ["Venta", "Alquiler"],
            "property_type": [None, "Casa"],
            "type_effective_qc": ["Apartamento", "Casa"],
            "price_amount": pd.array([7_000_000, 30_000], dtype="Int64"),
            "price_currency": ["MXN", "MXN"],
            "area_built_m2": [90.0, 200.0],
            "area_land_m2": [None, 250.0],
            "bedrooms": [2.0, 3.0],
            "bathrooms": [2.0, 3.0],
            "parking_spaces": [1.0, 2.0],
            "latitude": [19.43, 19.36],
            "longitude": [-99.19, -99.17],
            "location_state": ["Ciudad de México", "Ciudad de México"],
            "location_city": ["Miguel Hidalgo", "Benito Juárez"],
            "location_zone": ["Polanco", "Del Valle"],
            "resolved_state": ["09", None],
            "resolved_cvegeo": ["0901600010059", None],
            "resolved_municipio": ["Miguel Hidalgo", None],
            "resolved_colonia": ["POLANCO IV SECCIÓN", None],
            "first_date_online": ["2026-02-16T00:00:00-0500", None],
            "collected_at": ["2026-01-05 10:00:00", "2026-01-05 11:00:00"],
            "quality_clean": pd.array([1, 0], dtype="Int64"),
        }
    )
    lake = Lake(str(tmp_path))
    src = _source("noctivel_portal_a")
    out = src.transform(lake, _write(lake, raw))

    assert out["property_type"].tolist() == ["departamento", "casa"]
    assert out["operation"].tolist() == ["venta", "renta"]
    assert out["state_code"].tolist() == ["09", "09"]  # 2a fila: por nombre de estado
    assert out.loc[0, "municipio_code"] == "09016"
    assert out["colonia"].tolist() == ["POLANCO IV SECCIÓN", "Del Valle"]
    assert out.loc[0, "colonia_key"] == "POLANCO IV SECCION"
    assert out["source_quality_ok"].tolist() == [True, False]
    assert out["snapshot_id"].unique().tolist() == [f"rev-{REV[:12]}"]
    assert out["license_tag"].unique().tolist() == ["eval"]


def test_portal_bcd_mapping_and_quality_flags(tmp_path):
    raw = pd.DataFrame(
        {
            "id": ["NV-1", "NV-2"],
            "operation_type": ["Venta", None],
            "property_type": ["Departamento", "Bodega / Nave industrial"],
            "price_amount": [4_500_000, 12_000_000],
            "price_currency": ["MXN", None],
            "location_state": ["Ciudad de México", "Ciudad de México"],
            "location_municipality": [None, "Tlalpan"],
            "location_municipality_code": [None, "09012"],
            "location_municipality_by_point": ["Coyoacán", None],
            "location_municipality_by_point_code": ["09003", None],
            "location_neighborhood": ["Del Carmen", "Centro"],
            "location_postal_code": ["4100", None],
            "latitude": [19.35, None],
            "longitude": [-99.16, None],
            "area_built_m2": [80.0, None],
            "first_collected_at": ["2026-01-18 12:29:42", None],
            "collected_at": ["2026-03-13 22:29:12", "2026-03-13 22:30:00"],
            "flag_no_price": ["0", "0"],
            "flag_price_high": ["0", "1"],
        }
    )
    lake = Lake(str(tmp_path))
    src = _source("noctivel_portal_bcd", quality_flags=["flag_no_price", "flag_price_high"])
    out = src.transform(lake, _write(lake, raw))

    assert out["operation"].tolist() == ["venta", "desconocida"]
    assert out["property_type"].tolist() == ["departamento", "bodega_industrial"]
    assert out["municipio_code"].tolist() == ["09003", "09012"]
    assert out["municipio"].tolist() == ["Coyoacán", "Tlalpan"]
    assert out["state_code"].tolist() == ["09", "09"]
    assert out.loc[0, "postal_code"] == "04100"
    assert out["source_quality_ok"].tolist() == [True, False]
    # Columnas que esta fuente no trae quedan nulas, con el tipo del contrato.
    assert out["bedrooms"].isna().all() and str(out["bedrooms"].dtype) == "float64"


def test_portal_bcd_fails_if_configured_flag_disappears(tmp_path):
    raw = pd.DataFrame({"id": ["NV-1"], "collected_at": ["2026-03-13 22:29:12"]})
    lake = Lake(str(tmp_path))
    src = _source("noctivel_portal_bcd", quality_flags=["flag_no_price"])
    with pytest.raises(ValueError, match="flag_no_price"):
        src.transform(lake, _write(lake, raw))


def test_unknown_source_kind_lists_available():
    with pytest.raises(ValueError, match="noctivel_portal_a"):
        build_source(SourceConfig(name="x", kind="nope", license_tag="t"))
