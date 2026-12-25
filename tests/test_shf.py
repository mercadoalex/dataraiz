"""Índice SHF: extracción de series CDMX, cálculo del factor y unión en gold."""

import pandas as pd
import pytest

from housing_ingestion.pipeline import build_gold, ingest_reference, ingest_source
from housing_ingestion.reference.base import build_reference_source
from housing_ingestion.reference.shf import build_index
from housing_ingestion.sources.base import SourceConfig
from housing_ingestion.storage import Lake
from tests.conftest import make_raw


def _raw_shf() -> pd.DataFrame:
    """Serie mínima: Nacional, CDMX estado, una alcaldía y la ZM, dos trimestres.

    Columnas: Global, Estado, Municipio, Trimestre, Año, Indice.
    """
    CDMX = "Ciudad de México"
    rows = [
        ("Nacional", None, None, 1, 2022, 120.0),  # Global ignorado (Nacional)
        ("Nacional", None, None, 1, 2026, 170.0),
        ("ZM Valle México", None, None, 1, 2022, 130.0),  # Global usado (ZM)
        ("ZM Valle México", None, None, 1, 2026, 169.0),
        (None, CDMX, None, 2, 2022, 100.0),  # estado CDMX
        (None, CDMX, None, 1, 2026, 130.0),
        (None, CDMX, "Benito Juárez", 1, 2026, 150.0),  # alcaldía
        (None, "Jalisco", None, 1, 2026, 140.0),  # otro estado: no debe aparecer
    ]
    cols = ["Global", "Estado", "Municipio", "Trimestre", "Año", "Indice"]
    return pd.DataFrame(rows, columns=cols)


def test_build_index_extracts_cdmx_scopes():
    idx = build_index(_raw_shf(), "datos-abiertos-mx-shf", "indice_shf")
    assert set(idx["scope_level"]) == {"estado", "alcaldia", "zona_metropolitana"}
    assert "Jalisco" not in set(idx["scope_key"])
    assert set(idx[idx["scope_level"] == "alcaldia"]["municipio"]) == {"Benito Juárez"}


def test_factor_updates_old_prices_to_latest_quarter():
    idx = build_index(_raw_shf(), "t", "indice_shf").set_index(["scope_key", "periodo"])
    cdmx = idx.loc["Ciudad de México"]
    # Base = trimestre más reciente del ámbito (2026Q1, índice 130).
    assert cdmx.loc["2026Q1", "factor_a_base"] == 1.0
    # 2022Q2 (índice 100) -> factor 130/100 = 1.3.
    assert cdmx.loc["2022Q2", "factor_a_base"] == pytest.approx(1.3)
    assert cdmx.loc["2022Q2", "base_periodo"] == "2026Q1"


def test_missing_source_column_raises():
    bad = _raw_shf().drop(columns=["Indice"])
    with pytest.raises(ValueError, match="Indice"):
        build_index(bad, "t", "indice_shf")


def test_periodo_is_unique_per_scope():
    idx = build_index(_raw_shf(), "t", "indice_shf")
    assert not idx.duplicated(["scope_key", "anio", "trimestre"]).any()


def test_adapter_reads_local_xlsx(tmp_path):
    xlsx = tmp_path / "shf.xlsx"
    _raw_shf().to_excel(xlsx, index=False)
    config = SourceConfig(
        name="indice_shf",
        kind="shf_datos_abiertos",
        license_tag="datos-abiertos-mx-shf",
        options={"version": "2026T1", "url": f"file://{xlsx}"},
    )
    source = build_reference_source(config)
    lake = Lake(str(tmp_path / "lake"))
    assert source.snapshot_id() == "shf-2026T1"
    paths = source.extract(lake, lake.reference_dir("indice_shf", source.snapshot_id()))
    idx = source.build(lake, paths)
    assert (idx["scope_key"] == "Ciudad de México").any()


def test_gold_attaches_shf_factor_and_adjusted_price(make_config, tmp_path):
    raw = make_raw(
        colonia=["Roma Norte", "Del Valle", "Roma Norte"],
        municipio=["Cuauhtémoc", "Benito Juárez", "Cuauhtémoc"],
        precio=[6_000_000, 25_000, 8_000_000],
        op=["Venta", "Venta", "Venta"],
        tipo=["Departamento", "Casa", "Departamento"],
        m2=[100.0, 150.0, 90.0],
        m2_terreno=[None, 200.0, None],
        estado=["Ciudad de México"] * 3,
        # Un anuncio viejo (2022Q2) y dos de 2026Q1.
        fecha=["2022-05-01 10:00:00", "2026-02-01 10:00:00", "2026-02-01 10:00:00"],
    )
    cfg = make_config({"a": raw})
    ingest_source(cfg, "a", "r1")

    xlsx = tmp_path / "shf.xlsx"
    _raw_shf().to_excel(xlsx, index=False)
    cfg.reference_sources["indice_shf"] = SourceConfig(
        name="indice_shf",
        kind="shf_datos_abiertos",
        license_tag="datos-abiertos-mx-shf",
        options={"version": "2026T1", "url": f"file://{xlsx}"},
    )
    ingest_reference(cfg, "indice_shf", "r1")
    summary = build_gold(cfg, "g1")

    assert summary["references"]["indice_shf"]["base_periodo"] == "2026Q1"
    gold = pd.read_parquet(summary["path"])
    old = gold[gold["collected_at"].dt.year == 2022].iloc[0]
    # Precio de 2022Q2 se ajusta con factor 1.3.
    assert old["ref_shf_factor"] == pytest.approx(1.3)
    assert old["ref_price_m2_mxn_base"] == pytest.approx(old["price_m2_mxn"] * 1.3)
