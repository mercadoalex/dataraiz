"""Conector de archivos de agencias (CSV/Excel) con mapeo de columnas en el YAML."""

import pandas as pd
import pytest

from housing_ingestion.gold import build_gold_frame
from housing_ingestion.pipeline import build_gold, ingest_source
from housing_ingestion.quality import apply_quality
from housing_ingestion.sources.base import SourceConfig, build_source
from housing_ingestion.storage import Lake
from tests.conftest import make_raw

FULL_MAP = {
    "source_listing_id": "ID",
    "operation": "Tipo",
    "property_type": "Inmueble",
    "price": "Cierre",
    "currency": "Moneda",
    "area_built_m2": "M2",
    "municipio": "Alcaldia",
    "colonia": "Colonia",
    "closed_at": "Fecha",
}


def _agency_df(**overrides) -> pd.DataFrame:
    base = {
        "ID": ["A1", "A2"],
        "Tipo": ["Venta", "Venta"],
        "Inmueble": ["Departamento", "Casa"],
        "Cierre": ["5400000", "7200000"],
        "Moneda": ["MXN", "MXN"],
        "M2": ["95", "180"],
        "Alcaldia": ["Benito Juárez", "Coyoacán"],
        "Colonia": ["Del Valle Centro", "Del Carmen"],
        "Fecha": ["2024-03-15", "2023-11-02"],
        # Columna con dato personal: debe quedar fuera de silver.
        "Nombre Comprador": ["Ana", "Luis"],
    }
    base.update(overrides)
    return pd.DataFrame(base)


def _source(tmp_path, df, column_map=FULL_MAP, fmt="csv", **opts):
    src_file = tmp_path / f"export.{fmt}"
    if fmt == "csv":
        df.to_csv(src_file, index=False)
    else:
        df.to_excel(src_file, index=False)
    config = SourceConfig(
        name="agencia_x",
        kind="agency_file",
        license_tag="agencia-x",
        options={
            "path": f"file://{src_file}",
            "snapshot": "2024",
            "column_map": column_map,
            **opts,
        },
    )
    return build_source(config), Lake(str(tmp_path / "lake"))


def _run(source, lake):
    paths = source.extract(lake, lake.bronze_dir("agencia_x", source.snapshot_id()))
    return source.transform(lake, paths)


def test_closes_are_marked_closed_and_personal_data_dropped(tmp_path):
    source, lake = _source(tmp_path, _agency_df())
    out = _run(source, lake)
    assert out["price_kind"].unique().tolist() == ["closed"]
    assert "Nombre Comprador" not in out.columns
    assert out["price"].tolist() == [5_400_000.0, 7_200_000.0]
    assert out["property_type"].tolist() == ["departamento", "casa"]
    assert out["colonia_key"].tolist() == ["DEL VALLE CENTRO", "DEL CARMEN"]


def test_excel_format_also_works(tmp_path):
    source, lake = _source(tmp_path, _agency_df(), fmt="xlsx")
    out = _run(source, lake)
    assert len(out) == 2
    assert out["price_kind"].unique().tolist() == ["closed"]


def test_defaults_when_optional_columns_absent(tmp_path):
    minimal = {"source_listing_id": "ID", "price": "Cierre", "closed_at": "Fecha"}
    df = pd.DataFrame({"ID": ["A1"], "Cierre": ["5000000"], "Fecha": ["2024-01-10"]})
    source, lake = _source(tmp_path, df, column_map=minimal)
    out = _run(source, lake)
    # Sin operación ni moneda explícitas: venta y MXN por defecto; estado CDMX.
    assert out["operation"].iloc[0] == "venta"
    assert out["currency"].iloc[0] == "MXN"
    assert out["state_code"].iloc[0] == "09"


def test_missing_required_field_raises(tmp_path):
    bad = {"source_listing_id": "ID", "closed_at": "Fecha"}  # falta price
    df = pd.DataFrame({"ID": ["A1"], "Fecha": ["2024-01-10"]})
    source, lake = _source(tmp_path, df, column_map=bad)
    with pytest.raises(ValueError, match="price"):
        _run(source, lake)


def test_mapped_column_absent_in_file_raises(tmp_path):
    source, lake = _source(
        tmp_path, _agency_df(), column_map={**FULL_MAP, "price": "ColumnaInexistente"}
    )
    with pytest.raises(ValueError, match="ColumnaInexistente"):
        _run(source, lake)


def test_invalid_mapping_field_raises(tmp_path):
    source, lake = _source(tmp_path, _agency_df(), column_map={**FULL_MAP, "foo": "ID"})
    with pytest.raises(ValueError, match="foo"):
        _run(source, lake)


def test_end_to_end_closed_sales_reach_silver(make_config, tmp_path):
    src_file = tmp_path / "acme.csv"
    _agency_df().to_csv(src_file, index=False)
    cfg = make_config({})
    cfg.sources["agencia_x"] = SourceConfig(
        name="agencia_x",
        kind="agency_file",
        license_tag="agencia-x",
        options={"path": f"file://{src_file}", "snapshot": "2024", "column_map": FULL_MAP},
    )
    cfg.min_rows["agencia_x"] = 1
    summary = ingest_source(cfg, "agencia_x", "r1")
    assert summary["rows"] == 2
    gold = build_gold(cfg, "g1")
    assert gold["rows_by_source"] == {"agencia_x": 2}


def test_closed_and_asking_never_dedup_each_other(make_config):
    """Un cierre y un anuncio del mismo inmueble no se marcan como duplicados."""
    cfg = make_config({})
    lake = Lake(cfg.lake_root)
    asking = build_source(
        SourceConfig("p", "fake", "t", {"frame": make_raw().iloc[:1]})
    )
    paths = asking.extract(lake, lake.bronze_dir("p", "s"))
    df_ask = apply_quality(asking.transform(lake, paths), cfg.quality, cfg.fx)

    # Mismo punto, tipo y superficie, pero es un cierre con precio distinto.
    df_closed = df_ask.copy()
    df_closed["price_kind"] = "closed"
    df_closed["source"] = "agencia"
    df_closed["listing_uid"] = "closed-1"
    df_closed["price_mxn"] = df_ask["price_mxn"] * 0.9

    gold = build_gold_frame([df_ask, df_closed], cfg.gold)
    assert gold["duplicate_of"].isna().all()
