"""Unión de la referencia de catastro dentro de gold."""

import pandas as pd

from housing_ingestion.pipeline import build_gold, ingest_reference, ingest_source
from housing_ingestion.sources.base import SourceConfig
from tests.conftest import make_raw


def _catastro_csv_dir(tmp_path):
    predios = pd.DataFrame(
        {
            "colonia": ["Roma Norte", "Del Valle", "Roma Norte"],
            "alcaldia": ["CUAUHTEMOC", "BENITO JUAREZ", "CUAUHTEMOC"],
            "sup_terreno": ["120", "150", "100"],
            "sup_construccion": ["200", "220", "180"],
            "anio_construccion": ["1950", "1965", "1955"],
            "valor_unitario_suelo": ["40000", "35000", "41000"],
        }
    )
    d = tmp_path / "cat"
    d.mkdir()
    (d / "CUAUHTEMOC.csv").write_text(predios.iloc[[0, 2]].to_csv(index=False), encoding="utf-8")
    (d / "BENITO_JUAREZ.csv").write_text(predios.iloc[[1]].to_csv(index=False), encoding="utf-8")
    return d


def test_gold_attaches_catastro_reference(make_config, tmp_path):
    raw = make_raw(
        colonia=["Roma Norte", "Del Valle", "Roma Norte"],
        municipio=["Cuauhtémoc", "Benito Juárez", "Cuauhtémoc"],
        precio=[6_000_000, 25_000, 8_000_000],
        op=["Venta", "Venta", "Venta"],
        tipo=["Departamento", "Casa", "Departamento"],
        m2=[100.0, 150.0, 90.0],
        m2_terreno=[None, 200.0, None],
        estado=["Ciudad de México"] * 3,
    )
    cfg = make_config({"a": raw})
    ingest_source(cfg, "a", "r1")

    cat_dir = _catastro_csv_dir(tmp_path)
    cfg.reference_sources["catastro_cdmx"] = SourceConfig(
        name="catastro_cdmx",
        kind="catastro_zenodo",
        license_tag="cc-by-4.0",
        options={
            "record_id": "T",
            "file_prefix": "",
            "base_url": f"file://{cat_dir}/{{name}}",
            "alcaldias": ["CUAUHTEMOC", "BENITO_JUAREZ"],
        },
    )
    ref = ingest_reference(cfg, "catastro_cdmx", "r1")
    assert ref["rows"] == 2

    summary = build_gold(cfg, "g1")
    assert "catastro_cdmx" in summary["references"]
    gold = pd.read_parquet(summary["path"]).set_index("colonia_key")
    # Roma Norte (Cuauhtémoc) hace match: mediana de VUS de sus 2 predios = 40,500.
    assert gold.loc["ROMA NORTE", "ref_vus_median_mxn_m2"].iloc[0] == 40500.0
    # Del Valle (Benito Juárez) hace match con su único predio.
    assert gold.loc["DEL VALLE", "ref_vus_median_mxn_m2"] == 35000.0
    assert summary["references"]["catastro_cdmx"]["coverage_qc_ok"] > 0


def test_gold_without_reference_is_unaffected(make_config):
    cfg = make_config({"a": make_raw()})
    ingest_source(cfg, "a", "r1")
    summary = build_gold(cfg, "g1")
    assert summary["references"] == {}
    gold = pd.read_parquet(summary["path"])
    assert "ref_vus_median_mxn_m2" not in gold.columns
