"""Catastro: limpieza, agregación por colonia y unión con gold."""

import pandas as pd
import pytest

from housing_ingestion import normalize as nz
from housing_ingestion.reference.base import build_reference_source
from housing_ingestion.reference.catastro import build_reference
from housing_ingestion.sources.base import SourceConfig
from housing_ingestion.storage import Lake


def _predios(**overrides) -> pd.DataFrame:
    base = {
        "colonia": ["Del Valle Norte", "DEL VALLE NTE.", "Centro", "Centro"],
        "alcaldia": ["BENITO JUAREZ", "BENITO JUAREZ", "CUAUHTEMOC", "BENITO JUAREZ"],
        "sup_terreno": ["100", "120", "80", "90"],
        "sup_construccion": ["200", "180", "0", "150"],
        "anio_construccion": ["1965", "1970", "1985", "1800"],
        "valor_unitario_suelo": ["8000", "8200", "7000", "6500"],
    }
    base.update(overrides)
    return pd.DataFrame(base)


def test_build_reference_aggregates_by_alcaldia_and_colonia():
    ref = build_reference(_predios(), "cc-by-4.0", "catastro_cdmx")
    # "Del Valle Norte" y "DEL VALLE NTE." no colapsan (NTE no está en el diccionario),
    # pero sí lo hacen las dos "Centro" de alcaldías distintas: quedan separadas.
    by = ref.set_index(["municipio", "colonia_key"])
    assert ("CUAUHTEMOC", "CENTRO") in by.index
    assert ("BENITO JUAREZ", "CENTRO") in by.index
    assert by.loc[("CUAUHTEMOC", "CENTRO"), "n_predios"] == 1


def test_abbreviations_collapse_colonia_variants():
    predios = _predios(
        colonia=["AMPL. CHAPULTEPEC POLANCO", "AMPLIACION CHAPULTEPEC POLANCO"],
        alcaldia=["MIGUEL HIDALGO", "MIGUEL HIDALGO"],
        sup_terreno=["100", "110"],
        sup_construccion=["200", "210"],
        anio_construccion=["1980", "1982"],
        valor_unitario_suelo=["30000", "31000"],
    )
    ref = build_reference(predios, "cc-by-4.0", "catastro_cdmx")
    assert len(ref) == 1
    assert ref.loc[0, "colonia_key"] == "AMPLIACION CHAPULTEPEC POLANCO"
    assert ref.loc[0, "n_predios"] == 2


def test_out_of_range_values_are_dropped_or_nulled():
    predios = _predios(
        valor_unitario_suelo=["8000", "5", "7000", "6500"],  # 5 cae bajo el mínimo
        anio_construccion=["1965", "1970", "1985", "1800"],  # 1800 fuera de rango -> NA
    )
    ref = build_reference(predios, "cc-by-4.0", "catastro_cdmx")
    # La fila con VUS=5 se descarta; quedan 3 predios en 2 grupos.
    assert ref["n_predios"].sum() == 3
    bj_centro = ref.set_index(["municipio", "colonia_key"]).loc[("BENITO JUAREZ", "CENTRO")]
    assert pd.isna(bj_centro["anio_construccion_median"])


def test_missing_source_column_raises():
    predios = _predios().drop(columns=["valor_unitario_suelo"])
    with pytest.raises(ValueError, match="valor_unitario_suelo"):
        build_reference(predios, "cc-by-4.0", "catastro_cdmx")


def test_adapter_extract_and_build_from_local_files(tmp_path):
    # Escribe dos CSV "de alcaldía" y los sirve con base_url file://.
    src_dir = tmp_path / "src"
    src_dir.mkdir()
    (src_dir / "BENITO_JUAREZ.csv").write_text(
        _predios().iloc[:2].to_csv(index=False), encoding="utf-8"
    )
    (src_dir / "CUAUHTEMOC.csv").write_text(
        _predios().iloc[2:3].to_csv(index=False), encoding="utf-8"
    )
    config = SourceConfig(
        name="catastro_cdmx",
        kind="catastro_zenodo",
        license_tag="cc-by-4.0",
        options={
            "record_id": "TEST",
            "file_prefix": "",
            "base_url": f"file://{src_dir}/{{name}}",
            "alcaldias": ["BENITO_JUAREZ", "CUAUHTEMOC"],
        },
    )
    source = build_reference_source(config)
    lake = Lake(str(tmp_path / "lake"))
    assert source.snapshot_id() == "zenodo-TEST"
    paths = source.extract(lake, lake.bronze_dir("catastro_cdmx", source.snapshot_id()))
    assert len(paths) == 2
    ref = source.build(lake, paths)
    assert set(ref["municipio"]) == {"BENITO JUAREZ", "CUAUHTEMOC"}
    assert (ref["state_code"] == "09").all()


def test_colonia_key_matches_between_listing_and_catastro():
    # Un anuncio con la colonia escrita distinto cae en la misma clave que el catastro.
    listing = nz.colonia_key_series(pd.Series(["Ampliación Chapultepec Polanco"]))
    cat = nz.colonia_key_series(pd.Series(["AMPL. CHAP POLANCO"]))
    assert listing.iloc[0] == cat.iloc[0] == "AMPLIACION CHAPULTEPEC POLANCO"
