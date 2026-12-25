import pandas as pd
import pytest

from housing_ingestion import normalize as nz


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("Venta", "venta"),
        ("Alquiler", "renta"),
        (" renta ", "renta"),
        ("Alquiler temporal", "renta_temporal"),
        ("Venta y renta", "venta_renta"),
        (None, "desconocida"),
        ("Permuta", "desconocida"),
    ],
)
def test_normalize_operation(raw, expected):
    assert nz.normalize_operation(pd.Series([raw], dtype="str")).iloc[0] == expected


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("Apartamento", "departamento"),
        ("Penthouse", "departamento"),
        ("Casa en condominio", "casa"),
        ("Condominio horizontal", "casa"),
        ("Terreno comercial", "terreno"),
        ("Lote de terreno", "terreno"),
        ("Local en centro comercial", "local"),
        ("Bodega / Nave industrial", "bodega_industrial"),
        ("Oficina comercial", "oficina"),
        ("Consultorio", "oficina"),
        ("Rancho / Finca", "otro"),
        (None, "desconocido"),
    ],
)
def test_normalize_property_type(raw, expected):
    assert nz.normalize_property_type(pd.Series([raw], dtype="str")).iloc[0] == expected


def test_text_key_removes_accents_and_spaces():
    assert nz.text_key("  Polanco  IV   Sección ") == "POLANCO IV SECCION"
    assert nz.text_key("") is None
    assert nz.text_key(None) is None


def test_state_code_from_name():
    s = pd.Series(["Ciudad de México", "Estado de México", "Nuevo León", "Atlántida"])
    assert nz.state_code_from_name(s).tolist()[:3] == ["09", "15", "19"]
    assert pd.isna(nz.state_code_from_name(s).iloc[3])


def test_clean_code_pads_and_rejects_garbage():
    s = pd.Series(["9", "09016", "5120.0", "abc", None], dtype="str")
    out = nz.clean_code(s, 5)
    assert out.tolist()[:3] == ["00009", "09016", "05120"]
    assert out.iloc[3:].isna().all()


def test_to_utc_handles_mixed_offsets_and_naive_values():
    s = pd.Series(
        ["2026-02-16T00:00:00-0500", "2026-05-14T00:00:00-0400", "2026-01-05 10:00:00", None],
        dtype="str",
    )
    out = nz.to_utc(s)
    assert str(out.dtype) == "datetime64[ns, UTC]"
    assert out.iloc[0] == pd.Timestamp("2026-02-16 05:00", tz="UTC")
    assert out.iloc[1] == pd.Timestamp("2026-05-14 04:00", tz="UTC")
    # Sin zona: hora de CDMX (UTC-6 desde 2022, sin horario de verano).
    assert out.iloc[2] == pd.Timestamp("2026-01-05 16:00", tz="UTC")
    assert pd.isna(out.iloc[3])


def test_listing_uid_is_stable_and_source_scoped():
    ids = pd.Series(["A1", "A1"])
    assert nz.listing_uid("src", ids).iloc[0] == nz.listing_uid("src", ids).iloc[1]
    assert nz.listing_uid("src", ids).iloc[0] != nz.listing_uid("other", ids).iloc[0]
