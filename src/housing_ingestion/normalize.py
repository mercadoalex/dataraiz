"""Normalización de valores categóricos compartida por todos los adaptadores."""

from __future__ import annotations

import hashlib
import re
import unicodedata

import pandas as pd

# Claves de entidad federativa del INEGI (Marco Geoestadístico).
STATE_CODES: dict[str, str] = {
    "AGUASCALIENTES": "01",
    "BAJA CALIFORNIA": "02",
    "BAJA CALIFORNIA SUR": "03",
    "CAMPECHE": "04",
    "COAHUILA": "05",
    "COAHUILA DE ZARAGOZA": "05",
    "COLIMA": "06",
    "CHIAPAS": "07",
    "CHIHUAHUA": "08",
    "CIUDAD DE MEXICO": "09",
    "CDMX": "09",
    "DISTRITO FEDERAL": "09",
    "DURANGO": "10",
    "GUANAJUATO": "11",
    "GUERRERO": "12",
    "HIDALGO": "13",
    "JALISCO": "14",
    "ESTADO DE MEXICO": "15",
    "MEXICO": "15",
    "MICHOACAN": "16",
    "MICHOACAN DE OCAMPO": "16",
    "MORELOS": "17",
    "NAYARIT": "18",
    "NUEVO LEON": "19",
    "OAXACA": "20",
    "PUEBLA": "21",
    "QUERETARO": "22",
    "QUINTANA ROO": "23",
    "SAN LUIS POTOSI": "24",
    "SINALOA": "25",
    "SONORA": "26",
    "TABASCO": "27",
    "TAMAULIPAS": "28",
    "TLAXCALA": "29",
    "VERACRUZ": "30",
    "VERACRUZ DE IGNACIO DE LA LLAVE": "30",
    "YUCATAN": "31",
    "ZACATECAS": "32",
}

OPERATION_MAP: dict[str, str] = {
    "VENTA": "venta",
    "ALQUILER": "renta",
    "RENTA": "renta",
    "ALQUILER TEMPORAL": "renta_temporal",
    "RENTA TEMPORAL": "renta_temporal",
    "TRASPASO": "traspaso",
    "VENTA Y RENTA": "venta_renta",
}

# Se evalúa en orden; gana la primera regla cuyo patrón aparece en el texto normalizado.
_PROPERTY_RULES: list[tuple[str, str]] = [
    (r"DEPARTAMENTO|APARTAMENTO|PENTHOUSE|LOFT|ESTUDIO|VERTICAL", "departamento"),
    (r"TERRENO|LOTE", "terreno"),
    (r"BODEGA|NAVE|INDUSTRIAL", "bodega_industrial"),
    (r"OFICINA|CONSULTORIO", "oficina"),
    (r"LOCAL", "local"),
    (r"EDIFICIO", "edificio"),
    (r"CASA|TOWNHOUSE|RESIDENCIA|CONDOMINIO HORIZONTAL|HORIZONTAL", "casa"),
]


def text_key(value: object) -> str | None:
    """Mayúsculas, sin acentos y con espacios colapsados. Sirve para comparar y unir."""
    if value is None or (isinstance(value, float) and pd.isna(value)) or value is pd.NA:
        return None
    text = unicodedata.normalize("NFKD", str(value))
    text = "".join(ch for ch in text if not unicodedata.combining(ch))
    text = re.sub(r"\s+", " ", text).strip().upper()
    return text or None


def normalize_operation(series: pd.Series) -> pd.Series:
    keys = series.map(text_key)
    return keys.map(OPERATION_MAP).fillna("desconocida").astype("str")


def _property_type(raw: object) -> str:
    key = text_key(raw)
    if key is None:
        return "desconocido"
    for pattern, label in _PROPERTY_RULES:
        if re.search(pattern, key):
            return label
    return "otro"


def normalize_property_type(series: pd.Series) -> pd.Series:
    return series.map(_property_type).astype("str")


def state_code_from_name(series: pd.Series) -> pd.Series:
    return series.map(text_key).map(STATE_CODES).astype("str")


# Abreviaturas que aparecen en los nombres de colonia del catastro de CDMX.
# Se reemplazan como palabra completa sobre el texto ya normalizado (mayúsculas,
# sin acentos). Objetivo: que "AMPL. CHAP POLANCO" y "AMPLIACION CHAPULTEPEC
# POLANCO" caigan en la misma clave.
_COLONIA_ABBREV: dict[str, str] = {
    "AMPL": "AMPLIACION",
    "AMPLI": "AMPLIACION",
    "AMP": "AMPLIACION",
    "CHAP": "CHAPULTEPEC",
    "COL": "COLONIA",
    "FRACC": "FRACCIONAMIENTO",
    "FRAC": "FRACCIONAMIENTO",
    "SECC": "SECCION",
    "SEC": "SECCION",
    "CDA": "CERRADA",
    "PBO": "PUEBLO",
    "PBLO": "PUEBLO",
    "Bo": "BARRIO",
    "STA": "SANTA",
    "STO": "SANTO",
    "SN": "SAN",
    "U": "UNIDAD",
    "U.H": "UNIDAD HABITACIONAL",
    "UH": "UNIDAD HABITACIONAL",
    "PRol": "PROLONGACION",
    "PROL": "PROLONGACION",
    "1A": "PRIMERA",
    "2A": "SEGUNDA",
    "3A": "TERCERA",
    "1RA": "PRIMERA",
    "2DA": "SEGUNDA",
    "3RA": "TERCERA",
}
_ABBREV_UPPER = {k.upper(): v for k, v in _COLONIA_ABBREV.items()}


def colonia_key(value: object) -> str | None:
    """Clave de colonia robusta a abreviaturas y puntuación.

    Normaliza (mayúsculas, sin acentos), quita puntos y comas, expande las
    abreviaturas comunes del catastro y colapsa espacios. No resuelve errores de
    dedo ni nombres que de plano difieren; para eso se cruza por código postal o
    coordenadas en una etapa posterior.
    """
    key = text_key(value)
    if key is None:
        return None
    key = re.sub(r"[.,]", " ", key)
    tokens = [_ABBREV_UPPER.get(tok, tok) for tok in key.split()]
    return re.sub(r"\s+", " ", " ".join(tokens)).strip() or None


def colonia_key_series(series: pd.Series) -> pd.Series:
    return series.map(colonia_key).astype("str")


def clean_str(series: pd.Series) -> pd.Series:
    """Convierte a texto, recorta espacios y pasa cadenas vacías a nulo."""
    out = series.astype("str").str.strip()
    return out.where(out != "", None).astype("str")


def clean_code(series: pd.Series, width: int) -> pd.Series:
    """Claves numéricas (INEGI, código postal) con ceros a la izquierda."""
    out = clean_str(series).str.replace(r"\.0$", "", regex=True)
    out = out.where(out.str.fullmatch(r"\d+", na=False))
    return out.str.zfill(width).astype("str")


def to_utc(series: pd.Series, local_tz: str = "America/Mexico_City") -> pd.Series:
    """Fechas a UTC.

    Las que traen desfase (`-0500`, `+00:00`, `Z`) se convierten directo; las que
    no lo traen se interpretan en hora de CDMX. Una misma columna puede mezclar ambas.
    """
    text = clean_str(series.astype("str"))
    has_offset = text.str.contains(r"(?:[+-]\d{2}:?\d{2}|Z)$", regex=True, na=False)
    result = pd.Series(pd.NaT, index=series.index, dtype="datetime64[ns, UTC]")
    if has_offset.any():
        aware = pd.to_datetime(text[has_offset], errors="coerce", utc=True, format="mixed")
        result[has_offset] = aware.astype("datetime64[ns, UTC]")
    naive_mask = ~has_offset & text.notna()
    if naive_mask.any():
        naive = pd.to_datetime(text[naive_mask], errors="coerce", format="mixed")
        localized = naive.dt.tz_localize(local_tz, ambiguous="NaT", nonexistent="shift_forward")
        result[naive_mask] = localized.dt.tz_convert("UTC").astype("datetime64[ns, UTC]")
    return result


def to_float(series: pd.Series) -> pd.Series:
    return pd.to_numeric(series, errors="coerce").astype("float64")


def listing_uid(source: str, source_ids: pd.Series) -> pd.Series:
    """Identificador estable entre corridas: hash de fuente + id de origen."""
    return source_ids.map(
        lambda sid: hashlib.sha256(f"{source}|{sid}".encode()).hexdigest()[:20]
    ).astype("str")
