"""Índice SHF de Precios de la Vivienda: factores para actualizar precios por fecha.

Fuente: Sociedad Hipotecaria Federal (gobierno de México), archivo de datos
abiertos en gob.mx. Es un índice trimestral, base 2017 = 100, desde 2005. Datos
públicos de una dependencia federal.

Para qué sirve: un precio de 2022 y uno de 2026 no son comparables aunque el
inmueble fuera idéntico, porque el mercado se movió. Con el índice se traen todos
los precios a un trimestre de referencia común antes de entrenar:

    precio_ajustado = precio * (indice[trimestre_objetivo] / indice[trimestre_del_dato])

Esta fuente produce una tabla por (ámbito, año, trimestre) con el índice y el
factor ya calculado hacia el trimestre más reciente disponible. El ámbito para
CDMX es el estado "Ciudad de México"; se incluyen también las 5 alcaldías con
serie propia y la ZM Valle de México como respaldo.

Formato del Excel de origen (una hoja):
    Consecutivo, Global, Estado, Municipio, Trimestre, Año, Indice
    - Global sin Estado: Nacional, tipos de vivienda, 8 zonas metropolitanas.
    - Estado sin Municipio: serie por entidad federativa.
    - Estado + Municipio: municipios seleccionados.
"""

from __future__ import annotations

import pandas as pd
import pandera.pandas as pa

from housing_ingestion import normalize as nz
from housing_ingestion.reference.base import ReferenceSource, register
from housing_ingestion.storage import Lake

SCHEMA_VERSION = "1.0"

# Ámbitos que conservamos para CDMX. `scope_key` es la clave con la que un
# anuncio elige su serie (ver `pick_scope`).
_STATE_CDMX = "Ciudad de México"
_ZM_CDMX = "ZM Valle México"

INDEX_SCHEMA = pa.DataFrameSchema(
    {
        "scope_level": pa.Column(str, pa.Check.isin(["estado", "alcaldia", "zona_metropolitana"])),
        "scope_key": pa.Column(str),
        "municipio": pa.Column(str, nullable=True),
        "anio": pa.Column(int, pa.Check.in_range(2005, 2035)),
        "trimestre": pa.Column(int, pa.Check.in_range(1, 4)),
        "periodo": pa.Column(str, pa.Check.str_matches(r"^\d{4}Q[1-4]$")),
        "indice": pa.Column(float, pa.Check.gt(0)),
        "factor_a_base": pa.Column(float, pa.Check.gt(0)),
        "base_periodo": pa.Column(str, pa.Check.str_matches(r"^\d{4}Q[1-4]$")),
        "source": pa.Column(str),
        "license_tag": pa.Column(str),
        "schema_version": pa.Column(str, pa.Check.eq(SCHEMA_VERSION)),
    },
    strict=True,
    coerce=False,
    unique=["scope_key", "anio", "trimestre"],
)

_RAW_COLUMNS = {"Global", "Estado", "Municipio", "Trimestre", "Año", "Indice"}


def _periodo(anio: pd.Series, trimestre: pd.Series) -> pd.Series:
    return anio.astype(int).astype(str) + "Q" + trimestre.astype(int).astype(str)


def build_index(raw: pd.DataFrame, license_tag: str, source: str) -> pd.DataFrame:
    """Extrae las series de CDMX del Excel y calcula el factor al trimestre más reciente."""
    missing = _RAW_COLUMNS - set(raw.columns)
    if missing:
        raise ValueError(f"SHF: faltan columnas en el origen: {sorted(missing)}")

    df = raw.copy()
    df["Indice"] = nz.to_float(df["Indice"])
    df = df[df["Indice"].notna() & (df["Indice"] > 0)]
    df["Año"] = pd.to_numeric(df["Año"], errors="coerce").astype("Int64")
    df["Trimestre"] = pd.to_numeric(df["Trimestre"], errors="coerce").astype("Int64")
    df = df[df["Año"].notna() & df["Trimestre"].notna()]

    estado = df["Estado"].astype("str")
    municipio = df["Municipio"].astype("str")
    glob = df["Global"].astype("str")

    is_state = (estado == _STATE_CDMX) & df["Municipio"].isna()
    is_alcaldia = (estado == _STATE_CDMX) & df["Municipio"].notna()
    is_zm = glob == _ZM_CDMX

    parts = []
    state = df[is_state].assign(scope_level="estado", scope_key=_STATE_CDMX, municipio=pd.NA)
    parts.append(state)
    alc = df[is_alcaldia].assign(
        scope_level="alcaldia",
        scope_key="Ciudad de México / " + municipio[is_alcaldia],
        municipio=municipio[is_alcaldia],
    )
    parts.append(alc)
    zm = df[is_zm].assign(scope_level="zona_metropolitana", scope_key=_ZM_CDMX, municipio=pd.NA)
    parts.append(zm)

    out = pd.concat(parts, ignore_index=True)
    out = out.rename(columns={"Año": "anio", "Trimestre": "trimestre", "Indice": "indice"})
    out["anio"] = out["anio"].astype(int)
    out["trimestre"] = out["trimestre"].astype(int)
    out["periodo"] = _periodo(out["anio"], out["trimestre"])
    out["indice"] = out["indice"].astype("float64")

    # Factor hacia el trimestre más reciente disponible, por ámbito.
    out = out.sort_values(["scope_key", "anio", "trimestre"]).reset_index(drop=True)
    base = out.groupby("scope_key").tail(1).set_index("scope_key")
    out["base_periodo"] = out["scope_key"].map(base["periodo"])
    base_index = out["scope_key"].map(base["indice"])
    out["factor_a_base"] = (base_index / out["indice"]).astype("float64")

    out["source"] = source
    out["license_tag"] = license_tag
    out["schema_version"] = SCHEMA_VERSION
    out["municipio"] = out["municipio"].astype("str")
    out = out[list(INDEX_SCHEMA.columns)]
    INDEX_SCHEMA.validate(out, lazy=True)
    return out.reset_index(drop=True)


@register
class ShfDatosAbiertos(ReferenceSource):
    """Descarga el Excel de datos abiertos del Índice SHF desde gob.mx.

    `options`:
        url        enlace directo al .xlsx (requerido)
        version    etiqueta del snapshot, p. ej. '2026T3' (requerido)
    """

    kind = "shf_datos_abiertos"

    @property
    def url(self) -> str:
        return self.config.options["url"]

    def snapshot_id(self) -> str:
        return f"shf-{self.config.options['version']}"

    def extract(self, lake: Lake, bronze_dir: str) -> list[str]:
        import urllib.request

        fs = lake.fs
        fs.makedirs(bronze_dir, exist_ok=True)
        target = f"{bronze_dir}/indice_shf.xlsx"
        with (
            urllib.request.urlopen(self.url, timeout=120) as resp,  # noqa: S310
            fs.open(target, "wb") as fh,
        ):
            while chunk := resp.read(1 << 20):
                fh.write(chunk)
        return [target]

    def build(self, lake: Lake, raw_paths: list[str]) -> pd.DataFrame:
        with lake.fs.open(raw_paths[0], "rb") as fh:
            raw = pd.read_excel(fh)
        return build_index(raw, self.config.license_tag, self.name)
