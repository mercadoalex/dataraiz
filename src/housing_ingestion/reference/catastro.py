"""Catastro de CDMX: predios → tabla de referencia por colonia.

Fuente: catastro público de CDMX 2021 (Secretaría de Administración y Finanzas),
copia en Zenodo con licencia CC-BY 4.0. Un CSV por alcaldía, ~2.3 millones de
predios en total.

Esta copia trae valor **del suelo** por predio, no valor de construcción ni uso.
Por eso la referencia que produce es un indicador de qué tan cara es la tierra en
cada colonia, no una valuación del inmueble. El modelo lo usa como variable.

Salida: una fila por (alcaldía, colonia) con estadísticos agregados. No se
guardan predios individuales: la tabla por colonia es chica, se une fácil con los
anuncios por `colonia_key` y no arrastra direcciones (dato personal).

Columnas del CSV de origen:
    fid, fid_2, calle_numero, codigo_postal, colonia, alcaldia, sup_terreno,
    sup_construccion, anio_construccion, instal_esp, valor_unitario_suelo,
    valor_suelo, cve_vus, subsidio
"""

from __future__ import annotations

import pandas as pd
import pandera.pandas as pa

from housing_ingestion import normalize as nz
from housing_ingestion.reference.base import ReferenceSource, register
from housing_ingestion.storage import Lake

SCHEMA_VERSION = "1.0"

# Rangos plausibles para descartar basura antes de agregar.
_VUS_RANGE = (50.0, 200_000.0)  # valor unitario de suelo, MXN/m2
_YEAR_RANGE = (1900, 2024)

REFERENCE_SCHEMA = pa.DataFrameSchema(
    {
        "state_code": pa.Column(str, pa.Check.eq("09")),
        "municipio": pa.Column(str),
        "colonia_key": pa.Column(str),
        "n_predios": pa.Column(int, pa.Check.gt(0)),
        "vus_median_mxn_m2": pa.Column(float, pa.Check.in_range(*_VUS_RANGE)),
        "vus_p25_mxn_m2": pa.Column(float, pa.Check.ge(_VUS_RANGE[0])),
        "vus_p75_mxn_m2": pa.Column(float, pa.Check.le(_VUS_RANGE[1])),
        "anio_construccion_median": pa.Column(float, nullable=True),
        "sup_terreno_median_m2": pa.Column(float, pa.Check.gt(0), nullable=True),
        "sup_construccion_median_m2": pa.Column(float, pa.Check.ge(0), nullable=True),
        "source": pa.Column(str),
        "license_tag": pa.Column(str),
        "schema_version": pa.Column(str, pa.Check.eq(SCHEMA_VERSION)),
    },
    strict=True,
    coerce=False,
    unique=["municipio", "colonia_key"],
)

_RAW_COLUMNS = {
    "colonia",
    "alcaldia",
    "sup_terreno",
    "sup_construccion",
    "anio_construccion",
    "valor_unitario_suelo",
}


def _clean_predios(raw: pd.DataFrame) -> pd.DataFrame:
    missing = _RAW_COLUMNS - set(raw.columns)
    if missing:
        raise ValueError(f"catastro: faltan columnas en el CSV de origen: {sorted(missing)}")
    df = pd.DataFrame(
        {
            "municipio": nz.clean_str(raw["alcaldia"]),
            "colonia_key": nz.colonia_key_series(raw["colonia"]),
            "vus": nz.to_float(raw["valor_unitario_suelo"]),
            "anio": nz.to_float(raw["anio_construccion"]),
            "sup_terreno": nz.to_float(raw["sup_terreno"]),
            "sup_construccion": nz.to_float(raw["sup_construccion"]),
        }
    )
    df = df[df["colonia_key"].notna() & df["municipio"].notna()]
    df = df[df["vus"].between(*_VUS_RANGE)]
    df.loc[~df["anio"].between(*_YEAR_RANGE), "anio"] = pd.NA
    df.loc[df["sup_terreno"] <= 0, "sup_terreno"] = pd.NA
    df.loc[df["sup_construccion"] < 0, "sup_construccion"] = pd.NA
    return df


def build_reference(predios: pd.DataFrame, license_tag: str, source: str) -> pd.DataFrame:
    """Agrega predios limpios a una fila por (alcaldía, colonia)."""
    df = _clean_predios(predios)
    grouped = df.groupby(["municipio", "colonia_key"], as_index=False, sort=True)
    ref = grouped.agg(
        n_predios=("vus", "size"),
        vus_median_mxn_m2=("vus", "median"),
        vus_p25_mxn_m2=("vus", lambda s: s.quantile(0.25)),
        vus_p75_mxn_m2=("vus", lambda s: s.quantile(0.75)),
        anio_construccion_median=("anio", "median"),
        sup_terreno_median_m2=("sup_terreno", "median"),
        sup_construccion_median_m2=("sup_construccion", "median"),
    )
    ref["state_code"] = "09"
    ref["source"] = source
    ref["license_tag"] = license_tag
    ref["schema_version"] = SCHEMA_VERSION
    ref["n_predios"] = ref["n_predios"].astype(int)
    for col in [
        "vus_median_mxn_m2",
        "vus_p25_mxn_m2",
        "vus_p75_mxn_m2",
        "anio_construccion_median",
        "sup_terreno_median_m2",
        "sup_construccion_median_m2",
    ]:
        ref[col] = ref[col].astype("float64")
    ref = ref[list(REFERENCE_SCHEMA.columns)]
    REFERENCE_SCHEMA.validate(ref, lazy=True)
    return ref.reset_index(drop=True)


# Las 16 alcaldías, tal como nombra sus archivos la copia de Zenodo.
_ALCALDIAS = [
    "ALVARO_OBREGON",
    "AZCAPOTZALCO",
    "BENITO_JUAREZ",
    "COYOACAN",
    "CUAJIMALPA",
    "CUAUHTEMOC",
    "GUSTAVO_A_MADERO",
    "IZTACALCO",
    "IZTAPALAPA",
    "MAGDALENA_CONTRERAS",
    "MIGUEL_HIDALGO",
    "MILPA_ALTA",
    "TLAHUAC",
    "TLALPAN",
    "VENUSTIANO_CARRANZA",
    "XOCHIMILCO",
]


@register
class CatastroZenodo(ReferenceSource):
    """Descarga los CSV del catastro 2021 desde un registro de Zenodo.

    `options`:
        record_id   id del registro de Zenodo (requerido)
        file_prefix prefijo de cada CSV (por defecto 'catastro2021_')
        alcaldias   lista opcional para limitar la descarga (útil en pruebas)
    """

    kind = "catastro_zenodo"

    @property
    def record_id(self) -> str:
        return str(self.config.options["record_id"])

    @property
    def _alcaldias(self) -> list[str]:
        return self.config.options.get("alcaldias", _ALCALDIAS)

    def snapshot_id(self) -> str:
        return f"zenodo-{self.record_id}"

    def _file_url(self, alcaldia: str) -> str:
        prefix = self.config.options.get("file_prefix", "catastro2021_")
        base = self.config.options.get(
            "base_url", "https://zenodo.org/api/records/{record_id}/files/{name}/content"
        )
        return base.format(record_id=self.record_id, name=f"{prefix}{alcaldia}.csv")

    def extract(self, lake: Lake, bronze_dir: str) -> list[str]:
        import urllib.request

        fs = lake.fs
        fs.makedirs(bronze_dir, exist_ok=True)
        paths = []
        for alcaldia in self._alcaldias:
            target = f"{bronze_dir}/{alcaldia}.csv"
            url = self._file_url(alcaldia)
            with (
                urllib.request.urlopen(url, timeout=300) as resp,  # noqa: S310
                fs.open(target, "wb") as fh,
            ):
                while chunk := resp.read(1 << 20):
                    fh.write(chunk)
            paths.append(target)
        return paths

    def build(self, lake: Lake, raw_paths: list[str]) -> pd.DataFrame:
        frames = []
        for path in raw_paths:
            with lake.fs.open(path, "rb") as fh:
                frames.append(pd.read_csv(fh, dtype=str))
        predios = pd.concat(frames, ignore_index=True)
        return build_reference(predios, self.config.license_tag, self.name)
