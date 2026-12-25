"""Conector genérico para exportaciones de CRM de agencias (CSV o Excel).

Cada agencia nombra sus columnas distinto ("Precio Venta", "monto_cierre",
"Colonia"), así que el mapeo vive en la configuración, no en el código. Agregar
una agencia nueva es una entrada en el YAML, sin programar.

Estos archivos traen **precios de cierre** reales (lo que se pagó), el dato de
mayor valor para el modelo. Por eso `price_kind` queda en "closed".

Cumplimiento (LFPDPPP): el contrato es una lista blanca de columnas. Nombres,
teléfonos o correos del comprador o del asesor que vengan en el archivo se quedan
en bronze y nunca llegan a silver. El mapeo solo apunta a campos del contrato.

Ejemplo de `options` en el YAML:

    options:
      path: data/entrada/agencia_acme_2026.xlsx   # o .csv; admite file://, s3://
      sheet: "Cierres"            # solo Excel; por defecto la primera hoja
      snapshot: "2026-06"         # etiqueta de la exportación
      column_map:
        source_listing_id: "ID Operacion"
        price: "Precio de Cierre"
        currency: "Moneda"            # si falta, se asume MXN
        operation: "Tipo"            # si falta, se asume venta
        property_type: "Tipo Inmueble"
        area_built_m2: "M2 Construccion"
        area_land_m2: "M2 Terreno"
        bedrooms: "Recamaras"
        bathrooms: "Banos"
        parking_spaces: "Estacionamientos"
        municipio: "Alcaldia"
        colonia: "Colonia"
        postal_code: "CP"
        latitude: "Lat"
        longitude: "Lon"
        closed_at: "Fecha de Cierre"   # se usa como collected_at
"""

from __future__ import annotations

import pandas as pd

from housing_ingestion import normalize as nz
from housing_ingestion.sources.base import Source, register
from housing_ingestion.storage import Lake

# Campos del contrato que el mapeo puede llenar desde el archivo de la agencia.
_MAPPABLE = {
    "source_listing_id",
    "price",
    "currency",
    "operation",
    "property_type",
    "area_built_m2",
    "area_land_m2",
    "bedrooms",
    "bathrooms",
    "parking_spaces",
    "state_code",
    "municipio",
    "colonia",
    "postal_code",
    "latitude",
    "longitude",
    "closed_at",
}
_REQUIRED = {"source_listing_id", "price", "closed_at"}


@register
class AgencyFile(Source):
    """CSV o Excel exportado del CRM de una agencia, con mapeo de columnas en el YAML."""

    kind = "agency_file"

    @property
    def _map(self) -> dict[str, str]:
        return self.config.options["column_map"]

    def snapshot_id(self) -> str:
        return f"export-{self.config.options['snapshot']}"

    def _read_raw(self, lake: Lake, path: str) -> pd.DataFrame:
        with lake.fs.open(path, "rb") as fh:
            if path.lower().endswith((".xlsx", ".xls")):
                return pd.read_excel(fh, sheet_name=self.config.options.get("sheet", 0), dtype=str)
            return pd.read_csv(fh, dtype=str)

    def extract(self, lake: Lake, bronze_dir: str) -> list[str]:
        src = self.config.options["path"]
        fs = lake.fs
        fs.makedirs(bronze_dir, exist_ok=True)
        ext = ".xlsx" if src.lower().endswith((".xlsx", ".xls")) else ".csv"
        target = f"{bronze_dir}/export{ext}"
        with fs.open(src, "rb") as rh, fs.open(target, "wb") as wh:
            while chunk := rh.read(1 << 20):
                wh.write(chunk)
        return [target]

    def _validate_map(self, columns: list[str]) -> None:
        unknown = set(self._map) - _MAPPABLE
        if unknown:
            raise ValueError(f"{self.name}: column_map tiene campos no válidos: {sorted(unknown)}")
        missing = _REQUIRED - set(self._map)
        if missing:
            raise ValueError(f"{self.name}: column_map requiere {sorted(missing)}")
        absent = [src for src in self._map.values() if src not in columns]
        if absent:
            raise ValueError(f"{self.name}: columnas del mapeo ausentes en el archivo: {absent}")

    def transform(self, lake: Lake, raw_paths: list[str]) -> pd.DataFrame:
        raw = self._read_raw(lake, raw_paths[0])
        self._validate_map(list(raw.columns))
        m = self._map

        def col(field: str) -> pd.Series:
            if field in m:
                return raw[m[field]]
            return pd.Series(pd.NA, index=raw.index, dtype="str")

        operation = (
            nz.normalize_operation(col("operation"))
            if "operation" in m
            else pd.Series("venta", index=raw.index, dtype="str")
        )
        type_raw = nz.clean_str(col("property_type"))
        colonia = nz.clean_str(col("colonia"))
        currency = nz.clean_str(col("currency")).fillna("MXN") if "currency" in m else "MXN"

        out = pd.DataFrame(
            {
                "source_listing_id": nz.clean_str(col("source_listing_id")),
                "operation": operation,
                "property_type": nz.normalize_property_type(type_raw),
                "property_type_raw": type_raw,
                "price": nz.to_float(col("price")),
                "price_kind": "closed",
                "currency": currency,
                "area_built_m2": nz.to_float(col("area_built_m2")),
                "area_land_m2": nz.to_float(col("area_land_m2")),
                "bedrooms": nz.to_float(col("bedrooms")),
                "bathrooms": nz.to_float(col("bathrooms")),
                "parking_spaces": nz.to_float(col("parking_spaces")),
                "latitude": nz.to_float(col("latitude")),
                "longitude": nz.to_float(col("longitude")),
                "state_code": nz.clean_code(col("state_code"), 2).fillna("09")
                if "state_code" in m
                else pd.Series("09", index=raw.index, dtype="str"),
                "municipio": nz.clean_str(col("municipio")),
                "colonia": colonia,
                "colonia_key": nz.colonia_key_series(colonia),
                "postal_code": nz.clean_code(col("postal_code"), 5),
                "collected_at": nz.to_utc(col("closed_at")),
                "first_seen_at": nz.to_utc(col("closed_at")),
            }
        )
        out["listing_uid"] = nz.listing_uid(self.name, out["source_listing_id"])
        out["snapshot_id"] = self.snapshot_id()
        return self.conform(out)
