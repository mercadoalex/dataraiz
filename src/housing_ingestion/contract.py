"""Contrato de datos canónico `listings` (capa silver).

Toda fuente, sin importar su formato original, debe producir exactamente estas
columnas. El contrato es una lista blanca: cualquier columna que no esté aquí
(nombres o teléfonos de anunciantes, URLs, fotos) nunca sale de bronze.

Cambios compatibles (agregar columna nullable) suben la versión menor.
Cambios incompatibles (renombrar, cambiar tipo, quitar) suben la mayor y
requieren reprocesar silver.
"""

from __future__ import annotations

import pandera.pandas as pa

SCHEMA_VERSION = "1.1"

OPERATIONS = ["venta", "renta", "renta_temporal", "traspaso", "venta_renta", "desconocida"]
# Tipo de precio: "asking" = pedido (anuncios), "closed" = de cierre (CRM de agencias).
# El de cierre es el precio real pagado; para el modelo es el dato de mayor valor.
PRICE_KINDS = ["asking", "closed"]
PROPERTY_TYPES = [
    "departamento",
    "casa",
    "terreno",
    "oficina",
    "local",
    "bodega_industrial",
    "edificio",
    "otro",
    "desconocido",
]
CURRENCIES = ["MXN", "USD"]

# Columnas que produce el adaptador de cada fuente (antes de calidad).
SOURCE_COLUMNS: dict[str, str] = {
    "listing_uid": "str",
    "source": "str",
    "source_listing_id": "str",
    "snapshot_id": "str",
    "operation": "str",
    "property_type": "str",
    "property_type_raw": "str",
    "price": "float64",
    "price_kind": "str",
    "currency": "str",
    "area_built_m2": "float64",
    "area_land_m2": "float64",
    "bedrooms": "float64",
    "bathrooms": "float64",
    "parking_spaces": "float64",
    "latitude": "float64",
    "longitude": "float64",
    "state_code": "str",
    "municipio_code": "str",
    "municipio": "str",
    "colonia": "str",
    "colonia_key": "str",
    "postal_code": "str",
    "first_seen_at": "datetime64[ns, UTC]",
    "collected_at": "datetime64[ns, UTC]",
    "source_quality_ok": "boolean",
    "license_tag": "str",
}

# Columnas que agrega el pipeline (comunes a todas las fuentes).
DERIVED_COLUMNS: dict[str, str] = {
    "price_mxn": "float64",
    "price_m2_mxn": "float64",
    "qc_missing_price": "bool",
    "qc_missing_area": "bool",
    "qc_currency_unsupported": "bool",
    "qc_area_out_of_range": "bool",
    "qc_price_m2_out_of_range": "bool",
    "qc_missing_coords": "bool",
    "qc_outside_bbox": "bool",
    "qc_ok": "bool",
    "schema_version": "str",
    "run_id": "str",
    "ingested_at": "datetime64[ns, UTC]",
}

SILVER_COLUMNS: list[str] = list(SOURCE_COLUMNS) + list(DERIVED_COLUMNS)


def _nullable_str(*checks: pa.Check) -> pa.Column:
    return pa.Column(str, list(checks), nullable=True)


SILVER_SCHEMA = pa.DataFrameSchema(
    {
        "listing_uid": pa.Column(str, unique=True),
        "source": pa.Column(str),
        "source_listing_id": pa.Column(str),
        "snapshot_id": pa.Column(str),
        "operation": pa.Column(str, pa.Check.isin(OPERATIONS)),
        "property_type": pa.Column(str, pa.Check.isin(PROPERTY_TYPES)),
        "property_type_raw": _nullable_str(),
        "price": pa.Column(float, pa.Check.ge(0), nullable=True),
        "price_kind": pa.Column(str, pa.Check.isin(PRICE_KINDS)),
        "currency": _nullable_str(),
        "area_built_m2": pa.Column(float, pa.Check.ge(0), nullable=True),
        "area_land_m2": pa.Column(float, pa.Check.ge(0), nullable=True),
        "bedrooms": pa.Column(float, nullable=True),
        "bathrooms": pa.Column(float, nullable=True),
        "parking_spaces": pa.Column(float, nullable=True),
        "latitude": pa.Column(float, pa.Check.in_range(-90, 90), nullable=True),
        "longitude": pa.Column(float, pa.Check.in_range(-180, 180), nullable=True),
        "state_code": _nullable_str(pa.Check.str_matches(r"^\d{2}$")),
        "municipio_code": _nullable_str(pa.Check.str_matches(r"^\d{5}$")),
        "municipio": _nullable_str(),
        "colonia": _nullable_str(),
        "colonia_key": _nullable_str(),
        "postal_code": _nullable_str(),
        "first_seen_at": pa.Column("datetime64[ns, UTC]", nullable=True),
        "collected_at": pa.Column("datetime64[ns, UTC]"),
        "source_quality_ok": pa.Column("boolean", nullable=True),
        "license_tag": pa.Column(str),
        "price_mxn": pa.Column(float, pa.Check.ge(0), nullable=True),
        "price_m2_mxn": pa.Column(float, pa.Check.ge(0), nullable=True),
        **{
            name: pa.Column(bool)
            for name, dtype in DERIVED_COLUMNS.items()
            if name.startswith("qc_")
        },
        "schema_version": pa.Column(str, pa.Check.eq(SCHEMA_VERSION)),
        "run_id": pa.Column(str),
        "ingested_at": pa.Column("datetime64[ns, UTC]"),
    },
    strict=True,
    ordered=True,
    coerce=False,
)
