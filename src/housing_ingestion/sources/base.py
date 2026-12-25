"""Interfaz que implementa cada fuente de datos.

Agregar una fuente nueva (CRM de una agencia, otro portal, un CSV manual)
consiste en escribir una subclase con dos métodos:

- `extract`: copia los archivos originales, sin modificar, a bronze.
- `transform`: lee esos archivos y devuelve un DataFrame con las columnas de
  `contract.SOURCE_COLUMNS`. Solo debe seleccionar columnas de esa lista
  blanca; los datos personales del origen nunca llegan a silver.

Las reglas de calidad comunes, el tipo de cambio, la validación del contrato y
la escritura las aplica el pipeline, no la fuente.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, ClassVar

import pandas as pd

from housing_ingestion.contract import SOURCE_COLUMNS
from housing_ingestion.storage import Lake


@dataclass
class SourceConfig:
    name: str
    kind: str
    license_tag: str
    options: dict[str, Any] = field(default_factory=dict)


class Source(ABC):
    kind: ClassVar[str]

    def __init__(self, config: SourceConfig) -> None:
        self.config = config

    @property
    def name(self) -> str:
        return self.config.name

    @abstractmethod
    def snapshot_id(self) -> str:
        """Versión de los datos que se va a ingerir (revisión, fecha de corte, etc.).

        Debe ser determinista: dos corridas sobre los mismos datos de origen
        deben devolver el mismo valor para que la ingesta sea idempotente.
        """

    @abstractmethod
    def extract(self, lake: Lake, bronze_dir: str) -> list[str]:
        """Copia los archivos originales a `bronze_dir` y devuelve sus rutas."""

    @abstractmethod
    def transform(self, lake: Lake, raw_paths: list[str]) -> pd.DataFrame:
        """Mapea los archivos originales al contrato canónico."""

    # --- utilidades para las subclases --------------------------------------
    def conform(self, df: pd.DataFrame) -> pd.DataFrame:
        """Agrega columnas faltantes como nulas, fija tipos y el orden del contrato."""
        out = pd.DataFrame(index=df.index)
        for column, dtype in SOURCE_COLUMNS.items():
            if column in df.columns:
                out[column] = df[column].astype(dtype)
            else:
                out[column] = pd.Series(index=df.index, dtype=dtype)
        out["source"] = self.name
        out["license_tag"] = self.config.license_tag
        # Por defecto, las fuentes publican precios pedidos; una fuente de cierres
        # (CRM de agencias) sobrescribe price_kind con "closed".
        out["price_kind"] = out["price_kind"].fillna("asking").astype("str")
        return out.reset_index(drop=True)


_REGISTRY: dict[str, type[Source]] = {}


def register(cls: type[Source]) -> type[Source]:
    _REGISTRY[cls.kind] = cls
    return cls


def build_source(config: SourceConfig) -> Source:
    try:
        cls = _REGISTRY[config.kind]
    except KeyError as exc:
        known = ", ".join(sorted(_REGISTRY))
        raise ValueError(
            f"Tipo de fuente desconocido '{config.kind}'. Disponibles: {known}"
        ) from exc
    return cls(config)
