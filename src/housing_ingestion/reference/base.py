"""Interfaz de las fuentes de referencia y su registro.

Una fuente de referencia se parece a una de anuncios (extract a bronze, luego
transform), pero su salida es una tabla agregada que se valida con su propio
esquema, no con el contrato `listings`.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import ClassVar

import pandas as pd

from housing_ingestion.sources.base import SourceConfig
from housing_ingestion.storage import Lake


class ReferenceSource(ABC):
    kind: ClassVar[str]

    def __init__(self, config: SourceConfig) -> None:
        self.config = config

    @property
    def name(self) -> str:
        return self.config.name

    @abstractmethod
    def snapshot_id(self) -> str: ...

    @abstractmethod
    def extract(self, lake: Lake, bronze_dir: str) -> list[str]:
        """Copia los archivos originales a bronze y devuelve sus rutas."""

    @abstractmethod
    def build(self, lake: Lake, raw_paths: list[str]) -> pd.DataFrame:
        """Produce la tabla de referencia agregada, ya validada."""


_REGISTRY: dict[str, type[ReferenceSource]] = {}


def register(cls: type[ReferenceSource]) -> type[ReferenceSource]:
    _REGISTRY[cls.kind] = cls
    return cls


def build_reference_source(config: SourceConfig) -> ReferenceSource:
    try:
        cls = _REGISTRY[config.kind]
    except KeyError as exc:
        known = ", ".join(sorted(_REGISTRY))
        raise ValueError(
            f"Tipo de referencia desconocido '{config.kind}'. Disponibles: {known}"
        ) from exc
    return cls(config)
