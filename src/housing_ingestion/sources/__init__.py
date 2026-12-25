"""Registro de fuentes. Importar un módulo de fuente lo registra por su `kind`."""

from housing_ingestion.sources import agency, noctivel  # noqa: F401  (registra los adaptadores)
from housing_ingestion.sources.base import Source, SourceConfig, build_source, register

__all__ = ["Source", "SourceConfig", "build_source", "register"]
