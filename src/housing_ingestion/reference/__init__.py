"""Fuentes de referencia: tablas que enriquecen los anuncios, no los reemplazan.

A diferencia de las fuentes de anuncios (listings), estas no traen precios de
mercado. Aportan contexto por colonia (valor del suelo, antigüedad, etc.) que el
modelo usa como variables y que cubre colonias donde no hay anuncios.
"""

from housing_ingestion.reference import catastro, shf  # noqa: F401  (registra los adaptadores)
from housing_ingestion.reference.base import (
    ReferenceSource,
    build_reference_source,
    register,
)

__all__ = ["ReferenceSource", "build_reference_source", "register"]
