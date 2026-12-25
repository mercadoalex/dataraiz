"""Entrenamiento del estimador de precio por m² a partir de la tabla gold.

Dos modelos sobre el mismo conjunto de features:
- LightGBM: baseline fuerte para datos tabulares, maneja nulos y categóricas.
- PyTorch con embeddings de colonia/alcaldía: el modelo del spec original.

El objetivo (target) es el precio por m² en MXN **ajustado al trimestre base del
SHF** (`ref_price_m2_mxn_base`), para que precios de años distintos sean comparables.
"""

__version__ = "0.1.0"
