# CDMX Housing Price Estimator

Estimación de precio por m² de inmuebles en la Ciudad de México.

Estado actual: **pipeline de ingesta** (bronze → silver → gold) y **entrenamiento**
(LightGBM y PyTorch sobre gold). La API (FastAPI) y el despliegue (Docker,
Kubernetes) van después y consumirán el modelo entrenado.

## Documentación

| Documento | Contenido |
|---|---|
| [`docs/architecture.md`](docs/architecture.md) | Diagramas: vista general, una corrida paso a paso, reglas de calidad, DAG, módulos |
| [`docs/ingestion-design.md`](docs/ingestion-design.md) | Decisiones de diseño, contrato de datos, reglas, limitaciones |
| [`docs/CHANGELOG.md`](docs/CHANGELOG.md) | Qué cambió en cada PR |

```mermaid
flowchart LR
    P["Portales<br/>precio pedido"] --> B[("BRONZE")]
    A["Agencias (CRM)<br/>precio de cierre"] --> B
    C["Catastro + SHF<br/>referencia"] --> B
    B --> S[("SILVER<br/>contrato común")]
    B --> R[("REFERENCE<br/>colonia · trimestre")]
    S --> G[("GOLD<br/>CDMX sin duplicados + ref_*")]
    R --> G
    G --> M["housing-train<br/>LightGBM · PyTorch"]
    M -.-> API["API (siguiente)"]
```

## Uso rápido

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

# Ingesta de todas las fuentes de configs/pipeline.yaml y construcción de gold
housing-ingest --config configs/pipeline.yaml all

# Solo una fuente / solo una referencia / solo gold
housing-ingest ingest --source noctivel_portal_a
housing-ingest reference --source catastro_cdmx   # o indice_shf
housing-ingest gold

pytest && ruff check .
```

Los datos se escriben en `data/` (ignorado por git). En producción:
`HOUSING_LAKE_ROOT=s3://mi-bucket/housing` y `pip install -e ".[s3]"`.

### Entrenar el modelo

```bash
pip install -e ".[model]"   # torch, lightgbm, scikit-learn
housing-train --gold data/gold/listings/version=<...>/data.parquet --out models/
```

Entrena un baseline, LightGBM y PyTorch con embeddings; elige el mejor por MAPE
recortado y guarda los artefactos y `report.json` en `models/`.

## Estructura

```
configs/pipeline.yaml              fuentes, umbrales de calidad, tipo de cambio, región
src/housing_ingestion/
  contract.py                      contrato canónico `listings` (Pandera)
  sources/                         adaptadores de anuncios: noctivel.py, agency.py (CRM)
  reference/                       fuentes de referencia: catastro.py, shf.py
  normalize.py                     catálogos: operación, tipo, estados INEGI, clave de colonia
  quality.py                       reglas de calidad nacionales (banderas qc_*)
  gold.py                          filtro de región, reglas regionales, duplicados entre fuentes
  pipeline.py                      orquestación idempotente, manifiestos, unión de referencias
  storage.py                       lake sobre fsspec (local o S3)
src/housing_model/                 entrenamiento sobre gold
  data.py                          población y features del modelo
  lgbm_model.py · torch_model.py   LightGBM y red con embeddings
  split.py · evaluation.py         split estratificado y métricas
  train.py                         orquesta, compara y guarda (housing-train)
examples/                          formato de ejemplo de un archivo de agencia
orchestration/airflow/dags/        DAG de Airflow 3
tests/
```

Fuentes de **anuncios** (con precio) y de **referencia** se configuran por separado
en el YAML. Las de referencia no traen precios de mercado: el **catastro** aporta
contexto por colonia y el **índice SHF** un factor para comparar precios de distintas
fechas. Gold las une a los anuncios y agrega columnas `ref_*`.

## Licencia de los datos

Las muestras de Noctivel solo permiten **evaluación y pruebas internas**; no se
pueden redistribuir ni revender. Cada fila lleva `license_tag` para que ningún
modelo entrenado con ellas se venda por error. Nunca subas `data/` al repositorio.
