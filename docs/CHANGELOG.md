# Cambios

Una entrada por PR, la más reciente arriba.

## PR #1 · Pipeline de ingesta genérico (diciembre de 2026)

API de inferencia (añadido al mismo PR):

- Paquete `housing_api` (FastAPI): `/health` y `/predict`, sirve el mejor modelo
  según `model_card.json`.
- Corrige el app.py del spec: colonia desconocida responde 200 con advertencia (no
  500), valida superficie, expone versión y target, devuelve precio total y por m².
- `housing_model.predict`: carga de artefactos compartida; la inferencia usa la
  misma preparación de features que el entrenamiento.
- `housing-train` guarda siempre ambos modelos y un `model_card.json` (contrato con
  la API: modelo, features, tipos, colonias conocidas, trimestre base del SHF).
- Si no hay modelo, la API arranca y responde 503 hasta que haya artefactos.
- Dependencias en el extra `[api]`.

Entrenamiento del modelo (añadido al mismo PR):

- Paquete `housing_model`: entrena sobre la tabla gold, aparte de la ingesta.
- Objetivo: log del precio/m² ajustado por SHF. Features: superficie, recámaras,
  baños, estacionamientos, coordenadas, alcaldía, colonia y valor de suelo.
- Tres modelos comparados: baseline (mediana por alcaldía), LightGBM y PyTorch con
  embeddings de colonia/alcaldía (el del spec, hecho bien). Se elige por MAPE 95%.
- Split estratificado por alcaldía; métricas legibles (MAE, MAPE, MAPE95, R²).
- Resultado con Noctivel+SHF: gana LightGBM (MAPE95 34.5%, R² 0.35); ~18% de
  mediana de error en la banda central. El límite es el dato, no el modelo.
- Comando `housing-train`; dependencias en el extra `[model]`.

Conector de agencias y precios de cierre (añadido al mismo PR):

- Contrato `listings` v1.1: nueva columna `price_kind` (`asking` = precio pedido,
  `closed` = precio de cierre). Cambio compatible; las fuentes existentes usan
  `asking` por defecto.
- Adaptador `agency_file`: lee CSV o Excel del CRM de una agencia y mapea sus
  columnas al contrato según el YAML. Una agencia nueva es una entrada, sin código.
- Los cierres entran a gold con `price_kind="closed"`. Entra en la clave de
  deduplicación: un cierre nunca es duplicado de un anuncio del mismo inmueble.
- LFPDPPP: columnas con datos personales del comprador o asesor se quedan en bronze.
- `examples/agencia_ejemplo_cierres.csv`: formato de referencia, sin datos reales.
- Es la primera fuente propia con precio real pagado, la base de un modelo vendible.

Capa de referencia: catastro e índice SHF (añadido al mismo PR):

- Nueva capa `reference`: tablas que enriquecen los anuncios sin ser anuncios.
  Interfaz `ReferenceSource` y esquema propio, separados del contrato `listings`.
- Adaptador `catastro_zenodo`: catastro CDMX 2021 (CC-BY 4.0, Zenodo), ~2.3M predios
  a ~26,000 filas por (alcaldía, colonia). Gold agrega `ref_vus_median_mxn_m2` y
  `ref_anio_construccion_median`. Cobertura 91%; correlación 0.42 con el precio/m².
- Adaptador `shf_datos_abiertos`: índice SHF trimestral (datos abiertos federales,
  base 2017=100). Gold agrega `ref_shf_factor` y `ref_price_m2_mxn_base` para llevar
  precios de cualquier fecha a un trimestre común. Factor 2022Q2→2026Q3 = 1.3033.
- `colonia_key` ahora expande abreviaturas ("AMPL." → "AMPLIACION").
- Comandos nuevos: `housing-ingest reference`; `all` incluye las referencias.
- Reduce la dependencia de Noctivel: catastro y SHF son fuentes propias y legales;
  el SHF resuelve además lo de "el dataset es de 2022".

Base del pipeline:

- Pipeline bronze → silver → gold con contrato `listings` v1.0 validado con Pandera.
- Adaptadores para las 4 muestras de Noctivel en Hugging Face, fijadas a commit.
- Reglas de calidad nacionales (silver) y de CDMX (gold); duplicados entre portales.
- DAG de Airflow 3 con ingesta en paralelo por fuente.
- Documentación: diseño (`ingestion-design.md`), diagramas (`architecture.md`) y
  regla de documentación continua en `.kiro/steering/documentation.md`.
- Resultado de la primera corrida: 2,350 ventas de casa y departamento en 601 colonias.
