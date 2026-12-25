# Cambios

Una entrada por PR, la más reciente arriba.

## PR #1 · Pipeline de ingesta genérico (diciembre de 2026)

Capa de referencia y catastro (añadido al mismo PR):

- Nueva capa `reference`: tablas por colonia que enriquecen los anuncios sin ser
  anuncios. Interfaz `ReferenceSource` y esquema propio, separados del contrato `listings`.
- Adaptador `catastro_zenodo`: descarga el catastro CDMX 2021 (CC-BY 4.0, Zenodo),
  limpia y agrega ~2.3M predios a ~26,000 filas por (alcaldía, colonia).
- `gold` une el catastro por (alcaldía, colonia) y agrega `ref_vus_median_mxn_m2` y
  `ref_anio_construccion_median`. Cobertura 91% de las ventas limpias; el valor de
  suelo correlaciona 0.42 con el precio por m² de los departamentos.
- `colonia_key` ahora expande abreviaturas ("AMPL." → "AMPLIACION") para unir
  nombres de colonia escritos distinto entre catastro y anuncios.
- Comandos nuevos: `housing-ingest reference`; `all` ahora incluye las referencias.
- Reduce la dependencia de Noctivel: el catastro es una fuente propia, legal y de
  cobertura total en CDMX.

Base del pipeline:

- Pipeline bronze → silver → gold con contrato `listings` v1.0 validado con Pandera.
- Adaptadores para las 4 muestras de Noctivel en Hugging Face, fijadas a commit.
- Reglas de calidad nacionales (silver) y de CDMX (gold); duplicados entre portales.
- DAG de Airflow 3 con ingesta en paralelo por fuente.
- Documentación: diseño (`ingestion-design.md`), diagramas (`architecture.md`) y
  regla de documentación continua en `.kiro/steering/documentation.md`.
- Resultado de la primera corrida: 2,350 ventas de casa y departamento en 601 colonias.
