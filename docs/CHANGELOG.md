# Cambios

Una entrada por PR, la más reciente arriba.

## PR #1 · Pipeline de ingesta genérico (diciembre de 2026)

- Pipeline bronze → silver → gold con contrato `listings` v1.0 validado con Pandera.
- Adaptadores para las 4 muestras de Noctivel en Hugging Face, fijadas a commit.
- Reglas de calidad nacionales (silver) y de CDMX (gold); duplicados entre portales.
- DAG de Airflow 3 con ingesta en paralelo por fuente.
- Documentación: diseño (`ingestion-design.md`), diagramas (`architecture.md`) y
  regla de documentación continua en `.kiro/steering/documentation.md`.
- Resultado de la primera corrida: 2,350 ventas de casa y departamento en 601 colonias.
