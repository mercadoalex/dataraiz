---
inclusion: always
---

# Documentación del proyecto

La documentación se actualiza en el mismo PR que el código, nunca después.

## Qué actualizar en cada cambio

- `docs/architecture.md`: diagramas Mermaid de cómo fluyen los datos. Si cambia
  una etapa, un módulo, una regla de calidad o el DAG, actualiza el diagrama.
  Cada etapa nueva (entrenamiento, API, despliegue) agrega su propia sección
  con diagrama.
- `docs/ingestion-design.md` (o el documento de diseño de la etapa): decisiones
  con la alternativa descartada y por qué, reglas, limitaciones conocidas,
  siguientes pasos.
- Cifras de resultados (filas, medianas, métricas del modelo): solo números
  medidos en una corrida real; anotar la fecha y las fuentes usadas.
- `README.md`: uso rápido, estructura de carpetas y enlaces a `docs/`.
- `docs/CHANGELOG.md`: una entrada por PR con qué cambió y por qué.

## Formato

- Idioma: español.
- Diagramas en bloques `mermaid` (GitHub los dibuja). Etiquetas entre comillas,
  saltos de línea con `<br/>`, sin símbolos como `≤` que algunos navegadores no
  muestran.
- Antes de subir, validar que cada diagrama compile con
  `@mermaid-js/mermaid-cli` (`mmdc`).
- Nunca incluir filas de datos de fuentes con licencia restrictiva (Noctivel)
  en la documentación; solo conteos y estadísticos agregados.
