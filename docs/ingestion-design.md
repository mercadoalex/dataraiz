# Diseño del pipeline de ingesta

## Objetivo

Juntar anuncios inmobiliarios de fuentes con formatos distintos en **una sola
tabla limpia, versionada y auditable** para entrenar el modelo de precio por m².
Agregar una fuente nueva (otro portal, el CRM de una agencia, un CSV manual)
debe requerir un adaptador y una entrada en el YAML, sin tocar el resto.

## Capas

Diagramas detallados en [`architecture.md`](architecture.md).

```
 Fuente ──extract──▶ BRONZE ──transform──▶ SILVER ──unificar──▶ GOLD ──▶ train.py
 (HF, CRM,          archivos originales    contrato canónico     región CDMX,
  portal)           sin modificar          + banderas qc_*       sin duplicados
                    + sha256               por fuente/snapshot   entre fuentes
```

| Capa | Contenido | Quién la lee | Se puede regenerar desde |
|---|---|---|---|
| bronze | Archivos tal como llegan, más LICENSE y diccionario de datos | Solo el pipeline (puede tener datos personales) | La fuente |
| silver | Contrato `listings` por fuente y snapshot, nivel nacional | Analistas, gold | bronze |
| gold | Unión de fuentes, filtrada a la región, con duplicados marcados | Entrenamiento | silver |

Rutas (`storage.py`):

```
data/bronze/source={fuente}/snapshot={id}/...           + _manifest.json
data/silver/listings/source={fuente}/snapshot={id}/data.parquet  + _manifest.json
data/gold/listings/version={run_id}/data.parquet        + _manifest.json
data/gold/listings/_LATEST                              (versión vigente)
```

## Decisiones

| Tema | Decisión | Alternativa descartada y por qué |
|---|---|---|
| Formato | Parquet particionado por fuente y snapshot | Delta Lake o Iceberg: útiles con millones de filas y escrituras concurrentes; hoy son ~54 mil filas. Se migra sin cambiar adaptadores. |
| Almacenamiento | fsspec: el mismo código en disco local y en S3 | Cliente boto3 directo: ata el código a AWS. |
| Contrato | Pandera, `strict=True` (lista blanca de columnas) | Great Expectations: más pesado de operar para un equipo de una persona. |
| Calidad | Marcar con `qc_*`, nunca borrar en silver | Borrar: no se puede auditar ni cambiar umbrales sin volver a descargar. |
| Orquestación | Funciones puras + DAG delgado de Airflow 3 | Lógica dentro del DAG: no se puede probar ni correr sin Airflow. Airflow es el estándar en empresas y existe administrado en AWS (MWAA). |
| Reproducibilidad | Revisión de Hugging Face fijada a un commit; `sha256` en manifiestos | Rama `main`: los datos cambian bajo tus pies. |
| Licencias | `license_tag` en cada fila hasta gold | Llevarlo en un documento aparte: se pierde. |

## Contrato `listings` v1.1

Definido en `src/housing_ingestion/contract.py`. Resumen:

- **Identidad**: `listing_uid` (hash de fuente + id de origen, estable entre corridas), `source`, `source_listing_id`, `snapshot_id`.
- **Inmueble**: `operation` (venta, renta, renta_temporal, traspaso, venta_renta, desconocida), `property_type` (departamento, casa, terreno, oficina, local, bodega_industrial, edificio, otro, desconocido), `property_type_raw`, superficies, recámaras, baños, estacionamientos.
- **Precio**: `price` y `currency` tal como se publicaron; `price_mxn` y `price_m2_mxn` calculados. En terrenos, el m² es de terreno; en el resto, de construcción. `price_kind` distingue `asking` (precio pedido, anuncios) de `closed` (precio pagado, cierres de agencias).
- **Ubicación**: coordenadas, `state_code` y `municipio_code` (claves INEGI), `municipio`, `colonia`, `colonia_key` (mayúsculas sin acentos, para unir), `postal_code`.
- **Tiempo**: `first_seen_at`, `collected_at` en UTC. Fechas sin zona se interpretan en hora de CDMX.
- **Calidad**: `source_quality_ok` (veredicto de la fuente) y `qc_*` (veredicto propio, igual para todas).
- **Linaje**: `license_tag`, `schema_version`, `run_id`, `ingested_at`.

No hay columnas de nombre, teléfono o correo del anunciante. Si una fuente las
trae, se quedan en bronze (cumplimiento de la LFPDPPP de 2025).

Versionado: agregar una columna nullable sube la versión menor; renombrar, quitar
o cambiar un tipo sube la mayor y obliga a reprocesar silver desde bronze.

## Reglas de calidad

**Silver (nacional, `quality.py`)**. Solo atrapan errores de captura evidentes,
porque un terreno rural puede valer $10/m² y un penthouse en Polanco $200,000/m².

| Bandera | Regla | Invalida `qc_ok` |
|---|---|---|
| `qc_missing_price` | sin precio o precio ≤ 1 | sí |
| `qc_missing_area` | sin superficie aplicable | sí |
| `qc_currency_unsupported` | moneda nula o sin tipo de cambio (p. ej. PEN) | sí |
| `qc_area_out_of_range` | fuera de 15–20,000 m² | sí |
| `qc_price_m2_out_of_range` | venta fuera de $5–1,000,000/m²; renta fuera de $0.5–10,000/m² | sí |
| `qc_outside_bbox` | coordenadas fuera de México | sí |
| `qc_missing_coords` | sin coordenadas | **no** (la colonia sigue sirviendo) |

**Gold (regional, `gold.py`)**:

| Bandera | Regla CDMX |
|---|---|
| `qc_outside_region` | coordenadas fuera del recuadro de CDMX |
| `qc_price_m2_out_of_region_range` | venta fuera de $3,000–400,000/m²; renta fuera de $20–2,500/m²/mes |

Los rangos de CDMX se fijaron con los percentiles 1–99 de la primera corrida.
Revisarlos cuando cambien las fuentes.

**Contrato y volumen**: si los datos violan el contrato o llegan menos filas que
`min_rows`, la corrida se detiene **antes de escribir silver**. Así un scraper
roto o un cambio de formato en la fuente no contamina el modelo.

## Duplicados entre fuentes

El mismo inmueble suele publicarse en varios portales. Gold agrupa anuncios con la
misma operación, tipo, punto redondeado a 3 decimales (~110 m) y superficie
redondeada al m². Dentro del grupo, un anuncio de **otra fuente** con precio a no
más de 2% es duplicado. Se conserva el de mejor calidad y, si empatan, el más
reciente. Los duplicados se marcan con `duplicate_of` y no se borran.

Limitaciones conocidas: dos puntos a ambos lados de un borde de redondeo no se
agrupan, y los anuncios sin coordenadas no se comparan.

## Idempotencia y fallas

- `snapshot_id` es determinista (commit de Hugging Face; fecha de corte en un CRM).
- Si bronze del snapshot ya existe, no se vuelve a descargar (`--force-extract` lo fuerza).
- Silver y gold se escriben a un temporal y luego se renombran: un lector nunca ve un archivo a medias.
- Si alguna fuente falla, gold no se construye y `_LATEST` sigue apuntando a la versión anterior.

## Agregar una fuente

1. Crear `src/housing_ingestion/sources/<fuente>.py` con una subclase de `Source`
   decorada con `@register`, que implemente `snapshot_id`, `extract` y `transform`.
   Usar los catálogos de `normalize.py` y terminar con `self.conform(df)`.
2. Importarla en `sources/__init__.py`.
3. Agregarla a `configs/pipeline.yaml` con `license_tag` y `min_rows`.
4. Agregar una prueba con filas mínimas que imiten su formato (ver `tests/test_noctivel.py`).

## Resultado de la primera corrida (muestras de Noctivel)

| Fuente | Filas (nacional) | qc_ok | Filas en CDMX |
|---|---|---|---|
| noctivel_portal_a | 13,500 | 11,997 | 1,601 |
| noctivel_portal_b | 13,500 | 11,538 | 1,291 |
| noctivel_portal_c | 13,500 | 4,219 | 1,609 |
| noctivel_portal_d | 13,500 | 8,920 | 718 |

Gold CDMX: 5,219 filas, 5,207 únicas y 3,974 únicas con `qc_ok`. Para entrenar
(venta de casas y departamentos, únicos, `qc_ok`) quedan **2,350 filas en 601
colonias**; 127 colonias tienen 5 o más anuncios. Medianas: casa $30,826/m²,
departamento $48,892/m².

El portal C tiene la peor tasa de `qc_ok` (31%) porque a 9,010 de sus filas les
falta la superficie.

## Fuentes de referencia (capa `reference`)

Las fuentes de referencia no traen precios de mercado: aportan contexto por colonia
que el modelo usa como variables y que cubre colonias sin anuncios. Van en
`src/housing_ingestion/reference/`, con su propia interfaz (`ReferenceSource`) y su
propio esquema, separado del contrato `listings`. Gold las une al final por
`(alcaldía, colonia)` y agrega columnas `ref_*`; no bloquean gold si faltan.

Hay dos fuentes de referencia: **catastro** (contexto por colonia) e **índice SHF**
(factor para comparar precios de distintas fechas). Gold las despacha por sus columnas.

### Catastro CDMX 2021

| Tema | Decisión | Por qué |
|---|---|---|
| Fuente | Copia en Zenodo (`10.5281/zenodo.22738799`), CC-BY 4.0 | El SIGCDMX oficial no responde desde fuera de México y su licencia hay que confirmarla; la copia CC-BY permite uso comercial citando la fuente. **Antes de producción, validar las condiciones del SIGCDMX oficial.** |
| Granularidad de salida | Una fila por (alcaldía, colonia), no por predio | La tabla por colonia es chica, se une fácil y no arrastra direcciones (dato personal). |
| Clave de unión | `(alcaldía, colonia_key)` | La misma colonia existe en varias alcaldías (p. ej. "XALTOCAN"). `colonia_key` expande abreviaturas del catastro ("AMPL." → "AMPLIACION"). |
| Qué aporta | Valor **del suelo** por m², año de construcción, superficies | Esta copia no trae uso ni clase de construcción, así que no se puede calcular valor del inmueble, solo del suelo. |

Medido contra la primera corrida: **2.3M predios → ~26,000 (alcaldía, colonia)**.
El valor de suelo cubre el **91%** de las ventas limpias y correlaciona **0.42** con
el precio por m² de los departamentos. Útil como variable, no como valuación.

**Limpieza antes de agregar:** se descartan valores de suelo fuera de 50–200,000
MXN/m²; año fuera de 1900–2024 y superficies no positivas pasan a nulo.

### Índice SHF

| Tema | Decisión | Por qué |
|---|---|---|
| Fuente | Excel de datos abiertos en gob.mx (SHF) | Dato público federal, base 2017=100, trimestral desde 2005. Un solo archivo con toda la serie. |
| Ámbito para CDMX | Estado "Ciudad de México" | Serie completa (87 trimestres). Se guardan también 5 alcaldías con serie propia y la ZM Valle de México como respaldo. |
| Qué calcula | `factor_a_base` hacia el trimestre más reciente | `precio * indice[base] / indice[periodo]`. Ejemplo medido: 2022Q2 → 2026Q3 = **1.3033**. |
| Unión | Por trimestre de `collected_at` | El índice es trimestral; el trimestre sale de la fecha de recolección del anuncio. |

Resuelve el problema original ("el dataset es de 2022"): un precio viejo se trae a
valores de hoy antes de entrenar, en vez de descartarlo. Columnas en gold:
`ref_shf_factor`, `ref_price_m2_mxn_base`, `ref_shf_base_periodo`.

**Limitación:** el índice mide la variación del mercado hipotecario por zona, no por
colonia. Ajusta por fecha, no corrige diferencias finas de ubicación.

## Siguientes pasos

1. **Tipo de cambio por fecha**: usar el FIX de Banxico del día de cada anuncio (serie SIE SF43718) en vez de un valor único.
2. **Más referencia**: INEGI (cercanía a metro, nivel socioeconómico por manzana), mismo patrón que el catastro. El índice SHF ya está integrado.
3. **Unión por coordenadas**: para anuncios cuya colonia no cruza por nombre, caer al predio catastral más cercano por lat/lon.
4. **Conector genérico de archivos** para exportaciones de CRM de agencias, con el mapeo de columnas en YAML. Es la vía a datos propios con precios de cierre.
5. **Infraestructura**: bucket S3 con versionado, MWAA o Airflow en EKS, alertas cuando falle una corrida o caiga el volumen.
