# Arquitectura del pipeline de ingesta

Diagramas de cómo se mueven los datos desde las fuentes hasta la tabla que usa el
modelo. GitHub dibuja los bloques `mermaid` directamente. Las decisiones de diseño
y las reglas detalladas están en [`ingestion-design.md`](ingestion-design.md).

## 1. Vista general

Cada fuente tiene su propio adaptador. A partir de silver, todas comparten el mismo
formato y las mismas reglas.

```mermaid
flowchart LR
    subgraph F["Fuentes de anuncios"]
        HF_A["Noctivel portal A<br/>precio pedido"]
        HF_BCD["Noctivel portales B, C, D<br/>precio pedido"]
        AG["CRM de agencias<br/>precio de cierre (CSV/Excel)"]
    end

    subgraph AD["Adaptadores · sources/"]
        A_A["NoctivelPortalA"]
        A_BCD["NoctivelPortalBCD"]
        A_AG["AgencyFile<br/>mapeo de columnas en YAML"]
    end

    subgraph REF_S["Referencia · reference/"]
        R_CAT["CatastroZenodo<br/>catastro CDMX 2021"]
        R_SHF["ShfDatosAbiertos<br/>índice SHF trimestral"]
    end

    subgraph LAKE["Data lake · disco local o S3"]
        BR[("BRONZE<br/>archivos originales<br/>+ sha256")]
        SI[("SILVER<br/>contrato listings v1.1<br/>una partición por fuente")]
        REF[("REFERENCE<br/>catastro por colonia<br/>SHF por trimestre")]
        GO[("GOLD<br/>solo CDMX, todas las fuentes<br/>duplicados marcados + ref_*")]
    end

    TR["train.py<br/>(siguiente etapa)"]

    HF_A --> A_A
    HF_BCD --> A_BCD
    AG --> A_AG
    A_A -- "extract" --> BR
    A_BCD -- "extract" --> BR
    A_AG -- "extract" --> BR
    R_CAT -- "extract" --> BR
    R_SHF -- "extract" --> BR
    BR -- "transform + calidad nacional<br/>+ validación Pandera" --> SI
    BR -- "agregar por colonia / trimestre" --> REF
    SI -- "filtro región + calidad CDMX<br/>+ duplicados entre fuentes" --> GO
    REF -- "unir por colonia y por fecha" --> GO
    GO -. "duplicate_of vacío y qc_ok" .-> TR
```

## 2. Una corrida, paso a paso

`ingest_source` corre una vez por fuente y `build_gold` al final
(`src/housing_ingestion/pipeline.py`). Los rombos son los puntos donde la corrida
puede detenerse sin dañar los datos que ya existen.

```mermaid
flowchart TD
    START(["Inicio: housing-ingest all<br/>o DAG de Airflow"]) --> CFG["Cargar configs/pipeline.yaml"]
    CFG --> LOOP{{"Para cada fuente habilitada"}}

    LOOP --> SNAP["snapshot_id<br/>commit de Hugging Face fijado"]
    SNAP --> HAS{"¿Ya existe bronze<br/>de este snapshot?"}
    HAS -- "Sí" --> REUSE["Reutilizar archivos"]
    HAS -- "No o --force-extract" --> EXT["extract: descargar originales,<br/>LICENSE y diccionario<br/>guardar sha256 en _manifest.json"]
    REUSE --> TRF
    EXT --> TRF["transform: mapear al contrato<br/>normalizar operación, tipo, estado,<br/>fechas a UTC"]
    TRF --> QC["apply_quality: precio en MXN,<br/>precio por m², banderas qc_*"]
    QC --> VAL{"¿Cumple el contrato<br/>y min_rows?"}
    VAL -- "No" --> STOP(["DataContractError<br/>no se escribe silver<br/>gold no avanza"])
    VAL -- "Sí" --> WSI["Escribir silver<br/>escritura atómica + _manifest.json"]
    WSI --> LOOP

    LOOP -- "Todas las fuentes OK" --> GLD["build_gold: último snapshot<br/>de cada fuente"]
    GLD --> REG["Filtrar state_code = 09<br/>banderas regionales"]
    REG --> DUP["Marcar duplicados<br/>entre fuentes"]
    DUP --> WGO["Escribir gold/version=run_id<br/>+ _manifest.json"]
    WGO --> LATEST(["Actualizar _LATEST"])
```

## 3. Cómo se decide si una fila sirve

Las filas nunca se borran: cada regla pone una bandera en `true`. `qc_ok` es
verdadero solo si ninguna bandera que bloquea está activa.

```mermaid
flowchart LR
    ROW["Fila en el contrato"] --> N

    subgraph N["Silver · reglas nacionales · quality.py"]
        direction TB
        N1["qc_missing_price<br/>precio nulo, 0 o 1"]
        N2["qc_missing_area<br/>sin superficie aplicable"]
        N3["qc_currency_unsupported<br/>moneda sin tipo de cambio"]
        N4["qc_area_out_of_range<br/>fuera de 15–20,000 m²"]
        N5["qc_price_m2_out_of_range<br/>valores absurdos en México"]
        N6["qc_outside_bbox<br/>coordenadas fuera de México"]
        N7["qc_missing_coords<br/>solo informativa"]
    end

    N --> R

    subgraph R["Gold · reglas de CDMX · gold.py"]
        direction TB
        R1["qc_outside_region<br/>fuera del recuadro de CDMX"]
        R2["qc_price_m2_out_of_region_range<br/>venta 3,000–400,000 MXN/m²<br/>renta 20–2,500 MXN/m²/mes"]
        R3["duplicate_of<br/>mismo inmueble en otro portal"]
    end

    R --> OK{"qc_ok y<br/>duplicate_of vacío"}
    OK -- "Sí" --> TRAIN["Disponible para entrenar"]
    OK -- "No" --> AUDIT["Se conserva para auditoría"]
```

## 4. DAG de Airflow

`orchestration/airflow/dags/housing_ingestion_dag.py` solo orquesta. Las fuentes se
ingieren en paralelo con *dynamic task mapping*, y `gold` espera a que todas terminen.

```mermaid
flowchart LR
    LS["list_sources<br/>lee el YAML"] --> I1["ingest<br/>noctivel_portal_a"]
    LS --> I2["ingest<br/>noctivel_portal_b"]
    LS --> I3["ingest<br/>noctivel_portal_c"]
    LS --> I4["ingest<br/>noctivel_portal_d"]
    I1 --> G["gold"]
    I2 --> G
    I3 --> G
    I4 --> G
```

- Horario: `@daily`, una corrida activa a la vez, 2 reintentos cada 10 minutos.
- Si falla cualquier `ingest`, `gold` no corre y el modelo sigue usando la versión anterior.

## 5. Módulos del código

```mermaid
flowchart TD
    CLI["cli.py<br/>housing-ingest"] --> PIPE
    DAG["DAG de Airflow"] --> PIPE
    PIPE["pipeline.py<br/>ingest_source · ingest_reference · build_gold"]
    PIPE --> CONF["config.py<br/>lee el YAML"]
    PIPE --> SRC["sources/<br/>base.py · noctivel.py · agency.py"]
    PIPE --> REF["reference/<br/>base.py · catastro.py · shf.py"]
    PIPE --> QUAL["quality.py"]
    PIPE --> GOLD["gold.py"]
    PIPE --> CON["contract.py<br/>esquema Pandera"]
    PIPE --> STO["storage.py<br/>fsspec: local o S3"]
    SRC --> NORM["normalize.py<br/>catálogos y limpieza"]
    REF --> NORM
    SRC --> CON
    GOLD --> QUAL
```

## 6. Cuántas filas sobreviven

Primera corrida, con las 4 muestras de Noctivel (diciembre de 2026).

```mermaid
flowchart TD
    A["54,000 filas<br/>4 muestras, todo México"] -->|"state_code = 09"| B["5,219 filas en CDMX"]
    B -->|"sin duplicados entre portales"| C["5,207 únicas"]
    C -->|"qc_ok"| D["3,974 únicas y limpias"]
    D -->|"venta de casa o departamento"| E["2,350 filas para entrenar<br/>601 colonias"]
```

## 7. Distribución del lake

```
data/
├── bronze/source={fuente}/snapshot={id}/
│   ├── sample.parquet, LICENSE.txt, data_dictionary.csv, README.md
│   └── _manifest.json          sha256 de cada archivo
├── silver/listings/source={fuente}/snapshot={id}/
│   ├── data.parquet            contrato listings v1.1
│   └── _manifest.json          conteos, banderas, tipo de cambio, licencia
├── reference/{fuente}/snapshot={id}/
│   ├── data.parquet            una fila por (alcaldía, colonia)
│   └── _manifest.json          filas, licencia, snapshot
└── gold/listings/
    ├── version={run_id}/
    │   ├── data.parquet        anuncios + columnas ref_* del catastro
    │   └── _manifest.json      snapshots usados y cobertura de referencias
    └── _LATEST                 versión vigente
```

## 8. Capa de referencia: catastro

El catastro no trae precios de mercado. Aporta contexto por colonia que el modelo
usa como variables y que cubre colonias donde no hay anuncios. El flujo va aparte
de los anuncios y se une al final.

```mermaid
flowchart TD
    Z["Zenodo: 16 CSV por alcaldía<br/>~2.3M predios · CC-BY 4.0"] --> E["extract a bronze"]
    E --> CL["limpiar: rango de valor de suelo,<br/>año, superficie<br/>normalizar colonia (abreviaturas)"]
    CL --> AG["agrupar por (alcaldía, colonia)<br/>mediana de valor de suelo,<br/>año, superficie · n_predios"]
    AG --> V{"¿Cumple el esquema<br/>de referencia?"}
    V -- "No" --> STOP(["error, no se escribe"])
    V -- "Sí" --> W[("REFERENCE<br/>~26,000 colonias")]
    W -- "unir a gold por<br/>(alcaldía, colonia)" --> G[("GOLD<br/>+ ref_vus_median_mxn_m2<br/>+ ref_anio_construccion_median")]
```

- **Clave de unión:** `(alcaldía, colonia_key)`. `colonia_key` normaliza mayúsculas,
  acentos y abreviaturas, así "AMPL. CHAP POLANCO" y "Ampliación Chapultepec Polanco"
  caen en la misma clave. Cubre el 91% de las ventas limpias.
- **Lo que aporta esta copia:** valor **del suelo** por colonia, no del inmueble
  (no trae uso ni clase de construcción). Correlaciona 0.42 con el precio por m² de
  los departamentos, suficiente para ser una variable útil.
- **No bloquea gold:** si no hay referencia en el lake, gold se construye igual, sin
  las columnas `ref_*`.

## 9. Capa de referencia: índice SHF

El Índice SHF ajusta precios de distintas fechas a un trimestre común. Dos precios
no son comparables si son de años distintos, aunque el inmueble sea igual, porque el
mercado se movió. Se une a cada anuncio por el trimestre de `collected_at`.

```mermaid
flowchart TD
    X["gob.mx: Excel datos abiertos<br/>base 2017=100 · trimestral · desde 2005"] --> E["extract a bronze"]
    E --> SEL["seleccionar series de CDMX:<br/>estado, 5 alcaldías, ZM Valle de México"]
    SEL --> F["factor_a_base = indice[base] / indice[periodo]<br/>base = trimestre más reciente"]
    F --> W[("REFERENCE<br/>por (ámbito, año, trimestre)")]
    W -- "unir por trimestre<br/>de collected_at" --> G[("GOLD<br/>+ ref_shf_factor<br/>+ ref_price_m2_mxn_base")]
```

- **Fórmula:** `precio_ajustado = precio * indice[trimestre_base] / indice[trimestre_del_dato]`.
  Un precio de 2022Q2 se multiplica por **1.3033** para llevarlo a 2026Q3.
- **Ámbito usado:** el estado "Ciudad de México" (serie completa 2005–2026, base 2017=100).
  Se guardan también las 5 alcaldías con serie propia (Benito Juárez, Cuauhtémoc,
  Gustavo A. Madero, Iztapalapa, Miguel Hidalgo) y la ZM Valle de México como respaldo.
- **Para qué:** resuelve que las fuentes mezclen años. Cuando entren cierres de agencias
  de 2023 o 2024, se normalizan todos al mismo trimestre antes de entrenar.
- **Columnas en gold:** `ref_shf_factor`, `ref_price_m2_mxn_base`, `ref_shf_base_periodo`.

## 10. Conector de agencias (precios de cierre)

Los anuncios dicen el precio **pedido**; el CRM de una agencia tiene el precio
**pagado**. Ese es el dato de mayor valor para el modelo, y es una fuente propia
(no depende de portales). El adaptador `AgencyFile` lee un CSV o Excel y mapea sus
columnas al contrato según el YAML, así que una agencia nueva es una entrada de
configuración, sin programar.

```mermaid
flowchart TD
    X["CSV/Excel del CRM<br/>columnas con nombres propios"] --> MAP["column_map (YAML):<br/>'Precio de Cierre' -> price<br/>'Alcaldia' -> municipio ..."]
    MAP --> V{"¿Mapeo válido?<br/>campos requeridos presentes"}
    V -- "No" --> STOP(["error, no se escribe"])
    V -- "Sí" --> T["transform: normalizar,<br/>price_kind = closed<br/>descartar columnas no mapeadas"]
    T --> SI[("SILVER<br/>igual que cualquier anuncio,<br/>con price_kind = closed")]
    SI --> GO[("GOLD")]
```

- **`price_kind`:** el contrato (v1.1) distingue `asking` (anuncios) de `closed`
  (cierres). Entra en la clave de deduplicación: un cierre nunca se marca como
  duplicado de un anuncio del mismo inmueble, porque son datos distintos.
- **LFPDPPP:** el contrato es una lista blanca. Nombre, teléfono o correo del
  comprador o del asesor que vengan en el archivo se quedan en bronze y no llegan a
  silver. El `column_map` solo puede apuntar a campos del contrato.
- **Fechas distintas:** los cierres suelen ser de varios años. El SHF (sección 9)
  los lleva a un trimestre común antes de entrenar.
- **Ejemplo de formato:** `examples/agencia_ejemplo_cierres.csv` (sin datos reales).

## 11. Entrenamiento del modelo

`housing-train` consume la tabla gold y entrena el estimador de precio por m².
El objetivo es `ref_price_m2_mxn_base` (precio ajustado por SHF al trimestre base),
en escala logarítmica. Vive en el paquete `housing_model`, aparte de la ingesta.

```mermaid
flowchart TD
    G[("GOLD")] --> POP["población: venta, casa/depto,<br/>qc_ok, sin duplicados"]
    POP --> FE["features: superficie, recámaras,<br/>baños, coordenadas, alcaldía,<br/>colonia, valor de suelo"]
    FE --> SP["split estratificado por alcaldía<br/>train / val / test"]
    SP --> B["baseline:<br/>mediana por alcaldía y tipo"]
    SP --> L["LightGBM<br/>(maneja nulos y categóricas)"]
    SP --> T["PyTorch con embeddings<br/>de colonia y alcaldía"]
    B --> CMP{"comparar por<br/>MAPE recortado (95%)"}
    L --> CMP
    T --> CMP
    CMP --> OUT["guardar mejor modelo<br/>+ report.json"]
```

**Decisiones:**

| Tema | Decisión | Por qué |
|---|---|---|
| Objetivo | `log(precio/m²)` ajustado por SHF | El precio tiene cola larga; en log importa el error relativo. El ajuste por SHF hace comparables precios de años distintos. |
| Modelos | LightGBM (baseline) y PyTorch con embeddings | LightGBM suele ganar en tablas chicas; la red es la del spec, hecha bien (embeddings, no enteros). Se elige el mejor por datos, no por preferencia. |
| Categóricas | LightGBM nativo; PyTorch con `nn.Embedding` | Tratar la colonia como un entero (Condesa=12) no tiene sentido; el embedding aprende su posición. |
| Métrica de decisión | MAPE recortado al 95% | El MAPE simple lo dominan unos pocos anuncios con datos erróneos; el recortado refleja el grueso del mercado. |
| Split | Estratificado por alcaldía | Que el test cubra toda la ciudad, no solo colonias caras. |

**Resultado medido** (4 muestras de Noctivel + SHF, 2,079 ventas, test de 312):

| Modelo | MAE | MAPE | MAPE95 | mediana APE | R²(log) |
|---|---|---|---|---|---|
| baseline (mediana) | 19,859 | 68.7% | 47.3% | 32.0% | 0.07 |
| **LightGBM** | **16,733** | **49.9%** | **34.5%** | **29.7%** | **0.35** |
| PyTorch | 32,914 | 83.5% | 47.0% | 39.8% | −0.29 |

Gana **LightGBM**. En la banda central del mercado ($30,000–60,000/m²) la mediana de
error baja a ~18%. Variables más influyentes: coordenadas, superficie y alcaldía.

**Límite actual: los datos, no el modelo.** Los peores errores son anuncios con
precio o superficie mal capturados (un depto de 2,700 m², una casa en Polanco a
$11,000/m²). El pipeline ya sube el umbral de venta a $8,000/m², pero la mejora
grande vendrá de precios de cierre de agencias (datos reales) y de más volumen, no
de afinar el modelo. PyTorch necesita más filas que las 2,000 actuales para superar
a LightGBM.

**Artefactos** (`housing-train --out models/`): `model_lgbm.txt`, `model_torch.pt`,
`preprocessor_torch.pkl` y `model_card.json`. El `model_card` es el contrato con la
API: dice qué modelo servir, las features, el target, los tipos y colonias conocidas
y el trimestre base del SHF.

## 12. API de inferencia

`housing_api` (FastAPI) carga el `model_card`, sirve el mejor modelo y responde
estimaciones. Corrige los problemas del `app.py` del spec original.

```mermaid
flowchart TD
    REQ["POST /predict<br/>colonia, alcaldía, tipo, m², ..."] --> V{"Pydantic:<br/>superficie > 0, tipo válido"}
    V -- "no" --> E422["422 con mensaje claro"]
    V -- "sí" --> NK["normalizar colonia (colonia_key)"]
    NK --> P["predictor (model_card):<br/>LightGBM o PyTorch"]
    P --> R["precio/m² y total,<br/>base temporal, advertencias"]
    ART[("models/<br/>model_card.json + artefactos")] -. "al arrancar" .-> P
```

**Qué corrige del spec original:**

| Problema del spec | Solución |
|---|---|
| Colonia desconocida → `ValueError` → 500 | El modelo la trata como categoría nueva; responde 200 con una advertencia de que usó la alcaldía. Clave para el widget de leads. |
| Sin validación de superficie | Pydantic exige `superficie_m2 > 0`; tipo inválido → 422 con mensaje. |
| Modelo y rutas fijas en el código | Carga el mejor modelo desde `model_card.json`; `HOUSING_MODEL_DIR` configurable. |
| Sin estado de salud ni versión | `/health` reporta modelo, versión y target. |
| Devuelve solo precio/m² | Devuelve también el total y el trimestre base del precio. |

Si no hay modelo en `HOUSING_MODEL_DIR`, la API arranca igual y responde 503 en
`/health` y `/predict` hasta que haya artefactos (útil si el contenedor se despliega
antes del primer entrenamiento).

Ejemplo real (LightGBM, depto 90 m² en Roma Norte): **$49,548/m², total $4.46M**,
referido a 2026Q3.
