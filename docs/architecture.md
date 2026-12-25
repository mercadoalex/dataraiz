# Arquitectura del pipeline de ingesta

Diagramas de cómo se mueven los datos desde las fuentes hasta la tabla que usa el
modelo. GitHub dibuja los bloques `mermaid` directamente. Las decisiones de diseño
y las reglas detalladas están en [`ingestion-design.md`](ingestion-design.md).

## 1. Vista general

Cada fuente tiene su propio adaptador. A partir de silver, todas comparten el mismo
formato y las mismas reglas.

```mermaid
flowchart LR
    subgraph F["Fuentes"]
        HF_A["Noctivel portal A<br/>Hugging Face"]
        HF_BCD["Noctivel portales B, C, D<br/>Hugging Face"]
        FUT["Futuras: CRM de agencias,<br/>otros portales"]
    end

    subgraph AD["Adaptadores · sources/"]
        A_A["NoctivelPortalA"]
        A_BCD["NoctivelPortalBCD"]
        A_FUT["Nueva subclase de Source"]
    end

    subgraph LAKE["Data lake · disco local o S3"]
        BR[("BRONZE<br/>archivos originales<br/>+ sha256")]
        SI[("SILVER<br/>contrato listings v1.0<br/>una partición por fuente")]
        GO[("GOLD<br/>solo CDMX, todas las fuentes<br/>duplicados marcados")]
    end

    TR["train.py<br/>(siguiente etapa)"]

    HF_A --> A_A
    HF_BCD --> A_BCD
    FUT -.-> A_FUT
    A_A -- "extract" --> BR
    A_BCD -- "extract" --> BR
    A_FUT -.-> BR
    BR -- "transform + calidad nacional<br/>+ validación Pandera" --> SI
    SI -- "filtro región + calidad CDMX<br/>+ duplicados entre fuentes" --> GO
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
    PIPE["pipeline.py<br/>ingest_source · build_gold"]
    PIPE --> CONF["config.py<br/>lee el YAML"]
    PIPE --> SRC["sources/<br/>base.py · noctivel.py"]
    PIPE --> QUAL["quality.py"]
    PIPE --> GOLD["gold.py"]
    PIPE --> CON["contract.py<br/>esquema Pandera"]
    PIPE --> STO["storage.py<br/>fsspec: local o S3"]
    SRC --> NORM["normalize.py<br/>catálogos y limpieza"]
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
│   ├── data.parquet            contrato listings v1.0
│   └── _manifest.json          conteos, banderas, tipo de cambio, licencia
└── gold/listings/
    ├── version={run_id}/
    │   ├── data.parquet
    │   └── _manifest.json      snapshots usados de cada fuente
    └── _LATEST                 versión vigente
```
