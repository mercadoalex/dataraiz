"""DAG de Airflow 3: ingesta de todas las fuentes en paralelo y luego gold.

El DAG solo orquesta. La lógica vive en el paquete `housing_ingestion`, que se
instala en la imagen de los workers (`pip install cdmx-housing-estimator`).

Variables de entorno:
    HOUSING_PIPELINE_CONFIG  ruta al YAML (por defecto configs/pipeline.yaml)
    HOUSING_LAKE_ROOT        raíz del lake, p. ej. s3://mi-bucket/housing
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.sdk import dag, get_current_context, task

CONFIG_PATH = os.environ.get("HOUSING_PIPELINE_CONFIG", "configs/pipeline.yaml")


def _run_id() -> str:
    """Un run_id por ejecución del DAG, compartido por todas sus tareas."""
    run_after = get_current_context()["dag_run"].run_after
    return run_after.strftime("%Y%m%dT%H%M%SZ")


@dag(
    dag_id="housing_listings_ingestion",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=10)},
    tags=["housing", "ingestion"],
)
def housing_listings_ingestion():
    @task
    def list_sources() -> list[str]:
        from housing_ingestion.config import load_config

        return list(load_config(CONFIG_PATH).sources)

    @task(max_active_tis_per_dagrun=4)
    def ingest(source_name: str) -> dict:
        from housing_ingestion.config import load_config
        from housing_ingestion.pipeline import ingest_source

        return ingest_source(load_config(CONFIG_PATH), source_name, _run_id())

    @task
    def gold(_ingested: list[dict]) -> dict:
        from housing_ingestion.config import load_config
        from housing_ingestion.pipeline import build_gold

        return build_gold(load_config(CONFIG_PATH), _run_id())

    # Si una fuente falla, gold no corre y el _LATEST anterior sigue vigente.
    gold(ingest.expand(source_name=list_sources()))


housing_listings_ingestion()
