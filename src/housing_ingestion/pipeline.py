"""Orquestación de una corrida, independiente del orquestador.

Airflow, un cron o la CLI llaman a estas mismas funciones. Cada paso es
idempotente: repetirlo con los mismos datos de origen produce el mismo resultado
y sobrescribe la misma partición.

    ingest_source:  extract (bronze) -> transform -> quality -> validate -> silver
    build_gold:     silver (último snapshot de cada fuente) -> región -> dedup -> gold
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Any

import pandas as pd
import pandera.errors as pa_errors

from housing_ingestion import __version__
from housing_ingestion.config import PipelineConfig
from housing_ingestion.contract import SCHEMA_VERSION, SILVER_COLUMNS, SILVER_SCHEMA
from housing_ingestion.gold import build_gold_frame
from housing_ingestion.quality import apply_quality
from housing_ingestion.sources import build_source
from housing_ingestion.storage import Lake, sha256_file

log = logging.getLogger(__name__)


class DataContractError(RuntimeError):
    """Los datos de una fuente no cumplen el contrato. La corrida se detiene sin escribir."""


def new_run_id() -> str:
    return datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")


def _qc_summary(df: pd.DataFrame) -> dict[str, int]:
    return {c: int(df[c].sum()) for c in df.columns if c.startswith("qc_")}


def ingest_source(
    cfg: PipelineConfig, source_name: str, run_id: str, force_extract: bool = False
) -> dict[str, Any]:
    if source_name not in cfg.sources:
        raise KeyError(f"Fuente '{source_name}' no está habilitada en la configuración")
    lake = Lake(cfg.lake_root)
    source = build_source(cfg.sources[source_name])
    snapshot = source.snapshot_id()
    bronze_dir = lake.bronze_dir(source_name, snapshot)
    bronze_manifest = f"{bronze_dir}/_manifest.json"

    # 1. Extract -> bronze (se omite si este snapshot ya se descargó).
    if lake.exists(bronze_manifest) and not force_extract:
        manifest = lake.read_json(bronze_manifest)
        raw_paths = manifest["data_files"]
        log.info("%s: bronze %s ya existe, se reutiliza", source_name, snapshot)
    else:
        raw_paths = source.extract(lake, bronze_dir)
        manifest = {
            "source": source_name,
            "kind": source.kind,
            "snapshot_id": snapshot,
            "data_files": raw_paths,
            "sha256": {p: sha256_file(lake.fs, p) for p in raw_paths},
            "extracted_at": datetime.now(UTC).isoformat(),
            "run_id": run_id,
        }
        lake.write_json(bronze_manifest, manifest)

    # 2. Transform al contrato + reglas de calidad comunes.
    df = source.transform(lake, raw_paths)
    df = apply_quality(df, cfg.quality, cfg.fx)
    df["schema_version"] = SCHEMA_VERSION
    df["run_id"] = run_id
    df["ingested_at"] = pd.Timestamp.now(tz="UTC").as_unit("ns")
    df = df[SILVER_COLUMNS]

    # 3. Validar contrato y volumen antes de escribir nada en silver.
    try:
        SILVER_SCHEMA.validate(df, lazy=True)
    except pa_errors.SchemaErrors as exc:
        cases = exc.failure_cases[["column", "check", "failure_case"]].head(20)
        raise DataContractError(
            f"{source_name}: {len(exc.failure_cases)} violaciones del contrato. "
            f"Primeras:\n{cases.to_string(index=False)}"
        ) from exc
    min_rows = cfg.min_rows.get(source_name, 1)
    if len(df) < min_rows:
        raise DataContractError(f"{source_name}: {len(df)} filas, mínimo esperado {min_rows}")

    # 4. Escribir silver + manifiesto.
    silver_dir = lake.silver_dir(source_name, snapshot)
    path = lake.write_parquet(df, silver_dir)
    summary = {
        "source": source_name,
        "snapshot_id": snapshot,
        "schema_version": SCHEMA_VERSION,
        "pipeline_version": __version__,
        "run_id": run_id,
        "rows": len(df),
        "rows_qc_ok": int(df["qc_ok"].sum()),
        "rows_source_quality_ok": int(df["source_quality_ok"].fillna(False).sum()),
        "qc": _qc_summary(df),
        "license_tag": cfg.sources[source_name].license_tag,
        "bronze_sha256": manifest["sha256"],
        "fx": {"rates_to_mxn": cfg.fx.rates_to_mxn, "as_of": cfg.fx.as_of},
        "path": path,
        "written_at": datetime.now(UTC).isoformat(),
    }
    lake.write_json(f"{silver_dir}/_manifest.json", summary)
    log.info("%s: %d filas en silver (%d qc_ok)", source_name, len(df), summary["rows_qc_ok"])
    return summary


def _attach_catastro(df: pd.DataFrame, ref: pd.DataFrame) -> float:
    """Une el catastro por (alcaldía, colonia) y agrega columnas ref_* al vuelo."""
    from housing_ingestion import normalize as nz

    ref = ref.rename(
        columns={
            "vus_median_mxn_m2": "ref_vus_median_mxn_m2",
            "anio_construccion_median": "ref_anio_construccion_median",
        }
    )
    ref_join = ref[
        ["municipio", "colonia_key", "ref_vus_median_mxn_m2", "ref_anio_construccion_median"]
    ].copy()
    ref_join["_muni_key"] = ref_join["municipio"].map(nz.text_key)
    ref_join = ref_join.drop(columns="municipio")
    merged = df.assign(_muni_key=df["municipio"].map(nz.text_key)).merge(
        ref_join, on=["_muni_key", "colonia_key"], how="left"
    )
    for col in ["ref_vus_median_mxn_m2", "ref_anio_construccion_median"]:
        df[col] = merged[col].to_numpy()
    unique_qc = df["duplicate_of"].isna() & df["qc_ok"]
    if not unique_qc.any():
        return 0.0
    return float(df.loc[unique_qc, "ref_vus_median_mxn_m2"].notna().mean())


def _attach_shf(df: pd.DataFrame, idx: pd.DataFrame) -> tuple[float, str]:
    """Agrega el factor de actualización y el precio por m² ajustado al trimestre base.

    Une por (ámbito = estado CDMX, año, trimestre del anuncio). El trimestre sale de
    `collected_at`. Añade `ref_shf_factor`, `ref_price_m2_mxn_base` y la fecha base.
    """
    state = idx[idx["scope_level"] == "estado"]
    base_periodo = state["base_periodo"].iloc[0] if len(state) else ""
    factor_by_period = dict(zip(state["periodo"], state["factor_a_base"], strict=True))

    collected = pd.to_datetime(df["collected_at"], utc=True)
    quarter = collected.dt.quarter
    year = collected.dt.year
    periodo = year.astype("Int64").astype("str") + "Q" + quarter.astype("Int64").astype("str")
    df["ref_shf_factor"] = periodo.map(factor_by_period).astype("float64")
    df["ref_price_m2_mxn_base"] = (df["price_m2_mxn"] * df["ref_shf_factor"]).astype("float64")
    df["ref_shf_base_periodo"] = base_periodo

    unique_qc = df["duplicate_of"].isna() & df["qc_ok"]
    coverage = float(df.loc[unique_qc, "ref_shf_factor"].notna().mean()) if unique_qc.any() else 0.0
    return coverage, base_periodo


def _attach_references(lake: Lake, cfg: PipelineConfig, df: pd.DataFrame) -> dict[str, Any]:
    """Une al vuelo las tablas de referencia disponibles en el lake.

    Despacha por el tipo de referencia según sus columnas: catastro (valor de suelo
    por colonia) o SHF (factor de actualización por trimestre). No bloquea gold: si
    una referencia no está en el lake, simplemente no agrega sus columnas.
    """
    report: dict[str, Any] = {}
    for name in cfg.reference_sources:
        snapshot = lake.latest_reference_snapshot(name)
        if snapshot is None:
            continue
        ref = lake.read_parquet(f"{lake.reference_dir(name, snapshot)}/data.parquet")
        if "vus_median_mxn_m2" in ref.columns:
            coverage = _attach_catastro(df, ref)
            report[name] = {
                "snapshot": snapshot,
                "rows": len(ref),
                "coverage_qc_ok": round(coverage, 3),
            }
            log.info("referencia %s (catastro): cobertura qc_ok %.1f%%", name, 100 * coverage)
        elif "factor_a_base" in ref.columns:
            coverage, base = _attach_shf(df, ref)
            report[name] = {
                "snapshot": snapshot,
                "rows": len(ref),
                "base_periodo": base,
                "coverage_qc_ok": round(coverage, 3),
            }
            log.info(
                "referencia %s (SHF): cobertura qc_ok %.1f%%, base %s", name, 100 * coverage, base
            )
        else:
            log.warning("referencia %s: esquema no reconocido, se omite en gold", name)
    return report


def ingest_reference(
    cfg: PipelineConfig, name: str, run_id: str, force_extract: bool = False
) -> dict[str, Any]:
    """Descarga una fuente de referencia y escribe su tabla agregada por colonia."""
    from housing_ingestion.reference import build_reference_source

    if name not in cfg.reference_sources:
        raise KeyError(f"Referencia '{name}' no está habilitada en la configuración")
    lake = Lake(cfg.lake_root)
    source = build_reference_source(cfg.reference_sources[name])
    snapshot = source.snapshot_id()
    bronze_dir = lake.bronze_dir(name, snapshot)
    bronze_manifest = f"{bronze_dir}/_manifest.json"

    if lake.exists(bronze_manifest) and not force_extract:
        raw_paths = lake.read_json(bronze_manifest)["data_files"]
        log.info("%s: bronze %s ya existe, se reutiliza", name, snapshot)
    else:
        raw_paths = source.extract(lake, bronze_dir)
        lake.write_json(
            bronze_manifest,
            {
                "source": name,
                "kind": source.kind,
                "snapshot_id": snapshot,
                "data_files": raw_paths,
                "sha256": {p: sha256_file(lake.fs, p) for p in raw_paths},
                "extracted_at": datetime.now(UTC).isoformat(),
                "run_id": run_id,
            },
        )

    ref = source.build(lake, raw_paths)
    out_dir = lake.reference_dir(name, snapshot)
    path = lake.write_parquet(ref, out_dir)
    summary = {
        "source": name,
        "snapshot_id": snapshot,
        "schema_version": ref["schema_version"].iloc[0] if len(ref) else None,
        "pipeline_version": __version__,
        "run_id": run_id,
        "rows": len(ref),
        "license_tag": cfg.reference_sources[name].license_tag,
        "path": path,
        "written_at": datetime.now(UTC).isoformat(),
    }
    lake.write_json(f"{out_dir}/_manifest.json", summary)
    log.info("%s: %d colonias en referencia", name, len(ref))
    return summary


def build_gold(cfg: PipelineConfig, run_id: str) -> dict[str, Any]:
    lake = Lake(cfg.lake_root)
    frames, inputs = [], {}
    for name in cfg.sources:
        snapshot = lake.latest_silver_snapshot(name)
        if snapshot is None:
            log.warning("%s: sin datos en silver, se omite en gold", name)
            continue
        frames.append(lake.read_parquet(f"{lake.silver_dir(name, snapshot)}/data.parquet"))
        inputs[name] = snapshot
    if not frames:
        raise RuntimeError("No hay ninguna fuente en silver; ejecuta la ingesta primero")

    df = build_gold_frame(frames, cfg.gold)
    references = _attach_references(lake, cfg, df)
    out_dir = lake.gold_dir(run_id)
    path = lake.write_parquet(df, out_dir)
    unique = df["duplicate_of"].isna()
    summary = {
        "version": run_id,
        "schema_version": SCHEMA_VERSION,
        "inputs": inputs,
        "state_codes": cfg.gold.state_codes,
        "rows": len(df),
        "rows_unique": int(unique.sum()),
        "rows_unique_qc_ok": int((unique & df["qc_ok"]).sum()),
        "rows_by_source": df["source"].value_counts().to_dict(),
        "rows_by_operation": df.loc[unique, "operation"].value_counts().to_dict(),
        "license_tags": sorted(df["license_tag"].unique().tolist()),
        "references": references,
        "path": path,
        "written_at": datetime.now(UTC).isoformat(),
    }
    lake.write_json(f"{out_dir}/_manifest.json", summary)
    lake.set_latest_gold(run_id)
    log.info("gold %s: %d filas, %d únicas", run_id, len(df), summary["rows_unique"])
    return summary


def run_all(
    cfg: PipelineConfig, run_id: str | None = None, force_extract: bool = False
) -> dict[str, Any]:
    run_id = run_id or new_run_id()
    sources = [ingest_source(cfg, name, run_id, force_extract) for name in cfg.sources]
    references = [
        ingest_reference(cfg, name, run_id, force_extract) for name in cfg.reference_sources
    ]
    return {
        "run_id": run_id,
        "sources": sources,
        "references": references,
        "gold": build_gold(cfg, run_id),
    }
