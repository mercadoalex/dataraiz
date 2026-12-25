"""Construye la tabla gold: anuncios de la región, de todas las fuentes, sin duplicados.

Gold agrega sobre silver:
- Filtro por entidad (`gold.state_codes`, por ejemplo "09" para CDMX).
- `qc_outside_region`: coordenadas fuera del recuadro de la región.
- `qc_price_m2_out_of_region_range`: precio por m2 fuera del rango de la región
  (en silver solo se atrapan valores absurdos a nivel nacional).
  Ambas banderas se suman a `qc_ok`.
- `duplicate_of`: el mismo inmueble publicado en varias fuentes. Se marca, no se
  borra; quien consume gold filtra `duplicate_of.isna()`.
"""

from __future__ import annotations

import pandas as pd

from housing_ingestion.config import GoldConfig
from housing_ingestion.quality import price_m2_out_of_range


def mark_region(df: pd.DataFrame, cfg: GoldConfig) -> pd.DataFrame:
    out = df.copy()
    bbox = cfg.region_bbox
    if bbox is None:
        out["qc_outside_region"] = False
    else:
        lat, lon = out["latitude"], out["longitude"]
        inside = lat.between(bbox["lat_min"], bbox["lat_max"]) & lon.between(
            bbox["lon_min"], bbox["lon_max"]
        )
        out["qc_outside_region"] = (lat.notna() & lon.notna() & ~inside).astype(bool)
    out["qc_price_m2_out_of_region_range"] = price_m2_out_of_range(
        out, cfg.price_m2_range_by_operation
    )
    out["qc_ok"] = (
        out["qc_ok"] & ~out["qc_outside_region"] & ~out["qc_price_m2_out_of_region_range"]
    ).astype(bool)
    return out


def mark_cross_source_duplicates(df: pd.DataFrame, cfg: GoldConfig) -> pd.DataFrame:
    """Marca el mismo inmueble publicado en fuentes distintas.

    Candidatos: misma operación, tipo, punto (redondeado a `dedup_coord_decimals`)
    y superficie construida (redondeada al m2). Dentro de cada grupo, un anuncio es
    duplicado de otro ya conservado si viene de otra fuente y su precio difiere a lo
    más `dedup_price_rel_tolerance`. Se conserva primero el de mejor calidad y luego
    el más reciente. Dentro de una misma fuente nunca se marcan duplicados.
    """
    out = df.copy()
    out["duplicate_of"] = pd.Series(pd.NA, index=out.index, dtype="str")

    complete = (
        out["latitude"].notna()
        & out["longitude"].notna()
        & out["area_built_m2"].notna()
        & out["price_mxn"].notna()
    )
    if not complete.any():
        return out

    d = cfg.dedup_coord_decimals
    cand = out.loc[complete].copy()
    # price_kind entra en la clave: un cierre (precio pagado) nunca es duplicado de
    # un anuncio (precio pedido); son datos distintos del mismo inmueble.
    cand["_key"] = (
        cand["price_kind"]
        + "|" + cand["operation"]
        + "|" + cand["property_type"]
        + "|" + cand["latitude"].round(d).astype("str")
        + "|" + cand["longitude"].round(d).astype("str")
        + "|" + cand["area_built_m2"].round(0).astype("str")
    )
    cand = cand[cand.groupby("_key")["source"].transform("nunique") > 1]
    if cand.empty:
        return out

    cand["_rank"] = cand["source_quality_ok"].fillna(False).astype(int) + cand["qc_ok"].astype(int)
    cand = cand.sort_values(["_key", "_rank", "collected_at"], ascending=[True, False, False])
    tol = cfg.dedup_price_rel_tolerance
    for _, group in cand.groupby("_key", sort=False):
        keepers: list[tuple[str, str, float]] = []  # (listing_uid, source, price)
        for idx, row in group.iterrows():
            match = next(
                (
                    uid
                    for uid, src, price in keepers
                    if src != row["source"] and abs(row["price_mxn"] - price) <= tol * price
                ),
                None,
            )
            if match is None:
                keepers.append((row["listing_uid"], row["source"], row["price_mxn"]))
            else:
                out.loc[idx, "duplicate_of"] = match
    return out


def build_gold_frame(silver_frames: list[pd.DataFrame], cfg: GoldConfig) -> pd.DataFrame:
    df = pd.concat(silver_frames, ignore_index=True)
    df = df[df["state_code"].isin(cfg.state_codes)].reset_index(drop=True)
    df = mark_region(df, cfg)
    return mark_cross_source_duplicates(df, cfg)
