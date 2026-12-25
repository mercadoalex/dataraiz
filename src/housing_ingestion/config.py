"""Carga la configuración del pipeline desde YAML."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from housing_ingestion.sources.base import SourceConfig


@dataclass
class FxConfig:
    """Tipo de cambio a MXN. `as_of` documenta la fecha del dato usado."""

    rates_to_mxn: dict[str, float]
    as_of: str


@dataclass
class QualityConfig:
    area_m2_range: tuple[float, float]
    price_m2_range_by_operation: dict[str, tuple[float, float]]
    bbox: dict[str, float]  # recuadro del país: lat_min, lat_max, lon_min, lon_max


@dataclass
class GoldConfig:
    state_codes: list[str]
    dedup_coord_decimals: int = 3
    dedup_price_rel_tolerance: float = 0.02
    region_bbox: dict[str, float] | None = None
    price_m2_range_by_operation: dict[str, tuple[float, float]] = field(default_factory=dict)


@dataclass
class PipelineConfig:
    lake_root: str
    fx: FxConfig
    quality: QualityConfig
    gold: GoldConfig
    sources: dict[str, SourceConfig] = field(default_factory=dict)
    min_rows: dict[str, int] = field(default_factory=dict)
    reference_sources: dict[str, SourceConfig] = field(default_factory=dict)


def _gold_config(raw: dict) -> GoldConfig:
    ranges = raw.pop("price_m2_range_by_operation", {}) or {}
    return GoldConfig(
        **raw, price_m2_range_by_operation={op: tuple(b) for op, b in ranges.items()}
    )


def load_config(path: str | Path) -> PipelineConfig:
    raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    lake_root = os.environ.get("HOUSING_LAKE_ROOT", raw["lake_root"])
    q = raw["quality"]
    sources: dict[str, SourceConfig] = {}
    min_rows: dict[str, int] = {}
    for item in raw["sources"]:
        if not item.get("enabled", True):
            continue
        sources[item["name"]] = SourceConfig(
            name=item["name"],
            kind=item["kind"],
            license_tag=item["license_tag"],
            options=item.get("options", {}),
        )
        min_rows[item["name"]] = int(item.get("min_rows", 1))
    reference_sources: dict[str, SourceConfig] = {}
    for item in raw.get("reference_sources", []):
        if not item.get("enabled", True):
            continue
        reference_sources[item["name"]] = SourceConfig(
            name=item["name"],
            kind=item["kind"],
            license_tag=item["license_tag"],
            options=item.get("options", {}),
        )
    return PipelineConfig(
        lake_root=lake_root,
        fx=FxConfig(
            rates_to_mxn={k: float(v) for k, v in raw["fx"]["rates_to_mxn"].items()},
            as_of=str(raw["fx"]["as_of"]),
        ),
        quality=QualityConfig(
            area_m2_range=tuple(q["area_m2_range"]),
            price_m2_range_by_operation={
                op: tuple(bounds) for op, bounds in q["price_m2_range_by_operation"].items()
            },
            bbox=q["bbox"],
        ),
        gold=_gold_config(raw["gold"]),
        sources=sources,
        min_rows=min_rows,
        reference_sources=reference_sources,
    )
