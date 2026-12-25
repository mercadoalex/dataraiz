from __future__ import annotations

import pandas as pd
import pytest

from housing_ingestion import normalize as nz
from housing_ingestion.config import FxConfig, GoldConfig, PipelineConfig, QualityConfig
from housing_ingestion.sources.base import Source, SourceConfig, register
from housing_ingestion.storage import Lake

CDMX_BBOX = {"lat_min": 19.04, "lat_max": 19.60, "lon_min": -99.37, "lon_max": -98.94}
MX_BBOX = {"lat_min": 14.5, "lat_max": 32.8, "lon_min": -118.5, "lon_max": -86.7}


def make_raw(**overrides) -> pd.DataFrame:
    """Tres anuncios válidos en CDMX con el formato de una fuente ficticia."""
    base = {
        "id": ["L1", "L2", "L3"],
        "op": ["Venta", "Renta", "Venta"],
        "tipo": ["Departamento", "Casa", "Terreno"],
        "precio": [5_000_000, 25_000, 8_000_000],
        "moneda": ["MXN", "MXN", "MXN"],
        "m2": [100.0, 150.0, None],
        "m2_terreno": [None, 200.0, 400.0],
        "lat": [19.41, 19.35, 19.30],
        "lon": [-99.17, -99.16, -99.20],
        "estado": ["Ciudad de México"] * 3,
        "colonia": ["Roma Norte", "Del Valle", "Tlalpan Centro"],
        "fecha": ["2026-03-01 10:00:00"] * 3,
    }
    base.update(overrides)
    return pd.DataFrame(base)


@register
class FakeSource(Source):
    """Fuente de prueba: lee `options['frame']` en vez de descargar."""

    kind = "fake"

    def snapshot_id(self) -> str:
        return self.config.options.get("snapshot", "snap-1")

    def extract(self, lake: Lake, bronze_dir: str) -> list[str]:
        self.config.options["extract_calls"] = self.config.options.get("extract_calls", 0) + 1
        lake.fs.makedirs(bronze_dir, exist_ok=True)
        path = f"{bronze_dir}/raw.parquet"
        with lake.fs.open(path, "wb") as fh:
            self.config.options["frame"].to_parquet(fh, index=False)
        return [path]

    def transform(self, lake: Lake, raw_paths: list[str]) -> pd.DataFrame:
        raw = lake.read_parquet(raw_paths[0])
        colonia = nz.clean_str(raw["colonia"])
        out = pd.DataFrame(
            {
                "source_listing_id": nz.clean_str(raw["id"]),
                "operation": nz.normalize_operation(raw["op"]),
                "property_type": nz.normalize_property_type(raw["tipo"]),
                "property_type_raw": nz.clean_str(raw["tipo"]),
                "price": nz.to_float(raw["precio"]),
                "currency": nz.clean_str(raw["moneda"]),
                "area_built_m2": nz.to_float(raw["m2"]),
                "area_land_m2": nz.to_float(raw["m2_terreno"]),
                "latitude": nz.to_float(raw["lat"]),
                "longitude": nz.to_float(raw["lon"]),
                "state_code": nz.state_code_from_name(raw["estado"]),
                "municipio": nz.clean_str(raw["municipio"])
                if "municipio" in raw.columns
                else pd.Series(pd.NA, index=raw.index, dtype="str"),
                "colonia": colonia,
                "colonia_key": nz.colonia_key_series(colonia),
                "collected_at": nz.to_utc(raw["fecha"]),
            }
        )
        out["listing_uid"] = nz.listing_uid(self.name, out["source_listing_id"])
        out["snapshot_id"] = self.snapshot_id()
        return self.conform(out)


@pytest.fixture
def make_config(tmp_path):
    def _make(frames: dict[str, pd.DataFrame], min_rows: int = 1) -> PipelineConfig:
        sources = {
            name: SourceConfig(name=name, kind="fake", license_tag="test", options={"frame": f})
            for name, f in frames.items()
        }
        return PipelineConfig(
            lake_root=str(tmp_path / "lake"),
            fx=FxConfig(rates_to_mxn={"MXN": 1.0, "USD": 20.0}, as_of="2026-01-01"),
            quality=QualityConfig(
                area_m2_range=(15, 20000),
                price_m2_range_by_operation={"venta": (5, 1_000_000), "renta": (0.5, 10_000)},
                bbox=MX_BBOX,
            ),
            gold=GoldConfig(
                state_codes=["09"],
                region_bbox=CDMX_BBOX,
                price_m2_range_by_operation={"venta": (3000, 400_000), "renta": (20, 2500)},
            ),
            sources=sources,
            min_rows={name: min_rows for name in frames},
        )

    return _make
