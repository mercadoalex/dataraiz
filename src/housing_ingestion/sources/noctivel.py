"""Adaptadores para las muestras de Noctivel en Hugging Face.

Cada portal de Noctivel publica un esquema distinto:
- Portal A: geografía resuelta por Noctivel (`resolved_*`) y `quality_clean`.
- Portales B, C y D: columnas `location_*` y banderas `flag_*` propias.

Licencia de las muestras: uso gratuito solo para evaluación y pruebas internas;
prohibido redistribuir o revender las filas. Por eso `license_tag` viaja con
cada fila hasta gold y el modelo entrenado.
"""

from __future__ import annotations

import pandas as pd

from housing_ingestion import normalize as nz
from housing_ingestion.sources.base import Source, register
from housing_ingestion.storage import Lake

_PROVENANCE_FILES = ["LICENSE.txt", "data_dictionary.csv", "README.md"]


class _HuggingFaceDatasetSource(Source):
    """Descarga archivos de un repo de datasets de Hugging Face fijado a una revisión."""

    data_file = "sample.parquet"

    def __init__(self, config) -> None:
        super().__init__(config)
        self._resolved_revision: str | None = None

    @property
    def repo_id(self) -> str:
        return self.config.options["repo_id"]

    def _revision(self) -> str:
        """Resuelve ramas como `main` al commit concreto para que el snapshot sea reproducible."""
        if self._resolved_revision is None:
            requested = self.config.options.get("revision", "main")
            if len(requested) == 40 and all(c in "0123456789abcdef" for c in requested):
                self._resolved_revision = requested
            else:
                from huggingface_hub import HfApi

                info = HfApi().dataset_info(self.repo_id, revision=requested)
                self._resolved_revision = info.sha
        return self._resolved_revision

    def snapshot_id(self) -> str:
        return f"rev-{self._revision()[:12]}"

    def extract(self, lake: Lake, bronze_dir: str) -> list[str]:
        from huggingface_hub import hf_hub_download

        fs = lake.fs
        fs.makedirs(bronze_dir, exist_ok=True)
        paths = []
        for filename in [self.data_file, *_PROVENANCE_FILES]:
            local = hf_hub_download(
                repo_id=self.repo_id,
                filename=filename,
                repo_type="dataset",
                revision=self._revision(),
            )
            target = f"{bronze_dir}/{filename}"
            fs.put(local, target)
            if filename == self.data_file:
                paths.append(target)
        return paths

    def _read(self, lake: Lake, raw_paths: list[str]) -> pd.DataFrame:
        return pd.concat([lake.read_parquet(p) for p in raw_paths], ignore_index=True)


@register
class NoctivelPortalA(_HuggingFaceDatasetSource):
    kind = "noctivel_portal_a"

    def transform(self, lake: Lake, raw_paths: list[str]) -> pd.DataFrame:
        raw = self._read(lake, raw_paths)
        type_raw = nz.clean_str(raw["type_effective_qc"]).fillna(nz.clean_str(raw["property_type"]))
        colonia = nz.clean_str(raw["resolved_colonia"]).fillna(nz.clean_str(raw["location_zone"]))
        quality = pd.to_numeric(raw["quality_clean"], errors="coerce")

        out = pd.DataFrame(
            {
                "source_listing_id": nz.clean_str(raw["id"]),
                "operation": nz.normalize_operation(raw["operation_type"]),
                "property_type": nz.normalize_property_type(type_raw),
                "property_type_raw": type_raw,
                "price": nz.to_float(raw["price_amount"]),
                "currency": nz.clean_str(raw["price_currency"]),
                "area_built_m2": nz.to_float(raw["area_built_m2"]),
                "area_land_m2": nz.to_float(raw["area_land_m2"]),
                "bedrooms": nz.to_float(raw["bedrooms"]),
                "bathrooms": nz.to_float(raw["bathrooms"]),
                "parking_spaces": nz.to_float(raw["parking_spaces"]),
                "latitude": nz.to_float(raw["latitude"]),
                "longitude": nz.to_float(raw["longitude"]),
                "state_code": nz.clean_code(raw["resolved_state"], 2).fillna(
                    nz.state_code_from_name(raw["location_state"])
                ),
                "municipio_code": nz.clean_code(raw["resolved_cvegeo"].str[:5], 5),
                "municipio": nz.clean_str(raw["resolved_municipio"]).fillna(
                    nz.clean_str(raw["location_city"])
                ),
                "colonia": colonia,
                "colonia_key": colonia.map(nz.text_key).astype("str"),
                "first_seen_at": nz.to_utc(raw["first_date_online"]),
                "collected_at": nz.to_utc(raw["collected_at"]),
                "source_quality_ok": (quality == 1).astype("boolean").mask(quality.isna()),
            }
        )
        out["listing_uid"] = nz.listing_uid(self.name, out["source_listing_id"])
        out["snapshot_id"] = self.snapshot_id()
        return self.conform(out)


@register
class NoctivelPortalBCD(_HuggingFaceDatasetSource):
    """Portales B, C y D. Las banderas de calidad que invalidan una fila se listan
    en la configuración (`options.quality_flags`) porque cambian entre portales."""

    kind = "noctivel_portal_bcd"

    @staticmethod
    def _col(raw: pd.DataFrame, name: str) -> pd.Series:
        if name in raw.columns:
            return raw[name]
        return pd.Series(pd.NA, index=raw.index, dtype="str")

    def transform(self, lake: Lake, raw_paths: list[str]) -> pd.DataFrame:
        raw = self._read(lake, raw_paths)
        col = lambda name: self._col(raw, name)  # noqa: E731

        type_raw = nz.clean_str(col("property_type"))
        colonia = nz.clean_str(col("location_neighborhood"))
        municipio_code = nz.clean_code(col("location_municipality_code"), 5).fillna(
            nz.clean_code(col("location_municipality_by_point_code"), 5)
        )
        state_code = (
            nz.clean_code(col("location_state_code"), 2)
            .fillna(municipio_code.str[:2])
            .fillna(nz.state_code_from_name(col("location_state")))
        )

        flags = self.config.options.get("quality_flags", [])
        missing = [f for f in flags if f not in raw.columns]
        if missing:
            raise ValueError(f"{self.name}: faltan banderas de calidad en el origen: {missing}")
        if flags:
            flag_values = raw[flags].apply(pd.to_numeric, errors="coerce").fillna(0)
            quality_ok = (flag_values.sum(axis=1) == 0).astype("boolean")
        else:
            quality_ok = pd.Series(pd.NA, index=raw.index, dtype="boolean")

        out = pd.DataFrame(
            {
                "source_listing_id": nz.clean_str(col("id")),
                "operation": nz.normalize_operation(col("operation_type")),
                "property_type": nz.normalize_property_type(type_raw),
                "property_type_raw": type_raw,
                "price": nz.to_float(col("price_amount")),
                "currency": nz.clean_str(col("price_currency")),
                "area_built_m2": nz.to_float(col("area_built_m2")),
                "area_land_m2": nz.to_float(col("area_land_m2")),
                "bedrooms": nz.to_float(col("bedrooms")),
                "bathrooms": nz.to_float(col("bathrooms")),
                "parking_spaces": nz.to_float(col("parking_spaces")),
                "latitude": nz.to_float(col("latitude")),
                "longitude": nz.to_float(col("longitude")),
                "state_code": state_code,
                "municipio_code": municipio_code,
                "municipio": nz.clean_str(col("location_municipality")).fillna(
                    nz.clean_str(col("location_municipality_by_point"))
                ),
                "colonia": colonia,
                "colonia_key": colonia.map(nz.text_key).astype("str"),
                "postal_code": nz.clean_code(col("location_postal_code"), 5),
                "first_seen_at": nz.to_utc(col("first_collected_at")),
                "collected_at": nz.to_utc(col("collected_at")),
                "source_quality_ok": quality_ok,
            }
        )
        out["listing_uid"] = nz.listing_uid(self.name, out["source_listing_id"])
        out["snapshot_id"] = self.snapshot_id()
        return self.conform(out)
