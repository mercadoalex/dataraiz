"""Lectura y escritura en el data lake por capas (bronze, silver, gold).

Todas las rutas pasan por fsspec, así que el mismo código escribe en disco
local (`data/`) en desarrollo y en `s3://bucket/...` en producción.

Distribución:
    {root}/bronze/source={src}/snapshot={snap}/<archivos originales>
    {root}/bronze/source={src}/snapshot={snap}/_manifest.json
    {root}/silver/listings/source={src}/snapshot={snap}/data.parquet
    {root}/silver/listings/source={src}/snapshot={snap}/_manifest.json
    {root}/gold/listings/version={run_id}/data.parquet
    {root}/gold/listings/version={run_id}/_manifest.json
    {root}/gold/listings/_LATEST            (contiene el run_id vigente)
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Any

import fsspec
import pandas as pd


def sha256_file(fs: fsspec.AbstractFileSystem, path: str) -> str:
    digest = hashlib.sha256()
    with fs.open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


@dataclass(frozen=True)
class Lake:
    root: str

    @property
    def fs(self) -> fsspec.AbstractFileSystem:
        fs, _ = fsspec.core.url_to_fs(self.root)
        return fs

    def _join(self, *parts: str) -> str:
        return "/".join([self.root.rstrip("/"), *parts])

    # --- rutas -------------------------------------------------------------
    def bronze_dir(self, source: str, snapshot: str) -> str:
        return self._join("bronze", f"source={source}", f"snapshot={snapshot}")

    def silver_dir(self, source: str, snapshot: str) -> str:
        return self._join("silver", "listings", f"source={source}", f"snapshot={snapshot}")

    def gold_dir(self, version: str) -> str:
        return self._join("gold", "listings", f"version={version}")

    def reference_dir(self, name: str, snapshot: str) -> str:
        return self._join("reference", name, f"snapshot={snapshot}")

    def latest_reference_snapshot(self, name: str) -> str | None:
        base = self._join("reference", name)
        if not self.exists(base):
            return None
        candidates = []
        for entry in self.fs.ls(base, detail=False):
            manifest = f"{entry}/_manifest.json"
            if self.exists(manifest):
                candidates.append(self.read_json(manifest))
        if not candidates:
            return None
        return max(candidates, key=lambda m: m["written_at"])["snapshot_id"]

    # --- utilidades --------------------------------------------------------
    def exists(self, path: str) -> bool:
        return self.fs.exists(path)

    def write_json(self, path: str, payload: dict[str, Any]) -> None:
        self.fs.makedirs(path.rsplit("/", 1)[0], exist_ok=True)
        with self.fs.open(path, "w") as fh:
            json.dump(payload, fh, indent=2, ensure_ascii=False, default=str)

    def read_json(self, path: str) -> dict[str, Any]:
        with self.fs.open(path, "r") as fh:
            return json.load(fh)

    def write_parquet(self, df: pd.DataFrame, directory: str) -> str:
        """Escribe atómicamente: primero a un temporal y luego renombra.

        Así un lector nunca ve un archivo a medio escribir, y repetir la corrida
        sobrescribe la misma partición (idempotencia).
        """
        fs = self.fs
        fs.makedirs(directory, exist_ok=True)
        final = f"{directory}/data.parquet"
        tmp = f"{directory}/.data.parquet.tmp"
        with fs.open(tmp, "wb") as fh:
            df.to_parquet(fh, index=False)
        if fs.exists(final):
            fs.rm(final)
        fs.mv(tmp, final)
        return final

    def read_parquet(self, path: str) -> pd.DataFrame:
        with self.fs.open(path, "rb") as fh:
            return pd.read_parquet(fh)

    def latest_silver_snapshot(self, source: str) -> str | None:
        """Snapshot más reciente con manifiesto (orden por fecha de escritura)."""
        base = self._join("silver", "listings", f"source={source}")
        if not self.exists(base):
            return None
        candidates = []
        for entry in self.fs.ls(base, detail=False):
            manifest = f"{entry}/_manifest.json"
            if self.exists(manifest):
                candidates.append(self.read_json(manifest))
        if not candidates:
            return None
        return max(candidates, key=lambda m: m["written_at"])["snapshot_id"]

    def set_latest_gold(self, version: str) -> None:
        with self.fs.open(self._join("gold", "listings", "_LATEST"), "w") as fh:
            fh.write(version)

    def latest_gold(self) -> str | None:
        path = self._join("gold", "listings", "_LATEST")
        if not self.exists(path):
            return None
        with self.fs.open(path, "r") as fh:
            return fh.read().strip()
