import pandas as pd
import pytest

from housing_ingestion.contract import SILVER_COLUMNS
from housing_ingestion.pipeline import DataContractError, build_gold, ingest_source, run_all
from housing_ingestion.storage import Lake
from tests.conftest import make_raw


def test_end_to_end_writes_all_layers_with_manifests(make_config):
    cfg = make_config({"a": make_raw(), "b": make_raw(id=["B1", "B2", "B3"], lat=[19.5] * 3)})
    result = run_all(cfg, run_id="r1")
    lake = Lake(cfg.lake_root)

    for name in ("a", "b"):
        assert lake.exists(f"{lake.bronze_dir(name, 'snap-1')}/_manifest.json")
        silver = lake.read_parquet(f"{lake.silver_dir(name, 'snap-1')}/data.parquet")
        assert list(silver.columns) == SILVER_COLUMNS
    assert lake.latest_gold() == "r1"
    assert result["gold"]["rows"] == 6
    assert result["gold"]["license_tags"] == ["test"]


def test_reingest_reuses_bronze_and_overwrites_silver(make_config):
    cfg = make_config({"a": make_raw()})
    first = ingest_source(cfg, "a", "r1")
    second = ingest_source(cfg, "a", "r2")
    assert cfg.sources["a"].options["extract_calls"] == 1
    assert first["rows"] == second["rows"]
    lake = Lake(cfg.lake_root)
    silver = lake.read_parquet(f"{lake.silver_dir('a', 'snap-1')}/data.parquet")
    assert silver["run_id"].unique().tolist() == ["r2"]

    ingest_source(cfg, "a", "r3", force_extract=True)
    assert cfg.sources["a"].options["extract_calls"] == 2


def test_contract_violation_stops_before_writing_silver(make_config):
    bad = make_raw(id=["DUP", "DUP", "L3"])  # listing_uid debe ser único
    cfg = make_config({"a": bad})
    with pytest.raises(DataContractError, match="listing_uid"):
        ingest_source(cfg, "a", "r1")
    lake = Lake(cfg.lake_root)
    assert not lake.exists(f"{lake.silver_dir('a', 'snap-1')}/data.parquet")


def test_min_rows_guard_catches_broken_extractions(make_config):
    cfg = make_config({"a": make_raw()}, min_rows=1000)
    with pytest.raises(DataContractError, match="mínimo"):
        ingest_source(cfg, "a", "r1")


def test_gold_uses_latest_snapshot_per_source(make_config):
    cfg = make_config({"a": make_raw()})
    ingest_source(cfg, "a", "r1")
    cfg.sources["a"].options["snapshot"] = "snap-2"
    cfg.sources["a"].options["frame"] = make_raw().iloc[:1]
    ingest_source(cfg, "a", "r2")
    summary = build_gold(cfg, "g1")
    assert summary["inputs"] == {"a": "snap-2"}
    assert summary["rows"] == 1


def test_gold_without_silver_fails_clearly(make_config):
    cfg = make_config({"a": make_raw()})
    with pytest.raises(RuntimeError, match="ingesta"):
        build_gold(cfg, "g1")
    assert isinstance(cfg.sources["a"].options["frame"], pd.DataFrame)
