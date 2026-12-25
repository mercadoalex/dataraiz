import pandas as pd

from housing_ingestion.gold import build_gold_frame
from housing_ingestion.quality import apply_quality
from housing_ingestion.sources.base import SourceConfig, build_source
from housing_ingestion.storage import Lake
from tests.conftest import make_raw


def _silver(cfg, name, frame):
    lake = Lake(cfg.lake_root)
    config = SourceConfig(name=name, kind="fake", license_tag="t", options={"frame": frame})
    src = build_source(config)
    paths = src.extract(lake, lake.bronze_dir(name, "s"))
    return apply_quality(src.transform(lake, paths), cfg.quality, cfg.fx)


def test_land_uses_land_area_and_rent_uses_built_area(make_config):
    cfg = make_config({})
    df = _silver(cfg, "a", make_raw())
    assert df.loc[0, "price_m2_mxn"] == 50_000  # depto: 5M / 100 m2 construidos
    assert df.loc[1, "price_m2_mxn"] == 25_000 / 150
    assert df.loc[2, "price_m2_mxn"] == 20_000  # terreno: 8M / 400 m2 de terreno
    assert df["qc_ok"].all()


def test_usd_is_converted_and_unknown_currency_is_flagged(make_config):
    cfg = make_config({})
    df = _silver(cfg, "a", make_raw(moneda=["USD", "PEN", None]))
    assert df.loc[0, "price_mxn"] == 100_000_000
    assert df.loc[1, "qc_currency_unsupported"] and df.loc[2, "qc_currency_unsupported"]
    assert not df.loc[1, "qc_ok"]


def test_missing_coords_is_informational(make_config):
    cfg = make_config({})
    df = _silver(cfg, "a", make_raw(lat=[None, 19.35, 19.30], lon=[None, -99.16, -99.20]))
    assert df.loc[0, "qc_missing_coords"]
    assert df.loc[0, "qc_ok"]


def test_absurd_values_are_flagged_not_dropped(make_config):
    cfg = make_config({})
    df = _silver(cfg, "a", make_raw(precio=[1, 25_000, 8_000_000], m2=[100.0, 5.0, None]))
    assert len(df) == 3
    assert df.loc[0, "qc_missing_price"]
    assert df.loc[1, "qc_area_out_of_range"]
    assert df["qc_ok"].tolist() == [False, False, True]


def test_gold_filters_state_and_applies_region_rules(make_config):
    cfg = make_config({})
    raw = make_raw(
        estado=["Ciudad de México", "Jalisco", "Ciudad de México"],
        precio=[5_000_000, 25_000, 400_000],  # terreno a 1,000 MXN/m2: barato para CDMX
    )
    gold = build_gold_frame([_silver(cfg, "a", raw)], cfg.gold)
    assert gold["source_listing_id"].tolist() == ["L1", "L3"]
    assert gold.set_index("source_listing_id").loc["L3", "qc_price_m2_out_of_region_range"]
    assert not gold.set_index("source_listing_id").loc["L3", "qc_ok"]


def test_gold_marks_cross_source_duplicates_only(make_config):
    cfg = make_config({})
    a = _silver(cfg, "a", make_raw())
    # Misma publicación en otra fuente, con precio 1% distinto y coordenadas a ~10 m.
    b = _silver(
        cfg, "b", make_raw(precio=[5_050_000, 99_000, 1_000_000], lat=[19.41001, 19.0, 19.2])
    )
    gold = build_gold_frame([a, b], cfg.gold)
    dups = gold[gold["duplicate_of"].notna()]
    assert len(dups) == 1
    kept = gold.set_index("listing_uid").loc[dups["duplicate_of"].iloc[0]]
    assert {kept["source"], dups["source"].iloc[0]} == {"a", "b"}
    assert kept["source_listing_id"] == dups["source_listing_id"].iloc[0] == "L1"


def test_same_source_rows_are_never_duplicates(make_config):
    cfg = make_config({})
    raw = make_raw(id=["X1", "X2", "X3"])
    raw.loc[1] = raw.loc[0]
    raw.loc[1, "id"] = "X2"
    gold = build_gold_frame([_silver(cfg, "a", raw)], cfg.gold)
    assert gold["duplicate_of"].isna().all()
    assert isinstance(gold, pd.DataFrame)
