"""CLI: `housing-ingest --config configs/pipeline.yaml {ingest,gold,all}`."""

from __future__ import annotations

import argparse
import json
import logging
import sys

from housing_ingestion.config import load_config
from housing_ingestion.pipeline import (
    DataContractError,
    build_gold,
    ingest_reference,
    ingest_source,
    new_run_id,
    run_all,
)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="housing-ingest", description=__doc__)
    parser.add_argument("--config", default="configs/pipeline.yaml")
    parser.add_argument("--run-id", default=None, help="Por defecto, la hora UTC actual")
    sub = parser.add_subparsers(dest="command", required=True)

    p_ingest = sub.add_parser("ingest", help="Bronze + silver de una o varias fuentes")
    p_ingest.add_argument("--source", action="append", help="Repetible. Por defecto, todas")
    p_ingest.add_argument("--force-extract", action="store_true")
    p_ref = sub.add_parser("reference", help="Descarga y agrega una fuente de referencia")
    p_ref.add_argument("--source", action="append", help="Repetible. Por defecto, todas")
    p_ref.add_argument("--force-extract", action="store_true")
    sub.add_parser("gold", help="Reconstruye gold desde el último silver de cada fuente")
    p_all = sub.add_parser("all", help="Ingesta de fuentes y referencias, luego gold")
    p_all.add_argument("--force-extract", action="store_true")

    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    cfg = load_config(args.config)
    run_id = args.run_id or new_run_id()

    try:
        if args.command == "ingest":
            names = args.source or list(cfg.sources)
            result = [ingest_source(cfg, n, run_id, args.force_extract) for n in names]
        elif args.command == "reference":
            names = args.source or list(cfg.reference_sources)
            result = [ingest_reference(cfg, n, run_id, args.force_extract) for n in names]
        elif args.command == "gold":
            result = build_gold(cfg, run_id)
        else:
            result = run_all(cfg, run_id, args.force_extract)
    except DataContractError as exc:
        logging.error("%s", exc)
        return 2
    json.dump(result, sys.stdout, indent=2, ensure_ascii=False, default=str)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
