"""Validate, export or locally activate a single FastF1 batch."""

import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.providers.fastf1_batch import DATASETS, expected_session, ingest_session, isolated_path
from app.providers.session_store import activate, validate_batch


def selection(value):
    car, lap = value.split(":")
    return int(car), int(lap)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--season", type=int, required=True)
    parser.add_argument("--round", type=int, required=True)
    parser.add_argument("--provider-round", type=int)
    parser.add_argument("--session", required=True)
    parser.add_argument("--datasets", nargs="+", choices=sorted(DATASETS), required=True)
    parser.add_argument("--select", type=selection, action="append", metavar="CAR:LAP", default=[])
    parser.add_argument("--cache-dir", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--validate-only", action="store_true")
    mode.add_argument("--activate-local", action="store_true", help="Use output directory as a revision store")
    args = parser.parse_args(argv)
    if not args.validate_only and not args.output_dir:
        parser.error("--output-dir required unless validating only")
    try:
        cache = isolated_path(args.cache_dir)
        if args.output_dir:
            output = isolated_path(args.output_dir)
            if cache.is_relative_to(output) or output.is_relative_to(cache):
                raise ValueError("Cache and output must be separate directories")
        expected = expected_session(args.season, args.round, args.session)
        batch = ingest_session(args.season, args.round, args.session, args.datasets, cache,
                               selections=args.select, provider_round=args.provider_round)
        incoming = validate_batch(expected, batch)
        report = {key: batch[key] for key in ("session", "coverage", "warnings")}
        report["requested"] = {k: v["availability"] for k, v in incoming["datasets"].items()}
        if args.activate_local:
            manifest, changed = activate(output, expected, batch)
            report.update(action="activated" if changed else "no-op", revision=manifest["revision"],
                          active={k: v["availability"] for k, v in manifest["datasets"].items()})
        elif not args.validate_only:
            encoded = json.dumps(batch, allow_nan=False, separators=(",", ":"))
            output.mkdir(parents=True, exist_ok=True)
            target = output / (batch["session"]["session_id"] + ".json")
            with target.open("x", encoding="utf-8") as stream:
                stream.write(encoded)
            print(target)
        print(json.dumps(report))
    except (ValueError, RuntimeError, OSError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()

