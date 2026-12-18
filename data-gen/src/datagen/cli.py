"""Command line: python -m datagen <command> (see `python -m datagen --help`)."""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import sys
import time
from pathlib import Path

from polybench_common.domain import ENGINES, PROFILES
from polybench_common.settings import SettingsError, load_settings

from .chunks import PHASES, chunk_counts
from .spec import DatasetSpec, SpecError

log = logging.getLogger("datagen")


def _engines(raw: str | None) -> list[str]:
    value = raw if raw is not None else os.environ.get("ENGINES", " ".join(ENGINES))
    engines = [e for e in value.replace(",", " ").split() if e]
    unknown = [e for e in engines if e not in ENGINES]
    if unknown or not engines:
        raise SystemExit(f"--engines must name some of {' '.join(ENGINES)}, got {value!r}")
    return list(dict.fromkeys(engines))


def _spec(args: argparse.Namespace) -> DatasetSpec:
    return DatasetSpec.build(args.scale, args.seed)


def _positive(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError("must be >= 1")
    return value


def _add_dataset_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("--scale", default="0.01", help="1.0 = 10M orders (default 0.01)")
    p.add_argument("--seed", type=int, default=42, help="dataset seed (default 42)")


def _add_runtime_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("--workers", type=int, default=0, help="generator processes (default: from CPU count)")
    p.add_argument("--batch-rows", type=_positive, default=50_000,
                   help="approximate rows per load transaction (default 50000)")


def _iterate_chunks(spec: DatasetSpec, fmt: str, workers: int, batch_rows: int):
    """Yields every chunk of every phase in key order (generation in parallel)."""
    from .plan import Layout
    from .seed import default_workers, plan_workspace
    from .worker import build_chunk_task

    workers = workers or default_workers(1)
    with plan_workspace(spec, Layout.from_batch_rows(batch_rows), workers) as (plan, plan_dir, pool):
        counts = chunk_counts(plan)
        for phase in PHASES:
            n = counts[phase]
            yield from pool.map(build_chunk_task, [plan_dir] * n, [fmt] * n, [phase] * n, range(n))


def cmd_plan(args: argparse.Namespace) -> int:
    from .plan import Layout, build_plan

    spec = _spec(args)
    t0 = time.perf_counter()
    plan = build_plan(spec, Layout.from_batch_rows(args.batch_rows))
    out = {"dataset": spec.to_dict(), "fingerprint": plan.fingerprint,
           "plan_s": round(time.perf_counter() - t0, 3), "tables": plan.manifest["tables"]}
    print(json.dumps(out, indent=2))
    return 0


def cmd_fingerprint(args: argparse.Namespace) -> int:
    """SHA-256 of each table's canonical CSV stream: identical bytes on any machine."""
    spec = _spec(args)
    digests: dict[str, hashlib._Hash] = {}
    rows: dict[str, int] = {}
    for chunk in _iterate_chunks(spec, "csv", args.workers, args.batch_rows):
        for part in chunk.parts:
            digests.setdefault(part.target, hashlib.sha256()).update(part.payload)
            rows[part.target] = rows.get(part.target, 0) + part.rows
    out = {"dataset": spec.to_dict(),
           "tables": {t: {"rows": rows[t], "sha256": d.hexdigest()} for t, d in digests.items()}}
    print(json.dumps(out, indent=2))
    return 0


def cmd_dump(args: argparse.Namespace) -> int:
    """Writes the dataset to files: <table>.csv (COPY/LOAD DATA format) or <collection>.bson (mongorestore)."""
    from polybench_common.domain import COLUMNS

    spec = _spec(args)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    handles = {}
    try:
        for chunk in _iterate_chunks(spec, args.format, args.workers, args.batch_rows):
            for part in chunk.parts:
                fh = handles.get(part.target)
                if fh is None:
                    fh = handles[part.target] = open(out / f"{part.target}.{args.format}", "wb")  # noqa: SIM115
                    if args.format == "csv" and args.header:
                        fh.write((",".join(COLUMNS[part.target]) + "\n").encode())
                if args.format == "csv":
                    fh.write(part.payload)
                else:
                    for doc in part.payload:
                        fh.write(doc)
    finally:
        for fh in handles.values():
            fh.close()
    print(json.dumps({"dataset": spec.to_dict(), "files": sorted(str(out / f"{t}.{args.format}") for t in handles)},
                     indent=2))
    return 0


def cmd_seed(args: argparse.Namespace) -> int:
    from .seed import SeedOptions, seed

    settings = load_settings()
    opts = SeedOptions(profile=args.profile, streams=args.streams, workers=args.workers, prefetch=args.prefetch,
                       batch_rows=args.batch_rows, manage_schema=not args.no_schema, verify=not args.no_verify,
                       deep=args.deep)
    paths = seed(settings, _spec(args), _engines(args.engines), opts)
    for p in paths:
        print(p)
    return 0


def cmd_verify(args: argparse.Namespace) -> int:
    from polybench_common.meta import read_meta

    from .plan import Layout, build_plan
    from .verify import verify_engine

    settings = load_settings()
    manifests: dict[tuple[str, int], dict] = {}
    reports = []
    for engine in _engines(args.engines):
        meta = read_meta(engine, settings)
        if "dataset_scale" not in meta:
            reports.append({"engine": engine, "ok": False, "problems": ["no dataset loaded (run make seed)"]})
            continue
        spec = DatasetSpec.from_dict({"version": meta.get("dataset_version"), "scale": meta["dataset_scale"],
                                      "seed": int(meta["dataset_seed"])})
        key = (spec.scale, spec.seed)
        if key not in manifests:
            manifests[key] = build_plan(spec, Layout.from_batch_rows(50_000)).manifest
        report = verify_engine(engine, settings, manifests[key], deep=args.deep)
        report.update({"dataset": spec.label, "profile": meta.get("profile"), "schema_state": meta.get("schema_state")})
        reports.append(report)
        log.info("%s: %s (%s, profile=%s, state=%s, %.2fs)", engine, "OK" if report["ok"] else "FAILED",
                 spec.label, report["profile"], report["schema_state"], report["duration_s"])
        for problem in report["problems"]:
            log.error("%s:   %s", engine, problem)
    if args.json:
        print(json.dumps(reports, indent=2))
    return 0 if all(r["ok"] for r in reports) else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="datagen", description=__doc__)
    parser.add_argument("-v", "--verbose", action="store_true", help="debug logging")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("plan", help="compute the dataset plan and print its manifest (no database)")
    _add_dataset_args(p)
    p.add_argument("--batch-rows", type=_positive, default=50_000)
    p.set_defaults(func=cmd_plan)

    p = sub.add_parser("fingerprint", help="SHA-256 of every table's canonical CSV (no database)")
    _add_dataset_args(p)
    _add_runtime_args(p)
    p.set_defaults(func=cmd_fingerprint)

    p = sub.add_parser("dump", help="write the dataset to CSV or BSON files (no database)")
    _add_dataset_args(p)
    _add_runtime_args(p)
    p.add_argument("--out", required=True, help="output folder")
    p.add_argument("--format", choices=("csv", "bson"), default="csv")
    p.add_argument("--header", action="store_true", help="CSV header line")
    p.set_defaults(func=cmd_dump)

    p = sub.add_parser("seed", help="reset, bulk-load, finalize and verify the engines")
    _add_dataset_args(p)
    _add_runtime_args(p)
    p.add_argument("--profile", choices=PROFILES, default="baseline",
                   help="schema profile to reset to (ignored with --no-schema)")
    p.add_argument("--engines", help=f"subset of: {' '.join(ENGINES)} (default: $ENGINES or all)")
    p.add_argument("--streams", type=_positive, default=2, help="load connections per table (default 2)")
    p.add_argument("--prefetch", type=int, default=0, help="chunks generated ahead per stream (default: auto)")
    p.add_argument("--no-schema", action="store_true",
                   help="load into an existing empty schema; skip schema.sh reset/finalize")
    p.add_argument("--no-verify", action="store_true", help="skip the post-load verification")
    p.add_argument("--deep", action="store_true", help="also verify stock/ledger and order/line invariants")
    p.set_defaults(func=cmd_seed)

    p = sub.add_parser("verify", help="compare each engine's data with the manifest of its recorded dataset")
    p.add_argument("--engines")
    p.add_argument("--deep", action="store_true")
    p.add_argument("--json", action="store_true", help="print the reports as JSON")
    p.set_defaults(func=cmd_verify)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)-5s %(message)s", datefmt="%H:%M:%S", stream=sys.stderr)
    try:
        return args.func(args)
    except (SpecError, SettingsError) as exc:
        log.error("%s", exc)
        return 2
    except KeyboardInterrupt:
        log.error("interrupted")
        return 130
    except Exception as exc:  # noqa: BLE001 - top-level reporting
        from .seed import SeedError

        if isinstance(exc, SeedError):
            log.error("%s", exc)
            return 1
        raise
