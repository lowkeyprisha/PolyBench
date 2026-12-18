"""Command line: python -m benchengine <command> (see `python -m benchengine --help`)."""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys

from polybench_common.settings import SettingsError, load_settings

log = logging.getLogger("benchengine")


def _env(name: str, default: str) -> str:
    value = os.environ.get(name, "").strip()
    return value or default


def _add_matrix_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("--engines", default=_env("ENGINES", "postgres mysql mongo"),
                   help="engines to benchmark (default: $ENGINES or all three)")
    p.add_argument("--workloads", default="all", help="W1..W5, comma separated (default all)")


def _add_run_args(p: argparse.ArgumentParser) -> None:
    _add_matrix_args(p)
    p.add_argument("--concurrency", default="16,64,128", help="client counts (default 16,64,128)")
    p.add_argument("--cache", default="warm", help="warm, cold or both: warm,cold (default warm)")
    p.add_argument("--warmup", type=int, default=30, help="warmup seconds before measuring, warm runs (default 30)")
    p.add_argument("--duration", type=int, default=60, help="measurement seconds (default 60)")
    p.add_argument("--repetitions", type=int, default=1, help="repeat the whole matrix N times (default 1)")
    p.add_argument("--profiles", default="",
                   help="baseline,optimized: migrate the engines to each profile in turn and run the matrix "
                        "on each (default: run on the profile the engines hold)")
    p.add_argument("--expect-profile", choices=("baseline", "optimized"), default=None,
                   help="refuse to run unless the engines hold this profile")
    p.add_argument("--threads-per-process", type=int, default=4,
                   help="client threads per worker process (default 4)")
    p.add_argument("--seed", type=int, default=1, help="workload RNG seed (default 1)")
    p.add_argument("--op-timeout", type=float, default=30.0, help="per-operation time limit, seconds (default 30)")
    p.add_argument("--max-attempts", type=int, default=5,
                   help="attempts per operation on deadlock / conflict / lock timeout (default 5)")
    p.add_argument("--cooldown", type=float, default=5.0, help="pause between runs, seconds (default 5)")
    p.add_argument("--no-plans", action="store_true", help="skip EXPLAIN capture")
    p.add_argument("--no-page-cache-drop", action="store_true",
                   help="cold runs: restart the engine but keep the kernel page cache")
    p.add_argument("--no-docker", action="store_true",
                   help="run without the Docker daemon (no container telemetry, no cold runs)")
    p.add_argument("--no-integrity-check", action="store_true", help="skip the invariant check after the matrix")


def cmd_run(args: argparse.Namespace) -> int:
    from .runner import (
        RunConfig, parse_cache_modes, parse_engines, parse_ints, plan_matrix, run_matrix,
    )
    from .workloads import parse_workloads

    settings = load_settings()
    cfg = RunConfig(warmup_s=args.warmup, duration_s=args.duration, threads_per_process=args.threads_per_process,
                    seed=args.seed, op_timeout_s=args.op_timeout, max_attempts=args.max_attempts,
                    plans=not args.no_plans, drop_page_cache=not args.no_page_cache_drop,
                    require_docker=not args.no_docker, cooldown_s=args.cooldown, expect_profile=args.expect_profile)
    cfg.validate()
    cache_modes = parse_cache_modes(args.cache)
    if args.no_docker and "cold" in cache_modes:
        raise SystemExit("cold-cache runs restart containers: they need the Docker daemon (drop --no-docker)")
    profiles = [p for p in args.profiles.replace(",", " ").split() if p]
    if any(p not in ("baseline", "optimized") for p in profiles):
        raise SystemExit("--profiles takes baseline and/or optimized")
    cells = plan_matrix(parse_engines(args.engines), parse_workloads(args.workloads), parse_ints(args.concurrency),
                        cache_modes, args.repetitions)
    n = len(cells) * max(1, len(profiles))
    per_run = (args.duration + args.warmup + args.cooldown + 10)
    log.info("%d runs, about %.0f minutes (%d s measured each)", n, n * per_run / 60, args.duration)
    summary = run_matrix(settings, cfg, cells, profiles=profiles or None,
                         integrity_check=not args.no_integrity_check)
    bad = [r for r in summary["runs"] if r["status"] != "ok"]
    invalid = [r for r in summary["runs"] if r["status"] == "ok" and not r["valid"]]
    integrity = summary.get("integrity") or {}
    broken = [e for e, v in integrity.items() if not v.get("ok")]
    print(f"matrix {summary['matrix_id']}: {len(summary['runs'])} runs, {len(bad)} failed, {len(invalid)} invalid"
          + (f"; INTEGRITY VIOLATED on {', '.join(broken)}" if broken else ""))
    return 1 if bad or broken else 0


def cmd_explain(args: argparse.Namespace) -> int:
    from polybench_common.results import new_run_id, utc_now, iso_utc, write_result

    from .access import AccessModel
    from .explain import capture
    from .prepare import preflight
    from .runner import parse_engines
    from .workloads import WORKLOADS, parse_workloads

    settings = load_settings()
    run_id = new_run_id("plans")
    out: dict = {"started_at": iso_utc(utc_now()), "plans": []}
    for engine in parse_engines(args.engines):
        meta, spec = preflight(engine, settings)
        model = AccessModel.load(spec, AccessModel.prepare(spec, settings.results_dir / ".cache"))
        for w in parse_workloads(args.workloads):
            for plan in capture(engine, settings, WORKLOADS[w], model):
                plan.update({"engine": engine, "workload": w, "profile": meta.get("profile")})
                out["plans"].append(plan)
                s = plan.get("summary") or {}
                print(f"{engine:8} {meta.get('profile', '?'):9} {w} {plan['statement']:22} "
                      f"{s.get('execution_ms', '-')!s:>9} ms  examined {s.get('rows_examined', '-')!s:>9}  "
                      f"{s.get('access_path') or plan.get('error')}")
    path = write_result(settings.results_dir, "plans", run_id, out)
    print(f"plans written to {path}")
    return 0


def cmd_check(args: argparse.Namespace) -> int:
    from .runner import integrity, parse_engines

    result = integrity(load_settings(), parse_engines(args.engines))
    print(json.dumps(result, indent=2))
    return 0 if all(v.get("ok") for v in result.values()) else 1


def cmd_index(args: argparse.Namespace) -> int:
    from .index import rebuild

    settings = load_settings()
    n = rebuild(settings.results_dir)
    print(f"indexed {n} benchmark runs into {settings.results_dir / 'index.sqlite'}")
    return 0


def cmd_workloads(args: argparse.Namespace) -> int:
    from .workloads import WORKLOADS

    if args.json:
        print(json.dumps([w.describe() for w in WORKLOADS.values()], indent=2))
        return 0
    for w in WORKLOADS.values():
        print(f"{w.name}  {w.title}  ({w.ratio_label})")
        for op, weight in w.mix:
            print(f"      {weight:3d}%  {op}")
        for op, fb in w.fallbacks.items():
            print(f"      fallback: {op} -> {fb} while the client has no state for it")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="benchengine", description="PolyBench benchmark engine")
    parser.add_argument("-v", "--verbose", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("run", help="run a benchmark matrix and write results/bench/*.json")
    _add_run_args(p)
    p.set_defaults(func=cmd_run)

    p = sub.add_parser("explain", help="capture query plans of the workloads' statements")
    _add_matrix_args(p)
    p.set_defaults(func=cmd_explain)

    p = sub.add_parser("check", help="verify cross-table invariants (stock == ledger, order totals == lines)")
    p.add_argument("--engines", default=_env("ENGINES", "postgres mysql mongo"))
    p.set_defaults(func=cmd_check)

    p = sub.add_parser("index", help="rebuild results/index.sqlite from results/bench/*.json")
    p.set_defaults(func=cmd_index)

    p = sub.add_parser("workloads", help="print the workload mixes")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_workloads)

    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s", datefmt="%H:%M:%S")
    try:
        return args.func(args)
    except (SettingsError, ValueError, RuntimeError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("interrupted", file=sys.stderr)
        return 130
