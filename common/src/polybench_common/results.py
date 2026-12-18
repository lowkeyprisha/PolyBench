"""Structured result files: results/<kind>/<run_id>.json, written atomically.

Every result is self-describing (dataset identity, physical profile, server
version, resource envelope, tool versions), so the API and dashboard never need
to join against anything else to interpret one.
"""

from __future__ import annotations

import contextlib
import dataclasses
import json
import os
import secrets
import tempfile
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

RESULT_FORMAT_VERSION = 1


def utc_now() -> datetime:
    return datetime.now(UTC)


def iso_utc(ts: datetime) -> str:
    return ts.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def new_run_id(kind: str, now: datetime | None = None) -> str:
    """Sortable and collision-safe: 20261217T101500Z-ingest-3fa9c1."""
    ts = (now or utc_now()).astimezone(UTC)
    return f"{ts:%Y%m%dT%H%M%SZ}-{kind}-{secrets.token_hex(3)}"


def _default(obj: Any) -> Any:
    if dataclasses.is_dataclass(obj) and not isinstance(obj, type):
        return dataclasses.asdict(obj)
    if isinstance(obj, datetime):
        return iso_utc(obj)
    if isinstance(obj, date):
        return obj.isoformat()
    if isinstance(obj, Path):
        return obj.as_posix()
    if isinstance(obj, Decimal):
        return int(obj) if obj == obj.to_integral_value() else float(obj)
    if hasattr(obj, "item") and callable(obj.item):  # numpy scalars
        return obj.item()
    if hasattr(obj, "tolist") and callable(obj.tolist):  # numpy arrays
        return obj.tolist()
    raise TypeError(f"{type(obj).__name__} is not JSON serializable")


def dumps(payload: Any, *, indent: int | None = 2) -> str:
    return json.dumps(payload, default=_default, indent=indent, sort_keys=False, ensure_ascii=False)


def write_json_atomic(path: Path, payload: Any) -> Path:
    """Writes to a temp file in the same folder, then renames: readers never see half a file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(dumps(payload))
            fh.write("\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.chmod(tmp, 0o644)  # mkstemp creates 0600
        os.replace(tmp, path)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise
    return path


def _adopt_owner(paths: list[Path], reference: Path) -> None:
    """In the tools container the CLI runs as root on a bind-mounted repository. Hand
    the result files and folders to the repository's owner, so a Linux host user can
    manage them without sudo (Docker Desktop maps ownership itself)."""
    if not hasattr(os, "geteuid") or os.geteuid() != 0:
        return
    try:
        owner = reference.stat()
    except OSError:
        return
    if owner.st_uid == 0:
        return
    for p in paths:
        with contextlib.suppress(OSError):
            os.chown(p, owner.st_uid, owner.st_gid)


def adopt_owner(paths: list[Path], results_dir: Path) -> None:
    """Public form of _adopt_owner for files written under results/ by other modules."""
    _adopt_owner(paths, results_dir.parent)


def write_result(results_dir: Path, kind: str, run_id: str, payload: dict[str, Any]) -> Path:
    body = {"format_version": RESULT_FORMAT_VERSION, "kind": kind, "run_id": run_id, **payload}
    path = write_json_atomic(results_dir / kind / f"{run_id}.json", body)
    _adopt_owner([results_dir, path.parent, path], results_dir.parent)
    return path
