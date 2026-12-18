"""Capture of the client-side environment, stored with every result."""

from __future__ import annotations

import os
import platform
import shutil
import subprocess
import sys
from importlib import metadata
from pathlib import Path
from typing import Any

from .settings import Settings

PACKAGES = ("numpy", "pyarrow", "psycopg", "psycopg-binary", "PyMySQL", "pymongo", "docker")


def cpu_count() -> int:
    counter = getattr(os, "process_cpu_count", None) or os.cpu_count
    return counter() or 1


def package_versions(names: tuple[str, ...] = PACKAGES) -> dict[str, str | None]:
    out: dict[str, str | None] = {}
    for name in names:
        try:
            out[name] = metadata.version(name)
        except metadata.PackageNotFoundError:
            out[name] = None
    return out


def git_revision(repo: Path) -> dict[str, Any] | None:
    """Commit and dirty flag of the checkout the run came from (None outside a git work tree)."""
    git = shutil.which("git")
    if not git:
        return None
    try:
        commit = subprocess.run([git, "-C", str(repo), "rev-parse", "HEAD"], capture_output=True,
                                text=True, timeout=10, check=True).stdout.strip()
        status = subprocess.run([git, "-C", str(repo), "status", "--porcelain", "--", "."],
                                capture_output=True, text=True, timeout=30, check=True).stdout
    except (OSError, subprocess.SubprocessError):
        return None
    return {"commit": commit, "dirty": bool(status.strip())}


def environment_info(settings: Settings) -> dict[str, Any]:
    return {
        "client": {
            "platform": platform.platform(),
            "machine": platform.machine(),
            "python": platform.python_version(),
            "implementation": sys.implementation.name,
            "cpu_count": cpu_count(),
            "connect_mode": settings.connect,
        },
        "packages": package_versions(),
        "envelope": settings.envelope(),
        "git": git_revision(settings.repo_root),
    }
