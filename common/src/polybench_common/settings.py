"""Connection settings for the three engines, resolved from the environment.

The containers and the clients read the same variables, so a client always talks
to the stack it belongs to. Resolution order, highest first:

  1. the process environment
  2. <repo>/.env (written by `make env`)
  3. the defaults below, which equal .env.example and the compose-file defaults

PB_CONNECT picks the address family:

  network  inside the compose network (the tools container): service names and
           container ports, e.g. postgres:5432
  host     from the host machine: 127.0.0.1 and the loopback-published *_HOST_PORT
           ports. MongoDB then needs directConnection=true, because the replica-set
           member advertises "mongo:27017", which only resolves inside the network.

PB_PG_HOST / PB_PG_PORT (and the MYSQL / MONGO equivalents) override either mode.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import quote_plus

CONNECT_MODES = ("network", "host")

# Identical to .env.example (a unit test enforces it).
DEFAULTS: dict[str, str] = {
    "DB_CPUS": "2.0",
    "DB_MEM_LIMIT": "4g",
    "DB_SHM_SIZE": "1g",
    "PG_SHARED_BUFFERS": "1GB",
    "PG_EFFECTIVE_CACHE_SIZE": "3GB",
    "MYSQL_INNODB_BUFFER_POOL_SIZE": "2G",
    "MONGO_WT_CACHE_GB": "1.5",
    "PG_IMAGE": "postgres:16-bookworm",
    "MYSQL_IMAGE": "mysql:8.4",
    "MONGO_IMAGE": "mongo:7.0",
    "TOOLS_PYTHON_IMAGE": "python:3.13-slim-trixie",
    "TOOLS_DOCKER_CLI_IMAGE": "docker:29-cli",
    "PG_USER": "polybench",
    "PG_PASSWORD": "polybench",
    "PG_DATABASE": "polybench",
    "MYSQL_ROOT_PASSWORD": "polybench-root",
    "MYSQL_USER": "polybench",
    "MYSQL_PASSWORD": "polybench",
    "MYSQL_DATABASE": "polybench",
    "MONGO_ROOT_USER": "polybench",
    "MONGO_ROOT_PASSWORD": "polybench",
    "MONGO_DATABASE": "polybench",
    "PG_HOST_PORT": "55432",
    "MYSQL_HOST_PORT": "53306",
    "MONGO_HOST_PORT": "57017",
}

# Settings recorded with every result: the resource envelope, engine and client images.
ENVELOPE_KEYS: tuple[str, ...] = (
    "DB_CPUS", "DB_MEM_LIMIT", "DB_SHM_SIZE", "PG_SHARED_BUFFERS", "PG_EFFECTIVE_CACHE_SIZE",
    "MYSQL_INNODB_BUFFER_POOL_SIZE", "MONGO_WT_CACHE_GB", "PG_IMAGE", "MYSQL_IMAGE", "MONGO_IMAGE",
    "TOOLS_PYTHON_IMAGE",
)

MONGO_REPLICA_SET = "rs0"


class SettingsError(ValueError):
    """The environment does not describe a usable PolyBench stack."""


@dataclass(frozen=True)
class PostgresSettings:
    host: str
    port: int
    user: str
    password: str = field(repr=False)
    database: str

    def connect_kwargs(self) -> dict[str, object]:
        return {"host": self.host, "port": self.port, "user": self.user,
                "password": self.password, "dbname": self.database}


@dataclass(frozen=True)
class MySQLSettings:
    host: str
    port: int
    user: str
    password: str = field(repr=False)
    database: str


@dataclass(frozen=True)
class MongoSettings:
    host: str
    port: int
    user: str
    password: str = field(repr=False)
    database: str
    replica_set: str | None
    direct: bool

    def uri(self) -> str:
        params = ["authSource=admin"]
        if self.direct:
            params.append("directConnection=true")
        elif self.replica_set:
            params.append(f"replicaSet={self.replica_set}")
        auth = f"{quote_plus(self.user)}:{quote_plus(self.password)}@"
        return f"mongodb://{auth}{self.host}:{self.port}/?{'&'.join(params)}"


@dataclass(frozen=True)
class Settings:
    connect: str
    postgres: PostgresSettings
    mysql: MySQLSettings
    mongo: MongoSettings
    repo_root: Path
    results_dir: Path
    env: Mapping[str, str] = field(repr=False)

    def envelope(self) -> dict[str, str]:
        return {key: self.env[key] for key in ENVELOPE_KEYS}


def find_repo_root(start: Path | None = None) -> Path:
    """The PolyBench root: PB_REPO_ROOT, else the nearest parent holding infra/docker-compose.yml."""
    explicit = os.environ.get("PB_REPO_ROOT")
    if explicit:
        root = Path(explicit).resolve()
        if not (root / "infra" / "docker-compose.yml").is_file():
            raise SettingsError(f"PB_REPO_ROOT={explicit} does not contain infra/docker-compose.yml")
        return root
    here = (start or Path.cwd()).resolve()
    for candidate in (here, *here.parents):
        if (candidate / "infra" / "docker-compose.yml").is_file():
            return candidate
    raise SettingsError(
        f"cannot find the PolyBench root (a folder with infra/docker-compose.yml) above {here}; "
        "run from the repository or set PB_REPO_ROOT"
    )


def parse_env_file(path: Path) -> dict[str, str]:
    """Parses KEY=VALUE lines like docker compose does for --env-file (comments, quotes)."""
    values: dict[str, str] = {}
    for lineno, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export "):].lstrip()
        key, sep, value = line.partition("=")
        key = key.strip()
        if not sep or not key.replace("_", "").isalnum():
            raise SettingsError(f"{path}:{lineno}: expected KEY=VALUE, got {raw!r}")
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
            value = value[1:-1]
        elif " #" in value:
            value = value.split(" #", 1)[0].rstrip()
        values[key] = value
    return values


def _port(env: Mapping[str, str], key: str, default: int) -> int:
    raw = env.get(key)
    if raw in (None, ""):
        return default
    try:
        port = int(raw)
    except ValueError:
        raise SettingsError(f"{key}={raw!r} is not a port number") from None
    if not 0 < port < 65536:
        raise SettingsError(f"{key}={port} is out of range")
    return port


def load_settings(environ: Mapping[str, str] | None = None, repo_root: Path | None = None) -> Settings:
    root = repo_root or find_repo_root()
    merged: dict[str, str] = dict(DEFAULTS)
    env_file = root / ".env"
    if env_file.is_file():
        merged.update(parse_env_file(env_file))
    merged.update({k: v for k, v in (os.environ if environ is None else environ).items() if v != ""})

    connect = merged.get("PB_CONNECT", "host")
    if connect not in CONNECT_MODES:
        raise SettingsError(f"PB_CONNECT must be one of {'|'.join(CONNECT_MODES)}, got {connect!r}")
    network = connect == "network"

    def host(override: str, service: str) -> str:
        return merged.get(override) or (service if network else "127.0.0.1")

    postgres = PostgresSettings(
        host=host("PB_PG_HOST", "postgres"),
        port=_port(merged, "PB_PG_PORT", 5432 if network else _port(merged, "PG_HOST_PORT", 55432)),
        user=merged["PG_USER"],
        password=merged["PG_PASSWORD"],
        database=merged["PG_DATABASE"],
    )
    mysql = MySQLSettings(
        host=host("PB_MYSQL_HOST", "mysql"),
        port=_port(merged, "PB_MYSQL_PORT", 3306 if network else _port(merged, "MYSQL_HOST_PORT", 53306)),
        user=merged["MYSQL_USER"],
        password=merged["MYSQL_PASSWORD"],
        database=merged["MYSQL_DATABASE"],
    )
    mongo = MongoSettings(
        host=host("PB_MONGO_HOST", "mongo"),
        port=_port(merged, "PB_MONGO_PORT", 27017 if network else _port(merged, "MONGO_HOST_PORT", 57017)),
        user=merged["MONGO_ROOT_USER"],
        password=merged["MONGO_ROOT_PASSWORD"],
        database=merged["MONGO_DATABASE"],
        replica_set=None if not network else MONGO_REPLICA_SET,
        direct=not network,
    )
    results_dir = Path(merged.get("PB_RESULTS_DIR") or (root / "results")).resolve()
    return Settings(connect=connect, postgres=postgres, mysql=mysql, mongo=mongo,
                    repo_root=root, results_dir=results_dir, env=merged)
