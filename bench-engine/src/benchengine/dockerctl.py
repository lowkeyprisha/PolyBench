"""Docker Engine access through the Docker SDK: containers, limits, cold restarts.

The tools container reaches the daemon through the mounted /var/run/docker.sock.
Database containers are found by the labels infra/docker-compose.yml puts on them
(io.polybench.role=database, io.polybench.engine=<engine>), not by name.

Cold cache. Restarting a database empties its own cache (shared_buffers, the
InnoDB buffer pool, the WiredTiger cache) but not the kernel page cache. InnoDB
reads with O_DIRECT and bypasses it; PostgreSQL and WiredTiger do buffered I/O and
would still read hot pages from it, so a restart alone is not cold for them. A cold
run therefore stops the engine, flushes and drops the page cache of the kernel the
containers run on (sync; echo 3 > /proc/sys/vm/drop_caches, in a short-lived
privileged container from the engine's own image), and starts the engine again.
On Docker Desktop that kernel is the Docker VM's; on a Linux host it is the host's,
so the drop briefly slows other programs there too. Whether it worked is recorded
with the run; a run whose drop failed is not marked cold-valid.
"""

from __future__ import annotations

import logging
import time
from typing import Any

log = logging.getLogger("benchengine.docker")

HEALTH_TIMEOUT_S = 300.0
STOP_TIMEOUT_S = 120


class DockerUnavailable(RuntimeError):
    pass


class Docker:
    def __init__(self, client: Any) -> None:
        self.client = client

    @classmethod
    def connect(cls) -> Docker:
        try:
            import docker

            client = docker.from_env(timeout=60)
            client.ping()
        except Exception as exc:
            raise DockerUnavailable(f"Docker daemon not reachable: {type(exc).__name__}: {exc}") from exc
        return cls(client)

    def version(self) -> dict[str, Any]:
        v = self.client.version()
        info = self.client.info()
        return {
            "server": v.get("Version"), "api": v.get("ApiVersion"), "os": info.get("OperatingSystem"),
            "kernel": info.get("KernelVersion"), "cgroup_version": info.get("CgroupVersion"),
            "cgroup_driver": info.get("CgroupDriver"), "host_cpus": info.get("NCPU"),
            "host_memory_bytes": info.get("MemTotal"), "storage_driver": info.get("Driver"),
        }

    def container(self, engine: str) -> Any:
        found = self.client.containers.list(all=True, filters={
            "label": ["io.polybench.role=database", f"io.polybench.engine={engine}"]})
        if not found:
            raise DockerUnavailable(f"no container labelled io.polybench.engine={engine}: run 'make up'")
        if len(found) > 1:
            raise DockerUnavailable(f"{len(found)} containers labelled io.polybench.engine={engine}")
        return found[0]

    @staticmethod
    def limits(container: Any) -> dict[str, Any]:
        container.reload()
        hc = container.attrs.get("HostConfig", {})
        nano = hc.get("NanoCpus") or 0
        return {
            "container": container.name,
            "image": container.attrs.get("Config", {}).get("Image"),
            "image_id": container.attrs.get("Image"),
            "cpus": nano / 1e9 if nano else None,
            "cpuset": hc.get("CpusetCpus") or None,
            "memory_bytes": hc.get("Memory") or None,
            "memory_swap_bytes": hc.get("MemorySwap") or None,
            "shm_bytes": hc.get("ShmSize") or None,
            "pids_limit": hc.get("PidsLimit") or None,
            "started_at": container.attrs.get("State", {}).get("StartedAt"),
        }

    @staticmethod
    def wait_healthy(container: Any, timeout_s: float = HEALTH_TIMEOUT_S) -> float:
        t0 = time.monotonic()
        while True:
            container.reload()
            state = container.attrs.get("State", {})
            health = (state.get("Health") or {}).get("Status")
            if state.get("Running") and health in (None, "healthy"):
                return time.monotonic() - t0
            if not state.get("Running") and state.get("Status") in ("exited", "dead"):
                raise DockerUnavailable(f"{container.name} exited with code {state.get('ExitCode')}")
            if time.monotonic() - t0 > timeout_s:
                raise DockerUnavailable(f"{container.name} not healthy after {timeout_s:.0f}s (health={health})")
            time.sleep(0.5)

    def drop_page_cache(self, image: str) -> dict[str, Any]:
        t0 = time.monotonic()
        try:
            # The images' own entrypoints start servers: replace them with a plain shell.
            self.client.containers.run(
                image, ["sync && echo 3 > /proc/sys/vm/drop_caches"], entrypoint=["sh", "-c"],
                privileged=True, network_mode="none", remove=True, user="0",
                labels={"io.polybench.role": "cache-dropper"})
            return {"dropped": True, "error": None, "duration_s": round(time.monotonic() - t0, 3)}
        except Exception as exc:
            log.warning("could not drop the kernel page cache: %s", exc)
            return {"dropped": False, "error": f"{type(exc).__name__}: {exc}"[:500],
                    "duration_s": round(time.monotonic() - t0, 3)}

    def cold_restart(self, container: Any, drop_page_cache: bool) -> dict[str, Any]:
        """Stop the engine (clean shutdown flushes its cache), drop the kernel page cache,
        start it again and wait for its health check."""
        image = container.attrs.get("Config", {}).get("Image") or container.image.id
        t0 = time.monotonic()
        container.stop(timeout=STOP_TIMEOUT_S)
        stopped = time.monotonic() - t0
        drop = self.drop_page_cache(image) if drop_page_cache else {"dropped": False, "error": "disabled",
                                                                      "duration_s": 0.0}
        container.start()
        healthy = self.wait_healthy(container)
        return {"stop_s": round(stopped, 3), "page_cache": drop, "start_to_healthy_s": round(healthy, 3),
                "total_s": round(time.monotonic() - t0, 3)}
