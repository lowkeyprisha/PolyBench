"""Live progress of a benchmark matrix, shared through files in results/live/.

  status.json  rewritten (atomically) every second while a matrix runs: the cell
               being measured, its phase, elapsed time, operations and errors so far,
               throughput of the last second and the latest telemetry; then a final
               state (finished | failed | cancelled)
  cancel       if this file appears, the running matrix stops at the next second:
               the current run ends early and is recorded as cancelled

Any process that can read the results folder (the API of the next phase, a shell)
can follow or stop a run without talking to the runner process. A status file that
says 'running' with a heartbeat younger than STALE_S also keeps a second matrix
from starting against the same databases.
"""

from __future__ import annotations

import contextlib
import json
import time
from pathlib import Path
from typing import Any

from polybench_common.results import adopt_owner, write_json_atomic

STALE_S = 15.0


class BusyError(RuntimeError):
    pass


class LiveStatus:
    def __init__(self, results_dir: Path, matrix_id: str, total_runs: int) -> None:
        self.dir = results_dir / "live"
        self.path = self.dir / "status.json"
        self.cancel_path = self.dir / "cancel"
        self.state: dict[str, Any] = {"matrix_id": matrix_id, "state": "starting", "total_runs": total_runs,
                                      "completed_runs": 0, "runs": []}

    def acquire(self) -> None:
        try:
            current = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            current = None
        if current and current.get("state") in ("starting", "running") \
                and time.time() - float(current.get("heartbeat", 0)) < STALE_S:
            raise BusyError(f"benchmark matrix {current.get('matrix_id')} is running (see {self.path}); "
                            "wait for it, or create results/live/cancel to stop it")
        self.cancel_path.unlink(missing_ok=True)
        self.write(state="running")
        adopt_owner([self.dir, self.path], self.dir.parent)

    def write(self, **fields: Any) -> None:
        self.state.update(fields)
        self.state["heartbeat"] = time.time()
        with contextlib.suppress(OSError):  # progress reporting must never break a run
            write_json_atomic(self.path, self.state)

    def cancel_requested(self) -> bool:
        return self.cancel_path.exists()

    def finish(self, state: str) -> None:
        self.state.pop("current", None)
        self.write(state=state)
        self.cancel_path.unlink(missing_ok=True)
