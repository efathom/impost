"""Shared helpers for impost e2e tests (F3, F4, …).

Lifted out of ``test_crash_resume.py`` (F3) so the saga compensation test
(F4) — and future e2e tests — can reuse the same subprocess + storage
plumbing without duplication.

Surface:

* ``spawn_worker``: spawn a worker subprocess with stdout/stderr captured
  to ``tmp_path/worker-{name}.log``.
* ``stop_worker``: terminate or SIGKILL a worker and reap it.
* ``dump_worker_logs``: tail every ``worker-*.log`` in ``tmp_path`` —
  surfaces silent worker import errors / crashes in assertion-failure
  paths (pytest doesn't capture subprocess output by default).
* ``wait_for_run_status``: poll ``storage.get_run`` until status matches.
* ``make_dsn``: build a SQLite+aiosqlite DSN from a Path.

The shim ``entrypoint_with_log`` lives at module top-level so the
``multiprocessing`` ``spawn`` context can re-import + pickle it.
"""

from __future__ import annotations

import asyncio
import multiprocessing
import os
import signal
import sys
import time
from pathlib import Path

from impost.storage.protocol import IStorage
from impost.worker.pool import _worker_entrypoint

WORKER_LOG_TAIL_LINES = 50
POLL_INTERVAL_S = 0.1
WORKER_JOIN_S = 5.0


def make_dsn(db_path: Path) -> str:
    """Return a ``sqlite+aiosqlite`` DSN pointing at ``db_path``."""
    return f"sqlite+aiosqlite:///{db_path}"


def entrypoint_with_log(dsn: str, registry_path: str, log_path: str) -> None:
    """Picklable shim — redirect stdout/stderr to log_path, then call the real entrypoint.

    Must live at module top-level so multiprocessing 'spawn' can re-import +
    pickle it. Opens the log file line-buffered so a crashing worker still
    flushes its diagnostic output before the process dies.
    """
    log = open(log_path, "w", buffering=1)  # line-buffered  # noqa: SIM115 — process-lifetime fd
    sys.stdout = log
    sys.stderr = log
    _worker_entrypoint(dsn, registry_path)


def spawn_worker(
    dsn: str,
    registry_path: Path,
    *,
    name: str,
    tmp_path: Path,
    process_name_prefix: str = "impost-e2e-worker",
) -> multiprocessing.Process:
    """Spawn a worker process with stdout/stderr captured to ``tmp_path/worker-{name}.log``.

    Output capture is critical for diagnosing silent worker import errors or
    crashes — a worker that fails to boot produces no test output by default
    because multiprocessing.Process inherits but doesn't redirect file
    descriptors when 'spawn' re-execs python.
    """
    log_path = tmp_path / f"worker-{name}.log"
    ctx = multiprocessing.get_context("spawn")
    proc = ctx.Process(
        target=entrypoint_with_log,
        args=(dsn, str(registry_path), str(log_path)),
        name=f"{process_name_prefix}-{name}",
    )
    proc.start()
    return proc


def dump_worker_logs(tmp_path: Path) -> str:
    """Read all ``worker-*.log`` files in tmp_path and return their tails as a single string.

    Used in assertion-failure paths to surface worker diagnostic output that
    would otherwise be lost (pytest doesn't capture subprocess output by
    default). Returns the last ``WORKER_LOG_TAIL_LINES`` lines per worker.
    """
    chunks: list[str] = []
    for log_file in sorted(tmp_path.glob("worker-*.log")):
        try:
            lines = log_file.read_text().splitlines()
        except OSError as e:
            chunks.append(f"--- {log_file.name} (read failed: {e}) ---")
            continue
        tail = lines[-WORKER_LOG_TAIL_LINES:]
        chunks.append(f"--- {log_file.name} (last {len(tail)} lines) ---")
        chunks.extend(tail)
    return "\n".join(chunks) if chunks else "(no worker logs found)"


def stop_worker(proc: multiprocessing.Process, *, kill: bool) -> None:
    """Terminate or kill a worker process and reap it.

    ``kill=True`` uses SIGKILL (no cleanup hooks, simulates a hard crash).
    ``kill=False`` uses SIGTERM via ``proc.terminate()`` so the worker's
    shutdown handler can flush + close storage.
    """
    if not proc.is_alive():
        return
    if kill:
        os.kill(proc.pid, signal.SIGKILL)
    else:
        proc.terminate()
    proc.join(timeout=WORKER_JOIN_S)
    if proc.is_alive():
        # Last-resort SIGKILL; SIGTERM was ignored.
        proc.kill()
        proc.join(timeout=WORKER_JOIN_S)


async def wait_for_run_status(
    storage: IStorage,
    *,
    run_id: str,
    target: set[str],
    timeout_s: float,
) -> str:
    """Poll ``storage.get_run`` until ``status`` is in ``target``. Returns the final status."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        run = await storage.get_run(run_id)
        if run is not None and run.status in target:
            return run.status
        await asyncio.sleep(POLL_INTERVAL_S)
    final = await storage.get_run(run_id)
    final_status = final.status if final is not None else "<missing>"
    raise AssertionError(
        f"run {run_id} did not reach {target} within {timeout_s}s (last status: {final_status})"
    )
