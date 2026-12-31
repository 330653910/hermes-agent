"""Mechanical guard: a kanban worker may not start a *production* gateway.

Why this exists
---------------
2026-12-04: a construction worker ran a self-test that executed
``hermes gateway run --replace``. The replacement gateway took over the
dispatcher, killed the incumbent, and every in-flight order failed. The
fix at the time was a prompt-level instruction in the task body
("don't start the gateway"). A prompt is not a boundary: the worker's
own terminal tool inherits the same UID, the same ``HERMES_HOME`` and
the same executable, so nothing stopped it from doing it again.

This module turns that instruction into a code path that refuses.
``hermes gateway run`` calls :func:`guard_production_gateway` before it
touches the dispatcher lock, the pid file or the service socket. The
guard refuses when the calling process is demonstrably inside a worker:

* **env lineage** — the dispatcher stamps ``HERMES_KANBAN_TASK``,
  ``HERMES_KANBAN_RUN_ID`` and ``HERMES_WORKER_SANDBOX`` into every
  worker subprocess, and those survive into the worker's own tool calls.
* **process lineage** — any ancestor pid is a live kanban ``worker_pid``
  recorded in the board DB. A worker cannot change its ancestry.
* **cwd lineage** — the process runs inside a kanban workspace or a
  native-order work directory.
* **lock lineage** — a dispatcher already holds this board's lock, so a
  second gateway would necessarily be a replacement of a live one.

Only a *supervisor* may run a production gateway. The launchd job and
the owner's one-shot launcher prove that by exporting
``HERMES_GATEWAY_SUPERVISOR=1`` (see ``~/.hermes/bin/hermes-gateway.sh``
and ``~/Library/LaunchAgents/ai.hermes.gateway.plist``). Workers never
have that variable.

Exit code 78 (``EX_CONFIG``) is deliberate: a supervisor (launchd
KeepAlive / systemd Restart=) can tell a permanent configuration
refusal apart from a crash-loop and back off instead of thrashing.
"""
from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from typing import Optional

GUARD_EXIT_CODE = 78
SUPERVISOR_ENV = "HERMES_GATEWAY_SUPERVISOR"
_DISABLE_ENV = "HERMES_GATEWAY_GUARD_DISABLE"

#: Env vars the dispatcher sets on every worker subprocess.
WORKER_ENV_MARKERS = (
    "HERMES_KANBAN_TASK",
    "HERMES_KANBAN_RUN_ID",
    "HERMES_KANBAN_CLAIM_LOCK",
    "HERMES_WORKER_SANDBOX",
)

_MAX_ANCESTOR_DEPTH = 32


def _log_path() -> Path:
    home = os.environ.get("HERMES_HOME") or str(Path.home() / ".hermes")
    return Path(home) / "logs" / "gateway-guard.log"


def _append_log(record: dict) -> None:
    try:
        path = _log_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(record, ensure_ascii=False) + "\n")
    except Exception:  # pragma: no cover - logging must never mask the refusal
        pass


def _parent_pid(pid: int) -> Optional[int]:
    """Return the parent pid of ``pid`` using ``ps`` (macOS + Linux)."""
    try:
        out = subprocess.run(
            ["ps", "-o", "ppid=", "-p", str(pid)],
            capture_output=True,
            text=True,
            timeout=5,
        ).stdout.strip()
    except Exception:
        return None
    if not out:
        return None
    try:
        return int(out.split()[0])
    except (ValueError, IndexError):
        return None


def ancestor_pids() -> list[int]:
    """Walk up the process tree from the current process."""
    chain: list[int] = []
    pid = os.getpid()
    for _ in range(_MAX_ANCESTOR_DEPTH):
        parent = _parent_pid(pid)
        if not parent or parent <= 1 or parent in chain:
            break
        chain.append(parent)
        pid = parent
    return chain


def _board_db_path() -> Path:
    override = os.environ.get("HERMES_KANBAN_DB")
    if override:
        return Path(override)
    home = Path(os.environ.get("HERMES_HOME") or (Path.home() / ".hermes"))
    return home / "kanban" / "kanban.db"


def live_worker_pids() -> set[int]:
    """Pids of kanban workers the dispatcher believes are alive.

    Best-effort and read-only: a missing/unreadable DB simply yields an
    empty set (the env and cwd checks still apply).
    """
    db = _board_db_path()
    if not db.exists():
        return set()
    pids: set[int] = set()
    try:
        conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=2)
    except Exception:
        return set()
    try:
        # Two independent sources: the run table is authoritative for
        # live workers; the task row covers older schemas / partial
        # writes. A missing table in either must not discard the other.
        for sql in (
            "SELECT worker_pid FROM task_runs "
            "WHERE status = 'running' AND worker_pid IS NOT NULL",
            "SELECT worker_pid FROM tasks "
            "WHERE status = 'running' AND worker_pid IS NOT NULL",
        ):
            try:
                for (pid,) in conn.execute(sql):
                    if pid:
                        pids.add(int(pid))
            except Exception:
                continue
    finally:
        conn.close()
    return pids


def _cwd_inside_worker_tree() -> Optional[str]:
    try:
        cwd = os.getcwd()
    except Exception:
        return None
    markers = (
        os.path.join("kanban", "workspaces"),
        os.path.join("_work", "native-orders"),
    )
    for marker in markers:
        if marker in cwd:
            return cwd
    return None


def detect_worker_context() -> dict:
    """Collect every reason this process looks like a kanban worker."""
    reasons: dict = {}

    env_hits = {k: os.environ[k] for k in WORKER_ENV_MARKERS if os.environ.get(k)}
    if env_hits:
        reasons["env"] = env_hits

    ancestors = ancestor_pids()
    workers = live_worker_pids()
    overlap = sorted(set(ancestors) & workers)
    if overlap:
        reasons["ancestor_worker_pids"] = overlap

    cwd = _cwd_inside_worker_tree()
    if cwd:
        reasons["cwd"] = cwd

    return reasons


def _dispatcher_lock_held() -> bool:
    """True when another process holds this board's dispatcher lock."""
    home = Path(os.environ.get("HERMES_HOME") or (Path.home() / ".hermes"))
    lock = home / "kanban" / ".dispatcher.lock"
    if not lock.exists():
        return False
    try:
        import fcntl

        with lock.open("r+b") as fh:
            try:
                fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                return True
            fcntl.flock(fh, fcntl.LOCK_UN)
            return False
    except Exception:
        return False


def guard_production_gateway(*, replace: bool) -> None:
    """Abort a production ``gateway run`` started from worker context.

    Raises ``SystemExit(GUARD_EXIT_CODE)`` on refusal. Returns normally
    for a legitimate supervisor start.
    """
    if os.environ.get(_DISABLE_ENV) == "1":
        return
    if os.environ.get(SUPERVISOR_ENV) == "1":
        # Supervisor start (launchd job / owner launcher). Still record
        # the event so the audit log shows who started which pid.
        _append_log(
            {
                "ts": int(time.time()),
                "event": "GATEWAY_SUPERVISOR_START",
                "pid": os.getpid(),
                "ppid": os.getppid(),
                "replace": bool(replace),
            }
        )
        return

    reasons = detect_worker_context()
    lock_held = _dispatcher_lock_held()
    if lock_held:
        reasons["dispatcher_lock_held"] = True
    if not reasons:
        return

    record = {
        "ts": int(time.time()),
        "event": "GATEWAY_WORKER_SPAWN_DENIED",
        "pid": os.getpid(),
        "ppid": os.getppid(),
        "replace": bool(replace),
        "reasons": reasons,
    }
    _append_log(record)
    sys.stderr.write(
        "GATEWAY_WORKER_SPAWN_DENIED: refusing to start a production "
        "gateway from a kanban worker context.\n"
        f"  evidence: {json.dumps(reasons, ensure_ascii=False)}\n"
        "  workers must test gateway behaviour with unit tests or a "
        "throwaway HERMES_HOME, never by replacing the live gateway.\n"
        "  A supervisor (launchd job / owner launcher) must export "
        f"{SUPERVISOR_ENV}=1.\n"
    )
    sys.stderr.flush()
    raise SystemExit(GUARD_EXIT_CODE)
