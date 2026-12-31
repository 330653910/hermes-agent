"""SQLite-backed Kanban board for multi-profile, multi-project collaboration.

In a fresh install the board lives at ``<root>/kanban.db`` where
``<root>`` is the **shared Hermes root** (the parent of any active
profile). Profiles intentionally collapse onto a shared board: it IS
the cross-profile coordination primitive. A worker spawned with
``hermes -p <profile>`` joins the same board as the dispatcher that
claimed the task. The same applies to ``<root>/kanban/workspaces/`` and
``<root>/kanban/logs/``.

**Multiple boards (projects):** users can create additional boards to
separate unrelated streams of work (e.g. one per project / repo / domain).
Each board is a directory under ``<root>/kanban/boards/<slug>/`` with
its own ``kanban.db``, ``workspaces/``, and ``logs/``. All boards share
the profile's Hermes home but are otherwise isolated: a worker spawned
for a task on board ``atm10-server`` sees only that board's tasks,
cannot enumerate other boards, and its dispatcher ticks don't touch
other boards' DBs.

The first (and for single-project users, only) board is ``default``.
For back-compat its on-disk DB is ``<root>/kanban.db`` (not
``boards/default/kanban.db``), so installs that predate the boards
feature keep working with zero migration. See :func:`kanban_db_path`.

Board resolution order (highest precedence first, all optional):

* ``board=`` argument passed directly to :func:`connect` / :func:`init_db`
  (explicit — used by the CLI ``--board`` flag and the dashboard
  ``?board=...`` query param).
* ``HERMES_KANBAN_BOARD`` env var (used by the dispatcher to pin workers
  to the board their task lives on — workers cannot see other boards).
* ``HERMES_KANBAN_DB`` env var (pins the DB file path directly — legacy
  override still honoured; highest precedence when the file path itself
  is what the caller wants to force).
* ``<root>/kanban/current`` — a one-line text file holding the slug of
  the "currently selected" board. Written by ``hermes kanban boards
  switch <slug>``. When absent, the active board is ``default``.

In standard installs ``<root>`` is ``~/.hermes``. In Docker / custom
deployments where ``HERMES_HOME`` points outside ``~/.hermes`` (e.g.
``/opt/hermes``), ``<root>`` is ``HERMES_HOME``. Legacy env-var
overrides still work:

* ``HERMES_KANBAN_DB`` — pin the database file path directly.
* ``HERMES_KANBAN_WORKSPACES_ROOT`` — pin the workspaces root directly.
* ``HERMES_KANBAN_HOME`` — pin the umbrella root that anchors kanban
  paths. Useful for tests and unusual deployments.

The dispatcher injects ``HERMES_KANBAN_DB``,
``HERMES_KANBAN_WORKSPACES_ROOT``, and ``HERMES_KANBAN_BOARD`` into
worker subprocess env so workers converge on the exact DB the
dispatcher used to claim their task — even under unusual symlink or
Docker layouts.

Schema is intentionally small: tasks, task_links, task_comments,
task_events.  The ``workspace_kind`` field decouples coordination from git
worktrees so that research / ops / digital-twin workloads work alongside
coding workloads.  See ``docs/hermes-kanban-v1-spec.pdf`` for the full
design specification.

Concurrency strategy: WAL mode + ``BEGIN IMMEDIATE`` for write
transactions + compare-and-swap (CAS) updates on ``tasks.status`` and
``tasks.claim_lock``.  SQLite serializes writers via its WAL lock, so at
most one claimer can win any given task.  Losers observe zero affected
rows and move on -- no retry loops, no distributed-lock machinery.
The CAS coordination is **per-board** — each board is a separate DB,
so multi-board installs get the same atomicity guarantees without any
new locking.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import math
import os
import re
import secrets
import shutil
import sqlite3
import subprocess
import sys
import threading
import logging
import time
from contextvars import ContextVar, Token
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable, Mapping, Optional

from toolsets import get_toolset_names
from hermes_cli.kanban_delivery import DeliveryEvidenceError

_log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

VALID_STATUSES = {"triage", "todo", "scheduled", "ready", "running", "blocked", "review", "done", "archived"}
VALID_INITIAL_STATUSES = {"running", "blocked"}
VALID_WORKSPACE_KINDS = {"scratch", "worktree", "dir"}
KNOWN_TOOLSET_NAMES = frozenset(name.casefold() for name in get_toolset_names())
_IS_WINDOWS = sys.platform == "win32"


def _fire_kanban_lifecycle_hook(event: str, task_id: str, **fields: Any) -> None:
    """Fire a kanban lifecycle plugin hook, fully best-effort.

    Called by the claim/complete/block transitions AFTER their write txn has
    committed, so plugin code never runs while a SQLite write lock is held and
    always observes durable board state. Any failure (plugins unavailable,
    a plugin raising, import error) is swallowed — a misbehaving observer must
    never break a board state transition.

    ``profile_name`` is resolved from the active HERMES_HOME so dispatcher- and
    worker-side hooks both carry the right profile without the caller plumbing
    it through.
    """
    try:
        from hermes_cli.plugins import invoke_hook
        from hermes_cli.profiles import get_active_profile_name
        try:
            profile_name = get_active_profile_name()
        except Exception:
            profile_name = "default"
        invoke_hook(event, task_id=task_id, profile_name=profile_name, **fields)
    except Exception as exc:  # pragma: no cover - defensive
        _log.debug("kanban lifecycle hook %s failed: %s", event, exc)


# A running task's claim is valid for 15 minutes by default; after that the
# next dispatcher tick reclaims it. Workers that outlive this window should
# call ``heartbeat_claim(task_id)`` periodically. In practice most kanban
# workloads either finish within 15m, set a longer claim explicitly, or use
# ``HERMES_KANBAN_CLAIM_TTL_SECONDS`` to raise the default claim window for
# long single-call MCP workflows.
DEFAULT_CLAIM_TTL_SECONDS = 15 * 60

# If a worker's PID is still alive but its ``last_heartbeat_at`` is
# older than this when ``release_stale_claims`` runs, treat the worker
# as wedged and reclaim regardless of PID liveness (#29747 gap 3).
# This catches the logic-loop case where the process is technically
# running but not making observable progress.  ``_touch_activity``
# bridges chunk-level liveness into ``last_heartbeat_at`` via #31752,
# so any genuinely active worker keeps its heartbeat fresh as a side
# effect of normal API traffic.
DEFAULT_CLAIM_HEARTBEAT_MAX_STALE_SECONDS = 60 * 60

# Grace added to a claim when a reclaim is deferred because the previous
# host-local worker is still alive after a termination attempt. Releasing the
# claim in that state would spawn a duplicate alongside the surviving worker —
# the runaway seen when a cgroup memory.high throttle parks a worker in
# uninterruptible (D) state, where a pending SIGKILL cannot be delivered until
# the throttle lifts. Holding the claim a short grace and retrying next tick
# stops the duplication; once no duplicate is spawned the pressure eases, the
# signal lands, and the following tick reclaims cleanly.
RECLAIM_DEFER_GRACE_SECONDS = 120


def _resolve_claim_ttl_seconds(ttl_seconds: Optional[int] = None) -> int:
    """Return the effective claim TTL, honoring the kanban env override.

    Explicit call-site values win. Otherwise a positive integer from
    ``HERMES_KANBAN_CLAIM_TTL_SECONDS`` overrides the built-in default.
    Invalid or non-positive env values fall back silently so existing
    installs keep working.
    """
    if ttl_seconds is not None:
        return max(1, int(ttl_seconds))

    raw = os.environ.get("HERMES_KANBAN_CLAIM_TTL_SECONDS", "").strip()
    if raw:
        try:
            parsed = int(raw)
        except ValueError:
            parsed = 0
        if parsed > 0:
            return parsed

    return DEFAULT_CLAIM_TTL_SECONDS


# Grace period after a task transitions to ``running`` during which
# ``detect_crashed_workers`` skips the ``_pid_alive`` check. Covers the
# fork() → /proc-visibility window where liveness can transiently report
# False for a freshly-spawned worker. The 15-minute claim TTL still
# catches genuinely-crashed workers; this only suppresses false positives
# during the launch window.
DEFAULT_CRASH_GRACE_SECONDS = 30


# Sentinel exit code a kanban worker uses to signal "I bailed because the
# provider rate-limited / exhausted quota, not because the task failed."
# The dispatcher's reap classifier maps this to a ``rate_limited`` exit kind
# so ``detect_crashed_workers`` can release the task back to ``ready``
# WITHOUT counting a failure (the circuit breaker must never trip on a
# transient throttle). 75 == BSD ``EX_TEMPFAIL`` (sysexits.h) — the
# conventional "temporary failure, retry later" code, and well clear of the
# 0/1/2 codes the worker uses for success / generic failure / usage error.
KANBAN_RATE_LIMIT_EXIT_CODE = 75


def _resolve_crash_grace_seconds() -> int:
    """Return the crash-detection grace period in seconds.

    Reads ``HERMES_KANBAN_CRASH_GRACE_SECONDS`` from the environment;
    falls back to ``DEFAULT_CRASH_GRACE_SECONDS`` when absent, empty,
    non-integer, or negative. A value of 0 restores immediate-reclaim
    behaviour (useful for tests).
    """
    raw = os.environ.get("HERMES_KANBAN_CRASH_GRACE_SECONDS", "").strip()
    if raw:
        try:
            parsed = int(raw)
        except ValueError:
            parsed = -1
        if parsed >= 0:
            return parsed
    return DEFAULT_CRASH_GRACE_SECONDS


def _resolve_rate_limit_cooldown_seconds() -> int:
    """Return the rate-limit requeue cooldown in seconds.

    Reads ``HERMES_KANBAN_RATE_LIMIT_COOLDOWN_SECONDS`` from the environment;
    falls back to ``DEFAULT_RATE_LIMIT_COOLDOWN_SECONDS`` when absent, empty,
    non-integer, or negative. A value of 0 disables the cooldown (re-spawn on
    the next tick) — useful for tests that want to assert the task becomes
    spawnable again immediately.
    """
    raw = os.environ.get(
        "HERMES_KANBAN_RATE_LIMIT_COOLDOWN_SECONDS", ""
    ).strip()
    if raw:
        try:
            parsed = int(raw)
        except ValueError:
            parsed = -1
        if parsed >= 0:
            return parsed
    return DEFAULT_RATE_LIMIT_COOLDOWN_SECONDS


# Worker-context caps so build_worker_context() stays bounded on
# pathological boards (retry-heavy tasks, comment storms, giant
# summaries). Values chosen to fit a typical 100k-char LLM prompt with
# plenty of headroom. Each constant is tuned independently so users
# who need to relax one don't have to relax all of them.
_CTX_MAX_PRIOR_ATTEMPTS = 10      # most recent N prior runs shown in full
_CTX_MAX_COMMENTS       = 30      # most recent N comments shown in full
_CTX_MAX_FIELD_BYTES    = 4 * 1024   # 4 KB per summary/error/metadata/result
_CTX_MAX_BODY_BYTES     = 8 * 1024   # 8 KB per task.body (opening post)
_CTX_MAX_COMMENT_BYTES  = 2 * 1024   # 2 KB per comment


# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------

DEFAULT_BOARD = "default"
_CURRENT_BOARD_OVERRIDE: ContextVar[str | None] = ContextVar(
    "hermes_kanban_current_board_override",
    default=None,
)


@contextlib.contextmanager
def scoped_current_board(slug: str):
    """Temporarily pin the active board for the current context only."""
    token: Token[str | None] = _CURRENT_BOARD_OVERRIDE.set(slug)
    try:
        yield
    finally:
        _CURRENT_BOARD_OVERRIDE.reset(token)

# Slug validator: lowercase alphanumerics, digits, hyphens; 1–64 chars.
# Strict enough to stop traversal (`..`) and embedded path separators, loose
# enough that kebab-case names like ``atm10-server`` or ``hermes-agent``
# pass without fuss. Board names with display formatting (spaces, emoji)
# live in ``board.json``; the slug is just the directory name.
_BOARD_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9\-_]{0,63}$")


def _normalize_board_slug(slug: Optional[str]) -> Optional[str]:
    """Lowercase + strip a slug; validate; return ``None`` for empty."""
    if slug is None:
        return None
    s = str(slug).strip().lower()
    if not s:
        return None
    if not _BOARD_SLUG_RE.match(s):
        raise ValueError(
            f"invalid board slug {slug!r}: must be 1-64 chars, lowercase "
            f"alphanumerics / hyphens / underscores, not starting with '-' or '_'"
        )
    return s


def kanban_home() -> Path:
    """Return the shared Hermes root that anchors the kanban board.

    Resolution order:

    1. ``HERMES_KANBAN_HOME`` env var when set and non-empty (explicit
       override for tests and unusual deployments).
    2. ``get_default_hermes_root()``, which already returns ``<root>``
       when ``HERMES_HOME`` is ``<root>/profiles/<name>``, and returns
       ``HERMES_HOME`` directly for Docker / custom deployments.

    The kanban board is shared across profiles **by design** (see the
    module docstring). Resolving the kanban paths through the active
    profile's ``HERMES_HOME`` would silently fork the board per profile,
    which breaks the dispatcher / worker handoff.
    """
    override = os.environ.get("HERMES_KANBAN_HOME", "").strip()
    if override:
        return Path(override).expanduser()
    from hermes_constants import get_default_hermes_root
    return get_default_hermes_root()


def boards_root() -> Path:
    """Return ``<root>/kanban/boards`` — the parent of non-default board dirs.

    ``default`` is intentionally NOT under this directory — its DB lives at
    ``<root>/kanban.db`` for back-compat with pre-boards installs. This
    function returns the directory where *additional* named boards live,
    used by :func:`list_boards` to enumerate them.
    """
    return kanban_home() / "kanban" / "boards"


def current_board_path() -> Path:
    """Return the path to ``<root>/kanban/current``.

    One-line text file written by ``hermes kanban boards switch <slug>``
    to persist the user's board selection across CLI invocations. Absent
    by default (meaning: active board is ``default``).
    """
    return kanban_home() / "kanban" / "current"


def get_current_board() -> str:
    """Return the active board slug, honouring the resolution chain.

    Order (highest precedence first):

    1. ``HERMES_KANBAN_BOARD`` env var (set by the dispatcher on worker
       spawn, or manually for ad-hoc overrides).
    2. ``<root>/kanban/current`` on disk (set by ``hermes kanban boards
       switch``), but only when that board still exists.
    3. ``DEFAULT_BOARD`` (``"default"``).

    A malformed or stale slug at any step falls through to the next layer
    with a best-effort warning — the dispatcher must never crash because a
    user hand-edited a file or removed a board directory.
    """
    scoped = (_CURRENT_BOARD_OVERRIDE.get() or "").strip()
    if scoped:
        try:
            normed = _normalize_board_slug(scoped)
            if normed and board_exists(normed):
                return normed
        except ValueError:
            pass

    env = os.environ.get("HERMES_KANBAN_BOARD", "").strip()
    if env:
        try:
            normed = _normalize_board_slug(env)
            if normed and board_exists(normed):
                return normed
        except ValueError:
            pass
    try:
        f = current_board_path()
        if f.exists():
            val = f.read_text(encoding="utf-8").strip()
            if val:
                try:
                    normed = _normalize_board_slug(val)
                    if normed and board_exists(normed):
                        return normed
                except ValueError:
                    pass
    except OSError:
        pass
    return DEFAULT_BOARD


def set_current_board(slug: str) -> Path:
    """Persist ``slug`` as the active board. Returns the file written.

    Writes ``<root>/kanban/current``. The caller should validate the slug
    exists first (via :func:`board_exists`) — this function does not —
    so that ``hermes kanban boards switch <typo>`` returns an error
    instead of silently pointing at nothing.
    """
    normed = _normalize_board_slug(slug)
    if not normed:
        raise ValueError("board slug is required")
    path = current_board_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(normed + "\n", encoding="utf-8")
    return path


def clear_current_board() -> None:
    """Remove ``<root>/kanban/current`` so the active board reverts to ``default``."""
    try:
        current_board_path().unlink()
    except FileNotFoundError:
        pass


def board_dir(board: Optional[str] = None) -> Path:
    """Return the on-disk directory for ``board``.

    ``default`` is ``<root>/kanban/boards/default/`` **for metadata only**
    (board.json + workspaces/ + logs/). Its DB file stays at
    ``<root>/kanban.db`` for back-compat — see :func:`kanban_db_path`.

    All other boards live at ``<root>/kanban/boards/<slug>/`` with
    everything inside that directory including the ``kanban.db``.
    """
    slug = _normalize_board_slug(board) or DEFAULT_BOARD
    return boards_root() / slug


def board_exists(board: Optional[str] = None) -> bool:
    """Return True if the board has persisted metadata or a DB on disk.

    ``default`` is considered to always exist — its DB is created
    on first :func:`connect` and there's no way for it to be missing
    in a configuration where the kanban feature is usable at all.
    """
    slug = _normalize_board_slug(board) or DEFAULT_BOARD
    if slug == DEFAULT_BOARD:
        return True
    d = board_dir(slug)
    return (d / "board.json").exists() or (d / "kanban.db").exists()


def kanban_db_path(board: Optional[str] = None) -> Path:
    """Return the path to the ``kanban.db`` for ``board``.

    Resolution (highest precedence first):

    1. ``HERMES_KANBAN_DB`` env var — pins the path directly. Honoured for
       back-compat and for the dispatcher→worker handoff (defense in
       depth: dispatcher injects this into worker env so workers are
       immune to any path-resolution disagreement).
    2. When ``board`` arg is None, the active board from
       :func:`get_current_board` is used.
    3. Board ``default`` → ``<root>/kanban.db`` (back-compat path).
       Other boards → ``<root>/kanban/boards/<slug>/kanban.db``.
    """
    override = os.environ.get("HERMES_KANBAN_DB", "").strip()
    if override:
        return Path(override).expanduser()
    slug = _normalize_board_slug(board)
    if slug is None:
        slug = get_current_board()
    if slug == DEFAULT_BOARD:
        return kanban_home() / "kanban.db"
    return board_dir(slug) / "kanban.db"


TEST_ISOLATION_ENV = "HERMES_KANBAN_TEST_ROOT"
SYNTHETIC_TEST_ACTOR = "hermes-native-synthetic-test"


def _assert_test_db_isolation(path: Path) -> None:
    """Fail closed when a test harness resolves outside its explicit root.

    Synthetic test runs must pin HERMES_KANBAN_TEST_ROOT to a temporary
    directory together with HERMES_HOME/HERMES_KANBAN_HOME/HERMES_KANBAN_DB.
    Inherited production overrides (especially HERMES_KANBAN_DB) can no
    longer silently redirect test writes into ~/.hermes/kanban.db.
    """
    root = os.environ.get(TEST_ISOLATION_ENV, "").strip()
    if not root:
        return
    root_resolved = Path(root).expanduser().resolve()
    resolved = path.resolve()
    home = kanban_home().resolve()
    try:
        resolved.relative_to(root_resolved)
        home.relative_to(root_resolved)
    except ValueError as exc:
        raise RuntimeError(
            "HERMES_TEST_DB_ISOLATION_VIOLATION: resolved DB or kanban home "
            f"is outside ${TEST_ISOLATION_ENV}"
        ) from exc


def is_synthetic_test_order(conn: sqlite3.Connection, task_id: str) -> bool:
    """True only when a card carries explicit synthetic-test provenance."""
    row = conn.execute(
        "SELECT created_by FROM tasks WHERE id = ?", (task_id,)
    ).fetchone()
    if row is None or row["created_by"] != SYNTHETIC_TEST_ACTOR:
        return False
    ev = conn.execute(
        "SELECT 1 FROM task_events WHERE task_id = ? "
        "AND kind = 'synthetic_test_order' LIMIT 1",
        (task_id,),
    ).fetchone()
    return ev is not None


def archive_synthetic_test_orders(
    conn: sqlite3.Connection, *, task_ids: Optional[Iterable[str]] = None
) -> list[str]:
    """Archive only provenance-tagged synthetic test orders, idempotently.

    Never uses worker/assignee names or a NULL workspace as an archive
    criterion: a real production order with an unassigned worker must not be
    auto-archived. Reuses the native ``archive_task`` lifecycle entry.
    """
    if task_ids is None:
        rows = conn.execute(
            "SELECT t.id FROM tasks t JOIN task_events e "
            "  ON e.task_id = t.id AND e.kind = 'synthetic_test_order' "
            "WHERE t.created_by = ? AND t.status IN ('ready', 'blocked', 'todo', 'triage') "
            "ORDER BY t.id",
            (SYNTHETIC_TEST_ACTOR,),
        ).fetchall()
        candidates = [r["id"] for r in rows]
    else:
        candidates = list(task_ids)
    archived: list[str] = []
    for tid in candidates:
        if is_synthetic_test_order(conn, tid) and archive_task(conn, tid):
            archived.append(tid)
    return archived


def workspaces_root(board: Optional[str] = None) -> Path:
    """Return the directory under which ``scratch`` workspaces are created.

    Anchored per-board so workspaces don't leak between projects.
    ``HERMES_KANBAN_WORKSPACES_ROOT`` pins the path directly (highest
    precedence) — the dispatcher injects this into worker env.

    ``default`` keeps the legacy path ``<root>/kanban/workspaces/`` so
    that existing scratch workspaces from before the boards feature are
    preserved. Other boards use ``<root>/kanban/boards/<slug>/workspaces/``.
    """
    override = os.environ.get("HERMES_KANBAN_WORKSPACES_ROOT", "").strip()
    if override:
        return Path(override).expanduser()
    slug = _normalize_board_slug(board)
    if slug is None:
        slug = get_current_board()
    if slug == DEFAULT_BOARD:
        return kanban_home() / "kanban" / "workspaces"
    return board_dir(slug) / "workspaces"


def attachments_root(board: Optional[str] = None) -> Path:
    """Return the directory under which task file attachments are stored.

    Mirrors :func:`worker_logs_dir` / :func:`workspaces_root`: anchored
    per-board so attachments don't leak between projects. Each task gets
    its own ``<root>/.../attachments/<task_id>/`` subdirectory.

    ``HERMES_KANBAN_ATTACHMENTS_ROOT`` pins the path directly (highest
    precedence) for tests and unusual deployments.

    ``default`` uses ``<root>/kanban/attachments/``; other boards use
    ``<root>/kanban/boards/<slug>/attachments/``.

    Workers (which run with full file-tool access) read attached files
    by the absolute path surfaced in :func:`build_worker_context`. On the
    local terminal backend — the default for kanban — that path resolves
    directly. Remote backends (Docker/Modal) need this directory mounted;
    see the kanban docs.
    """
    override = os.environ.get("HERMES_KANBAN_ATTACHMENTS_ROOT", "").strip()
    if override:
        return Path(override).expanduser()
    slug = _normalize_board_slug(board)
    if slug is None:
        slug = get_current_board()
    if slug == DEFAULT_BOARD:
        return kanban_home() / "kanban" / "attachments"
    return board_dir(slug) / "attachments"


def task_attachments_dir(task_id: str, board: Optional[str] = None) -> Path:
    """Return the per-task attachment directory ``<root>/<task_id>/``."""
    return attachments_root(board=board) / task_id


def worker_logs_dir(board: Optional[str] = None) -> Path:
    """Return the directory under which per-task worker logs are written.

    ``default`` keeps the legacy path ``<root>/kanban/logs/``. Other
    boards use ``<root>/kanban/boards/<slug>/logs/``. Logs follow the
    board — makes ``hermes kanban log`` unambiguous even when multiple
    boards have tasks with the same id.
    """
    slug = _normalize_board_slug(board)
    if slug is None:
        slug = get_current_board()
    if slug == DEFAULT_BOARD:
        return kanban_home() / "kanban" / "logs"
    return board_dir(slug) / "logs"


def board_metadata_path(board: Optional[str] = None) -> Path:
    """Return the path to ``board.json`` for ``board``.

    Stores display metadata (display name, description, icon, color,
    created_at). The on-disk slug is the canonical identity; this file
    is purely for presentation in the CLI / dashboard.
    """
    slug = _normalize_board_slug(board) or DEFAULT_BOARD
    return board_dir(slug) / "board.json"


def _default_board_display_name(slug: str) -> str:
    """Turn a slug into a reasonable default display name.

    ``atm10-server`` → ``Atm10 Server``. Users can override via
    ``board.json`` but the default should look presentable in the
    dashboard without any follow-up editing.
    """
    return " ".join(part.capitalize() for part in slug.replace("_", "-").split("-") if part) or slug


def read_board_metadata(board: Optional[str] = None) -> dict:
    """Return ``board.json`` contents (or synthesized defaults).

    Never raises — a missing / malformed ``board.json`` falls back to a
    synthesised entry so the dashboard always has something to render.
    Includes the canonical ``slug`` and ``db_path`` so the caller
    doesn't need to reconstruct them.
    """
    slug = _normalize_board_slug(board) or DEFAULT_BOARD
    meta: dict[str, Any] = {
        "slug": slug,
        "name": _default_board_display_name(slug),
        "description": "",
        "icon": "",
        "color": "",
        "default_workdir": None,
        "created_at": None,
        "archived": False,
    }
    try:
        p = board_metadata_path(slug)
        if p.exists():
            raw = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                # Never let the metadata file claim a different slug than
                # its directory — trust the filesystem.
                raw["slug"] = slug
                meta.update(raw)
    except (OSError, json.JSONDecodeError):
        pass
    meta["db_path"] = str(kanban_db_path(slug))
    return meta


def write_board_metadata(
    board: Optional[str],
    *,
    name: Optional[str] = None,
    description: Optional[str] = None,
    icon: Optional[str] = None,
    color: Optional[str] = None,
    archived: Optional[bool] = None,
    default_workdir: Optional[str] = None,
) -> dict:
    """Create / update ``board.json`` for ``board``.

    Preserves any existing fields not mentioned in the call. Sets
    ``created_at`` on first write. Returns the resulting metadata dict.
    """
    slug = _normalize_board_slug(board) or DEFAULT_BOARD
    meta = read_board_metadata(slug)
    # Preserve existing DB-derived fields — they get re-computed each
    # read but shouldn't be written into board.json.
    meta.pop("db_path", None)
    if name is not None:
        meta["name"] = str(name).strip() or _default_board_display_name(slug)
    if description is not None:
        meta["description"] = str(description)
    if icon is not None:
        meta["icon"] = str(icon)
    if color is not None:
        meta["color"] = str(color)
    if archived is not None:
        meta["archived"] = bool(archived)
    if default_workdir is not None:
        meta["default_workdir"] = str(default_workdir) if default_workdir else None
    if not meta.get("created_at"):
        meta["created_at"] = int(time.time())
    path = board_metadata_path(slug)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(meta, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    meta["db_path"] = str(kanban_db_path(slug))
    return meta


def create_board(
    slug: str,
    *,
    name: Optional[str] = None,
    description: Optional[str] = None,
    icon: Optional[str] = None,
    color: Optional[str] = None,
    default_workdir: Optional[str] = None,
) -> dict:
    """Create a new board directory + DB + metadata. Idempotent.

    Returns the resulting metadata. Raises :class:`ValueError` for a
    malformed slug; returns the existing metadata (not an error) if the
    board already exists — matching ``mkdir -p`` semantics.
    """
    normed = _normalize_board_slug(slug)
    if not normed:
        raise ValueError("board slug is required")
    meta = write_board_metadata(
        normed,
        name=name,
        description=description,
        icon=icon,
        color=color,
        default_workdir=default_workdir,
    )
    # Touch the DB so list_boards() sees it immediately.
    init_db(board=normed)
    return meta


def list_boards(*, include_archived: bool = True) -> list[dict]:
    """Enumerate all boards that exist on disk.

    Always includes ``default`` (even when the ``boards/default/``
    metadata dir doesn't exist, because its DB is at the legacy path).
    Other boards are discovered by scanning ``boards/`` for subdirectories
    that either contain a ``kanban.db`` or a ``board.json``.

    Returns a list of metadata dicts, sorted with ``default`` first and
    the rest alphabetically.
    """
    entries: list[dict] = []
    seen: set[str] = set()

    # Default board is always first.
    entries.append(read_board_metadata(DEFAULT_BOARD))
    seen.add(DEFAULT_BOARD)

    root = boards_root()
    if root.is_dir():
        for child in sorted(root.iterdir(), key=lambda p: p.name.lower()):
            if not child.is_dir():
                continue
            slug = child.name
            # Keep slug normalisation soft for discovery — but skip dirs
            # that don't parse as valid slugs so we don't surface junk.
            try:
                normed = _normalize_board_slug(slug)
            except ValueError:
                continue
            if not normed or normed in seen:
                continue
            has_db = (child / "kanban.db").exists()
            has_meta = (child / "board.json").exists()
            if not (has_db or has_meta):
                continue
            meta = read_board_metadata(normed)
            if meta.get("archived") and not include_archived:
                continue
            entries.append(meta)
            seen.add(normed)
    return entries


def remove_board(slug: str, *, archive: bool = True) -> dict:
    """Remove or archive a board.

    ``archive=True`` (default) moves the board's directory to
    ``<root>/kanban/boards/_archived/<slug>-<timestamp>/`` so the data
    is recoverable. ``archive=False`` deletes the directory outright.

    The ``default`` board cannot be removed — raises :class:`ValueError`.
    Returns a summary dict describing what happened (``{"slug", "action",
    "new_path"}``).
    """
    normed = _normalize_board_slug(slug)
    if not normed:
        raise ValueError("board slug is required")
    if normed == DEFAULT_BOARD:
        raise ValueError("the 'default' board cannot be removed")
    d = board_dir(normed)
    if not d.exists():
        raise ValueError(f"board {normed!r} does not exist")

    # If the user removed the currently-active board, revert to default.
    if get_current_board() == normed:
        clear_current_board()

    # A concurrent connect(board=normed) after the rename/delete recreates
    # an empty sqlite file via mkdir(exist_ok=True); the cache entry must be
    # dropped first so the schema init pass re-runs on that fresh file.
    _INITIALIZED_PATHS.discard(str((d / "kanban.db").resolve()))

    if archive:
        archive_root = boards_root() / "_archived"
        archive_root.mkdir(parents=True, exist_ok=True)
        ts = int(time.time())
        target = archive_root / f"{normed}-{ts}"
        # Avoid collision on rapid double-archives.
        suffix = 1
        while target.exists():
            target = archive_root / f"{normed}-{ts}-{suffix}"
            suffix += 1
        d.rename(target)
        return {"slug": normed, "action": "archived", "new_path": str(target)}
    else:
        import shutil
        shutil.rmtree(d)
        return {"slug": normed, "action": "deleted", "new_path": ""}


# ---------------------------------------------------------------------------
# Data classes
# ---------------------------------------------------------------------------

@dataclass
class Task:
    """In-memory view of a row from the ``tasks`` table."""

    id: str
    title: str
    body: Optional[str]
    assignee: Optional[str]
    status: str
    priority: int
    created_by: Optional[str]
    created_at: int
    started_at: Optional[int]
    completed_at: Optional[int]
    workspace_kind: str
    workspace_path: Optional[str]
    claim_lock: Optional[str]
    claim_expires: Optional[int]
    tenant: Optional[str]
    branch_name: Optional[str] = None
    result: Optional[str] = None
    idempotency_key: Optional[str] = None
    # Unified non-success counter. Incremented on any of:
    #   * spawn failure (dispatcher couldn't launch the worker)
    #   * timed_out outcome (worker exceeded max_runtime_seconds)
    #   * crashed outcome (worker PID vanished)
    # Reset to 0 only on a successful completion. See
    # ``_record_task_failure`` for the circuit-breaker trip rule.
    # (Pre-rename column: ``spawn_failures``.)
    consecutive_failures: int = 0
    worker_pid: Optional[int] = None
    # Short excerpt of the last failure's error text (any outcome, not
    # just spawn). Pre-rename column: ``last_spawn_error``.
    last_failure_error: Optional[str] = None
    max_runtime_seconds: Optional[int] = None
    last_heartbeat_at: Optional[int] = None
    current_run_id: Optional[int] = None
    workflow_template_id: Optional[str] = None
    current_step_key: Optional[str] = None
    # Force-loaded skills for the worker on this task (passed via
    # --skills). Stored as a JSON array of skill names. None = use only
    # the defaults; empty list = explicitly no extra skills.
    skills: Optional[list] = None
    model_override: Optional[str] = None
    # Per-task override for the consecutive-failure circuit breaker.
    # The value is the failure count at which the breaker trips — e.g.
    # ``max_retries=1`` blocks on the first failure (zero retries),
    # ``max_retries=3`` blocks on the third (two retries allowed).
    # ``None`` (the common case) falls through to the dispatcher-level
    # ``kanban.failure_limit`` config, and then to ``DEFAULT_FAILURE_LIMIT``.
    # Name matches the ``--max-retries`` CLI flag on ``kanban create``.
    max_retries: Optional[int] = None
    # When True, the dispatched worker runs in a Ralph-style goal loop
    # (the same engine behind the ``/goal`` slash command): after each
    # turn an auxiliary judge model evaluates the worker's response
    # against this card's title/body (treated as the goal). If the judge
    # says "not done" and budget remains, the worker is fed a
    # continuation prompt IN THE SAME SESSION and keeps working until the
    # judge agrees, the goal-turn budget is exhausted (→ kanban_block),
    # or the worker explicitly blocks/completes. ``False`` (default) =
    # the classic single-shot worker. ``goal_max_turns`` bounds the loop.
    goal_mode: bool = False
    # Goal-loop turn budget for ``goal_mode`` workers. ``None`` falls
    # through to the goals engine default (``goals.DEFAULT_MAX_TURNS``).
    goal_max_turns: Optional[int] = None
    # Originating chat/agent session id, when the task was created from
    # within an agent loop that propagated ``HERMES_SESSION_ID``. NULL for
    # tasks created from the CLI, the dashboard, or any path that doesn't
    # set the env var. Lets clients render a per-session board without
    # relying on tenant + time-window heuristics.
    session_id: Optional[str] = None

    @classmethod
    def from_row(cls, row: sqlite3.Row) -> "Task":
        keys = set(row.keys())
        # Parse skills JSON blob if present
        skills_value: Optional[list] = None
        if "skills" in keys and row["skills"]:
            try:
                parsed = json.loads(row["skills"])
                if isinstance(parsed, list):
                    skills_value = [str(s) for s in parsed if s]
            except Exception:
                skills_value = None
        return cls(
            id=row["id"],
            title=row["title"],
            body=row["body"],
            assignee=row["assignee"],
            status=row["status"],
            priority=row["priority"],
            created_by=row["created_by"],
            created_at=row["created_at"],
            started_at=row["started_at"],
            completed_at=row["completed_at"],
            workspace_kind=row["workspace_kind"],
            workspace_path=row["workspace_path"],
            branch_name=row["branch_name"] if "branch_name" in keys else None,
            claim_lock=row["claim_lock"],
            claim_expires=row["claim_expires"],
            tenant=row["tenant"] if "tenant" in keys else None,
            result=row["result"] if "result" in keys else None,
            idempotency_key=row["idempotency_key"] if "idempotency_key" in keys else None,
            consecutive_failures=(
                row["consecutive_failures"] if "consecutive_failures" in keys
                # Pre-migration fallback: ``_migrate_add_optional_columns`` always
                # adds ``consecutive_failures`` now, so this branch is only reachable
                # on a DB that was never opened since pre-#20410 code ran. Keep for
                # belt-and-suspenders safety; in practice it is dead code post-migration.
                else (row["spawn_failures"] if "spawn_failures" in keys else 0)
            ),
            worker_pid=row["worker_pid"] if "worker_pid" in keys else None,
            last_failure_error=(
                row["last_failure_error"] if "last_failure_error" in keys
                # Same belt-and-suspenders fallback as consecutive_failures above.
                else (row["last_spawn_error"] if "last_spawn_error" in keys else None)
            ),
            max_runtime_seconds=(
                row["max_runtime_seconds"] if "max_runtime_seconds" in keys else None
            ),
            last_heartbeat_at=(
                row["last_heartbeat_at"] if "last_heartbeat_at" in keys else None
            ),
            current_run_id=(
                row["current_run_id"] if "current_run_id" in keys else None
            ),
            workflow_template_id=(
                row["workflow_template_id"] if "workflow_template_id" in keys else None
            ),
            current_step_key=(
                row["current_step_key"] if "current_step_key" in keys else None
            ),
            skills=skills_value,
            model_override=row["model_override"] if "model_override" in keys and row["model_override"] else None,
            max_retries=(
                row["max_retries"] if "max_retries" in keys else None
            ),
            goal_mode=(
                bool(row["goal_mode"]) if "goal_mode" in keys and row["goal_mode"] else False
            ),
            goal_max_turns=(
                row["goal_max_turns"] if "goal_max_turns" in keys and row["goal_max_turns"] else None
            ),
            session_id=(
                row["session_id"] if "session_id" in keys else None
            ),
        )


@dataclass
class Run:
    """In-memory view of a ``task_runs`` row.

    A run is one attempt to execute a task — created on claim, closed
    on complete/block/crash/timeout/spawn_failure/reclaim. Multiple runs
    per task when retries happen. Carries the claim machinery, PID,
    heartbeat, and the structured handoff summary that downstream workers
    read via ``build_worker_context``.
    """

    id: int
    task_id: str
    profile: Optional[str]
    step_key: Optional[str]
    status: str
    claim_lock: Optional[str]
    claim_expires: Optional[int]
    worker_pid: Optional[int]
    max_runtime_seconds: Optional[int]
    last_heartbeat_at: Optional[int]
    started_at: int
    ended_at: Optional[int]
    outcome: Optional[str]
    summary: Optional[str]
    metadata: Optional[dict]
    error: Optional[str]

    @classmethod
    def from_row(cls, row: sqlite3.Row) -> "Run":
        try:
            meta = json.loads(row["metadata"]) if row["metadata"] else None
        except Exception:
            meta = None
        return cls(
            id=int(row["id"]),
            task_id=row["task_id"],
            profile=row["profile"],
            step_key=row["step_key"],
            status=row["status"],
            claim_lock=row["claim_lock"],
            claim_expires=row["claim_expires"],
            worker_pid=row["worker_pid"],
            max_runtime_seconds=row["max_runtime_seconds"],
            last_heartbeat_at=row["last_heartbeat_at"],
            started_at=int(row["started_at"]),
            ended_at=(int(row["ended_at"]) if row["ended_at"] is not None else None),
            outcome=row["outcome"],
            summary=row["summary"],
            metadata=meta,
            error=row["error"],
        )


@dataclass
class Comment:
    id: int
    task_id: str
    author: str
    body: str
    created_at: int


@dataclass
class Attachment:
    """In-memory view of a row from the ``task_attachments`` table."""

    id: int
    task_id: str
    filename: str
    stored_path: str
    content_type: Optional[str]
    size: int
    uploaded_by: Optional[str]
    created_at: int


@dataclass
class Event:
    id: int
    task_id: str
    kind: str
    payload: Optional[dict]
    created_at: int
    run_id: Optional[int] = None


# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS tasks (
    id                   TEXT PRIMARY KEY,
    title                TEXT NOT NULL,
    body                 TEXT,
    assignee             TEXT,
    status               TEXT NOT NULL,
    priority             INTEGER DEFAULT 0,
    created_by           TEXT,
    created_at           INTEGER NOT NULL,
    started_at           INTEGER,
    completed_at         INTEGER,
    workspace_kind       TEXT NOT NULL DEFAULT 'scratch',
    workspace_path       TEXT,
    branch_name          TEXT,
    claim_lock           TEXT,
    claim_expires        INTEGER,
    tenant               TEXT,
    result               TEXT,
    idempotency_key      TEXT,
    -- Unified consecutive-failure counter. Incremented on spawn
    -- failure, timeout, or crash; reset only on successful completion.
    -- The circuit breaker in _record_task_failure trips when this
    -- exceeds DEFAULT_FAILURE_LIMIT consecutive non-successes.
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    worker_pid           INTEGER,
    -- Short excerpt of the most recent failure's error text.
    last_failure_error   TEXT,
    max_runtime_seconds  INTEGER,
    last_heartbeat_at    INTEGER,
    -- Pointer into task_runs for the currently-active run (NULL if no
    -- run is in-flight). Denormalised for cheap reads.
    current_run_id       INTEGER,
    -- Forward-compat for v2 workflow routing. In v1 the kernel writes
    -- these when the task is opted into a template but otherwise ignores
    -- them; the dispatcher doesn't consult them for routing yet.
    workflow_template_id TEXT,
    current_step_key     TEXT,
    -- Force-loaded skills for the worker on this task, stored as JSON.
    -- Passed to the worker via `--skills`. NULL or empty array = no extras.
    skills               TEXT,
    -- Per-task model override. When set, the dispatcher passes -m <model>
    -- to the worker, overriding the profile's default model. NULL = use
    -- the profile default.
    model_override       TEXT,
    -- Per-task override for the consecutive-failure circuit breaker.
    -- The value is the failure count at which the breaker trips — e.g.
    -- ``max_retries=1`` blocks on the first failure. NULL (the common
    -- case) falls through to the dispatcher-level ``kanban.failure_limit``
    -- config and then ``DEFAULT_FAILURE_LIMIT``.
    max_retries          INTEGER,
    -- When 1, the dispatched worker runs in a Ralph-style goal loop: an
    -- auxiliary judge re-evaluates the worker's response against the
    -- card title/body after each turn and feeds a continuation prompt
    -- back into the SAME session until the judge agrees the work is done
    -- or ``goal_max_turns`` is exhausted. NULL/0 = classic single-shot
    -- worker (the default).
    goal_mode            INTEGER NOT NULL DEFAULT 0,
    -- Goal-loop turn budget for ``goal_mode`` workers. NULL = use the
    -- goals-engine default.
    goal_max_turns       INTEGER,
    -- Originating chat/agent session id when the task was created from
    -- inside an agent loop that propagated ``HERMES_SESSION_ID``. NULL
    -- for tasks created from the CLI, dashboard, or any path that doesn't
    -- set the env var. Indexed so per-session list queries stay cheap on
    -- larger boards.
    session_id           TEXT
);

CREATE TABLE IF NOT EXISTS task_links (
    parent_id  TEXT NOT NULL,
    child_id   TEXT NOT NULL,
    PRIMARY KEY (parent_id, child_id)
);

CREATE TABLE IF NOT EXISTS task_comments (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id    TEXT NOT NULL,
    author     TEXT NOT NULL,
    body       TEXT NOT NULL,
    created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS task_events (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id    TEXT NOT NULL,
    run_id     INTEGER,
    kind       TEXT NOT NULL,
    payload    TEXT,
    created_at INTEGER NOT NULL
);

-- Historical attempt record. Each time the dispatcher claims a task, a
-- new row is created here; claim state, PID, heartbeat, runtime cap,
-- and structured summary all live on the run, not the task. Multiple
-- rows per task id when the task was retried after crash/timeout/block.
-- v2 of the kanban schema will use ``step_key`` to drive per-stage
-- workflow routing; in v1 the column is nullable and unused (kernel
-- ignores it).
CREATE TABLE IF NOT EXISTS task_runs (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id             TEXT NOT NULL,
    profile             TEXT,
    step_key            TEXT,
    status              TEXT NOT NULL,
    -- status: running | done | blocked | crashed | timed_out | failed | released
    claim_lock          TEXT,
    claim_expires       INTEGER,
    worker_pid          INTEGER,
    max_runtime_seconds INTEGER,
    last_heartbeat_at   INTEGER,
    started_at          INTEGER NOT NULL,
    ended_at            INTEGER,
    outcome             TEXT,
    -- outcome: completed | blocked | crashed | timed_out | spawn_failed |
    --          gave_up | reclaimed | (null while still running)
    summary             TEXT,
    metadata            TEXT,
    error               TEXT
);

-- Files attached to a task (PDFs, images, source documents). The blob
-- lives on disk under ``attachments_root(board)/<task_id>/<stored_name>``;
-- this row carries metadata + the absolute ``stored_path`` so the
-- dashboard can list/download and ``build_worker_context`` can surface
-- the absolute path to the worker (which has full file-tool access). See
-- #35338.
CREATE TABLE IF NOT EXISTS task_attachments (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id      TEXT NOT NULL,
    filename     TEXT NOT NULL,
    stored_path  TEXT NOT NULL,
    content_type TEXT,
    size         INTEGER NOT NULL DEFAULT 0,
    uploaded_by  TEXT,
    created_at   INTEGER NOT NULL
);

-- Subscription from a gateway source (platform + chat + thread) to a
-- task. The gateway's kanban-notifier watcher tails task_events and
-- pushes ``completed`` / ``blocked`` / ``spawn_auto_blocked`` events to
-- the original requester so human-in-the-loop workflows close the loop.
CREATE TABLE IF NOT EXISTS kanban_notify_subs (
    task_id       TEXT NOT NULL,
    platform      TEXT NOT NULL,
    chat_id       TEXT NOT NULL,
    thread_id     TEXT NOT NULL DEFAULT '',
    user_id       TEXT,
    notifier_profile TEXT,
    created_at    INTEGER NOT NULL,
    last_event_id INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (task_id, platform, chat_id, thread_id)
);

CREATE INDEX IF NOT EXISTS idx_tasks_assignee_status ON tasks(assignee, status);
CREATE INDEX IF NOT EXISTS idx_tasks_status          ON tasks(status);
CREATE INDEX IF NOT EXISTS idx_links_child           ON task_links(child_id);
CREATE INDEX IF NOT EXISTS idx_links_parent          ON task_links(parent_id);
CREATE INDEX IF NOT EXISTS idx_comments_task         ON task_comments(task_id, created_at);
CREATE INDEX IF NOT EXISTS idx_events_task           ON task_events(task_id, created_at);
CREATE INDEX IF NOT EXISTS idx_runs_task             ON task_runs(task_id, started_at);
CREATE INDEX IF NOT EXISTS idx_runs_status           ON task_runs(status);
CREATE INDEX IF NOT EXISTS idx_attachments_task      ON task_attachments(task_id, created_at);
CREATE INDEX IF NOT EXISTS idx_notify_task           ON kanban_notify_subs(task_id);
"""


# ---------------------------------------------------------------------------
# Connection helpers
# ---------------------------------------------------------------------------

_INITIALIZED_PATHS: set[str] = set()
_INIT_LOCK = threading.RLock()
_SQLITE_HEADER = b"SQLite format 3\x00"
DEFAULT_BUSY_TIMEOUT_MS = 120_000

# Bounded acquire for the cross-process init lock (#36644). The original bare
# blocking flock had no timeout, so a wedged holder blocked the dispatcher's
# next-tick connect forever. We retry a non-blocking acquire up to this
# deadline, polling at this interval, then proceed without the cross-process
# lock (the in-process _INIT_LOCK + idempotent init remain the backstop).
_INIT_LOCK_TIMEOUT_SECONDS = 10.0
_INIT_LOCK_POLL_SECONDS = 0.05


def _resolve_busy_timeout_ms() -> int:
    """Return the SQLite busy timeout for Kanban connections.

    Kanban is the shared cross-profile dispatch bus, so worker stampedes are
    expected.  A long busy timeout lets SQLite serialize writers via WAL rather
    than surfacing transient ``database is locked`` failures during bursts.
    """
    raw = os.environ.get("HERMES_KANBAN_BUSY_TIMEOUT_MS", "").strip()
    if raw:
        try:
            parsed = int(raw)
        except ValueError:
            parsed = 0
        if parsed > 0:
            return parsed
    return DEFAULT_BUSY_TIMEOUT_MS


def _sqlite_connect(path: Path) -> sqlite3.Connection:
    """Open a Kanban SQLite connection with consistent lock waiting."""
    busy_timeout_ms = _resolve_busy_timeout_ms()
    conn = sqlite3.connect(
        str(path),
        isolation_level=None,
        timeout=busy_timeout_ms / 1000.0,
    )
    # ``sqlite3.connect(timeout=...)`` normally maps to busy_timeout, but set
    # the PRAGMA explicitly so it is observable and survives future wrapper
    # changes. Parameter binding is not supported for PRAGMA assignments.
    conn.execute(f"PRAGMA busy_timeout={busy_timeout_ms}")
    return conn


@contextlib.contextmanager
def _cross_process_init_lock(path: Path):
    """Serialize first-connect WAL/schema/integrity setup across processes.

    ``_INIT_LOCK`` only protects threads inside one Python process. During a
    dispatcher burst, many worker processes can all hit a fresh/legacy board at
    once and each process has an empty ``_INITIALIZED_PATHS`` cache. This file
    lock keeps header validation, integrity probing, WAL activation, and
    additive migrations single-file/single-writer across the whole host while
    leaving normal post-init DB usage concurrent under SQLite WAL.

    The acquire is **bounded** (issue #36644): the original bare blocking
    ``flock(LOCK_EX)`` had no timeout, so a single process stalled inside the
    critical section (or a stale lock held by a wedged worker) blocked every
    other ``connect()`` — including the long-lived gateway dispatcher's
    next-tick connect — forever, with no traceback and no recovery short of a
    restart. We now retry a non-blocking acquire up to a deadline; on timeout
    we log a WARNING and proceed WITHOUT the cross-process lock. That is safe:
    the in-process ``_INIT_LOCK`` still serializes same-process threads, and
    the init work itself is idempotent (``CREATE TABLE IF NOT EXISTS`` +
    additive migrations), so the worst case of two processes racing first-init
    is redundant work, not corruption. A bounded "proceed anyway" beats an
    unbounded hang that silently stops the board.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = path.with_name(path.name + ".init.lock")
    handle = lock_path.open("a+b")
    acquired = False
    try:
        deadline = time.monotonic() + _INIT_LOCK_TIMEOUT_SECONDS
        if _IS_WINDOWS:
            import msvcrt

            locking = getattr(msvcrt, "locking")
            nb_lock = getattr(msvcrt, "LK_NBLCK")
            while True:
                try:
                    handle.seek(0)
                    locking(handle.fileno(), nb_lock, 1)
                    acquired = True
                    break
                except OSError:
                    if time.monotonic() >= deadline:
                        break
                    time.sleep(_INIT_LOCK_POLL_SECONDS)
        else:
            import fcntl

            while True:
                try:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    acquired = True
                    break
                except (BlockingIOError, OSError):
                    if time.monotonic() >= deadline:
                        break
                    time.sleep(_INIT_LOCK_POLL_SECONDS)
        if not acquired:
            _log.warning(
                "kanban init lock for %s not acquired within %.0fs — proceeding "
                "without the cross-process lock (in-process lock + idempotent "
                "init are the correctness backstop). A stuck holder is no longer "
                "able to block this connect indefinitely (#36644).",
                lock_path, _INIT_LOCK_TIMEOUT_SECONDS,
            )
        yield
    finally:
        try:
            if acquired:
                if _IS_WINDOWS:
                    import msvcrt

                    handle.seek(0)
                    locking = getattr(msvcrt, "locking")
                    unlock_mode = getattr(msvcrt, "LK_UNLCK")
                    locking(handle.fileno(), unlock_mode, 1)
                else:
                    import fcntl

                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        finally:
            handle.close()


@contextlib.contextmanager
def _dispatch_tick_lock(db_path: Path):
    """Non-blocking single-writer guard around one dispatcher tick.

    Yields ``True`` when this process holds the board's dispatch lock and
    may proceed with the tick, or ``False`` when another process already
    holds it (the caller should skip the tick this round).

    Motivation (issue #35240): a ``hermes gateway run --replace`` /
    ``gateway restart`` invoked from a shell on a systemd/launchd host can
    leave an orphan gateway whose dispatcher escapes the service cgroup,
    survives ``systemctl restart``, and becomes a *second* long-lived
    writer on the same ``kanban.db``. Two dispatchers that each believe
    they own the file both pass SQLite ``busy_timeout`` and then race on
    WAL frames — the documented root cause of multi-writer corruption.
    The startup guard (``_guard_supervised_gateway_conflict``) blocks the
    common way an orphan is born, but this lock is the defense-in-depth
    that prevents two dispatchers from ever writing concurrently
    *regardless of how the second one got there*.

    The lock is **non-blocking** on purpose: the gateway's async watcher
    must never stall on a held lock. A losing dispatcher simply skips its
    tick (the winner is making progress on the same board), and tries
    again next interval.

    Board-scoped: the lock file is a ``.dispatch.lock`` sibling of the
    board's ``kanban.db``, so unrelated boards tick independently. On
    platforms without ``fcntl``/``msvcrt`` the guard degrades to a no-op
    (yields ``True``) — single-writer enforcement is best-effort and the
    orphan-dispatcher scenario is specific to POSIX service managers.
    """
    lock_path = db_path.with_name(db_path.name + ".dispatch.lock")
    handle = None
    acquired = False
    try:
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        handle = lock_path.open("a+b")
        if _IS_WINDOWS:
            try:
                import msvcrt

                handle.seek(0)
                locking = getattr(msvcrt, "locking")
                # LK_NBLCK = non-blocking exclusive byte-range lock.
                nb_lock = getattr(msvcrt, "LK_NBLCK")
                locking(handle.fileno(), nb_lock, 1)
                acquired = True
            except (OSError, AttributeError):
                acquired = False
        else:
            try:
                import fcntl

                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                acquired = True
            except (BlockingIOError, OSError):
                acquired = False
    except OSError:
        # Could not even open the lock file (permissions, read-only FS).
        # Degrade to a no-op so a probe failure never blocks dispatch.
        acquired = True
        handle = None
    try:
        yield acquired
    finally:
        if handle is not None:
            try:
                if acquired:
                    if _IS_WINDOWS:
                        import msvcrt

                        handle.seek(0)
                        locking = getattr(msvcrt, "locking")
                        unlock_mode = getattr(msvcrt, "LK_UNLCK")
                        locking(handle.fileno(), unlock_mode, 1)
                    else:
                        import fcntl

                        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            except (OSError, AttributeError):
                pass
            finally:
                handle.close()


def _looks_like_tls_record_at(data: bytes, offset: int) -> bool:
    """Return True for a TLS record header at ``data[offset:]``."""
    if len(data) < offset + 5:
        return False
    content_type = data[offset]
    major = data[offset + 1]
    minor = data[offset + 2]
    length = int.from_bytes(data[offset + 3:offset + 5], "big")
    return (
        content_type in {0x14, 0x15, 0x16, 0x17}
        and major == 0x03
        and minor in {0x00, 0x01, 0x02, 0x03, 0x04}
        and 0 < length <= 18432
    )


def _validate_sqlite_header(path: Path) -> None:
    """Fail early with an actionable error for non-SQLite Kanban DB files.

    ``sqlite3.connect()`` creates missing and zero-byte files, so those are
    allowed. Existing non-empty files must have the SQLite header before we
    hand them to SQLite/WAL setup. This keeps corrupted page-0 failures from
    being collapsed into a generic PRAGMA error and lets the gateway's corrupt
    board handling identify the board by fingerprint.
    """
    try:
        stat = path.stat()
    except FileNotFoundError:
        return
    except OSError:
        return
    if stat.st_size == 0:
        return
    try:
        with path.open("rb") as handle:
            head = handle.read(64)
    except OSError:
        return
    if head.startswith(_SQLITE_HEADER):
        return
    signature = ""
    if head.startswith(b"SQLit") and _looks_like_tls_record_at(head, 5):
        signature = " (TLS record header detected at byte offset 5)"
    elif _looks_like_tls_record_at(head, 0):
        signature = " (TLS record header detected at byte offset 0)"
    raise sqlite3.DatabaseError(
        "file is not a database: invalid SQLite header for "
        f"{path}{signature}; first_32={head[:32].hex(' ')}"
    )


class KanbanDbCorruptError(RuntimeError):
    """Raised when an existing kanban DB file fails integrity checks.

    Fail-closed guard against silent recreation of a corrupt board file,
    which would otherwise destroy the user's tasks. Carries both the
    original path and the timestamped backup we made before refusing.
    """

    def __init__(self, db_path: Path, backup_path: Optional[Path], reason: str):
        self.db_path = db_path
        self.backup_path = backup_path
        self.reason = reason
        backup_str = str(backup_path) if backup_path is not None else "<backup failed>"
        super().__init__(
            f"Refusing to open corrupt kanban DB at {db_path}: {reason}. "
            f"Original preserved; backup at {backup_str}."
        )


def _backup_corrupt_db(path: Path) -> Optional[Path]:
    """Copy a corrupt DB (and its WAL/SHM sidecars) to a content-addressed backup.

    The backup filename is deterministic in the main DB's sha256, so repeated
    quarantines of the same corrupt bytes (gateway restarts, dispatcher retries,
    multi-profile fleets all hitting the same shared DB) reuse one backup
    instead of amplifying disk usage by N. If the corrupt bytes actually
    change between attempts — e.g. a partial repair or further damage — the
    fingerprint changes and a separate backup is preserved.

    Returns the backup path of the main DB file, or ``None`` if the copy
    itself failed (the caller still raises loudly in that case).

    Writes are confined to the original DB's parent directory. The backup
    basename is derived purely from ``path.name`` and a content hash, never
    from caller-supplied directory segments — no traversal is possible.
    """
    # Resolve once and pin the parent so subsequent path operations cannot
    # escape it. ``Path.resolve()`` collapses any ``..`` segments and
    # symlinks, and we only ever write inside ``parent``.
    resolved = path.resolve()
    parent = resolved.parent
    base_name = resolved.name  # basename only
    digest = hashlib.sha256()
    try:
        with resolved.open("rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(chunk)
    except OSError:
        return None
    token = digest.hexdigest()[:16]
    candidate = parent / f"{base_name}.corrupt.{token}.bak"
    # Defensive: candidate must still be inside parent after construction.
    if candidate.parent != parent:
        return None
    if not candidate.exists():
        try:
            shutil.copy2(resolved, candidate)
        except OSError:
            return None
    for suffix in ("-wal", "-shm"):
        sidecar = parent / (base_name + suffix)
        if sidecar.parent != parent or not sidecar.exists():
            continue
        sidecar_backup = parent / (candidate.name + suffix)
        if sidecar_backup.parent != parent or sidecar_backup.exists():
            continue
        try:
            shutil.copy2(sidecar, sidecar_backup)
        except OSError:
            pass
    return candidate


def _guard_existing_db_is_healthy(path: Path) -> None:
    """Run ``PRAGMA integrity_check`` on an existing non-empty DB file.

    Opens the probe in read/write mode so SQLite can recover or
    checkpoint a healthy WAL/hot-journal DB before we declare it
    corrupt. If the file is malformed, copy it (and any WAL/SHM
    sidecars) to a timestamped backup and raise
    :class:`KanbanDbCorruptError` so callers cannot silently recreate
    the schema on top of a damaged DB.

    Transient lock/busy errors (``sqlite3.OperationalError``) are NOT
    treated as corruption; they propagate raw so the caller sees a
    normal lock failure and no spurious ``.corrupt`` backup is made.

    No-op for missing files, zero-byte files (treated as fresh), and
    paths already proven healthy this process (cache hit).

    Path-trust note: ``path`` arrives via :func:`connect`, which itself
    resolves it from an explicit ``db_path`` argument, the
    :func:`kanban_db_path` env-var chain, or the kanban-home default —
    all sources Hermes treats as user-controlled-but-trusted on the
    user's own machine. We additionally resolve the path here and
    confine all filesystem writes to its parent directory so any
    accidental ``..`` segments are collapsed before any I/O happens.
    """
    # Resolve before any I/O. ``Path.resolve()`` normalizes ``..`` and
    # symlinks, giving us a canonical path whose parent dir we can pin.
    try:
        resolved = path.resolve()
    except OSError:
        return
    try:
        if not resolved.exists() or resolved.stat().st_size == 0:
            return
    except OSError:
        return
    if str(resolved) in _INITIALIZED_PATHS:
        return
    reason: Optional[str] = None
    try:
        probe = _sqlite_connect(resolved)
        try:
            row = probe.execute("PRAGMA integrity_check").fetchone()
        finally:
            probe.close()
        if not row or (row[0] or "").lower() != "ok":
            reason = f"integrity_check returned {row[0] if row else '<no row>'!r}"
    except sqlite3.OperationalError:
        # Lock contention, busy, transient IO — not corruption. Let it propagate.
        raise
    except sqlite3.DatabaseError as exc:
        reason = f"sqlite refused to open file: {exc}"
    if reason is None:
        return
    backup = _backup_corrupt_db(resolved)
    raise KanbanDbCorruptError(resolved, backup, reason)


def connect(
    db_path: Optional[Path] = None,
    *,
    board: Optional[str] = None,
) -> sqlite3.Connection:
    """Open (and initialize if needed) the kanban DB.

    WAL mode is enabled on every connection; it's a no-op after the first
    time but keeps the code robust if the DB file is ever re-created.

    The first connection to a given path auto-runs :func:`init_db` so
    fresh installs and test harnesses that construct `connect()`
    directly don't have to remember a separate init step. Subsequent
    connections skip the schema check via a module-level path cache.

    Path resolution:

    * ``db_path`` explicit → used as-is (legacy callers, tests).
    * ``board`` explicit → resolves to that board's DB.
    * Neither → :func:`kanban_db_path` resolves via
      ``HERMES_KANBAN_DB`` env → ``HERMES_KANBAN_BOARD`` env →
      ``<root>/kanban/current`` → ``default``.
    """
    if db_path is not None:
        path = db_path
    else:
        path = kanban_db_path(board=board)
    _assert_test_db_isolation(path)
    path.parent.mkdir(parents=True, exist_ok=True)

    # Fast path: once THIS process has initialized this path, the expensive
    # first-open work (header validation, integrity probe, schema + additive
    # migrations) is already done and cached in _INITIALIZED_PATHS. Acquiring
    # the cross-process init lock on every connect is what let a single stalled
    # holder (e.g. an external `hermes kanban list` mid-integrity-probe) block
    # the long-lived gateway dispatcher's next-tick connect() forever — an
    # unbounded flock with no timeout, no LOCK_NB, no recovery (#36644). On the
    # steady-state path there is nothing for the cross-process lock to protect
    # (no schema/migration writes run), so skip it entirely and just open the
    # connection with WAL/pragmas under the cheap in-process _INIT_LOCK.
    resolved = str(path.resolve())
    if resolved in _INITIALIZED_PATHS:
        conn = _sqlite_connect(path)
        try:
            conn.row_factory = sqlite3.Row
            with _INIT_LOCK:
                from hermes_state import apply_wal_with_fallback
                apply_wal_with_fallback(conn, db_label=f"kanban.db ({path.name})")
                conn.execute("PRAGMA synchronous=FULL")
                conn.execute("PRAGMA wal_autocheckpoint=100")
                conn.execute("PRAGMA foreign_keys=ON")
                conn.execute("PRAGMA secure_delete=ON")
                conn.execute("PRAGMA cell_size_check=ON")
        except Exception:
            conn.close()
            raise
        return conn

    with _cross_process_init_lock(path):
        # Cheap byte-level check first — catches the #29507 TLS-overwrite shape
        # and other invalid-header cases without opening a sqlite connection.
        _validate_sqlite_header(path)
        # Full integrity probe — catches corruption past the header (malformed
        # pages, broken internal metadata). Cached per-path after first success
        # via _INITIALIZED_PATHS so it only runs once per process per path.
        _guard_existing_db_is_healthy(path)
        resolved = str(path.resolve())
        conn = _sqlite_connect(path)
        try:
            conn.row_factory = sqlite3.Row
            with _INIT_LOCK:
                # WAL activation can take an exclusive lock while SQLite creates the
                # sidecar files for a fresh database. Keep it in the same process-local
                # critical section as schema initialization so concurrent gateway
                # startup threads do not race before _INITIALIZED_PATHS is populated.
                # WAL doesn't work on network filesystems (NFS/SMB/FUSE). Shared helper
                # falls back to DELETE with one WARNING so kanban stays usable there.
                # See hermes_state._WAL_INCOMPAT_MARKERS for detection logic.
                from hermes_state import apply_wal_with_fallback
                apply_wal_with_fallback(conn, db_label=f"kanban.db ({path.name})")
                # FULL (was NORMAL): fsync before each checkpoint to narrow the
                # crash window that can leave a b-tree page header torn.
                conn.execute("PRAGMA synchronous=FULL")
                conn.execute("PRAGMA wal_autocheckpoint=100")
                conn.execute("PRAGMA foreign_keys=ON")
                # Zero freed pages so a later torn write cannot expose stale
                # cell content; persisted in the DB header for new DBs.
                conn.execute("PRAGMA secure_delete=ON")
                # Surface corrupt cells as read errors instead of silent
                # wrong-data returns.
                conn.execute("PRAGMA cell_size_check=ON")
                needs_init = resolved not in _INITIALIZED_PATHS
                if needs_init:
                    # Idempotent: runs CREATE TABLE IF NOT EXISTS + the additive
                    # migrations. Cached so subsequent connect() calls in the same
                    # process are cheap. The lock prevents same-process dispatcher
                    # threads from racing through the additive ALTER TABLE pass with
                    # stale PRAGMA snapshots during gateway startup.
                    conn.executescript(SCHEMA_SQL)
                    _migrate_add_optional_columns(conn)
                    _INITIALIZED_PATHS.add(resolved)
        except Exception:
            conn.close()
            raise
    return conn


@contextlib.contextmanager
def connect_closing(
    db_path: Optional[Path] = None,
    *,
    board: Optional[str] = None,
):
    """Open a kanban DB connection and guarantee it is closed on exit.

    Use this instead of ``with kb.connect() as conn:`` — sqlite3's
    built-in connection context manager only commits/rollbacks the
    transaction; it does NOT close the file descriptor. In long-lived
    processes (gateway, dashboard) that route every kanban operation
    through ``connect()`` (e.g. ``run_slash`` dispatching ``/kanban …``
    commands, ``decompose_task_endpoint`` calling
    ``kanban_decompose.decompose_task``), the unclosed connections
    accumulate as open FDs to ``kanban.db`` and ``kanban.db-wal``. After
    enough operations the process hits the kernel FD limit and dies
    with ``[Errno 24] Too many open files``.

    See #33159 for the production incident.

    The ``connect()`` function itself remains unchanged so callers that
    intentionally manage the connection lifetime (tests, long-lived
    callers) continue to work.
    """
    conn = connect(db_path=db_path, board=board)
    try:
        yield conn
    finally:
        try:
            conn.close()
        except Exception:
            pass


# Alias used by external consumers (AROVA native run-identity contract,
# #590) that open a board connection through a stable read/write entry
# name. Semantically identical to :func:`connect`.
get_conn = connect


def init_db(
    db_path: Optional[Path] = None,
    *,
    board: Optional[str] = None,
) -> Path:
    """Create the schema if it doesn't exist; return the path used.

    Kept as a public entry point so CLI ``hermes kanban init`` and the
    daemon have something explicit to call. Unlike :func:`connect`'s
    first-time auto-init (which caches by path), ``init_db`` always
    re-runs the migration pass. Callers that know the on-disk schema
    may have drifted — tests that write legacy event kinds directly,
    external tools that upgrade an old DB file — can call this to
    force re-migration.
    """
    if db_path is not None:
        path = db_path
    else:
        path = kanban_db_path(board=board)
    _assert_test_db_isolation(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    resolved = str(path.resolve())
    # Clear the cache entry so the underlying connect() re-runs the
    # schema + migration pass unconditionally.
    with _INIT_LOCK:
        _INITIALIZED_PATHS.discard(resolved)
    with contextlib.closing(connect(path)):
        pass
    return path


def _add_column_if_missing(
    conn: sqlite3.Connection, table: str, column: str, ddl: str
) -> bool:
    """Run ``ALTER TABLE <table> ADD COLUMN <ddl>``, idempotent across races.

    Returns ``True`` when the column was actually added by this call.
    Swallows ``duplicate column name`` errors so a concurrent connection
    that ran the same migration first does not crash the dispatcher tick
    (issue #21708).
    """
    try:
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {ddl}")
        return True
    except sqlite3.OperationalError as exc:
        if "duplicate column name" in str(exc).lower():
            return False
        raise


def _migrate_add_optional_columns(conn: sqlite3.Connection) -> None:
    """Add columns that were introduced after v1 release to legacy DBs.

    Called by ``init_db`` so opening an old DB is always safe.
    """
    cols = {row["name"] for row in conn.execute("PRAGMA table_info(tasks)")}
    if "tenant" not in cols:
        _add_column_if_missing(conn, "tasks", "tenant", "tenant TEXT")
    if "result" not in cols:
        _add_column_if_missing(conn, "tasks", "result", "result TEXT")
    if "branch_name" not in cols:
        _add_column_if_missing(conn, "tasks", "branch_name", "branch_name TEXT")
    if "idempotency_key" not in cols:
        _add_column_if_missing(
            conn, "tasks", "idempotency_key", "idempotency_key TEXT"
        )
    # ``idx_tasks_idempotency`` is created unconditionally below alongside
    # the other additive-column indexes — see the block after the
    # legacy-column migration. Creating it here too would be redundant.

    # Refresh after early additive migrations above. Some existing DBs were
    # partially migrated in older releases and can already contain the later
    # columns (for example ``consecutive_failures``) even when this function's
    # initial snapshot did not. Re-snapshot here so the legacy-column migration
    # below is truly idempotent and never re-adds columns that already exist.
    cols = {row["name"] for row in conn.execute("PRAGMA table_info(tasks)")}

    # Legacy column migration: ``spawn_failures`` → ``consecutive_failures``
    # and ``last_spawn_error`` → ``last_failure_error``.
    #
    # Avoid ``ALTER TABLE ... RENAME COLUMN`` for two reasons:
    #   1. Primary: very old DBs may never have had ``spawn_failures`` at
    #      all, so RENAME raises OperationalError: no such column (the crash
    #      reported in issue #20842 after the #20410 update).
    #   2. Secondary: SQLite reparses the whole schema on any RENAME, which
    #      fails if related objects (views, triggers) reference the old name.
    #
    # ADD-first-then-copy is tolerant of both shapes and preserves
    # historical counter values when the legacy columns do exist.
    if "consecutive_failures" not in cols:
        added = _add_column_if_missing(
            conn,
            "tasks",
            "consecutive_failures",
            "consecutive_failures INTEGER NOT NULL DEFAULT 0",
        )
        if added and "spawn_failures" in cols:
            conn.execute(
                "UPDATE tasks SET consecutive_failures = COALESCE(spawn_failures, 0)"
            )
    if "worker_pid" not in cols:
        _add_column_if_missing(conn, "tasks", "worker_pid", "worker_pid INTEGER")
    if "last_failure_error" not in cols:
        added = _add_column_if_missing(
            conn, "tasks", "last_failure_error", "last_failure_error TEXT"
        )
        if added and "last_spawn_error" in cols:
            conn.execute(
                "UPDATE tasks SET last_failure_error = last_spawn_error"
            )
    if "max_runtime_seconds" not in cols:
        _add_column_if_missing(
            conn, "tasks", "max_runtime_seconds", "max_runtime_seconds INTEGER"
        )
    if "last_heartbeat_at" not in cols:
        _add_column_if_missing(
            conn, "tasks", "last_heartbeat_at", "last_heartbeat_at INTEGER"
        )
    if "current_run_id" not in cols:
        _add_column_if_missing(
            conn, "tasks", "current_run_id", "current_run_id INTEGER"
        )
    if "workflow_template_id" not in cols:
        _add_column_if_missing(
            conn, "tasks", "workflow_template_id", "workflow_template_id TEXT"
        )
    if "current_step_key" not in cols:
        _add_column_if_missing(
            conn, "tasks", "current_step_key", "current_step_key TEXT"
        )
    if "skills" not in cols:
        # JSON array of skill names the dispatcher force-loads into the
        # worker via --skills. NULL is fine for existing rows.
        _add_column_if_missing(conn, "tasks", "skills", "skills TEXT")

    if "max_retries" not in cols:
        # Per-task override for the consecutive-failure circuit breaker.
        # NULL = fall through to the dispatcher-level ``kanban.failure_limit``
        # config, then ``DEFAULT_FAILURE_LIMIT``. Existing rows get NULL,
        # which is the correct default (they keep the global behaviour
        # they were getting before the column existed).
        _add_column_if_missing(conn, "tasks", "max_retries", "max_retries INTEGER")

    if "model_override" not in cols:
        conn.execute("ALTER TABLE tasks ADD COLUMN model_override TEXT")

    if "goal_mode" not in cols:
        # Ralph-style goal loop toggle for the dispatched worker. 0 (the
        # default) = classic single-shot worker, preserving the behaviour
        # existing rows had before the column existed.
        _add_column_if_missing(
            conn, "tasks", "goal_mode", "goal_mode INTEGER NOT NULL DEFAULT 0"
        )

    if "goal_max_turns" not in cols:
        # Per-task goal-loop turn budget. NULL = goals-engine default.
        _add_column_if_missing(
            conn, "tasks", "goal_max_turns", "goal_max_turns INTEGER"
        )

    if "session_id" not in cols:
        # Originating agent/chat session id, populated when the task is
        # created from within an agent loop that propagated
        # ``HERMES_SESSION_ID`` (e.g. ACP). NULL on legacy rows and on any
        # creation path that doesn't set the env var (CLI, dashboard).
        _add_column_if_missing(
            conn, "tasks", "session_id", "session_id TEXT"
        )

    # Indexes over additive ``tasks`` columns must be created after the
    # columns exist. Keeping them in SCHEMA_SQL breaks legacy boards: SQLite
    # parses each statement in ``executescript`` against the live schema, so a
    # ``CREATE INDEX`` over a missing column aborts initialization before the
    # additive ``ALTER TABLE`` migrations below can run. Re-running them here
    # is cheap thanks to ``IF NOT EXISTS`` and stays correct on fresh DBs
    # (where the columns already exist from SCHEMA_SQL).
    conn.execute("CREATE INDEX IF NOT EXISTS idx_tasks_tenant ON tasks(tenant)")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_tasks_idempotency ON tasks(idempotency_key)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_tasks_session_id ON tasks(session_id)"
    )

    # task_events gained a run_id column; back-fill it as NULL for
    # historical events (they predate runs and can't be attributed).
    ev_cols = {row["name"] for row in conn.execute("PRAGMA table_info(task_events)")}
    if "run_id" not in ev_cols:
        _add_column_if_missing(conn, "task_events", "run_id", "run_id INTEGER")

    # Same ordering rule as the additive ``tasks`` indexes above: create the
    # index after the additive column migration so legacy ``task_events``
    # tables don't fail during SCHEMA_SQL execution before ``run_id`` exists.
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_events_run "
        "ON task_events(run_id, id)"
    )

    notify_table_exists = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name='kanban_notify_subs'"
    ).fetchone() is not None
    if notify_table_exists:
        notify_cols = {
            row["name"] for row in conn.execute("PRAGMA table_info(kanban_notify_subs)")
        }
        if "notifier_profile" not in notify_cols:
            _add_column_if_missing(
                conn, "kanban_notify_subs", "notifier_profile", "notifier_profile TEXT"
            )

    # One-shot backfill: any task that is 'running' before runs existed
    # had its claim_lock / claim_expires / worker_pid on the task row.
    # Synthesize a matching task_runs row so subsequent end-run / heartbeat
    # calls have something to write to. Wrapped in write_txn to serialize
    # against any concurrent dispatcher, and the per-row UPDATE uses
    # ``current_run_id IS NULL`` as a CAS guard so a racing claim can't
    # produce an orphaned row if it interleaves with the backfill pass.
    runs_exist = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name='task_runs'"
    ).fetchone() is not None
    if runs_exist:
        with write_txn(conn):
            inflight = conn.execute(
                "SELECT id, assignee, claim_lock, claim_expires, worker_pid, "
                "       max_runtime_seconds, last_heartbeat_at, started_at "
                "FROM tasks "
                "WHERE status = 'running' AND current_run_id IS NULL"
            ).fetchall()
            for row in inflight:
                started = row["started_at"] or int(time.time())
                cur = conn.execute(
                    """
                    INSERT INTO task_runs (
                        task_id, profile, status,
                        claim_lock, claim_expires, worker_pid,
                        max_runtime_seconds, last_heartbeat_at,
                        started_at
                    ) VALUES (?, ?, 'running', ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        row["id"], row["assignee"], row["claim_lock"],
                        row["claim_expires"], row["worker_pid"],
                        row["max_runtime_seconds"], row["last_heartbeat_at"],
                        started,
                    ),
                )
                # CAS: only install the pointer if nothing else claimed
                # the task between our SELECT and here (shouldn't happen
                # under the write_txn, but belt-and-suspenders). If the
                # CAS fails we've got an orphan run_row — mark it
                # reclaimed so it doesn't look in-flight.
                upd = conn.execute(
                    "UPDATE tasks SET current_run_id = ? "
                    "WHERE id = ? AND current_run_id IS NULL",
                    (cur.lastrowid, row["id"]),
                )
                if upd.rowcount != 1:
                    conn.execute(
                        "UPDATE task_runs SET status = 'reclaimed', "
                        "    outcome = 'reclaimed', ended_at = ? "
                        "WHERE id = ?",
                        (int(time.time()), cur.lastrowid),
                    )

    # One-shot event-kind rename pass. The old names ("ready", "priority",
    # "spawn_auto_blocked") still worked but were awkward on the wire;
    # rename them in-place so existing DBs migrate cleanly. Fires once
    # per DB because after the UPDATE no rows match the old kinds.
    _EVENT_RENAMES = (
        # (old, new)
        ("ready",              "promoted"),
        ("priority",           "reprioritized"),
        ("spawn_auto_blocked", "gave_up"),
    )
    for old, new in _EVENT_RENAMES:
        conn.execute(
            "UPDATE task_events SET kind = ? WHERE kind = ?",
            (new, old),
        )

    _rebuild_drifted_tables(conn)


# Legacy DBs defined these tables with a ``TEXT PRIMARY KEY`` id (or, for
# ``kanban_notify_subs``, a nullable ``TEXT last_event_id``). The current
# schema uses ``INTEGER PRIMARY KEY AUTOINCREMENT`` / ``INTEGER NOT NULL
# DEFAULT 0``. ``CREATE TABLE IF NOT EXISTS`` skips existing tables
# regardless of schema and ``_add_column_if_missing`` only adds columns, so
# neither can fix a drifted column type — the table must be rebuilt. See
# #35096.
#
# Each entry pairs the canonical CREATE TABLE with the CREATE INDEX
# statements that DROP TABLE would otherwise take down with it (including
# ``idx_events_run``, added by the additive pass above). To guard against
# this list drifting from SCHEMA_SQL, ``test_rebuilt_schema_matches_fresh``
# asserts a rebuilt legacy DB is byte-identical to a fresh one.
_REBUILD_SPECS = {
    "task_events": (
        "CREATE TABLE task_events ("
        " id INTEGER PRIMARY KEY AUTOINCREMENT,"
        " task_id TEXT NOT NULL, run_id INTEGER, kind TEXT NOT NULL,"
        " payload TEXT, created_at INTEGER NOT NULL)",
        (
            "CREATE INDEX idx_events_task ON task_events(task_id, created_at)",
            "CREATE INDEX idx_events_run ON task_events(run_id, id)",
        ),
    ),
    "task_comments": (
        "CREATE TABLE task_comments ("
        " id INTEGER PRIMARY KEY AUTOINCREMENT,"
        " task_id TEXT NOT NULL, author TEXT NOT NULL, body TEXT NOT NULL,"
        " created_at INTEGER NOT NULL)",
        ("CREATE INDEX idx_comments_task ON task_comments(task_id, created_at)",),
    ),
    "task_runs": (
        "CREATE TABLE task_runs ("
        " id INTEGER PRIMARY KEY AUTOINCREMENT,"
        " task_id TEXT NOT NULL, profile TEXT, step_key TEXT,"
        " status TEXT NOT NULL, claim_lock TEXT, claim_expires INTEGER,"
        " worker_pid INTEGER, max_runtime_seconds INTEGER,"
        " last_heartbeat_at INTEGER, started_at INTEGER NOT NULL,"
        " ended_at INTEGER, outcome TEXT, summary TEXT, metadata TEXT,"
        " error TEXT)",
        (
            "CREATE INDEX idx_runs_task ON task_runs(task_id, started_at)",
            "CREATE INDEX idx_runs_status ON task_runs(status)",
        ),
    ),
    "kanban_notify_subs": (
        "CREATE TABLE kanban_notify_subs ("
        " task_id TEXT NOT NULL, platform TEXT NOT NULL, chat_id TEXT NOT NULL,"
        " thread_id TEXT NOT NULL DEFAULT '', user_id TEXT,"
        " notifier_profile TEXT, created_at INTEGER NOT NULL,"
        " last_event_id INTEGER NOT NULL DEFAULT 0,"
        " PRIMARY KEY (task_id, platform, chat_id, thread_id))",
        ("CREATE INDEX idx_notify_task ON kanban_notify_subs(task_id)",),
    ),
}


def _table_has_drifted(conn: sqlite3.Connection, table: str) -> bool:
    """True when ``table`` still carries the legacy (pre-AUTOINCREMENT) shape."""
    info = conn.execute(f"PRAGMA table_info({table})").fetchall()
    if not info:
        return False  # table absent — nothing to rebuild
    if table == "kanban_notify_subs":
        lei = next((c for c in info if c["name"] == "last_event_id"), None)
        return lei is not None and (lei["type"] or "").upper() != "INTEGER"
    # task_events / task_comments / task_runs: id must be INTEGER and a PK.
    id_col = next((c for c in info if c["name"] == "id"), None)
    if id_col is None:
        return False
    return not ((id_col["type"] or "").upper() == "INTEGER" and id_col["pk"])


def _rebuild_drifted_tables(conn: sqlite3.Connection) -> None:
    """Rebuild any kanban table whose column types drifted from SCHEMA_SQL.

    Old boards crash the gateway notifier (``int(None)`` on a NULL id in
    ``unseen_events_for_sub``) and never match the ``id > cursor`` filter, so
    every kanban notification is silently lost (#35096). Each affected table is
    rebuilt with the standard SQLite pattern — CREATE new → INSERT shared
    columns → DROP old → RENAME — recreating its indexes too (DROP TABLE takes
    them down). The legacy TEXT ids are dropped (they aren't valid integers);
    AUTOINCREMENT assigns fresh ones and ``last_event_id`` cursors reset to 0,
    so the first post-migration tick replays a task's event history once —
    the safe failure mode for a feature that was already fully broken.

    The whole pass runs in one transaction so an interruption can't leave a
    table half-renamed, and under ``connect()``'s init locks so nothing races
    it. Idempotent: a correctly-typed DB skips every table and returns without
    opening a transaction.
    """
    drifted = [t for t in _REBUILD_SPECS if _table_has_drifted(conn, t)]
    if not drifted:
        return

    conn.execute("BEGIN IMMEDIATE")
    try:
        for table in drifted:
            create_sql, index_sqls = _REBUILD_SPECS[table]
            old_cols = [c["name"] for c in conn.execute(f"PRAGMA table_info({table})")]
            _log.info("kanban migration: rebuilding %s to match current schema", table)
            conn.execute(f"ALTER TABLE {table} RENAME TO {table}_legacy")
            conn.execute(create_sql)
            new_cols = {c["name"] for c in conn.execute(f"PRAGMA table_info({table})")}
            if table == "kanban_notify_subs":
                # Cast the legacy TEXT cursor to INTEGER; NULL / non-numeric → 0.
                shared = [c for c in old_cols if c in new_cols and c != "last_event_id"]
                cols_csv = ", ".join(shared)
                conn.execute(
                    f"INSERT INTO {table} ({cols_csv}, last_event_id) "
                    f"SELECT {cols_csv}, COALESCE(CAST(last_event_id AS INTEGER), 0) "
                    f"FROM {table}_legacy"
                )
            else:
                # Drop the legacy TEXT id; AUTOINCREMENT reassigns it.
                shared = [c for c in old_cols if c in new_cols and c != "id"]
                cols_csv = ", ".join(shared)
                conn.execute(
                    f"INSERT INTO {table} ({cols_csv}) "
                    f"SELECT {cols_csv} FROM {table}_legacy"
                )
            conn.execute(f"DROP TABLE {table}_legacy")
            for index_sql in index_sqls:
                conn.execute(index_sql)
        conn.execute("COMMIT")
    except Exception:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.OperationalError:
            pass
        raise


def _check_file_length_invariant(conn: sqlite3.Connection) -> None:
    """Read the SQLite header page_count and compare against actual file size.

    Raises sqlite3.DatabaseError if the file is shorter than the header claims
    (torn-extend corruption).
    """
    try:
        row = conn.execute("PRAGMA database_list").fetchone()
        if row is None:
            return
        path_str = row[2]  # column 2 is the file path; empty for in-memory DBs
        if not path_str:
            return  # in-memory or unnamed DB; skip
        path = path_str
        page_size = conn.execute("PRAGMA page_size").fetchone()[0]
        file_size = os.path.getsize(path)
        with open(path, "rb") as f:
            f.seek(28)
            header_bytes = f.read(4)
        if len(header_bytes) < 4:
            return  # can't read header; skip
        header_page_count = int.from_bytes(header_bytes, "big")
        if header_page_count == 0:
            return  # new/empty DB; skip
        actual_pages = file_size // page_size
        if actual_pages < header_page_count:
            raise sqlite3.DatabaseError(
                f"torn-extend detected: page count mismatch on {path}: "
                f"header claims {header_page_count} pages, "
                f"file has {actual_pages} pages "
                f"(missing {header_page_count - actual_pages} pages, "
                f"file_size={file_size}, page_size={page_size})"
            )
    except sqlite3.DatabaseError:
        raise
    except Exception:
        pass  # I/O errors during check are non-fatal; let normal ops continue


@contextlib.contextmanager
def write_txn(conn: sqlite3.Connection):
    """Context manager for an IMMEDIATE write transaction.

    Use for any multi-statement write (creating a task + link, claiming a
    task + recording an event, etc.).  A claim CAS inside this context is
    atomic -- at most one concurrent writer can succeed.

    The explicit ROLLBACK on exception is wrapped in try/except so that
    a SQLite auto-rollback (which leaves no active transaction) does not
    shadow the original exception with a spurious rollback error.
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield conn
    except Exception:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.OperationalError:
            # SQLite has already auto-rolled-back the transaction (typical
            # under EIO, lock contention, or corruption). Nothing to undo;
            # do not let this secondary failure shadow the real one.
            pass
        raise
    else:
        conn.execute("COMMIT")
        # Post-commit file-length check: header page_count must match actual file pages.
        # A discrepancy means a torn-extend — raise now rather than silently corrupt.
        _check_file_length_invariant(conn)


# ---------------------------------------------------------------------------
# ID generation
# ---------------------------------------------------------------------------

def _new_task_id() -> str:
    """Generate a short, URL-safe task id.

    4 hex bytes = ~4.3B possibilities. At 10k tasks the collision
    probability is ~1.2e-5; at 100k it's ~1.2e-3. Previously we used 2
    hex bytes (65k possibilities) which hit the birthday paradox hard:
    ~5% collision probability at 1k tasks, ~50% at 10k. Callers that
    care about idempotency should pass ``idempotency_key`` to
    :func:`create_task` rather than rely on id uniqueness.
    """
    return "t_" + secrets.token_hex(4)


from functools import lru_cache as _claim_cache


@_claim_cache(maxsize=1)
def _process_claim_host(pid: int) -> str:
    """Keep the dispatcher's host stable across DHCP changes, but not forks."""
    import socket
    try:
        host = socket.gethostname() or "unknown"
    except Exception:
        host = "unknown"
    return host


def _claimer_id() -> str:
    pid = os.getpid()
    return f"{_process_claim_host(pid)}:{pid}"


# ---------------------------------------------------------------------------
# Task creation / mutation
# ---------------------------------------------------------------------------

def _canonical_assignee(assignee: Optional[str]) -> Optional[str]:
    """Lowercase-assignee normalization for Kanban rows (dashboard/CLI parity)."""
    if assignee is None:
        return None
    from hermes_cli.profiles import normalize_profile_name

    return normalize_profile_name(assignee)


def _assert_pytest_not_writing_production_db(conn):
    """Fail closed if a pytest test tries to create a task in the real kanban DB.

    Test helpers call ``create_task(conn, assignee="worker-a", ...)`` with a
    scratch workspace and no explicit ``workspace_path``.  Under pytest the
    conftest fixture redirects HERMES_HOME to a tempdir, but any helper that
    connects to the real ``~/.hermes/kanban.db`` would silently pollute the
    production order pool with synthetic tasks.  This guard is inert outside
    pytest and never blocks legitimate production writes.
    """
    if not os.environ.get("PYTEST_CURRENT_TEST"):
        return
    try:
        row = conn.execute("PRAGMA database_list").fetchone()
        db_file = row[2] if row else None
    except Exception:
        return
    if not db_file or db_file == ":memory:":
        return
    prod = Path(os.path.expanduser("~")) / ".hermes" / "kanban.db"
    try:
        if Path(db_file).resolve() == prod.resolve():
            raise RuntimeError(
                "TEST_ISOLATION_GUARD: pytest must not create tasks in production kanban.db"
            )
    except OSError:
        return


def create_task(
    conn: sqlite3.Connection,
    *,
    title: str,
    body: Optional[str] = None,
    assignee: Optional[str] = None,
    created_by: Optional[str] = None,
    workspace_kind: str = "scratch",
    workspace_path: Optional[str] = None,
    branch_name: Optional[str] = None,
    tenant: Optional[str] = None,
    priority: int = 0,
    parents: Iterable[str] = (),
    triage: bool = False,
    idempotency_key: Optional[str] = None,
    max_runtime_seconds: Optional[int] = None,
    skills: Optional[Iterable[str]] = None,
    max_retries: Optional[int] = None,
    goal_mode: bool = False,
    goal_max_turns: Optional[int] = None,
    initial_status: str = "running",
    session_id: Optional[str] = None,
    board: Optional[str] = None,
    id: Optional[str] = None,
    status: Optional[str] = None,
    model_override: Optional[str] = None,
) -> str:
    """Create a new task and optionally link it under parent tasks.

    Returns the new task id.  Status is ``ready`` when there are no
    parents (or all parents already ``done``), otherwise ``todo``.
    If ``triage=True``, status is forced to ``triage`` regardless of
    parents — a specifier/triager is expected to promote the task to
    ``todo`` once the spec is fleshed out.

    If ``idempotency_key`` is provided and a non-archived task with the
    same key already exists, returns the existing task's id instead of
    creating a duplicate. Useful for retried webhooks / automation that
    should not double-write.

    ``max_runtime_seconds`` caps how long a worker may run before the
    dispatcher SIGTERMs (then SIGKILLs after a grace window) and
    re-queues the task. ``None`` means no cap (default).

    ``skills`` is an optional list of skill names to force-load into
    the worker when dispatched. Stored as JSON; the dispatcher passes
    each name to ``hermes --skills ...``. Use this to pin a task to a
    specialist skill (e.g. ``skills=["translation"]`` so the worker loads the
    translation skill regardless of the profile's default config).
    """
    _assert_pytest_not_writing_production_db(conn)
    assignee = _canonical_assignee(assignee)
    if not title or not title.strip():
        raise ValueError("title is required")
    # Compatibility surface for contract callers (AROVA #590): ``status``
    # is an accepted alias for ``initial_status`` and ``id`` pins the new
    # task id (useful for deterministic tests). ``status="todo"`` (or any
    # non ``blocked``/``running`` value) means "auto-derive from parents":
    # create ready when there are no parents or all are done, else todo.
    # Both stay optional so existing CLI/dispatcher call sites are
    # unaffected.
    if status is not None:
        initial_status = status
    if initial_status not in VALID_INITIAL_STATUSES:
        initial_status = "running"
    if workspace_kind not in VALID_WORKSPACE_KINDS:
        raise ValueError(
            f"workspace_kind must be one of {sorted(VALID_WORKSPACE_KINDS)}, "
            f"got {workspace_kind!r}"
        )
    if branch_name is not None:
        branch_name = str(branch_name).strip() or None
    if branch_name and workspace_kind != "worktree":
        raise ValueError("branch_name is only valid for worktree workspaces")
    parents = tuple(p for p in parents if p)

    # Normalise + validate skills: strip whitespace, drop empties, dedupe
    # (preserving order). Refuse commas inside a single name so we don't
    # invisibly splatter a comma-joined string into one argv slot — the
    # `hermes --skills X,Y` comma syntax is handled in the dispatcher,
    # not here.
    skills_list: Optional[list[str]] = None
    if skills is not None:
        cleaned: list[str] = []
        seen: set[str] = set()
        # Collect all toolset-name confusions up front so the user sees the
        # whole list at once. Raising on the first hit is friendly when the
        # input has one mistake, but agents that confuse skills with toolsets
        # usually pass several at once (`skills=["web", "browser", "terminal"]`)
        # and serial-correcting one per failure round-trips wastes tokens.
        toolset_typos: list[str] = []
        for s in skills:
            if not s:
                continue
            name = str(s).strip()
            if not name:
                continue
            if "," in name:
                raise ValueError(
                    f"skill name cannot contain comma: {name!r} "
                    f"(pass a list of separate names instead of a comma-joined string)"
                )
            if name.casefold() in KNOWN_TOOLSET_NAMES:
                toolset_typos.append(name)
                continue
            if name in seen:
                continue
            seen.add(name)
            cleaned.append(name)
        if toolset_typos:
            quoted = ", ".join(repr(n) for n in toolset_typos)
            noun = "is a toolset name" if len(toolset_typos) == 1 else "are toolset names"
            raise ValueError(
                f"{quoted} {noun}, not skill name(s). "
                "Put toolsets in the assignee profile's `toolsets:` config "
                "instead of per-task skills. Skills are named skill bundles "
                "(e.g. `blogwatcher`, `github-code-review`); toolsets are runtime "
                "capabilities (e.g. `web`, `browser`, `terminal`)."
            )
        skills_list = cleaned

    # Idempotency check — return the existing task instead of creating a
    # duplicate. Done BEFORE entering write_txn to keep the fast path fast
    # and to avoid holding a write lock during the lookup. Race is
    # acceptable: two concurrent creators with the same key might both
    # insert, at which point both rows exist but the next lookup stabilises.
    if idempotency_key:
        row = conn.execute(
            "SELECT id FROM tasks WHERE idempotency_key = ? "
            "AND status != 'archived' "
            "ORDER BY created_at DESC LIMIT 1",
            (idempotency_key,),
        ).fetchone()
        if row:
            return row["id"]

    synthetic_test_root = os.environ.get(TEST_ISOLATION_ENV, "").strip()
    if synthetic_test_root:
        _assert_test_db_isolation(kanban_db_path(board=board))
        created_by = SYNTHETIC_TEST_ACTOR

    now = int(time.time())

    # Resolve workspace_path from board-level default_workdir when the
    # caller did not specify one explicitly. Board defaults represent
    # persistent project checkouts, so only persistent workspace kinds may
    # inherit them. Scratch workspaces are auto-deleted on completion and
    # must stay under the per-board scratch root created by
    # ``resolve_workspace``; inheriting ``default_workdir`` for a scratch
    # task would point cleanup at the user's source tree (#28818). The
    # containment guard in ``_cleanup_workspace`` is the safety rail, but
    # we also stop the bad state from being created in the first place.
    if workspace_path is None and workspace_kind in {"dir", "worktree"}:
        board_slug = board if board else get_current_board()
        board_meta = read_board_metadata(board_slug)
        board_default = board_meta.get("default_workdir")
        if board_default:
            workspace_path = str(board_default)

    # Retry once on the extremely unlikely id collision. A caller-pinned id
    # is never silently re-issued as a different task; an unpinned id retries
    # once with a fresh id, then surfaces the collision.
    for attempt in range(2):
        task_id = id if id else _new_task_id()
        if id and attempt > 0:
            break
        try:
            with write_txn(conn):
                # Atomic idempotency: the fast pre-check above runs without the
                # write lock, so two concurrent creators with the same key can
                # both reach this point. Re-check inside the IMMEDIATE txn:
                # the first writer commits its row, every later writer sees it
                # and returns the SAME task id instead of inserting a duplicate.
                if idempotency_key:
                    _idem_row = conn.execute(
                        "SELECT id FROM tasks WHERE idempotency_key = ? "
                        "AND status != 'archived' "
                        "ORDER BY created_at DESC, rowid DESC LIMIT 1",
                        (idempotency_key,),
                    ).fetchone()
                    if _idem_row:
                        return _idem_row["id"]
                # Determine task status from parent status, unless the caller
                # parks it directly in blocked for human-ops review or in
                # triage for a specifier.
                if initial_status == "blocked":
                    task_status = "blocked"
                    if parents:
                        missing = _find_missing_parents(conn, parents)
                        if missing:
                            raise ValueError(f"unknown parent task(s): {', '.join(missing)}")
                elif triage:
                    task_status = "triage"
                else:
                    task_status = "ready"
                    if parents:
                        missing = _find_missing_parents(conn, parents)
                        if missing:
                            raise ValueError(f"unknown parent task(s): {', '.join(missing)}")
                        # If any parent is not yet done, we're todo.
                        rows = conn.execute(
                            "SELECT status FROM tasks WHERE id IN "
                            "(" + ",".join("?" * len(parents)) + ")",
                            parents,
                        ).fetchall()
                        if any(r["status"] != "done" for r in rows):
                            task_status = "todo"
                # Even in triage mode we still need to validate parent ids
                # so the eventual link rows don't dangle.
                if triage and parents:
                    missing = _find_missing_parents(conn, parents)
                    if missing:
                        raise ValueError(f"unknown parent task(s): {', '.join(missing)}")

                conn.execute(
                    """
                    INSERT INTO tasks (
                        id, title, body, assignee, status, priority,
                        created_by, created_at, workspace_kind, workspace_path,
                        branch_name, tenant, idempotency_key, max_runtime_seconds,
                        skills, max_retries, goal_mode, goal_max_turns, session_id,
                        model_override
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        task_id,
                        title.strip(),
                        body,
                        assignee,
                        task_status,
                        priority,
                        created_by,
                        now,
                        workspace_kind,
                        workspace_path,
                        branch_name,
                        tenant,
                        idempotency_key,
                        int(max_runtime_seconds) if max_runtime_seconds is not None else None,
                        json.dumps(skills_list) if skills_list is not None else None,
                        int(max_retries) if max_retries is not None else None,
                        1 if goal_mode else 0,
                        int(goal_max_turns) if goal_max_turns is not None else None,
                        session_id,
                        model_override,
                    ),
                )
                for pid in parents:
                    conn.execute(
                        "INSERT OR IGNORE INTO task_links (parent_id, child_id) VALUES (?, ?)",
                        (pid, task_id),
                    )
                _append_event(
                    conn,
                    task_id,
                    "created",
                    {
                        "assignee": assignee,
                        "status": task_status,
                        "parents": list(parents),
                        "tenant": tenant,
                        "branch_name": branch_name,
                        "skills": list(skills_list) if skills_list else None,
                        "goal_mode": bool(goal_mode) or None,
                    },
                )
                if synthetic_test_root:
                    _append_event(
                        conn,
                        task_id,
                        "synthetic_test_order",
                        {"isolationRoot": synthetic_test_root},
                    )
            return task_id
        except sqlite3.IntegrityError:
            if id or attempt == 1:
                raise
            # Retry once with a fresh id.
            continue
    raise RuntimeError("unreachable")


def _find_missing_parents(conn: sqlite3.Connection, parents: Iterable[str]) -> list[str]:
    parents = list(parents)
    if not parents:
        return []
    placeholders = ",".join("?" * len(parents))
    rows = conn.execute(
        f"SELECT id FROM tasks WHERE id IN ({placeholders})",
        parents,
    ).fetchall()
    present = {r["id"] for r in rows}
    return [p for p in parents if p not in present]


def get_task(conn: sqlite3.Connection, task_id: str) -> Optional[Task]:
    row = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
    return Task.from_row(row) if row else None


# Canonical sort-order mappings for ``hermes kanban list --sort``.
# Each value is a raw SQL fragment appended after ``ORDER BY``.
VALID_SORT_ORDERS: dict[str, str] = {
    "created": "created_at ASC, id ASC",
    "created-desc": "created_at DESC, id DESC",
    "priority": "priority DESC, created_at ASC",
    "priority-desc": "priority ASC, created_at ASC",
    "status": "status ASC, created_at ASC",
    "assignee": "assignee ASC, created_at ASC",
    "title": "title ASC, id ASC",
    "updated": "started_at DESC NULLS LAST, created_at DESC",
}


def list_tasks(
    conn: sqlite3.Connection,
    *,
    assignee: Optional[str] = None,
    status: Optional[str] = None,
    tenant: Optional[str] = None,
    session_id: Optional[str] = None,
    include_archived: bool = False,
    limit: Optional[int] = None,
    order_by: Optional[str] = None,
    workflow_template_id: Optional[str] = None,
    current_step_key: Optional[str] = None,
) -> list[Task]:
    query = "SELECT * FROM tasks WHERE 1=1"
    params: list[Any] = []
    if assignee is not None:
        query += " AND assignee = ?"
        params.append(_canonical_assignee(assignee))
    if status is not None:
        if status not in VALID_STATUSES:
            raise ValueError(f"status must be one of {sorted(VALID_STATUSES)}")
        query += " AND status = ?"
        params.append(status)
    if tenant is not None:
        query += " AND tenant = ?"
        params.append(tenant)
    if session_id is not None:
        query += " AND session_id = ?"
        params.append(session_id)
    if workflow_template_id is not None:
        query += " AND workflow_template_id = ?"
        params.append(workflow_template_id)
    if current_step_key is not None:
        query += " AND current_step_key = ?"
        params.append(current_step_key)
    if not include_archived and status != "archived":
        query += " AND status != 'archived'"
    if order_by is not None:
        order_by = order_by.strip().lower()
        if order_by not in VALID_SORT_ORDERS:
            raise ValueError(
                f"order_by must be one of {sorted(VALID_SORT_ORDERS.keys())}"
            )
        query += f" ORDER BY {VALID_SORT_ORDERS[order_by]}"
    else:
        query += " ORDER BY priority DESC, created_at ASC"
    if limit:
        query += f" LIMIT {int(limit)}"
    rows = conn.execute(query, params).fetchall()
    return [Task.from_row(r) for r in rows]


def assign_task(conn: sqlite3.Connection, task_id: str, profile: Optional[str]) -> bool:
    """Assign or reassign a task.  Returns True on success.

    Refuses to reassign a task that's currently running (claim_lock set).
    Reassign after the current run completes if needed.
    """
    profile = _canonical_assignee(profile)
    with write_txn(conn):
        row = conn.execute(
            "SELECT status, claim_lock, assignee FROM tasks WHERE id = ?", (task_id,)
        ).fetchone()
        if not row:
            return False
        if row["claim_lock"] is not None and row["status"] == "running":
            raise RuntimeError(
                f"cannot reassign {task_id}: currently running (claimed). "
                "Wait for completion or reclaim the stale lock first."
            )
        if row["assignee"] != profile:
            # The retry guard is scoped to the task/profile combination. A
            # human reassigning the task is an explicit recovery action, so the
            # new profile should not inherit the previous profile's streak.
            conn.execute(
                "UPDATE tasks SET assignee = ?, consecutive_failures = 0, "
                "last_failure_error = NULL WHERE id = ?",
                (profile, task_id),
            )
        else:
            conn.execute("UPDATE tasks SET assignee = ? WHERE id = ?", (profile, task_id))
        _append_event(conn, task_id, "assigned", {"assignee": profile})
        return True


# ---------------------------------------------------------------------------
# Links
# ---------------------------------------------------------------------------

def link_tasks(conn: sqlite3.Connection, parent_id: str, child_id: str) -> None:
    if parent_id == child_id:
        raise ValueError("a task cannot depend on itself")
    with write_txn(conn):
        missing = _find_missing_parents(conn, [parent_id, child_id])
        if missing:
            raise ValueError(f"unknown task(s): {', '.join(missing)}")
        if _would_cycle(conn, parent_id, child_id):
            raise ValueError(
                f"linking {parent_id} -> {child_id} would create a cycle"
            )
        conn.execute(
            "INSERT OR IGNORE INTO task_links (parent_id, child_id) VALUES (?, ?)",
            (parent_id, child_id),
        )
        # If child was ready but parent is not yet done, demote child to todo.
        parent_status = conn.execute(
            "SELECT status FROM tasks WHERE id = ?", (parent_id,)
        ).fetchone()["status"]
        if parent_status != "done":
            conn.execute(
                "UPDATE tasks SET status = 'todo' WHERE id = ? AND status = 'ready'",
                (child_id,),
            )
        _append_event(
            conn, child_id, "linked",
            {"parent": parent_id, "child": child_id},
        )


def _would_cycle(conn: sqlite3.Connection, parent_id: str, child_id: str) -> bool:
    """Return True if adding parent->child creates a cycle.

    A cycle exists iff ``parent_id`` is already a descendant of
    ``child_id`` via existing parent->child links.  We walk downward
    from ``child_id`` and check whether we reach ``parent_id``.
    """
    seen = set()
    stack = [child_id]
    while stack:
        node = stack.pop()
        if node == parent_id:
            return True
        if node in seen:
            continue
        seen.add(node)
        rows = conn.execute(
            "SELECT child_id FROM task_links WHERE parent_id = ?", (node,)
        ).fetchall()
        stack.extend(r["child_id"] for r in rows)
    return False


def unlink_tasks(conn: sqlite3.Connection, parent_id: str, child_id: str) -> bool:
    with write_txn(conn):
        cur = conn.execute(
            "DELETE FROM task_links WHERE parent_id = ? AND child_id = ?",
            (parent_id, child_id),
        )
        if cur.rowcount:
            _append_event(
                conn, child_id, "unlinked",
                {"parent": parent_id, "child": child_id},
            )
        removed = cur.rowcount > 0
    if removed:
        # Dependency edge removed — re-evaluate promotion eligibility for the
        # child immediately.  Matches the contract of complete_task and
        # unblock_task; without this the child stays stuck in todo until the
        # next dispatcher tick or a manual `hermes kanban recompute` (issue #22459).
        recompute_ready(conn)
    return removed


def parent_ids(conn: sqlite3.Connection, task_id: str) -> list[str]:
    rows = conn.execute(
        "SELECT parent_id FROM task_links WHERE child_id = ? ORDER BY parent_id",
        (task_id,),
    ).fetchall()
    return [r["parent_id"] for r in rows]


def child_ids(conn: sqlite3.Connection, task_id: str) -> list[str]:
    rows = conn.execute(
        "SELECT child_id FROM task_links WHERE parent_id = ? ORDER BY child_id",
        (task_id,),
    ).fetchall()
    return [r["child_id"] for r in rows]


def parent_results(conn: sqlite3.Connection, task_id: str) -> list[tuple[str, Optional[str]]]:
    """Return ``(parent_id, result)`` for every done parent of ``task_id``."""
    rows = conn.execute(
        """
        SELECT t.id AS id, t.result AS result
        FROM tasks t
        JOIN task_links l ON l.parent_id = t.id
        WHERE l.child_id = ? AND t.status = 'done'
        ORDER BY t.completed_at ASC
        """,
        (task_id,),
    ).fetchall()
    return [(r["id"], r["result"]) for r in rows]


# ---------------------------------------------------------------------------
# Comments & events
# ---------------------------------------------------------------------------

def add_comment(
    conn: sqlite3.Connection, task_id: str, author: str, body: str
) -> int:
    if not body or not body.strip():
        raise ValueError("comment body is required")
    if not author or not author.strip():
        raise ValueError("comment author is required")
    now = int(time.time())
    with write_txn(conn):
        if not conn.execute(
            "SELECT 1 FROM tasks WHERE id = ?", (task_id,)
        ).fetchone():
            raise ValueError(f"unknown task {task_id}")
        cur = conn.execute(
            "INSERT INTO task_comments (task_id, author, body, created_at) "
            "VALUES (?, ?, ?, ?)",
            (task_id, author.strip(), body.strip(), now),
        )
        _append_event(conn, task_id, "commented", {"author": author, "len": len(body)})
        return int(cur.lastrowid or 0)


def list_comments(conn: sqlite3.Connection, task_id: str) -> list[Comment]:
    rows = conn.execute(
        "SELECT * FROM task_comments WHERE task_id = ? ORDER BY created_at ASC",
        (task_id,),
    ).fetchall()
    return [
        Comment(
            id=r["id"],
            task_id=r["task_id"],
            author=r["author"],
            body=r["body"],
            created_at=r["created_at"],
        )
        for r in rows
    ]


# ---------------------------------------------------------------------------
# Attachments
# ---------------------------------------------------------------------------

def add_attachment(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    filename: str,
    stored_path: str,
    content_type: Optional[str] = None,
    size: int = 0,
    uploaded_by: Optional[str] = None,
) -> int:
    """Record a file attachment for a task. Returns the new attachment id.

    The caller is responsible for writing the blob to ``stored_path``
    first (under :func:`task_attachments_dir`); this only persists the
    metadata row and appends an ``attached`` event.
    """
    if not filename or not filename.strip():
        raise ValueError("attachment filename is required")
    if not stored_path or not stored_path.strip():
        raise ValueError("attachment stored_path is required")
    now = int(time.time())
    with write_txn(conn):
        if not conn.execute(
            "SELECT 1 FROM tasks WHERE id = ?", (task_id,)
        ).fetchone():
            raise ValueError(f"unknown task {task_id}")
        cur = conn.execute(
            "INSERT INTO task_attachments "
            "(task_id, filename, stored_path, content_type, size, uploaded_by, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                task_id,
                filename.strip(),
                stored_path,
                content_type,
                int(size),
                uploaded_by,
                now,
            ),
        )
        _append_event(
            conn,
            task_id,
            "attached",
            {"filename": filename.strip(), "size": int(size), "by": uploaded_by},
        )
        return int(cur.lastrowid or 0)


def list_attachments(conn: sqlite3.Connection, task_id: str) -> list[Attachment]:
    rows = conn.execute(
        "SELECT * FROM task_attachments WHERE task_id = ? ORDER BY created_at ASC, id ASC",
        (task_id,),
    ).fetchall()
    return [
        Attachment(
            id=r["id"],
            task_id=r["task_id"],
            filename=r["filename"],
            stored_path=r["stored_path"],
            content_type=r["content_type"],
            size=r["size"] or 0,
            uploaded_by=r["uploaded_by"],
            created_at=r["created_at"],
        )
        for r in rows
    ]


def get_attachment(conn: sqlite3.Connection, attachment_id: int) -> Optional[Attachment]:
    r = conn.execute(
        "SELECT * FROM task_attachments WHERE id = ?", (attachment_id,)
    ).fetchone()
    if r is None:
        return None
    return Attachment(
        id=r["id"],
        task_id=r["task_id"],
        filename=r["filename"],
        stored_path=r["stored_path"],
        content_type=r["content_type"],
        size=r["size"] or 0,
        uploaded_by=r["uploaded_by"],
        created_at=r["created_at"],
    )


def delete_attachment(conn: sqlite3.Connection, attachment_id: int) -> Optional[Attachment]:
    """Delete an attachment row and its on-disk blob. Returns the removed row.

    Returns ``None`` when no row matched. The blob is removed best-effort
    (a missing file is not an error); the metadata row is the source of
    truth for whether an attachment "exists".
    """
    with write_txn(conn):
        att = get_attachment(conn, attachment_id)
        if att is None:
            return None
        conn.execute("DELETE FROM task_attachments WHERE id = ?", (attachment_id,))
        _append_event(
            conn, att.task_id, "attachment_removed", {"filename": att.filename}
        )
    try:
        p = Path(att.stored_path)
        if p.is_file():
            p.unlink()
    except OSError:
        pass
    return att


def list_events(conn: sqlite3.Connection, task_id: str) -> list[Event]:
    rows = conn.execute(
        "SELECT * FROM task_events WHERE task_id = ? ORDER BY created_at ASC, id ASC",
        (task_id,),
    ).fetchall()
    out = []
    for r in rows:
        try:
            payload = json.loads(r["payload"]) if r["payload"] else None
        except Exception:
            payload = None
        out.append(
            Event(
                id=r["id"],
                task_id=r["task_id"],
                kind=r["kind"],
                payload=payload,
                created_at=r["created_at"],
                run_id=(int(r["run_id"]) if "run_id" in r.keys() and r["run_id"] is not None else None),
            )
        )
    return out


def _append_event(
    conn: sqlite3.Connection,
    task_id: str,
    kind: str,
    payload: Optional[dict] = None,
    *,
    run_id: Optional[int] = None,
) -> None:
    """Record an event row.  Called from within an already-open txn.

    ``run_id`` is optional: pass the current run id so UIs can group
    events by attempt. For events that aren't scoped to a single run
    (task created/edited/archived, dependency promotion) leave it None
    and the row carries NULL.
    """
    now = int(time.time())
    pl = json.dumps(payload, ensure_ascii=False) if payload else None
    conn.execute(
        "INSERT INTO task_events (task_id, run_id, kind, payload, created_at) "
        "VALUES (?, ?, ?, ?, ?)",
        (task_id, run_id, kind, pl, now),
    )


def _end_run(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    outcome: str,
    summary: Optional[str] = None,
    error: Optional[str] = None,
    metadata: Optional[dict] = None,
    status: Optional[str] = None,
) -> Optional[int]:
    """Close the currently-active run for ``task_id`` and clear the pointer.

    ``outcome`` is the semantic result (completed / blocked / crashed /
    timed_out / spawn_failed / gave_up / reclaimed). ``status`` is the
    run-row status (usually just ``outcome``, but callers can pass it
    explicitly). Returns the closed run_id or ``None`` if no active run
    existed (e.g. a CLI user calling ``hermes kanban complete`` on a
    task that was never claimed).
    """
    now = int(time.time())
    row = conn.execute(
        "SELECT current_run_id FROM tasks WHERE id = ?", (task_id,),
    ).fetchone()
    if not row or not row["current_run_id"]:
        return None
    run_id = int(row["current_run_id"])
    # Native run identity (AROVA #590): trusted worker completion/block
    # evidence (stamped by the kanban tool from the worker's own env) may
    # bind the real session export before the run closes. Best-effort: a
    # missing/unreadable session never blocks ordinary completion, and the
    # actual fields stay UNKNOWN.
    try:
        _bind_run_identity_from_worker_evidence(conn, task_id, run_id, metadata)
    except Exception:
        pass
    # Native run identity (AROVA #590): preserve any existing identity
    # record when closing the run; only replace metadata when the caller
    # explicitly passes new metadata (identity survives complete/block).
    identity_row = conn.execute(
        "SELECT metadata FROM task_runs WHERE id = ?", (run_id,),
    ).fetchone()
    existing_meta = {}
    if identity_row and identity_row["metadata"]:
        try:
            parsed = json.loads(identity_row["metadata"])
            if isinstance(parsed, dict):
                existing_meta = parsed
        except Exception:
            existing_meta = {}
    merged_meta = dict(existing_meta)
    if metadata:
        merged_meta.update(metadata)
    conn.execute(
        """
        UPDATE task_runs
           SET status        = ?,
               outcome       = ?,
               summary       = ?,
               error         = ?,
               metadata      = ?,
               ended_at      = ?,
               claim_lock    = NULL,
               claim_expires = NULL,
               worker_pid    = NULL
         WHERE id = ?
           AND ended_at IS NULL
        """,
        (
            status or outcome,
            outcome,
            summary,
            error,
            json.dumps(merged_meta, ensure_ascii=False) if merged_meta else None,
            now,
            run_id,
        ),
    )
    conn.execute(
        "UPDATE tasks SET current_run_id = NULL WHERE id = ?", (task_id,),
    )
    return run_id


def _current_run_id(conn: sqlite3.Connection, task_id: str) -> Optional[int]:
    row = conn.execute(
        "SELECT current_run_id FROM tasks WHERE id = ?", (task_id,),
    ).fetchone()
    return int(row["current_run_id"]) if row and row["current_run_id"] else None


def _synthesize_ended_run(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    outcome: str,
    summary: Optional[str] = None,
    error: Optional[str] = None,
    metadata: Optional[dict] = None,
) -> int:
    """Insert a zero-duration, already-closed run row.

    Used when a terminal transition happens on a task that was never
    claimed (CLI user calling ``hermes kanban complete <ready-task>
    --summary X``, or dashboard "mark done" on a ready task). Without
    this, the handoff fields (summary / metadata / error) would be
    silently dropped: ``_end_run`` is a no-op because there's no
    current run.

    The synthetic run has ``started_at == ended_at == now`` so it
    shows up in attempt history as "instant" and doesn't skew elapsed
    stats. Caller is responsible for leaving ``current_run_id`` NULL
    (or for clearing it elsewhere in the same txn) since this
    function does NOT touch the tasks row.
    """
    now = int(time.time())
    trow = conn.execute(
        "SELECT assignee, current_step_key FROM tasks WHERE id = ?",
        (task_id,),
    ).fetchone()
    profile = trow["assignee"] if trow else None
    step_key = trow["current_step_key"] if trow else None
    cur = conn.execute(
        """
        INSERT INTO task_runs (
            task_id, profile, step_key,
            status, outcome,
            summary, error, metadata,
            started_at, ended_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            task_id, profile, step_key,
            outcome, outcome,
            summary, error,
            json.dumps(metadata, ensure_ascii=False) if metadata else None,
            now, now,
        ),
    )
    return int(cur.lastrowid or 0)


# ---------------------------------------------------------------------------
# Dependency resolution (todo -> ready)
# ---------------------------------------------------------------------------

def _has_sticky_block(conn: sqlite3.Connection, task_id: str) -> bool:
    """Return True when ``task_id`` is sticky-blocked by an explicit
    worker/operator ``kanban_block`` call (#28712).

    A ``blocked`` status can come from two very different sources:

    * **Worker- or operator-initiated** — a worker called
      ``kanban_block(reason="review-required: ...")`` (or somebody ran
      ``hermes kanban block <id>``).  This is a deliberate handoff that
      should stay blocked until an operator unblocks it.  The block tool
      emits a ``"blocked"`` event row in ``task_events``.

    * **Circuit-breaker** — ``_record_task_failure`` tripped after
      repeated crashes / spawn failures / timeouts.  This emits
      ``"gave_up"``, *not* ``"blocked"``, and is meant to recover
      automatically once the underlying conditions change (e.g. parents
      finish, transient infra error clears).

    The cheapest signal that distinguishes the two is the most recent
    ``"blocked"`` / ``"unblocked"`` event for the task.  If the most
    recent one is ``"blocked"`` (or there is a ``"blocked"`` event and
    no ``"unblocked"`` event has fired since), the task is sticky and
    ``recompute_ready`` must *not* auto-promote it.

    Returns ``False`` when there is no such event at all (e.g. the task
    was set to ``status='blocked'`` by the circuit breaker or by direct
    DB manipulation) — preserves the pre-#28712 auto-recover semantics
    for that path.
    """
    row = conn.execute(
        "SELECT kind FROM task_events "
        "WHERE task_id = ? AND kind IN ('blocked', 'unblocked') "
        "ORDER BY id DESC LIMIT 1",
        (task_id,),
    ).fetchone()
    return bool(row) and row["kind"] == "blocked"


NATIVE_ORDER_WORKSPACE_ROOT = '/Users/lulu/.hermes-owner-mac-development-v1/_work/native-orders'
_NATIVE_ORDER_WORKSPACE_REL = '.hermes-owner-mac-development-v1/_work/native-orders'
_PREP_FAILURE_MARKERS = (
    'PREP_FAILED',
    'BASE_SHA_PENDING',
    'WORKSPACE_PREP_FAILED',
    'WORKSPACE_HEAD_MISMATCH',
    'ORDER_BASE_UNREADABLE',
)


def _native_prep_failure(body):
    if not any(marker in body for marker in _PREP_FAILURE_MARKERS):
        return None
    ref = _task_body_field(body, 'outcome_ref')
    lines = []
    for line in body.split('\n'):
        if ref and line.startswith('OUTCOME_CONTEXT: '):
            try:
                context = json.loads(line[len('OUTCOME_CONTEXT: '):])
            except (ValueError, RecursionError):
                context = None
            if isinstance(context, dict) and context.get('node_id') == ref:
                continue
        lines.append(line)
    evidence = '\n'.join(lines)
    return next((m for m in _PREP_FAILURE_MARKERS if m in evidence), None)


def _task_body_field(body, key):
    text = str(body or '')
    needle_eq = key + '='
    needle_colon = key + ':'
    for line in text.splitlines():
        if line.startswith(needle_eq):
            return line[len(needle_eq):].strip()
        if line.startswith(needle_colon):
            return line[len(needle_colon):].strip()
    return ''


def _task_field(task, name):
    """Read a field from either a dict or a sqlite3.Row, fail-closed."""
    if task is None:
        return ''
    if isinstance(task, dict):
        return task.get(name)
    try:
        return task[name]
    except (KeyError, IndexError, TypeError):
        return ''


def _is_native_direct_order_task(task):
    """Native direct-order engineering tasks bound to the managed order workspace root.

    Scope is intentionally narrow: only direct/native order tasks under the
    native-orders root are guarded. Non-engineering / non-git / unrelated tasks
    must not be blocked by this check.
    """
    # Callers pass either dicts or sqlite3.Row (recompute_ready); both must
    # work identically so the fail-closed guard never breaks the dispatcher.
    title = str(_task_field(task, 'title') or '')
    body = str(_task_field(task, 'body') or '')
    workspace = _task_body_field(body, 'workspace')
    is_native = title.startswith('Native order ') and bool(
        _task_body_field(body, 'order_id')
        or _task_body_field(body, 'task_key')
        or _task_body_field(body, 'write_key')
    )
    if not (is_native and workspace):
        return False
    if workspace == _NATIVE_ORDER_WORKSPACE_REL or workspace.startswith(_NATIVE_ORDER_WORKSPACE_REL + '/'):
        return True
    try:
        return os.path.realpath(workspace).startswith(os.path.realpath(NATIVE_ORDER_WORKSPACE_ROOT) + os.sep) or \
            os.path.realpath(workspace) == os.path.realpath(NATIVE_ORDER_WORKSPACE_ROOT)
    except Exception:
        return False


def _is_orphan_git_pointer(workspace):
    """True when workspace/.git is a file whose gitdir pointer dangles.

    A healthy linked worktree's .git is a FILE named .git containing
    'gitdir: <path relative to workspace or absolute>'. When main resets or the worktree registration
    is pruned, that registration dir disappears and every git command fails
    ('not a git repository'). A real repo's .git is a directory - not this.
    """
    git_dir = os.path.join(workspace, '.git')
    if not os.path.exists(git_dir):
        return False
    if os.path.islink(git_dir) or os.path.isdir(git_dir):
        return False
    try:
        with open(git_dir, encoding='utf-8') as fh:
            content = fh.read().strip()
    except OSError:
        return False
    if not content.startswith('gitdir:'):
        return False
    registered = content[len('gitdir:'):].strip()
    if not registered or any(c in registered for c in '\n\r\0'):
        return False
    try:
        os.lstat(os.path.join(workspace, registered))
    except FileNotFoundError:
        return True
    except OSError:
        return False
    return False


def _native_order_workspace_ready(task):
    body = str(_task_field(task, 'body') or '')
    workspace = _task_body_field(body, 'workspace')
    if not workspace:
        return False, 'WORKSPACE_MISSING'
    # Explicit prep failure markers recorded by direct intake mean the task is
    # durably waiting for authorized prep/recovery. Never auto-promote.
    marker = _native_prep_failure(body)
    if marker:
        return False, marker
    git_dir = os.path.join(workspace, '.git')
    if not os.path.exists(git_dir):
        return False, 'WORKTREE_MISSING'
    # Orphan worktree: .git exists but is a stale "gitdir: ..." pointer whose
    # registration dir no longer exists (e.g. main reset / worktree prune).
    # git status/diff fail there, so it must still be treated as not ready -
    # until the original main entry (native direct intake ensureWorktree)
    # rebuilds the binding from the trusted base.
    if _is_orphan_git_pointer(workspace):
        return False, 'WORKTREE_ORPHANED'
    base_sha = _task_body_field(body, 'base_sha')
    if base_sha:
        if not re.fullmatch(r'[a-f0-9]{40}', base_sha):
            return False, 'ORDER_BASE'
        try:
            head = subprocess.check_output(
                ['git', 'rev-parse', 'HEAD'],
                cwd=workspace,
                text=True,
                stderr=subprocess.DEVNULL,
                timeout=15,
            ).strip()
        except Exception:
            return False, 'WORKSPACE_UNREADABLE'
        if head != base_sha:
            # Forward commits require the native publication proof. A task
            # name in a commit message alone cannot authorize another run.
            return False, 'WORKSPACE_HEAD_MISMATCH'
    return True, ''


def _native_order_workspace_recoverable(task):
    """A recorded prep failure whose only defect is an orphaned .git pointer.

    The original main entry can rebuild the binding from the trusted base and
    adopt byte-preserved candidates recorded in the candidate manifest. Other
    prep states (unknown base, unauthorized run effects, live workers) are
    NOT recoverable by mere worktree repair and must stay blocked.
    """
    body = str(_task_field(task, 'body') or '')
    if not _is_native_direct_order_task(task):
        return False
    if not _native_prep_failure(body):
        return False
    workspace = _task_body_field(body, 'workspace')
    if not workspace or not os.path.isdir(workspace):
        return False
    if not _is_orphan_git_pointer(workspace):
        return False
    # Recovery rebuilds the binding from the recorded base: an unknown/invalid
    # base is a different prep defect (ORDER_BASE) and must not be mistaken for
    # a recoverable orphan.
    base_sha = _task_body_field(body, 'base_sha')
    if base_sha and not re.fullmatch(r'[a-f0-9]{40}', base_sha):
        return False
    return True


def _native_order_promotion_block_reason(task):
    """Return a non-empty reason when a native direct order must NOT auto-promote/claim.

    Fail-closed for native direct orders under the managed workspace root:
    missing/invalid workspace, missing .git, orphaned .git pointer, HEAD
    mismatch, or recorded prep failure => keep blocked and do not
    claim/spawn. Legitimate prepared orders (workspace bound to recorded
    base_sha) return '' and continue normally.
    """
    if not _is_native_direct_order_task(task):
        return ''
    ready, reason = _native_order_workspace_ready(task)
    if ready:
        return ''
    return reason or 'WORKSPACE_NOT_READY'


def _native_verified_unpublished_run(conn, task_id, body):
    """Recover only a latest native Run stopped by its own publication gate."""
    chain = conn.execute(
        "SELECT id,kind,run_id,payload FROM task_events WHERE task_id=? AND kind NOT IN "
        "('claim_preflight_deferred','unblock_deferred','reassigned','heartbeat','commented','spawned','investigation_requested','publish_deferred','publish_requalified') "
        "ORDER BY id DESC LIMIT 5",
        (task_id,),
    ).fetchall()
    if [event['kind'] for event in chain] != [
        'unblocked', 'exception_classified', 'blocked', 'completion_blocked_acceptance', 'claimed',
    ]:
        return None
    _, classified, blocked, gate, claim = chain
    run = claim['run_id']
    if not run or blocked['run_id'] != run or gate['run_id'] != run or classified['run_id'] not in (None, run):
        return None
    verdict = _contract_event_payload(classified) or {}
    receipt = _contract_event_payload(gate) or {}
    if (verdict.get('effectKnown') is not True or verdict.get('needsReconciliation') is not False
            or receipt.get('code') != 'not_published'
            or receipt.get('body_sha256') != hashlib.sha256(body.encode()).hexdigest()):
        return None
    reason = (_contract_event_payload(blocked) or {}).get('reason', '')
    if not isinstance(reason, str):
        return None
    known_publish_block = (verdict.get('exceptionGroup') == 'DEFECT_PUBLISH_WORKTREE'
                           and verdict.get('causeKnown') is True)
    publish_fetch_timeout = (
        verdict.get('exceptionGroup') == 'UNKNOWN_CAUSE'
        and verdict.get('causeKnown') is False
        and 'MAIN publish not completed' in reason
        and re.search(r'git fetch origin main[^.]*curl 28 connect github\.com:443', reason)
    )
    if not (known_publish_block or publish_fetch_timeout):
        return None
    if not conn.execute(
        "SELECT 1 FROM task_runs WHERE task_id=? AND id=? AND outcome='blocked' "
        "AND ended_at IS NOT NULL AND id=(SELECT MAX(id) FROM task_runs WHERE task_id=?)",
        (task_id, run, task_id),
    ).fetchone():
        return None
    retry_publication = publish_fetch_timeout or 'publish=MAIN not satisfied/verified' in reason
    return blocked, run, retry_publication


def _native_verified_publish_conflict(conn, task_id, base):
    """Tie a resolved publication conflict to the previously claimed artifact."""
    chain = conn.execute(
        "SELECT id,kind,run_id,payload FROM task_events WHERE task_id=? AND kind NOT IN "
        "('claim_preflight_deferred','unblock_deferred','reassigned','heartbeat','commented','spawned','investigation_requested','publish_deferred','publish_requalified') "
        "ORDER BY id DESC LIMIT 4",
        (task_id,),
    ).fetchall()
    if [event['kind'] for event in chain] != ['unblocked', 'exception_classified', 'blocked', 'claimed']:
        return None
    _, classified, failure, claim = chain
    run = claim['run_id']
    if not run or failure['run_id'] != run or classified['run_id'] not in (None, run):
        return None
    prior = (_contract_event_payload(claim) or {}).get('publish_resume') or {}
    source = prior.get('head', '')
    verdict = _contract_event_payload(classified) or {}
    reason = (_contract_event_payload(failure) or {}).get('reason', '')
    if (not re.fullmatch(r'[a-f0-9]{40}', source) or prior.get('base') != base
            or verdict.get('exceptionGroup') != 'DEFECT_PUBLISH_WORKTREE'
            or verdict.get('causeKnown') is not True or verdict.get('effectKnown') is not True
            or verdict.get('needsReconciliation') is not False
            or not isinstance(reason, str) or not reason.startswith('PUBLISH_BLOCKED (PUBLISH_REBASE_CONFLICT):')
            or not re.search(r'(?<![0-9a-f])' + source[:8] + r'(?![0-9a-f])', reason)):
        return None
    if not conn.execute(
        "SELECT 1 FROM task_runs WHERE task_id=? AND id=? AND outcome='blocked' "
        "AND ended_at IS NOT NULL AND id=(SELECT MAX(id) FROM task_runs WHERE task_id=?)",
        (task_id, run, task_id),
    ).fetchone():
        return None
    return failure, run, source


def _publication_reader(root):
    def git(*args):
        return subprocess.check_output(
            ['git', '--no-lazy-fetch', '--no-optional-locks', '--no-replace-objects', '--literal-pathspecs',
             '-C', str(root), *args], stderr=subprocess.DEVNULL, timeout=3,
            env={k: v for k, v in os.environ.items() if not k.startswith('GIT_')},
        ).decode('utf-8').rstrip('\n')

    return git


class _ArtifactDiverged(ValueError):
    pass


def _independent_text_changes(git, base, head, main, path):
    # Both sets of line ranges are expressed in HEAD coordinates. Only
    # non-overlapping edits to an existing regular file may coexist.
    entries = [git('ls-tree', rev, '--', path) for rev in (base, head, main)]
    if not all(x.startswith('100644 blob ') for x in entries):
        return False
    def ranges(a, b, index):
        delta = git('diff', '--no-ext-diff', '--no-textconv', '--no-color',
                    '--no-renames', '-U0', a, b, '--', path)
        if len(delta) > 1000000:
            return []
        result = []
        for line in delta.split('\n'):
            if line.startswith('@@ '):
                start, _, count = line.split()[index][1:].partition(',')
                n = int(count or '1')
                if n == 0 and index == 2:
                    return []  # a deleted hunk cannot be proved by line survival
                result.append((int(start), int(start)+max(1,n)))
        return result
    before, after = ranges(base, head, 2), ranges(head, main, 1)
    return (before and after and len(before)*len(after) <= 10000 and
            all(end < other or stop < start for start,end in before for other,stop in after))


def _check_main_tree(git, head, paths, main, base):
    # Compare exact tree entries, including modes and deletions. Never run textconv.
    diff = git('diff', '--no-ext-diff', '--no-textconv', '--no-renames',
           '--ignore-submodules=none', '--name-only', '-z', head, main, '--', *sorted(paths))
    if diff and not all(_independent_text_changes(git, base, head, main, p)
                        for p in diff.rstrip(chr(0)).split(chr(0))):
        raise _ArtifactDiverged(head, main)
    if git('rev-parse', 'refs/remotes/origin/main') != main or git('rev-parse', 'HEAD') != head:
        raise ValueError('publication refs changed')


def _publication_handoff(conn, task_id, run_id):
    row = conn.execute(
        "SELECT payload FROM task_events WHERE task_id=? AND run_id=? AND kind='claimed' "
        "ORDER BY id DESC LIMIT 1", (task_id, run_id)).fetchone()
    return ((_contract_event_payload(row) or {}).get('publish_resume') or {}) if row else {}


def _check_receipt_handoff(conn, task, acceptance):
    handoff = _publication_handoff(conn, task['id'], task['current_run_id'])
    if handoff.get('main_delivery_verified') is not True:
        return
    pub = (acceptance or {}).get('publish')
    if isinstance(pub, str):
        pub = (acceptance or {}).get('publish_evidence')
    if not isinstance(pub, dict):
        pub = {}
    try:
        git = _publication_reader(task['workspace_path'])
        if (pub.get('status') != 'published' or pub.get('publish') != 'MAIN'
                or pub.get('sha') != handoff.get('published_head', handoff['head'])
                or git('rev-parse', '--verify', 'HEAD') != handoff['head']
                or git('status', '--porcelain', '--untracked-files=all',
                       '--ignore-submodules=none') not in ('', '?? .opencode/opencode.json')):
            raise ValueError('handoff changed')
    except (ValueError, KeyError, OSError, subprocess.SubprocessError) as exc:
        raise DeliveryEvidenceError('receipt_handoff_changed', ['git', 'status'],
            'The original delivery changed. Block for reconciliation without writes.') from exc


def _verify_native_main_receipt(task, acceptance):
    pub = (acceptance or {}).get('publish')
    if isinstance(pub, str):
        pub = (acceptance or {}).get('publish_evidence')
    if not isinstance(pub, dict):
        pub = {}
    if (pub.get('publish') != 'MAIN' or pub.get('status') != 'published'
            or not _is_native_direct_order_task(task)):
        return
    body = task['body']
    head = pub.get('sha')
    # The native equivalent/retest verifiers already validate both trees.
    if (acceptance.get('original_workspace_commit') and acceptance.get('tested_main_commit') == head
            and acceptance.get('tested_native_task') == _task_field(task, 'id')
            and acceptance.get('evidence_reused') is False):
        return
    base = _task_body_field(body, 'base_sha')
    try:
        if not all(re.fullmatch('[0-9a-f]{40}', x or '') for x in (head, base)):
            raise ValueError('missing immutable revision')
        git = _publication_reader(task['workspace_path'])
        main = git('rev-parse', '--verify', 'refs/remotes/origin/main')
        if git('rev-list', '--max-count=1', head, '--not', main):
            raise ValueError('commit not on main')
        paths = set(_native_allowed_paths(body))
        if not paths:
            raise ValueError('missing delivery scope')
        changed = set(git('diff', '--no-ext-diff', '--no-renames', '--name-only',
                          '-z', base, head, '--', *sorted(paths)).split(chr(0))) - {''}
        if not changed:
            if head == base:
                # Already-satisfied delivery: base itself is the published artifact on main.
                pub['verified_main_tree_at'] = main
                return
            raise ValueError('no changed artifact in delivery scope')
        _check_main_tree(git, head, changed, main, base)
        pub['verified_main_tree_at'] = main
    except (ValueError, OSError, subprocess.SubprocessError) as exc:
        raise DeliveryEvidenceError('main_artifact_unverified', ['git', 'diff'],
            'MAIN tree proof failed. Preserve original work and reconcile before retry: '
            + type(exc).__name__) from exc


# ---------------------------------------------------------------------------
# Native publish stage
#
# A native direct order that finished code+tests but stopped at its own
# MAIN publication gate (`not_published`) has no terminal path when the live
# dispatcher does not call the authorized publisher: the worker may not push
# by hand, and the retired node dispatcher used to be the only caller of
# scripts/arova-b05-publish-v0.mjs. This stage reuses that exact authorized
# publisher once per blocked order and requalifies the card through an
# append-only `publish_requalified` event bound to the tested workspace head
# and the published main commit. It never marks work done: the completion
# gate still re-runs the declared tests on the published main commit.
# ---------------------------------------------------------------------------
_NATIVE_PUBLISH_STAGE_ENV = 'HERMES_NATIVE_PUBLISH_STAGE'
_NATIVE_PUBLISH_STAGE_EVENT = 'publish_requalified'
# After the authorized publisher refuses a verified artifact, the stage backs
# off for the same (task, head) instead of retrying the publisher every tick.
# Refusals are fail-closed and only re-evaluated after the cooldown or a
# gateway restart, so a later repair can still requalify the order.
_NATIVE_PUBLISH_REFUSAL_COOLDOWN = 900
_NATIVE_PUBLISH_REFUSALS: dict = {}
_NATIVE_PUBLISH_STAGE_NOISE = (
    'heartbeat', 'commented', 'spawned', 'reassigned', 'investigation_requested',
    'claim_preflight_deferred', 'unblock_deferred', 'publish_deferred',
    'publish_requalified', 'respawn_guarded',
)
_NATIVE_PUBLISH_GATE_REASON = re.compile(
    r"not_published|not contained in origin/main|publish\s*=\s*MAIN"
    r"|MAIN publish\b|authorized (?:dispatcher[/ ]formal )?publisher"
    r"|publish to main|publisher\b.*\bpublish|PUBLISH_[A-Z0-9_]+",
    re.I,
)
_NATIVE_PUBLISH_PROTECTED_REASON = re.compile(
    r"\b(?:OWNER_HOLD|SAFETY_HOLD|NO_RESUME|UNKNOWN_EFFECT|RETRIES_EXHAUSTED"
    r"|ROUND_CREDIT_CAP_EXHAUSTED|DISPATCHER_RETRY_CAP_EXHAUSTED)\b",
    re.I,
)
_B05_PUBLISH_RUNNER = r"""
const chunks = [];
for await (const chunk of process.stdin) chunks.push(chunk);
const payload = JSON.parse(Buffer.concat(chunks).toString('utf8') || '{}');
try {
  const mod = await import('file://' + payload.repo + '/scripts/arova-b05-publish-v0.mjs');
  const delivery = mod.publishB05Artifact({
    taskId: payload.taskId,
    taskKey: payload.taskKey,
    orderId: payload.orderId,
    workspace: payload.workspace,
    allowedPaths: payload.allowedPaths,
    changedPaths: payload.changedPaths,
  });
  process.stdout.write(JSON.stringify({ ok: true, delivery }));
} catch (error) {
  const detail = String((error && error.message) || error).slice(0, 400);
  process.stdout.write(JSON.stringify({ ok: false, error: String((error && error.code) || 'PUBLISH_FAILED'), detail }));
  process.exitCode = 1;
}
"""


def _native_publish_clean_env():
    env = {k: v for k, v in os.environ.items() if not k.startswith('GIT_')}
    env['GIT_TERMINAL_PROMPT'] = '0'
    return env


def _native_publish_git(root, *args, timeout: int = 60):
    return subprocess.run(
        ['/usr/bin/git', '--no-optional-locks', '-C', str(root), *args],
        capture_output=True, text=True, timeout=timeout,
        env=_native_publish_clean_env(),
    )


def _native_publish_stage_repo_root(root):
    """The repository that owns the authorized publisher for this order workspace."""
    try:
        proc = _native_publish_git(root, 'rev-parse', '--path-format=absolute', '--git-common-dir')
    except (OSError, subprocess.SubprocessError):
        return None
    if proc.returncode != 0:
        return None
    common = (proc.stdout or '').strip()
    if not common:
        return None
    repo = Path(common).parent
    if not (repo / 'scripts' / 'arova-b05-publish-v0.mjs').is_file():
        return None
    return repo


def _native_publish_node_binary():
    for cand in (
        os.environ.get('AROVA_B05_PUBLISH_NODE'),
        shutil.which('node'),
        '/opt/homebrew/opt/node/bin/node',
        '/opt/homebrew/bin/node',
        '/usr/local/bin/node',
    ):
        if cand and os.path.isfile(cand) and os.access(cand, os.X_OK):
            return cand
    return None


def _native_publish_commit_trailed(root, head, task_id, order, base):
    """True only for a single canonical task commit on the recorded base."""
    try:
        parent = _native_publish_git(root, 'show', '-s', '--format=%P', head)
        msg = _native_publish_git(root, 'show', '-s', '--format=%B', head)
    except (OSError, subprocess.SubprocessError):
        return False
    if parent.returncode or msg.returncode or parent.stdout.strip() != base:
        return False
    lines = msg.stdout.splitlines()
    return (lines.count('B05-Task: ' + task_id) == 1
            and lines.count('Native order: ' + task_id) == 1
            and lines.count('Order id: ' + order) == 1)


def _native_publish_normalize_head(root, *, base, order, task_id, task_key, head):
    """Rewrite a clean tested artifact as one canonical task commit on base.

    The authorized publisher replays a single commit diff onto current main,
    and the completion gate proves equivalent delivery from a single task
    commit whose parent is the contract base. Multi-commit or legacy-message
    test branches cannot satisfy either. This creates an identical-tree
    commit with the canonical trailers, preserves the old head under
    refs/b05/preserve/<task>-pre-normalize, and moves only the order branch.
    """
    tree = _native_publish_git(root, 'rev-parse', '--verify', head + '^{tree}')
    subject = _native_publish_git(root, 'show', '-s', '--format=%s', head)
    if tree.returncode or subject.returncode:
        return None
    tree_sha = (tree.stdout or '').strip()
    if not re.fullmatch(r'[a-f0-9]{40}', tree_sha):
        return None
    first = (subject.stdout or '').strip().splitlines()
    title = first[0][:200] if first else ''
    if not title:
        title = 'feat(b0.5): %s [B05 %s]' % (task_key or task_id, task_id)
    message = '\n'.join([
        title, '',
        'Native order: ' + task_id,
        'Order id: ' + order,
        'B05-Task: ' + task_id, '',
        'Verified in the task-scoped workspace by the B0.5 dispatcher, then published',
        'to main by the same native consumer. Artifact bytes are the tested bytes.',
    ]) + '\n'
    try:
        _native_publish_git(root, 'update-ref', 'refs/b05/preserve/' + task_id + '-pre-normalize', head)
    except (OSError, subprocess.SubprocessError):
        return None
    env = _native_publish_clean_env()
    env.update({
        'GIT_AUTHOR_NAME': 'AROVA B0.5 Bot',
        'GIT_AUTHOR_EMAIL': 'b05-bot@users.noreply.github.com',
        'GIT_COMMITTER_NAME': 'AROVA B0.5 Bot',
        'GIT_COMMITTER_EMAIL': 'b05-bot@users.noreply.github.com',
    })
    try:
        created = subprocess.run(
            ['/usr/bin/git', '--no-optional-locks', '-C', str(root), 'commit-tree',
             tree_sha, '-p', base, '-F', '-'],
            input=message, capture_output=True, text=True, timeout=60, env=env,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    new_head = (created.stdout or '').strip()
    if created.returncode != 0 or not re.fullmatch(r'[a-f0-9]{40}', new_head):
        return None
    branch = 'refs/heads/direct-order-' + order
    try:
        moved = _native_publish_git(root, 'update-ref', branch, new_head, head)
    except (OSError, subprocess.SubprocessError):
        return None
    if moved.returncode != 0:
        return None
    return new_head


def _native_publish_stage_candidate(conn, row):
    """One blocked native order stopped at its own MAIN publication gate.

    Every binding is fail-closed: the blocked run, the publish-gate reason,
    absence of holds/protection markers, no active claim or open run, retry
    budget intact, and a clean tested artifact whose changes stay inside the
    contract's allowed_paths.
    """
    task_id = _task_field(row, 'id')
    if not task_id or _dispatch_excluded(task_id):
        return None
    body = str(_task_field(row, 'body') or '')
    order = _task_body_field(body, 'order_id')
    base = _task_body_field(body, 'base_sha')
    if (_task_body_field(body, 'publish') != 'MAIN'
            or _task_body_field(body, 'data_scope') != 'ORDINARY_NON_SENSITIVE'
            or not re.fullmatch(r'b0-direct-[a-f0-9]{32}', order or '')
            or not re.fullmatch(r'[a-f0-9]{40}', base or '')):
        return None
    if not _is_native_direct_order_task(row):
        return None
    root = Path(NATIVE_ORDER_WORKSPACE_ROOT) / order
    if (str(root) != str(_task_field(row, 'workspace_path') or '')
            or str(root) != _task_body_field(body, 'workspace')
            or not root.is_dir()
            or (root / '.git').is_symlink() or not (root / '.git').is_file()):
        return None
    holds = Path(os.environ.get('AROVA_HOLD_RECEIPT_ROOT') or
                 kanban_home() / 'arova-native-direct-intake/hold-receipts')
    if not holds.is_dir() or (holds / (task_id + '.json')).exists():
        return None
    if any(_task_field(row, key) not in (None, '', 0)
           for key in ('claim_lock', 'claim_expires', 'current_run_id', 'worker_pid')):
        return None
    limit = _task_field(row, 'max_retries') or DEFAULT_FAILURE_LIMIT
    try:
        if int(_task_field(row, 'consecutive_failures') or 0) >= int(limit):
            return None
    except (TypeError, ValueError):
        return None
    status = _task_field(row, 'status')
    if status not in ('blocked', 'ready'):
        return None
    lfe = _task_field(row, 'last_failure_error')
    crash_error = status == 'ready' and bool(re.fullmatch(r'pid \d+ not alive', lfe or ''))
    if lfe and not crash_error and lfe != 'provider quota/entitlement wall; requeued without counting a failure':
        return None
    if conn.execute(
        "SELECT 1 FROM task_runs WHERE task_id=? AND ended_at IS NULL LIMIT 1", (task_id,)
    ).fetchone():
        return None
    latest_run = conn.execute(
        "SELECT id, outcome, ended_at FROM task_runs WHERE task_id=? ORDER BY id DESC LIMIT 1",
        (task_id,),
    ).fetchone()
    if latest_run is None or latest_run['ended_at'] is None:
        return None
    if status == 'blocked':
        if latest_run['outcome'] != 'blocked':
            return None
        blocked = conn.execute(
            "SELECT id, run_id, payload FROM task_events WHERE task_id=? AND kind='blocked' "
            "ORDER BY id DESC LIMIT 1", (task_id,),
        ).fetchone()
        if blocked is None or blocked['run_id'] not in (None, latest_run['id']):
            return None
        reason = (_contract_event_payload(blocked) or {}).get('reason')
        if not isinstance(reason, str) or not _NATIVE_PUBLISH_GATE_REASON.search(reason):
            return None
        if _NATIVE_PUBLISH_PROTECTED_REASON.search(reason):
            return None
        failure_event = blocked['id']
        last_allowed = ('blocked', 'exception_classified', 'completion_blocked_acceptance')
    else:
        # A worker that committed, was refused by its own publication gate
        # (not_published) and then crashed leaves the same verified artifact
        # without a ``blocked`` event. The refusal receipt must bind the
        # exact contract bytes and the crashed run must be the terminal run.
        if latest_run['outcome'] != 'crashed' or not crash_error:
            return None
        receipt = conn.execute(
            "SELECT id, run_id, payload FROM task_events WHERE task_id=? "
            "AND kind='completion_blocked_acceptance' ORDER BY id DESC LIMIT 1", (task_id,),
        ).fetchone()
        receipt_payload = _contract_event_payload(receipt) if receipt is not None else None
        if (receipt is None or receipt['run_id'] != latest_run['id']
                or not isinstance(receipt_payload, dict)
                or receipt_payload.get('code') != 'not_published'
                or receipt_payload.get('body_sha256')
                != hashlib.sha256(body.encode()).hexdigest()):
            return None
        failure_event = receipt['id']
        last_allowed = ('crashed',)
    noise = ','.join("'%s'" % kind for kind in _NATIVE_PUBLISH_STAGE_NOISE if kind != _NATIVE_PUBLISH_STAGE_EVENT)
    noise += ",'%s'" % _NATIVE_PUBLISH_STAGE_EVENT
    last = conn.execute(
        "SELECT kind, run_id FROM task_events WHERE task_id=? AND kind NOT IN (" + noise + ") "
        "ORDER BY id DESC LIMIT 1", (task_id,),
    ).fetchone()
    if last is None or last['kind'] not in last_allowed:
        return None
    if status == 'ready' and last['run_id'] != latest_run['id']:
        return None
    allowed = set(_native_allowed_paths(body))
    if not allowed:
        return None
    try:
        git = _publication_reader(root)
        if git('symbolic-ref', 'HEAD') != 'refs/heads/direct-order-' + order:
            return None
        if git('status', '--porcelain', '--untracked-files=all', '--ignore-submodules=none'):
            return None
        head = git('rev-parse', '--verify', 'HEAD')
        if not re.fullmatch(r'[a-f0-9]{40}', head or '') or head == base:
            return None
        if _native_publish_git(root, 'merge-base', '--is-ancestor', base, head).returncode != 0:
            return None
        diff = _native_publish_git(
            root, 'diff', '--no-ext-diff', '--no-renames', '--name-only', '-z', base, head)
        if diff.returncode != 0:
            return None
        changed = sorted(part for part in (diff.stdout or '').split('\0') if part)
    except (OSError, subprocess.SubprocessError, ValueError):
        return None
    if not changed or not set(changed) <= allowed:
        return None
    return {'task_id': task_id, 'status': status, 'prior_outcome': latest_run['outcome'],
            'body': body, 'order': order, 'base': base, 'root': root,
            'run_id': latest_run['id'], 'blocked_event': failure_event,
            'head': head, 'changed': changed}


def _native_publish_stage_publish(conn, state):
    """Publish one verified artifact through the authorized publisher, then
    requalify the order. Returns the task id only after every binding holds."""
    root, base, order, task_id = state['root'], state['base'], state['order'], state['task_id']
    body = state['body']
    head = state['head']
    if not _native_publish_commit_trailed(root, head, task_id, order, base):
        head = _native_publish_normalize_head(
            root, base=base, order=order, task_id=task_id,
            task_key=_task_body_field(body, 'task_key') or task_id, head=head)
        if not head or not _native_publish_commit_trailed(root, head, task_id, order, base):
            return None
        state = dict(state, head=head)
    repo = _native_publish_stage_repo_root(root)
    node = _native_publish_node_binary()
    if repo is None or node is None:
        return None
    payload = {
        'repo': str(repo),
        'taskId': task_id,
        'taskKey': _task_body_field(body, 'task_key') or task_id,
        'orderId': order,
        'workspace': str(root),
        'allowedPaths': _native_allowed_paths(body),
        'changedPaths': state['changed'],
    }
    try:
        proc = subprocess.run(
            [node, '--input-type=module', '-e', _B05_PUBLISH_RUNNER],
            input=json.dumps(payload), capture_output=True, text=True,
            cwd=str(repo), timeout=240, env=_native_publish_clean_env(),
        )
    except (OSError, subprocess.SubprocessError):
        return None
    output = proc.stdout.strip().splitlines()
    try:
        verdict = json.loads(output[-1]) if output else {}
    except ValueError:
        verdict = {}
    if proc.returncode != 0 or verdict.get('ok') is not True:
        code = str(verdict.get('error') or 'PUBLISH_FAILED')[:80]
        _NATIVE_PUBLISH_REFUSALS[(task_id, state['head'])] = (code, time.time())
        _log.warning(
            'native publish stage: %s publisher refused (%s)', task_id, code,
        )
        return None
    delivery = verdict.get('delivery') or {}
    published = str(delivery.get('commit') or '')
    if not re.fullmatch(r'[a-f0-9]{40}', published):
        return None
    try:
        from hermes_cli import kanban_delivery as _delivery
        git = _publication_reader(root)
        main = git('rev-parse', '--verify', 'refs/remotes/origin/main')
        git('merge-base', '--is-ancestor', published, main)
        proof = _delivery._same_order_publication(root, body, task_id, order)
    except Exception:
        proof = None
    if not proof or proof[0] != state['head'] or proof[1] != published:
        return None
    with write_txn(conn):
        clear_error = ', last_failure_error = NULL' if state['prior_outcome'] == 'crashed' else ''
        upd = conn.execute(
            "UPDATE tasks SET status = 'ready', claim_lock = NULL, claim_expires = NULL, "
            "worker_pid = NULL" + clear_error + " WHERE id = ? AND status = ?",
            (task_id, state['status']))
        if upd.rowcount != 1:
            return None
        _append_event(conn, task_id, _NATIVE_PUBLISH_STAGE_EVENT, {
            'actor': 'native-gateway-tick',
            'order': order,
            'base': base,
            'head': state['head'],
            'published_head': published,
            'prior_run': state['run_id'],
            'prior_outcome': state['prior_outcome'],
            'blocked_event': state['blocked_event'],
            'publisher': 'scripts/arova-b05-publish-v0.mjs',
            'at': int(time.time()),
        })
    return task_id


def _native_publish_requalified_stage(conn, *, limit: int = 1) -> list[str]:
    """Run the native publish stage for at most ``limit`` blocked native orders."""
    if os.environ.get(_NATIVE_PUBLISH_STAGE_ENV, '').strip().lower() in (
            '0', 'off', 'false', 'no', 'disabled'):
        return []
    try:
        limit = max(1, int(limit))
    except (TypeError, ValueError):
        limit = 1
    rows = conn.execute(
        "SELECT id, title, status, body, workspace_kind, workspace_path, assignee, "
        "consecutive_failures, max_retries, last_failure_error, claim_lock, claim_expires, "
        "current_run_id, worker_pid FROM tasks WHERE status IN ('blocked', 'ready') "
        "ORDER BY priority DESC, created_at ASC"
    ).fetchall()
    requalified: list[str] = []
    for row in rows:
        if len(requalified) >= limit:
            break
        try:
            state = _native_publish_stage_candidate(conn, row)
            if state is None:
                continue
            refused = _NATIVE_PUBLISH_REFUSALS.get((state['task_id'], state['head']))
            if refused and time.time() - refused[1] < _NATIVE_PUBLISH_REFUSAL_COOLDOWN:
                continue
            task_id = _native_publish_stage_publish(conn, state)
        except Exception:
            _log.exception('native publish stage: %s failed', _task_field(row, 'id'))
            continue
        if task_id:
            requalified.append(task_id)
    return requalified


def _native_receipt_only_complete(task_id: str) -> None:
    """Complete one receipt-only claimed order through the real gate.

    Runs in a detached deterministic subprocess spawned for the claim; it
    never invents evidence. The publication proof was consumed by
    :func:`claim_task`. On a gate refusal the order is blocked with the
    exact refusal code, mirroring what the receipt-only worker would do.
    """
    with connect_closing() as conn:
        row = conn.execute(
            "SELECT status, current_run_id FROM tasks WHERE id = ?", (task_id,),
        ).fetchone()
        if row is None or row['status'] != 'running' or row['current_run_id'] is None:
            return
        run_id = row['current_run_id']
        event = conn.execute(
            "SELECT payload FROM task_events WHERE task_id = ? AND kind = ? "
            "ORDER BY id DESC LIMIT 1", (task_id, _NATIVE_PUBLISH_STAGE_EVENT),
        ).fetchone()
        payload = _contract_event_payload(event) or {}
        published = str(payload.get('published_head') or '')
        head = str(payload.get('head') or '')
        summary = (
            'Native publish stage receipt: the authorized publisher published '
            f'{task_id} to main at {published}; the completion gate re-ran the '
            'declared verification on that published main commit.'
        )
        try:
            ok = complete_task(
                conn, task_id, result=summary, summary=summary,
                metadata={
                    'native_publish_stage': True,
                    'published_head': published,
                    'tested_workspace_commit': head,
                    'receipt_verification_only': True,
                },
                expected_run_id=run_id,
            )
        except Exception as exc:
            code = getattr(exc, 'code', None) or type(exc).__name__
            _log.warning('receipt completion %s refused (%s)', task_id, code)
            block_task(
                conn, task_id, expected_run_id=run_id,
                reason=f'native receipt completion refused: {code}',
            )
            return
        if not ok:
            block_task(
                conn, task_id, expected_run_id=run_id,
                reason='native receipt completion refused: complete_task returned false',
            )


def _native_publish_requalified_proof(conn, task_id, task):
    """Claim proof for an order the native publish stage requalified.

    Bound to the append-only ``publish_requalified`` event, the exact tested
    workspace commit and the task-bound publication already on main. The
    completion gate re-runs the declared tests on that published commit.
    """
    body = str(_task_field(task, 'body') or '')
    order = _task_body_field(body, 'order_id')
    base = _task_body_field(body, 'base_sha')
    if (not re.fullmatch(r'b0-direct-[a-f0-9]{32}', order or '')
            or not re.fullmatch(r'[a-f0-9]{40}', base or '')):
        return None
    row = conn.execute(
        "SELECT payload FROM task_events WHERE task_id=? AND kind=? ORDER BY id DESC LIMIT 1",
        (task_id, _NATIVE_PUBLISH_STAGE_EVENT),
    ).fetchone()
    if row is None:
        return None
    payload = _contract_event_payload(row) or {}
    head = str(payload.get('head') or '')
    published = str(payload.get('published_head') or '')
    if (payload.get('actor') != 'native-gateway-tick' or payload.get('order') != order
            or payload.get('base') != base
            or not re.fullmatch(r'[a-f0-9]{40}', head)
            or not re.fullmatch(r'[a-f0-9]{40}', published)):
        return None
    noise = ','.join("'%s'" % kind for kind in _NATIVE_PUBLISH_STAGE_NOISE if kind != _NATIVE_PUBLISH_STAGE_EVENT)
    last = conn.execute(
        "SELECT kind FROM task_events WHERE task_id=? AND kind NOT IN (" + noise + ") "
        "ORDER BY id DESC LIMIT 1", (task_id,),
    ).fetchone()
    if last is None or last['kind'] != _NATIVE_PUBLISH_STAGE_EVENT:
        return None
    run = conn.execute(
        "SELECT id, outcome, ended_at FROM task_runs WHERE task_id=? ORDER BY id DESC LIMIT 1",
        (task_id,),
    ).fetchone()
    prior_outcome = payload.get('prior_outcome') or 'blocked'
    if (run is None or run['id'] != payload.get('prior_run')
            or prior_outcome not in ('blocked', 'crashed')
            or run['outcome'] != prior_outcome or run['ended_at'] is None):
        return None
    root = Path(NATIVE_ORDER_WORKSPACE_ROOT) / order
    if (str(root) != str(_task_field(task, 'workspace_path') or '')
            or str(root) != _task_body_field(body, 'workspace')
            or root.resolve(strict=True) != root
            or (root / '.git').is_symlink() or not (root / '.git').is_file()):
        return None
    try:
        git = _publication_reader(root)
        if git('symbolic-ref', 'HEAD') != 'refs/heads/direct-order-' + order:
            return None
        if git('rev-parse', '--verify', 'HEAD') != head:
            return None
        if git('show', '-s', '--format=%P', head) != base:
            return None
        if git('status', '--porcelain', '--untracked-files=all', '--ignore-submodules=none'):
            return None
        if conn.execute(
            "SELECT 1 FROM task_events WHERE task_id=? AND kind='claimed' AND json_valid(payload) "
            "AND json_extract(payload,'$.publish_resume.head')=? LIMIT 1", (task_id, head)
        ).fetchone():
            return None
    except (OSError, subprocess.SubprocessError, ValueError, sqlite3.Error):
        return None
    try:
        from hermes_cli import kanban_delivery as _delivery
        proof = _delivery._same_order_publication(root, body, task_id, order)
    except Exception:
        proof = None
    if not proof or proof[0] != head or proof[1] != published:
        return None
    return {'head': head, 'base': base, 'prior_run': run['id'],
            'failure_event': payload.get('blocked_event'),
            'published_head': published, 'main_delivery_verified': True}


def _native_publish_continuation(conn, task_id, task):
    """Prove one interrupted MAIN publication. No promotion, reset or new order.

    Only the original isolated checkout can continue. A publish rejection is
    bound to the latest reclaimed or explicitly unblocked run; a successful claim consumes
    the proof in the same transaction. Never infer authority from Git alone.
    """
    quota = task['last_failure_error'] == 'provider quota/entitlement wall; requeued without counting a failure'
    body = task['body']
    base = _task_body_field(body, 'base_sha')
    order = _task_body_field(body, 'order_id')
    if (not re.fullmatch(r'b0-direct-[a-f0-9]{32}', order or '')
            or not re.fullmatch(r'[a-f0-9]{40}', base or '')
            or _task_body_field(body, 'publish') != 'MAIN'
            or _task_body_field(body, 'data_scope') != 'ORDINARY_NON_SENSITIVE'
            or task['status'] != 'ready' or task['workspace_kind'] != 'dir'
            or any(task[k] is not None for k in ('worker_pid', 'current_run_id', 'claim_lock', 'claim_expires'))
            or task['consecutive_failures'] >= (task['max_retries'] or DEFAULT_FAILURE_LIMIT)
            or (task['last_failure_error'] and not quota)):
        return None
    root = Path(NATIVE_ORDER_WORKSPACE_ROOT) / order
    if (str(root) != task['workspace_path'] or str(root) != _task_body_field(body, 'workspace')
            or root.resolve(strict=True) != root or (root / '.git').is_symlink()
            or not (root / '.git').is_file()):
        return None
    holds = Path(os.environ.get('AROVA_HOLD_RECEIPT_ROOT') or
                 kanban_home() / 'arova-native-direct-intake/hold-receipts')
    if not holds.is_dir() or (holds / (task_id + '.json')).exists():
        return None
    if conn.execute("SELECT 1 FROM task_runs WHERE task_id=? AND ended_at IS NULL LIMIT 1",
                    (task_id,)).fetchone():
        return None
    requalified = _native_publish_requalified_proof(conn, task_id, task)
    if requalified is not None:
        return requalified
    events = conn.execute(
        "SELECT id,kind,run_id,payload FROM task_events WHERE task_id=? AND kind NOT IN ('claim_preflight_deferred','unblock_deferred','reassigned','heartbeat') ORDER BY id DESC LIMIT 3",
        (task_id,)).fetchall()
    correction = None
    explicit = False
    verified_unpublished = _native_verified_unpublished_run(conn, task_id, body)
    resolution = _native_verified_publish_conflict(conn, task_id, base)
    # last_failure_error can outlive a later publication block. The latest
    # classified Run is authoritative, not the stale quota projection.
    if quota and events and events[0]['kind'] == 'unblocked':
        quota = False
    if quota:
        # Quota ended a Run, not an implementation. Reuse the verifier's
        # existing exact same-order publication proof; never authorize a push.
        chain = conn.execute(
            "SELECT id,kind,run_id,payload FROM task_events WHERE task_id=? AND kind NOT IN "
            "('claim_preflight_deferred','unblock_deferred','reassigned','heartbeat','commented','spawned','respawn_guarded') ORDER BY id DESC LIMIT 2",
            (task_id,)).fetchall()
        if [e['kind'] for e in chain] != ['rate_limited','claimed']:
            return None
        failure, claim = chain
        run = claim['run_id']
        if (not run or failure['run_id'] != run or not conn.execute(
                "SELECT 1 FROM task_runs WHERE task_id=? AND id=? AND outcome='rate_limited' "
                "AND ended_at IS NOT NULL AND id=(SELECT max(id) FROM task_runs WHERE task_id=?)",
                (task_id, run, task_id)).fetchone()):
            return None
    elif resolution:
        failure, run, source_head = resolution
    elif verified_unpublished:
        failure, run, retry_publication = verified_unpublished
    elif [e['kind'] for e in events] == ['reclaimed', 'completion_blocked_acceptance', 'claimed']:
        reclaim, failure, claim = events
        run = claim['run_id']
        if (not run or reclaim['run_id'] != run or failure['run_id'] not in (None, run)
                or json.loads(failure['payload']).get('code') != 'not_published'
                or not conn.execute("SELECT 1 FROM task_runs WHERE id=? AND task_id=? AND outcome='reclaimed' AND ended_at IS NOT NULL",
                                    (run, task_id)).fetchone()):
            return None
    else:
        # An explicit network block is a different terminal path. It must
        # already have been released by the native lifecycle, never by us.
        chain = conn.execute(
            "SELECT id,kind,run_id,payload FROM task_events WHERE task_id=? AND kind NOT IN "
            "('claim_preflight_deferred','unblock_deferred','reassigned','heartbeat','commented','spawned') ORDER BY id DESC LIMIT 4",
            (task_id,)).fetchall()
        if [e['kind'] for e in chain] != ['unblocked','exception_classified','blocked','claimed']:
            return None
        release, classified, failure, claim = chain
        run = claim['run_id']
        verdict = _contract_event_payload(classified)
        if (not run or failure['run_id'] != run or classified['run_id'] not in (None,run)
                or not isinstance(verdict, dict)
                or verdict.get('exceptionGroup') != 'DEFECT_PUBLISH_WORKTREE'
                or verdict.get('causeKnown') is not True or verdict.get('effectKnown') is not True
                or verdict.get('needsReconciliation') is not False
                or not conn.execute("SELECT 1 FROM task_runs WHERE task_id=? AND id=? AND outcome='blocked' "
                                    "AND ended_at IS NOT NULL AND id=(SELECT MAX(id) FROM task_runs WHERE task_id=?)",
                                    (task_id,run,task_id)).fetchone()):
            return None
        prior = (_contract_event_payload(claim) or {}).get('publish_resume') or {}
        if prior.get('main_delivery_verified') is True and prior.get('published_head'):
            from hermes_cli import kanban_delivery as delivery
            reason = (_contract_event_payload(failure) or {}).get('reason', '')
            if (not delivery._cwb_declared(body) or prior.get('base') != base
                    or not reason.startswith('Blocked (needs authorized publisher/dispatcher):')
                    or re.search(r'\b(?:OWNER_HOLD|SAFETY_HOLD|NO_RESUME|UNKNOWN_EFFECT|RETRIES_EXHAUSTED)\b', reason, re.I)):
                return None
            correction = prior
        else:
            explicit = True
    git = _publication_reader(root)
    if git('symbolic-ref', 'HEAD') != 'refs/heads/direct-order-' + order:
        return None
    head = git('rev-parse', '--verify', 'HEAD')
    parent = git('show', '-s', '--format=%P', head)
    message = git('show', '-s', '--format=%B', head).splitlines()
    main = git('rev-parse', '--verify', 'refs/remotes/origin/main')
    on_main = not git('rev-list', '--max-count=1', head, '--not', main)
    if (message.count('B05-Task: ' + task_id) != 1
            or (resolution and not on_main)
            or (on_main and not (resolution or verified_unpublished))
            or (verified_unpublished and not (on_main or retry_publication))):
        return None
    allowed = set(_native_allowed_paths(body))
    paths = set(git('diff', '--no-ext-diff', '--no-renames', '--name-only', '-z', parent, head).split('\0')) - {''}
    if not paths or not paths.issubset(allowed):
        return None
    if resolution:
        if (message.count('Native order: ' + task_id) != 1
                or message.count('Order id: ' + order) != 1):
            return None
        if (head == source_head or git('show', '-s', '--format=%P', source_head) != base
                or git('show', '-s', '--format=%B', source_head).splitlines().count('B05-Task: ' + task_id) != 1):
            return None
        original_paths = set(git('diff', '--no-ext-diff', '--no-renames', '--name-only', '-z', base, source_head).split('\0')) - {''}
        if not paths.issubset(original_paths) or not original_paths.issubset(allowed):
            return None
        for path in original_paths - paths:
            if git('ls-tree', parent, '--', path) != git('ls-tree', source_head, '--', path):
                return None
    elif correction:
        revisions = git('rev-list', '--reverse', '--max-count=10', base+'..'+head).splitlines()
        if (len(revisions) < 3 or revisions[0] != correction['head'] or revisions[1] not in reason
                or git('show','-s','--format=%B',revisions[2]).splitlines().count(
                    'Supersedes-MAIN: '+correction['published_head']) != 1 or paths != allowed):
            return None
        # The existing native binder validates lineage, paths, both tree
        # versions and deployment SHA. PASS is run only by the completion gate.
        target, post, original, pre = delivery._cwb_artifact_headers(
            (root / delivery._cwb_patch_path(body)).read_text())
        if target != original or target != delivery._CWB_ARTIFACT_TARGET:
            return None
        revision = delivery._cwb_bind_trusted_source(
            root, body, task_id, post, delivery._CWB_RUNNER_SHA, pre, None)
        moved = (head, revision['tested_main_commit'])
    elif parent != base:
        return None
    changes = git('status', '--porcelain', '--untracked-files=all', '--ignore-submodules=none')
    if changes not in ('', '?? .opencode/opencode.json') or (root / '.opencode/opencode.json').is_symlink():
        return None
    # The publication failure must independently name this exact candidate.
    if explicit:
        reason = _contract_event_payload(failure).get('reason', '')
        if (not isinstance(reason,str) or not reason.startswith('Publish blocked (network): MAIN publish not completed.')
                or not re.search(r'\bLocal commit ' + head + r'\b', reason)
                or not re.search(r'git fetch origin main .*?(?:unable to connect|timeout|ETIMEDOUT)', reason, re.I)
                or not re.search(r'\bB05-Task: ' + re.escape(task_id) + r'\b', reason)):
            return None
    if quota:
        from hermes_cli.kanban_delivery import _same_order_publication
        moved = _same_order_publication(root, body, task_id, order)
        if not moved or moved[0] != head:
            return None
    elif not correction:
        blocked = failure if explicit or verified_unpublished or resolution else conn.execute("SELECT payload FROM task_events WHERE task_id=? AND kind='blocked' AND id<? ORDER BY id DESC LIMIT 1",
                               (task_id, claim['id'])).fetchone()
        if not blocked or re.search(r'\b(?:OWNER_HOLD|SAFETY_HOLD|NO_RESUME|UNKNOWN_EFFECT|RETRIES_EXHAUSTED)\b',
                                    json.loads(blocked['payload']).get('reason', ''), re.I):
            return None
        reported_head = source_head if resolution else head
        if not re.search(r'(?<![0-9a-f])' + reported_head[:8] + r'(?![0-9a-f])|\b' + reported_head + r'\b',
                         json.loads(blocked['payload']).get('reason', '')):
            return None
        if verified_unpublished and git('rev-parse', '--verify', head[:8]) != head:
            return None
    fields = parse_contract_body(body)
    body_anchor = _body_contract_hash(body)
    # Dual-hash v2 cards keep the creation fingerprint in body contract_hash
    # while PASS-only amendments advance the normalized contract_fingerprint.
    # Verify the chain reaches the current fingerprint without touching the
    # original ACK anchor or weakening the PASS-only/body-bytes checks.
    intake_anchor = _body_intake_contract_hash(body)
    fingerprint = contract_fingerprint(fields)
    if intake_anchor is None and fingerprint != body_anchor:
        return None
    ack_path = _contract_ack_root() / (order + '.json')
    if ack_path.is_symlink() or not ack_path.is_file():
        return None
    ack = json.loads(ack_path.read_text())
    legacy_receipt = (on_main and bool(verified_unpublished) and intake_anchor == body_anchor
                      and not ack.get('contract_fingerprint'))
    _verify_amendment_chain(conn, task_id, body, fingerprint, legacy_single_hash=legacy_receipt)
    _verify_contract_ack(
        task_id, body, fields, fields.get('authorization_ref'),
        legacy_single_hash=legacy_receipt,
        require_authorization_ref=not (verified_unpublished or resolution or quota or correction) or fingerprint != body_anchor,
    )
    if ack.get('workspace') != str(root) or ack.get('base_sha') != base:
        return None

    if conn.execute("SELECT 1 FROM task_events WHERE task_id=? AND kind='claimed' AND json_valid(payload) AND json_extract(payload,'$.publish_resume.head')=? LIMIT 1",
                    (task_id, head)).fetchone():
        return None
    if git('rev-parse', 'HEAD') != head:
        return None
    proof = {'head': head, 'base': base, 'prior_run': run, 'failure_event': failure['id']}
    if resolution:
        proof['source_head'] = source_head
    if quota or correction:
        proof.update(published_head=moved[1], main_delivery_verified=True)
    if on_main:
        _check_main_tree(git, head, original_paths if resolution else paths, main, base)
        proof['main_delivery_verified'] = True
    return proof


def _dispatch_excluded(task_id):
    """Owner exclusions are additional denials only, never authorization."""
    try:
        raw = (kanban_home() / 'kanban' / 'dispatch-exclusions.json').read_text()
    except FileNotFoundError:
        return False
    except (OSError, UnicodeError):
        return True
    try:
        ids = json.loads(raw)
        return not isinstance(ids, list) or not all(isinstance(x, str) for x in ids) or task_id in ids
    except (ValueError, RecursionError):
        return True


def _defer_once(conn, task_id, kind, reason):
    last = conn.execute(
        "SELECT payload FROM task_events WHERE task_id=? AND kind=? ORDER BY id DESC LIMIT 1",
        (task_id, kind)).fetchone()
    if not last or (_contract_event_payload(last) or {}).get('reason') != reason:
        _append_event(conn, task_id, kind, {'reason': reason})


def _native_claim_preflight(conn, task_id, task, *, deferred=None):
    if _dispatch_excluded(task_id):
        return 'OWNER_EXCLUDED', None
    reason = _native_order_promotion_block_reason(task)
    if reason == 'WORKSPACE_HEAD_MISMATCH':
        try:
            proof = _native_publish_continuation(conn, task_id, task)
            if proof:
                return '', proof
        except _ArtifactDiverged as exc:
            if deferred is not None:
                deferred.update(head=exc.args[0], main=exc.args[1])
            return 'MAIN_ARTIFACT_DIVERGED', None
        except (OSError, ValueError, TypeError, KeyError, AttributeError, RuntimeError,
                IndexError, sqlite3.Error, subprocess.SubprocessError, ContractAmendError):
            pass
    return reason, None


def _native_allowed_paths(body):
    raw = _task_body_field(body, 'allowed_paths')
    return [part.strip() for part in str(raw or '').split(',') if part.strip()]


def _native_paths_overlap(left, right):
    return left == right or left.startswith(right + '/') or right.startswith(left + '/')


def _native_order_write_domain_block_reason(conn, task_id, title, body):
    """Claim-boundary write-domain mutex for native direct orders.

    Supply planning may queue a real order beside one that is waiting but not
    writing. Once a task is about to become ``running`` it must own its exact
    allowed-path domain exclusively: if any other live/claimed/running native
    order overlaps, fail closed and leave this READY task waiting in the queue.
    Unknown/non-native rows without allowed_paths are unaffected.
    """
    task = {'title': title, 'body': body}
    if not _is_native_direct_order_task(task):
        return ''
    paths = _native_allowed_paths(body)
    if not paths:
        return ''
    rows = conn.execute(
        "SELECT id, title, body FROM tasks WHERE id != ? AND ("
        "status IN ('running', 'claiming', 'claimed')"
        " OR claim_lock IS NOT NULL OR worker_pid IS NOT NULL"
        " OR current_run_id IS NOT NULL)",
        (task_id,),
    ).fetchall()
    for row in rows:
        other = {'title': row['title'], 'body': row['body']}
        if not _is_native_direct_order_task(other):
            continue
        other_paths = _native_allowed_paths(row['body'])
        if any(_native_paths_overlap(a, b) for a in paths for b in other_paths):
            return 'WRITE_DOMAIN_BUSY:' + str(row['id'])
    return ''


def recompute_ready(
    conn: sqlite3.Connection, failure_limit: int = None,
) -> int:
    """Promote ``todo`` tasks to ``ready`` when all parents are ``done`` or ``archived``.

    Returns the number of tasks promoted.  Safe to call inside or outside
    an existing transaction; it opens its own IMMEDIATE txn.

    ``blocked`` tasks are also considered for promotion (so a task
    blocked purely by a parent dependency unblocks itself when the
    parent completes), *except* in two cases:

    1. The most recent block event was a worker-initiated
       ``kanban_block`` — those stay blocked until an explicit
       ``kanban_unblock`` (#28712).

    2. The task's ``consecutive_failures`` has reached the effective
       failure limit.  This prevents infinite retry loops when a task
       repeatedly exhausts its iteration budget: without this guard the
       counter would reset on every recovery cycle and the circuit
       breaker could never trip (#35072).

    The effective failure limit resolves in the same order as the
    circuit breaker in ``_record_task_failure`` so the two never
    disagree about when a task is permanently blocked:

      1. per-task ``max_retries`` if set
      2. caller-supplied ``failure_limit`` (the dispatcher passes the
         ``kanban.failure_limit`` config value through ``dispatch_once``)
      3. ``DEFAULT_FAILURE_LIMIT``
    """
    if failure_limit is None:
        failure_limit = DEFAULT_FAILURE_LIMIT
    promoted = 0
    with write_txn(conn):
        todo_rows = conn.execute(
            "SELECT * FROM tasks WHERE status IN ('todo', 'blocked')"
        ).fetchall()
        for row in todo_rows:
            task_id = row["id"]
            if _dispatch_excluded(task_id):
                continue
            cur_status = row["status"]
            if cur_status == "blocked" and _has_sticky_block(conn, task_id):
                # Worker / operator asked for human review — do not
                # silently auto-recover.  ``unblock_task`` is the only
                # legitimate exit (it emits ``"unblocked"`` which flips
                # this predicate back).
                continue
            deferred = None
            if cur_status == 'blocked':
                event = conn.execute(
                    "SELECT kind,payload FROM task_events WHERE task_id=? "
                    "AND kind IN ('publish_deferred','publish_requalified','claimed','blocked','unblocked') "
                    "ORDER BY id DESC LIMIT 1", (task_id,)).fetchone()
                if event and event['kind'] == 'publish_deferred':
                    deferred = _contract_event_payload(event)
            parents = conn.execute(
                "SELECT t.status FROM tasks t "
                "JOIN task_links l ON l.parent_id = t.id "
                "WHERE l.child_id = ?",
                (task_id,),
            ).fetchall()
            if all(p["status"] in ("done", "archived") for p in parents):
                # B0.5 workspace guard: native direct orders must not be auto-promoted
                # before bound workspace is prepared and verified.
                candidate = row
                if deferred:
                    try:
                        git = _publication_reader(candidate['workspace_path'])
                        if git('rev-parse', '--verify', 'refs/remotes/origin/main') == deferred['main']:
                            continue
                    except (KeyError, ValueError, OSError, TypeError, subprocess.SubprocessError):
                        continue
                    reason, proof = _native_claim_preflight(
                        conn, task_id, dict(candidate, status='ready'))
                    if (reason or not proof or proof.get('head') != deferred['head']
                            or not proof.get('main_delivery_verified')):
                        continue
                elif _native_order_promotion_block_reason(candidate):
                    continue
                if cur_status == "blocked":
                    # Don't auto-recover tasks that have hit the
                    # circuit-breaker failure limit.  Without this
                    # guard, a task that repeatedly exhausts its
                    # iteration budget would cycle forever:
                    # block → auto-recover → respawn → budget
                    # exhausted → block → …  The counter must also
                    # be preserved so the breaker can accumulate
                    # across recovery cycles.
                    failures = int(row["consecutive_failures"] or 0)
                    task_limit = row["max_retries"]
                    effective_limit = (
                        int(task_limit) if task_limit is not None
                        else int(failure_limit)
                    )
                    if failures >= effective_limit:
                        continue
                    conn.execute(
                        "UPDATE tasks SET status = 'ready' "
                        "WHERE id = ? AND status = 'blocked'",
                        (task_id,),
                    )
                else:
                    conn.execute(
                        "UPDATE tasks SET status = 'ready' WHERE id = ? AND status = 'todo'",
                        (task_id,),
                    )
                _append_event(conn, task_id, "publish_requalified" if deferred else "promoted", None)
                promoted += 1
    return promoted


# ---------------------------------------------------------------------------
# Claim / complete / block
# ---------------------------------------------------------------------------

def claim_task(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    ttl_seconds: Optional[int] = None,
    claimer: Optional[str] = None,
) -> Optional[Task]:
    """Atomically transition ``ready -> running``.

    Returns the claimed ``Task`` on success, ``None`` if the task was
    already claimed (or is not in ``ready`` status).
    """
    now = int(time.time())
    lock = claimer or _claimer_id()
    expires = now + _resolve_claim_ttl_seconds(ttl_seconds)
    with write_txn(conn):
        # Only claim may consume a proven publication handoff.
        _publish_resume = None
        _claim_row = conn.execute(
            "SELECT * FROM tasks WHERE id = ? AND status = 'ready'",
            (task_id,),
        ).fetchone()
        if _claim_row:
            deferred = {}
            _block_reason, _publish_resume = _native_claim_preflight(
                conn, task_id, _claim_row, deferred=deferred)
            if deferred:
                # Same native transaction as claim. No worker, synthetic Run,
                # failure-budget change or operator unblock.
                deferred['reason'] = _block_reason
                conn.execute("UPDATE tasks SET status='blocked' WHERE id=? AND status='ready'",
                             (task_id,))
                _append_event(conn, task_id, 'publish_deferred', deferred)
                return None
            if _block_reason:
                if _block_reason != 'OWNER_EXCLUDED':
                    _defer_once(conn, task_id, 'claim_preflight_deferred', _block_reason)
                return None
            _domain_reason = _native_order_write_domain_block_reason(
                conn, task_id, _claim_row["title"], _claim_row["body"]
            )
            if _domain_reason:
                if _domain_reason != 'OWNER_EXCLUDED':
                    _defer_once(conn, task_id, 'claim_preflight_deferred', _domain_reason)
                return None
        # Structural invariant: never transition ready -> running while any
        # parent is not yet 'done'. This is the single enforcement point
        # regardless of which writer (create_task, link_tasks, unblock_task,
        # release_stale_claims, manual SQL) set status='ready'. If a racy
        # writer promoted a task with undone parents, demote it back to
        # 'todo' here — recompute_ready will re-promote when the parents
        # actually finish. See RCA at
        # kanban/boards/cookai/workspaces/t_a6acd07d/root-cause.md.
        undone = conn.execute(
            "SELECT 1 FROM task_links l "
            "JOIN tasks p ON p.id = l.parent_id "
            "WHERE l.child_id = ? AND p.status NOT IN ('done', 'archived') LIMIT 1",
            (task_id,),
        ).fetchone()
        if undone:
            conn.execute(
                "UPDATE tasks SET status = 'todo' "
                "WHERE id = ? AND status = 'ready'",
                (task_id,),
            )
            _append_event(
                conn, task_id, "claim_rejected",
                {"reason": "parents_not_done"},
            )
            return None
        # Defensive: if a prior run somehow leaked (invariant violation from
        # an unknown code path), close it as 'reclaimed' so we don't strand
        # it when the CAS resets the pointer below. No-op when the invariant
        # holds (the common case).
        stale = conn.execute(
            "SELECT current_run_id FROM tasks WHERE id = ? AND status = 'ready'",
            (task_id,),
        ).fetchone()
        if stale and stale["current_run_id"]:
            conn.execute(
                """
                UPDATE task_runs
                   SET status = 'reclaimed', outcome = 'reclaimed',
                       summary = COALESCE(summary, 'invariant recovery on re-claim'),
                       ended_at = ?,
                       claim_lock = NULL, claim_expires = NULL, worker_pid = NULL
                 WHERE id = ? AND ended_at IS NULL
                """,
                (now, int(stale["current_run_id"])),
            )
        cur = conn.execute(
            """
            UPDATE tasks
               SET status        = 'running',
                   claim_lock    = ?,
                   claim_expires = ?,
                   started_at    = COALESCE(started_at, ?)
             WHERE id = ?
               AND status = 'ready'
               AND claim_lock IS NULL
            """,
            (lock, expires, now, task_id),
        )
        if cur.rowcount != 1:
            return None
        # Look up the current task row so we can populate the run with
        # its assignee / step / runtime cap.
        trow = conn.execute(
            "SELECT assignee, max_runtime_seconds, current_step_key, "
            "model_override, session_id FROM tasks WHERE id = ?",
            (task_id,),
        ).fetchone()
        # Native run identity (AROVA #590): seed a durable, readable
        # selected/actual record on the run at claim time. ``selected``
        # carries only facts already known from the task row (assignee /
        # profile, selected model override, originating session); ``actual``
        # starts UNKNOWN and is NEVER guessed from configuration — it is
        # filled later by ``bind_run_identity`` once the real session/model
        # evidence lands. No identity hard gate: ordinary production claims
        # keep working exactly as before.
        run_identity = {
            "worker": trow["assignee"] if trow else None,
            "profile": trow["assignee"] if trow else None,
            "run_id": None,  # filled below once the run row exists
            "task_id": task_id,
            "selected": {
                "model": trow["model_override"] if trow else None,
                "session_id": trow["session_id"] if trow else None,
            },
            "actual": {
                "session_id": "UNKNOWN",
                "model": "UNKNOWN",
                "provider": "UNKNOWN",
                "channel": "UNKNOWN",
                "resource": "UNKNOWN",
                # Observed-only layer: a client session name may be shown,
                # but it is never the actual identity until attested.
                "observedModel": "UNKNOWN",
                "modelAttestation": "UNKNOWN",
                "resourceId": "UNKNOWN",
            },
        }
        run_cur = conn.execute(
            """
            INSERT INTO task_runs (
                task_id, profile, step_key, status,
                claim_lock, claim_expires, max_runtime_seconds,
                started_at
            ) VALUES (?, ?, ?, 'running', ?, ?, ?, ?)
            """,
            (
                task_id,
                trow["assignee"] if trow else None,
                trow["current_step_key"] if trow else None,
                lock,
                expires,
                trow["max_runtime_seconds"] if trow else None,
                now,
            ),
        )
        run_id = run_cur.lastrowid
        run_identity["run_id"] = run_id
        conn.execute(
            "UPDATE task_runs SET metadata = ? WHERE id = ?",
            (json.dumps({"run_identity": run_identity}, ensure_ascii=False), run_id),
        )
        conn.execute(
            "UPDATE tasks SET current_run_id = ? WHERE id = ?",
            (run_id, task_id),
        )
        _append_event(
            conn, task_id, "claimed",
            {"lock": lock, "expires": expires, "run_id": run_id,
             **({"publish_resume": _publish_resume} if _publish_resume else {})},
            run_id=run_id,
        )
        claimed = get_task(conn, task_id)
        if claimed and (_publish_resume or {}).get('main_delivery_verified') is True:
            claimed._receipt_only = True
    _fire_kanban_lifecycle_hook(
        "kanban_task_claimed",
        task_id,
        board=get_current_board(),
        assignee=claimed.assignee if claimed else None,
        run_id=run_id,
    )
    return claimed


def claim_review_task(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    ttl_seconds: Optional[int] = None,
    claimer: Optional[str] = None,
) -> Optional[Task]:
    """Atomically transition ``review -> running``.

    Returns the claimed ``Task`` on success, ``None`` if the task was
    already claimed (or is not in ``review`` status).

    Unlike ``claim_task`` (which handles ``ready -> running``), this
    does NOT check parent dependencies — the task already passed that
    gate on its original ``todo -> ready -> running`` transition.

    Creates a new run entry so the review agent's lifecycle is tracked
    independently from the original worker run.
    """
    now = int(time.time())
    lock = claimer or _claimer_id()
    expires = now + _resolve_claim_ttl_seconds(ttl_seconds)
    with write_txn(conn):
        cur = conn.execute(
            """
            UPDATE tasks
               SET status        = 'running',
                   claim_lock    = ?,
                   claim_expires = ?,
                   started_at    = COALESCE(started_at, ?)
             WHERE id = ?
               AND status = 'review'
               AND claim_lock IS NULL
            """,
            (lock, expires, now, task_id),
        )
        if cur.rowcount != 1:
            return None
        trow = conn.execute(
            "SELECT assignee, max_runtime_seconds, current_step_key "
            "FROM tasks WHERE id = ?",
            (task_id,),
        ).fetchone()
        run_cur = conn.execute(
            """
            INSERT INTO task_runs (
                task_id, profile, step_key, status,
                claim_lock, claim_expires, max_runtime_seconds,
                started_at
            ) VALUES (?, ?, ?, 'running', ?, ?, ?, ?)
            """,
            (
                task_id,
                trow["assignee"] if trow else None,
                trow["current_step_key"] if trow else None,
                lock,
                expires,
                trow["max_runtime_seconds"] if trow else None,
                now,
            ),
        )
        run_id = run_cur.lastrowid
        conn.execute(
            "UPDATE tasks SET current_run_id = ? WHERE id = ?",
            (run_id, task_id),
        )
        _append_event(
            conn, task_id, "claimed",
            {"lock": lock, "expires": expires, "run_id": run_id,
             "source_status": "review"},
            run_id=run_id,
        )
        return get_task(conn, task_id)


def heartbeat_claim(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    ttl_seconds: Optional[int] = None,
    claimer: Optional[str] = None,
) -> bool:
    """Extend a running claim.  Returns True if we still own it.

    Workers that know they'll exceed 15 minutes should call this every
    few minutes to keep ownership.
    """
    expires = int(time.time()) + _resolve_claim_ttl_seconds(ttl_seconds)
    lock = claimer or _claimer_id()
    with write_txn(conn):
        cur = conn.execute(
            "UPDATE tasks SET claim_expires = ? "
            "WHERE id = ? AND status = 'running' AND claim_lock = ?",
            (expires, task_id, lock),
        )
        if cur.rowcount == 1:
            run_id = _current_run_id(conn, task_id)
            if run_id is not None:
                conn.execute(
                    "UPDATE task_runs SET claim_expires = ? WHERE id = ?",
                    (expires, run_id),
                )
            return True
        return False


def _matching_local_worker(pid, task_id):
    """After a gateway restart a live worker can have an older host label.
    Only defer reclaim on an exact local match. Never grant signal rights.
    """
    import subprocess
    if not pid or pid <= 0 or not _pid_alive(pid):
        return False
    try:
        cmd = subprocess.check_output(
            ["ps", "-ww", "-p", str(int(pid)), "-o", "command="],
            timeout=2, text=True, stderr=subprocess.DEVNULL).strip()
        return ("/hermes " in cmd and cmd.endswith(" chat -q work kanban task " + task_id))
    except (OSError, subprocess.SubprocessError):
        return False


def release_stale_claims(
    conn: sqlite3.Connection,
    *,
    signal_fn=None,
) -> int:
    """Reset any ``running`` task whose claim has expired.

    A stale-by-TTL claim whose host-local worker PID is still alive is
    *extended* (with a ``claim_extended`` event) instead of being
    reclaimed. Reclaiming a live worker mid-flight produces the spawn-
    then-immediately-reclaim loop seen on slow models that spend longer
    than ``DEFAULT_CLAIM_TTL_SECONDS`` inside a single tool-free LLM
    call (#23025): no tool calls means no ``kanban_heartbeat``, even
    though the subprocess is healthy.

    Backstop (#29747 gap 3): if the worker's PID is still alive but its
    ``last_heartbeat_at`` is stale by more than
    ``DEFAULT_CLAIM_HEARTBEAT_MAX_STALE_SECONDS`` (1h), the worker has
    been making no observable progress and we reclaim anyway — even if
    ``_pid_alive`` is still true. This catches the wedged-in-a-logic-loop
    case where the process is technically running but accomplishing
    nothing. ``_touch_activity`` (run_agent.py) bridges chunk-level
    liveness into ``last_heartbeat_at`` via #31752, so any genuinely
    active worker keeps its heartbeat fresh as a side effect of normal
    API traffic. ``enforce_max_runtime`` and ``detect_crashed_workers``
    remain the upper bounds for genuinely wedged or dead workers.

    Returns the number of stale claims actually reclaimed (live-pid
    extensions don't count). Safe to call often.
    """
    now = int(time.time())
    reclaimed = 0
    host_prefix = f"{_claimer_id().split(':', 1)[0]}:"
    stale = conn.execute(
        "SELECT id, claim_lock, worker_pid, claim_expires, last_heartbeat_at "
        "FROM tasks "
        "WHERE status = 'running' AND claim_expires IS NOT NULL "
        "  AND claim_expires < ?",
        (now,),
    ).fetchall()
    for row in stale:
        lock = row["claim_lock"] or ""
        host_local = lock.startswith(host_prefix)
        if not host_local and _matching_local_worker(row["worker_pid"], row["id"]):
            continue
        hb = row["last_heartbeat_at"]
        # Heartbeat staleness backstop: if we have a heartbeat at all
        # and it's older than the max-stale threshold, the worker is
        # not making observable progress.  Reclaim instead of extending,
        # even if the PID is still alive (it's likely in a logic loop).
        heartbeat_stale = (
            hb is not None
            and (now - int(hb)) > DEFAULT_CLAIM_HEARTBEAT_MAX_STALE_SECONDS
        )
        if (
            host_local
            and row["worker_pid"]
            and _pid_alive(row["worker_pid"])
            and not heartbeat_stale
        ):
            new_expires = now + _resolve_claim_ttl_seconds()
            with write_txn(conn):
                cur = conn.execute(
                    "UPDATE tasks SET claim_expires = ? "
                    "WHERE id = ? AND status = 'running' "
                    "  AND claim_lock IS ? "
                    "  AND claim_expires IS NOT NULL "
                    "  AND claim_expires < ?",
                    (new_expires, row["id"], row["claim_lock"], now),
                )
                if cur.rowcount != 1:
                    continue
                run_id = _current_run_id(conn, row["id"])
                if run_id is not None:
                    conn.execute(
                        "UPDATE task_runs SET claim_expires = ? WHERE id = ?",
                        (new_expires, run_id),
                    )
                _append_event(
                    conn, row["id"], "claim_extended",
                    {
                        "reason": "pid_alive",
                        "worker_pid": int(row["worker_pid"]),
                        "claim_lock": row["claim_lock"],
                        "claim_expires_was": int(row["claim_expires"]),
                        "claim_expires_now": new_expires,
                        "last_heartbeat_at": (
                            int(row["last_heartbeat_at"])
                            if row["last_heartbeat_at"] is not None
                            else None
                        ),
                    },
                    run_id=run_id,
                )
            continue

        termination = _terminate_reclaimed_worker(
            row["worker_pid"], row["claim_lock"], signal_fn=signal_fn,
        )
        # Never release a claim while our own worker is still alive: that would
        # spawn a duplicate beside it. Hold the claim and retry next tick.
        if _worker_survived_termination(termination):
            _defer_reclaim_for_live_worker(
                conn, row["id"], row["claim_lock"], now, termination,
                reason="ttl_expired_worker_alive",
            )
            continue
        with write_txn(conn):
            cur = conn.execute(
                "UPDATE tasks SET status = 'ready', claim_lock = NULL, "
                "claim_expires = NULL, worker_pid = NULL "
                "WHERE id = ? AND status = 'running' AND claim_lock IS ? "
                "AND claim_expires IS NOT NULL AND claim_expires < ?",
                (row["id"], row["claim_lock"], now),
            )
            if cur.rowcount != 1:
                continue
            run_id = _end_run(
                conn, row["id"],
                outcome="reclaimed", status="reclaimed",
                error=f"stale_lock={row['claim_lock']}",
                metadata=termination,
            )
            payload = {
                "stale_lock": row["claim_lock"],
                "worker_pid": (
                    int(row["worker_pid"])
                    if row["worker_pid"] is not None else None
                ),
                "claim_expires": int(row["claim_expires"]),
                "last_heartbeat_at": (
                    int(row["last_heartbeat_at"])
                    if row["last_heartbeat_at"] is not None else None
                ),
                "now": now,
                "host_local": host_local,
                "heartbeat_stale": bool(heartbeat_stale),
            }
            payload.update(termination)
            _append_event(
                conn, row["id"], "reclaimed",
                payload,
                run_id=run_id,
            )
            reclaimed += 1
    return reclaimed


def reclaim_task(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    reason: Optional[str] = None,
    signal_fn=None,
) -> bool:
    """Operator-driven reclaim: release the claim and reset to ``ready``.

    Unlike :func:`release_stale_claims` which only acts on tasks whose
    ``claim_expires`` has passed, this function reclaims immediately
    regardless of TTL. Intended for the dashboard/CLI recovery flow
    when an operator wants to abort a running worker without waiting
    for the TTL to expire (e.g. after seeing a hallucination warning).

    Returns True if a reclaim happened, False if the task isn't in a
    reclaimable state (not running, or doesn't exist).
    """
    row = conn.execute(
        "SELECT status, claim_lock, worker_pid FROM tasks WHERE id = ?",
        (task_id,),
    ).fetchone()
    if not row:
        return False
    if row["status"] != "running" and row["claim_lock"] is None:
        # Nothing to reclaim — already ready / blocked / done.
        return False
    prev_lock = row["claim_lock"]
    termination = _terminate_reclaimed_worker(
        row["worker_pid"], prev_lock, signal_fn=signal_fn,
    )
    with write_txn(conn):
        cur = conn.execute(
            "UPDATE tasks SET status = 'ready', claim_lock = NULL, "
            "claim_expires = NULL, worker_pid = NULL "
            "WHERE id = ? AND status IN ('running', 'ready', 'blocked') "
            "AND claim_lock IS ?",
            (task_id, prev_lock),
        )
        if cur.rowcount != 1:
            return False
        run_id = _end_run(
            conn, task_id,
            outcome="reclaimed", status="reclaimed",
            error=(
                f"manual_reclaim: {reason}" if reason
                else f"manual_reclaim lock={prev_lock}"
            ),
            metadata=termination,
        )
        payload = {
            "manual": True,
            "reason": reason,
            "prev_lock": prev_lock,
        }
        payload.update(termination)
        _append_event(
            conn, task_id, "reclaimed",
            payload,
            run_id=run_id,
        )
    # Operator intervention — they've looked at the task, so the
    # consecutive-failures counter is now stale. Give the next retry
    # a fresh budget. (_clear_failure_counter opens its own write_txn,
    # so it runs after the enclosing one commits.)
    _clear_failure_counter(conn, task_id)
    return True


def reassign_task(
    conn: sqlite3.Connection,
    task_id: str,
    profile: Optional[str],
    *,
    reclaim_first: bool = False,
    reason: Optional[str] = None,
) -> bool:
    """Reassign a task, optionally reclaiming a stuck running worker first.

    This is the recovery path for "this profile's model is broken, try
    a different one". If ``reclaim_first`` is True, any active claim is
    released (via :func:`reclaim_task`) before the reassign happens;
    otherwise the function refuses to reassign a currently-running task
    and returns False (caller can retry with ``reclaim_first=True``).

    Returns True if the reassign landed. ``profile`` may be ``None`` to
    unassign entirely.
    """
    if reclaim_first:
        # Safe to call even if nothing to reclaim.
        reclaim_task(conn, task_id, reason=reason or "reassign")
    # assign_task handles its own txn + the still-running guard.
    try:
        return assign_task(conn, task_id, profile)
    except RuntimeError:
        # Task is still running and reclaim_first was False; caller
        # needs to decide whether to retry with reclaim.
        return False


def _verify_created_cards(
    conn: sqlite3.Connection,
    completing_task_id: str,
    claimed_ids: Iterable[str],
) -> tuple[list[str], list[str]]:
    """Partition ``claimed_ids`` into (verified, phantom).

    A card is "verified" iff a row exists in ``tasks`` AND at least one
    of the following holds:

    * ``created_by`` belongs to the completing task's real worker lineage
      (current ``assignee`` plus profiles recorded on this task's own
      ``task_runs`` / ``assigned`` events). Outcome-driven worker handoff
      (B0.5-F2): a successor worker may cite cards created by a predecessor
      on the same original order without re-verifying predecessor identity.
    * ``created_by`` matches the completing task's id (edge case where
      a worker passed its own task id as the ``created_by`` value).
    * The card is linked as a ``task_links.child`` of the completing
      task — i.e. the worker explicitly called ``kanban_create`` with
      ``parents=[<current_task>]``. This accepts cards created through
      the dashboard/CLI by a different principal but then attached to
      the completing task by the worker.

    ``phantom`` returns ids that either don't exist at all, or exist
    but don't satisfy any of these trust conditions. The caller
    decides what to do with each bucket; this helper never mutates.
    """
    claimed = [str(x).strip() for x in (claimed_ids or []) if str(x).strip()]
    if not claimed:
        return [], []
    # Dedupe while preserving order.
    seen: set[str] = set()
    ordered: list[str] = []
    for cid in claimed:
        if cid not in seen:
            seen.add(cid)
            ordered.append(cid)

    row = conn.execute(
        "SELECT assignee FROM tasks WHERE id = ?", (completing_task_id,),
    ).fetchone()
    if row is None:
        # Completing task not found — nothing resolves.
        return [], ordered
    completing_assignee = row["assignee"]

    # Batch-fetch existence + created_by in one query.
    placeholders = ",".join(["?"] * len(ordered))
    rows = conn.execute(
        f"SELECT id, created_by FROM tasks WHERE id IN ({placeholders})",
        tuple(ordered),
    ).fetchall()
    found = {r["id"]: r["created_by"] for r in rows}

    # Pull the set of cards linked as children of the completing task.
    # Cheap: one query, indexed on parent_id.
    linked_children: set[str] = set(child_ids(conn, completing_task_id))

    # Real execution lineage of THIS order (audit facts, never a handoff gate):
    # the current assignee plus profiles observed in this task's runs and
    # assignment events. Cards created by any of these workers belong to the
    # same original order and survive worker substitution.
    lineage: set[str] = {completing_assignee} if completing_assignee else set()
    for r in conn.execute(
        "SELECT DISTINCT profile FROM task_runs WHERE task_id = ? AND profile IS NOT NULL",
        (completing_task_id,),
    ):
        if r[0]:
            lineage.add(str(r[0]))
    for r in conn.execute(
        "SELECT payload FROM task_events WHERE task_id = ? AND kind IN ('assigned', 'claimed')",
        (completing_task_id,),
    ):
        payload = _contract_event_payload(r)
        if isinstance(payload, dict):
            for key in ("assignee", "profile"):
                value = payload.get(key)
                if isinstance(value, str) and value.strip():
                    lineage.add(value.strip())

    verified: list[str] = []
    phantom: list[str] = []
    for cid in ordered:
        created_by = found.get(cid)
        if created_by is None:
            phantom.append(cid)
            continue
        # Accept if any of the trust conditions holds.
        if created_by in lineage:
            verified.append(cid)
        elif created_by == completing_task_id:
            verified.append(cid)
        elif cid in linked_children:
            verified.append(cid)
        else:
            phantom.append(cid)
    return verified, phantom


# Task-id pattern used both by ``kanban_create`` (``t_<12 hex>``) and
# ``_new_task_id`` below. Kept permissive on length for forward compat:
# accept 8+ hex chars after the ``t_`` prefix.
_TASK_ID_PROSE_RE = re.compile(r"\bt_[a-f0-9]{8,}\b")


def _scan_prose_for_phantom_ids(
    conn: sqlite3.Connection,
    text: str,
) -> list[str]:
    """Regex-scan free-form text for ``t_<hex>`` references; return the
    ones that don't exist in ``tasks``.

    Used as a non-blocking advisory check on completion summaries. An
    empty return means "no suspicious references found" — either the
    text had no IDs at all, or every ID it mentioned resolves to a real
    task. Duplicates are deduped.
    """
    if not text:
        return []
    matches = _TASK_ID_PROSE_RE.findall(text)
    if not matches:
        return []
    # Dedupe preserving order.
    seen: set[str] = set()
    unique: list[str] = []
    for m in matches:
        if m not in seen:
            seen.add(m)
            unique.append(m)
    placeholders = ",".join(["?"] * len(unique))
    rows = conn.execute(
        f"SELECT id FROM tasks WHERE id IN ({placeholders})",
        tuple(unique),
    ).fetchall()
    existing = {r["id"] for r in rows}
    return [m for m in unique if m not in existing]


class HallucinatedCardsError(ValueError):
    """Raised by ``complete_task`` when ``created_cards`` contains ids
    that don't exist or weren't created by the completing worker.

    The phantom list is attached as ``.phantom`` for callers that want
    structured access. Kept as ``ValueError`` subclass so existing
    tool-error handlers treat it as a recoverable user error.
    """

    def __init__(self, phantom: list[str], completing_task_id: str):
        self.phantom = list(phantom)
        self.completing_task_id = completing_task_id
        super().__init__(
            f"completion blocked: claimed created_cards that do not exist "
            f"or were not created by this worker: {', '.join(phantom)}"
        )


def _material_section_for_completion(
    *,
    summary: Optional[str],
    result: Optional[str],
    metadata: Optional[dict],
) -> str:
    """Build the one-line native construction receipt from a completion call.

    This is the producer the outcome projection already expects
    (``order_pool._parse_material_section``). It uses only values the worker
    actually supplied — completion summary/result plus structured metadata —
    never inferred progress, percentages or acceptance. Writing it into the
    native task body makes the receipt survive worker exit and feed the
    existing outcome tree without a second ledger or a model round-trip.
    """
    md = metadata if isinstance(metadata, dict) else {}
    text = str(summary or result or "").strip()
    first = next((line.strip() for line in text.splitlines() if line.strip()), "")
    implemented = str(md.get("implemented") or first or "").strip()
    if not implemented:
        return ""

    def clean(value, limit: int = 400) -> str:
        if value is None:
            return ""
        if isinstance(value, (list, tuple, set)):
            value = ", ".join(str(v) for v in value if str(v).strip())
        text = " ".join(str(value).replace("|", ",").replace(";", ",").split())
        return text[:limit]

    artifacts = md.get("artifact_refs") or md.get("artifacts") or md.get("changed_files")
    version = (
        md.get("publish_commit") or md.get("published_commit_main")
        or md.get("published_commit") or md.get("actual_commit")
        or md.get("main_commit") or md.get("equivalent_main_commit")
        or md.get("merge_commit") or md.get("commit")
        or md.get("commit_sha") or md.get("version")
    )
    tests = md.get("tests_run") or md.get("test")
    remaining = md.get("remaining_gap") or md.get("remaining") or "UNKNOWN"
    next_action = md.get("next_action") or md.get("next") or "UNKNOWN"
    fields = [
        ("implemented", clean(implemented)),
        ("artifact_refs", clean(artifacts)),
        ("version", clean(version)),
        ("tests_run", clean(tests)),
        ("remaining_gap", clean(remaining)),
        ("next_action", clean(next_action)),
    ]
    return "material_section " + "; ".join(
        f"{key}={value}" for key, value in fields if value
    )


def _adoption_receipt_line(adoption: dict) -> str:
    """Machine receipt for an adopted delivery: adoption facts only.

    The source commit was already live on main from another order, so this
    order never published it: no publish_ref, publish_commit or publish_at is
    written. The full verified facts stay on the acceptance event payload.
    """
    fields = (
        ("adopt_ref", adoption.get("adopt_ref")),
        ("adopt_main_head", adoption.get("adopt_main_head")),
        ("adopted_from_task", adoption.get("adopted_from_task")),
        ("adopted_from_order", adoption.get("adopted_from_order")),
        ("adopted_from_commit", adoption.get("adopted_from_commit")),
    )
    if any(not isinstance(value, str) or not value for _, value in fields):
        return ""
    return "|".join(f"{key}={value}" for key, value in fields)


# ---------------------------------------------------------------------------
# In-flight material receipt (B0.5-F3)
#
# ``complete_task`` above only writes a ``material_section`` when a run
# terminates, so a worker that is still working (or is interrupted/crashed)
# leaves the projection at UNKNOWN forever.  ``record_material_progress`` is
# the in-flight producer: it writes the same one-line receipt into the native
# task body (the existing outcome projection reads exactly that line) and
# records the write as an event scoped to the actual run, so the receipt is
# durable across worker exit and deduplicable across retries.
#
# It is NOT a second ledger and NOT an acceptance signal: no status change, no
# PUBLISHED/ACCEPTED, no terminal transition and no inference from free text.
# A receipt is only accepted from the task's *current* run; stale runs, wrong
# runs, other tasks, duplicates and unvalidated values are refused.
# ---------------------------------------------------------------------------

_MATERIAL_RECEIPT_KEYS = (
    "implemented",
    "artifact_refs",
    "version",
    "tests_run",
    "remaining_gap",
    "next_action",
    "dependencies",
    "blockers",
)
_MATERIAL_RECEIPT_REQUIRED = ("implemented", "artifact_refs")
_MATERIAL_RECEIPT_MAX_LEN = 400
# Values that could forge extra key=value tokens in the projection line.
_MATERIAL_RECEIPT_FORBIDDEN_CHARS = ("|", ";", "\n", "\r")
# Credential shapes are refused outright; the rejection event never carries the
# offending value (only the field name and a reason code).
_MATERIAL_SECRET_PATTERNS = (
    re.compile(r"gh[pousr]_[A-Za-z0-9]{20,}"),
    re.compile(r"github_pat_[A-Za-z0-9_]{20,}"),
    re.compile(r"AKIA[0-9A-Z.]{8,}"),
    re.compile(r"sk-[A-Za-z0-9_-]{16,}"),
    re.compile(r"xox[baprs]-[A-Za-z0-9-]{10,}"),
    re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY"),
    re.compile(r"(?i)bearer\s+[A-Za-z0-9._-]{20,}"),
)


def _material_value_text(value: Any) -> Optional[str]:
    """Normalise one receipt value to text, or ``None`` for unsupported types."""
    if value is None:
        return ""
    if isinstance(value, (list, tuple, set)):
        return ", ".join(str(v).strip() for v in value if str(v).strip())
    if isinstance(value, (str, int, float, bool)):
        return str(value)
    return None


def _material_text_is_sensitive(text: str) -> bool:
    return any(pattern.search(text or "") for pattern in _MATERIAL_SECRET_PATTERNS)


def _clean_material_text(text: str, limit: int = _MATERIAL_RECEIPT_MAX_LEN) -> str:
    return " ".join(str(text).split())[:limit]


def _validate_material_receipt(
    materials: Any,
) -> tuple[Optional[dict[str, str]], Optional[str], Optional[str]]:
    """Validate a receipt dict.

    Returns ``(cleaned, reason, field_name)``.  ``cleaned`` is set only when
    the receipt is acceptable; otherwise ``reason`` is a stable rejection code
    and ``field_name`` names the offending key (never its value).
    """
    if not isinstance(materials, dict):
        return None, "invalid_materials", None
    cleaned: dict[str, str] = {}
    for raw_key, raw_value in materials.items():
        key = str(raw_key)
        if key not in _MATERIAL_RECEIPT_KEYS:
            return None, "unknown_key", key[:64]
        text = _material_value_text(raw_value)
        if text is None:
            return None, "invalid_value", key
        if _material_text_is_sensitive(text):
            return None, "sensitive", key
        if any(ch in text for ch in _MATERIAL_RECEIPT_FORBIDDEN_CHARS):
            return None, "invalid_value", key
        cleaned[key] = _clean_material_text(text)
    for key in _MATERIAL_RECEIPT_REQUIRED:
        if not cleaned.get(key, "").strip():
            return None, "missing_required", key
    return cleaned, None, None


def _material_section_line(materials: dict[str, str]) -> str:
    """Render the canonical one-line receipt for an accepted receipt dict."""
    fields = [
        (key, _clean_material_text(materials.get(key) or "") or "UNKNOWN")
        for key in _MATERIAL_RECEIPT_KEYS
    ]
    return "material_section " + "; ".join(
        f"{key}={value}" for key, value in fields
    )


def _material_section_from_body(body: Optional[str]) -> Optional[str]:
    """Return the last ``material_section`` line in ``body`` (projection source)."""
    for line in reversed(str(body or "").splitlines()):
        if line.strip().lower().startswith("material_section "):
            return line.strip()
    return None


def _replace_material_section(body: Optional[str], section: str) -> str:
    """Replace any existing receipt line so only the newest run's line remains."""
    lines = [
        line
        for line in str(body or "").splitlines()
        if not line.strip().lower().startswith("material_section ")
    ]
    lines.append(section)
    return "\n".join(lines)


def _record_material_rejection(
    conn: sqlite3.Connection,
    task_id: str,
    reason: str,
    run_id: Optional[int],
    field_name: Optional[str] = None,
) -> None:
    """Record a refused receipt as an auditable event (never the raw value)."""
    payload: dict[str, Any] = {"reason": reason}
    if isinstance(run_id, int):
        payload["run_id"] = run_id
    if field_name:
        payload["field"] = str(field_name)[:64]
    try:
        with write_txn(conn):
            _append_event(
                conn,
                task_id,
                "record_material_receipt_rejected",
                payload,
                run_id=run_id if isinstance(run_id, int) else None,
            )
    except sqlite3.Error:
        # Audit is best-effort; a refusal must still be reported to the caller.
        pass


def record_material_progress(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    run_id: Optional[int] = None,
    materials: Optional[dict] = None,
) -> bool:
    """Persist a structured in-flight material receipt for the active run.

    Writes the receipt into the task body as the single ``material_section``
    line the outcome projection already consumes, and records it as a
    ``material_progress`` event scoped to ``run_id`` so it survives worker exit
    and can be de-duplicated on retries.

    Returns ``True`` only when the receipt is (already) the canonical receipt of
    the task's current run.  Returns ``False`` for every refusal: no active run,
    stale/ended run, run belonging to another task, missing/unknown/invalid or
    sensitive values, and a *different* receipt for a run that already recorded
    one (duplicate).  Refusals never touch the body; refusals that are
    interesting for audit are recorded as ``record_material_receipt_rejected``
    events without the offending values.
    """
    cleaned, reason, field_name = _validate_material_receipt(materials)
    if isinstance(run_id, str):
        try:
            run_id = int(run_id)
        except ValueError:
            run_id = None
    if cleaned is None:
        # Empty/comment-only input is a no-op; a non-empty bad receipt is
        # refused and audited (without the offending values).
        if materials:
            _record_material_rejection(
                conn, task_id, reason or "invalid", run_id, field_name
            )
        return False
    section = _material_section_line(cleaned)
    with write_txn(conn):
        row = conn.execute(
            "SELECT body, current_run_id FROM tasks WHERE id = ?", (task_id,),
        ).fetchone()
        if row is None:
            return False
        current = int(row["current_run_id"]) if row["current_run_id"] else None
        if run_id is None or current is None or int(run_id) != current:
            _append_event(
                conn, task_id, "record_material_receipt_rejected",
                {"reason": "stale_or_wrong_run", "run_id": run_id},
                run_id=int(run_id) if isinstance(run_id, int) else None,
            )
            return False
        run_row = conn.execute(
            "SELECT task_id, ended_at FROM task_runs WHERE id = ?", (int(run_id),),
        ).fetchone()
        if run_row is None or run_row["task_id"] != task_id or run_row["ended_at"] is not None:
            _append_event(
                conn, task_id, "record_material_receipt_rejected",
                {"reason": "stale_or_wrong_run", "run_id": int(run_id)},
                run_id=int(run_id),
            )
            return False
        last = conn.execute(
            "SELECT payload FROM task_events "
            "WHERE task_id = ? AND kind = 'material_progress' "
            "ORDER BY id DESC LIMIT 1",
            (task_id,),
        ).fetchone()
        prior: Optional[dict] = None
        if last is not None and last["payload"]:
            try:
                parsed = json.loads(last["payload"])
                prior = parsed if isinstance(parsed, dict) else None
            except (TypeError, ValueError):
                prior = None
        if prior is not None and prior.get("run_id") == int(run_id):
            if prior.get("material_section") == section:
                return True  # idempotent: same receipt, no second write
            _append_event(
                conn, task_id, "record_material_receipt_rejected",
                {"reason": "duplicate", "run_id": int(run_id)},
                run_id=int(run_id),
            )
            return False
        conn.execute(
            "UPDATE tasks SET body = ? WHERE id = ?",
            (_replace_material_section(row["body"], section), task_id),
        )
        _append_event(
            conn, task_id, "material_progress",
            {"run_id": int(run_id), "material_section": section},
            run_id=int(run_id),
        )
        return True



def _canonical_delivery_receipt(
    acceptance: Optional[dict], task_id: str, run_id: Optional[int], body: str
) -> Optional[str]:
    """One machine-readable delivery receipt built from gate-proven facts.

    Emitted once at the native completion gate: exact MAIN-ancestor commit,
    version timestamp, explicit full-passing test tally when the real runner
    output supplied one, and same-task/run identity. Never a bare self-reported
    PASS or short SHA; when the count is unavailable the provenance is stated
    explicitly instead of inventing a number.
    """
    if not isinstance(acceptance, dict) or acceptance.get("gate") != "passed":
        return None
    commit = acceptance.get("tested_main_commit")
    if not (isinstance(commit, str) and re.fullmatch(r"[0-9a-f]{40}", commit)):
        return None
    if acceptance.get("tested_native_task") != task_id:
        return None
    if not isinstance(run_id, int) or run_id <= 0:
        return None
    publish = acceptance.get("publish") or {}
    if (publish.get("status") != "published" or publish.get("sha") != commit
            or publish.get("publish") != "MAIN"):
        return None
    tally = acceptance.get("test_tally")
    if isinstance(tally, dict) and (
        tally.get("passed") != tally.get("total")
        or tally.get("failed") not in (0, None)
    ):
        return None  # explicit partial/failing tally contradicts a passed gate
    tally_ok = (
        isinstance(tally, dict)
        and isinstance(tally.get("tally"), str)
        and re.fullmatch(r"[1-9][0-9]*/[1-9][0-9]*", tally["tally"])
        and tally.get("passed") == tally.get("total")
        and tally.get("failed") == 0
        and tally.get("exit_code") == 0
    )
    # Single whitespace-free token: every existing key=value consumer reads
    # the same evidence without a second parser or prose inference.
    test_token = (
        f"test=PASS:{tally['tally']}" if tally_ok else f"test=PASS:GATE_RUN_{run_id}"
    )
    parts = ["publish_ref=refs/heads/main", f"publish_commit={commit}"]
    published_at = publish.get("published_at")
    if isinstance(published_at, str) and published_at.strip():
        parts.append(f"publish_at={published_at.strip()}")
    parts.append(test_token)
    try:
        from hermes_cli import kanban_delivery as _delivery_mod
        order_id = _delivery_mod.contract_field(body or "", "order_id").strip()
    except Exception:
        order_id = ""
    if order_id:
        parts.append(f"order_id={order_id}")
    parts.append(f"run_id={run_id}")
    parts.append(f"evidence_source=native.acceptance_passed.run_{run_id}")
    return "|".join(parts)


def _delivery_evidence_record(
    acceptance: Optional[dict], task_id: str, run_id: Optional[int],
    body: str, metadata: Optional[dict],
) -> Optional[dict]:
    """Single structured evidence capture reused by existing consumers."""
    if not isinstance(acceptance, dict) or acceptance.get("gate") != "passed":
        return None
    commit = acceptance.get("tested_main_commit")
    if not (isinstance(commit, str) and re.fullmatch(r"[0-9a-f]{40}", commit)):
        return None
    if acceptance.get("tested_native_task") != task_id or not isinstance(run_id, int) or run_id <= 0:
        return None
    publish = acceptance.get("publish") or {}
    if (publish.get("status") != "published" or publish.get("sha") != commit
            or publish.get("publish") != "MAIN"):
        return None
    md = metadata if isinstance(metadata, dict) else {}
    tally = acceptance.get("test_tally")
    if isinstance(tally, dict) and (
        tally.get("passed") != tally.get("total")
        or tally.get("failed") not in (0, None)
    ):
        return None
    tally_ok = (
        isinstance(tally, dict)
        and tally.get("passed") == tally.get("total")
        and tally.get("failed") == 0
        and isinstance(tally.get("tally"), str)
    )
    commands = acceptance.get("commands") or (
        [acceptance.get("command")] if acceptance.get("command") else []
    )
    try:
        from hermes_cli import kanban_delivery as _delivery_mod
        order_id = _delivery_mod.contract_field(body or "", "order_id").strip() or None
        outcome_ref = _delivery_mod.contract_field(body or "", "outcome_ref").strip() or None
        gap_key = _delivery_mod.contract_field(body or "", "gap_key").strip() or None
        contract_version = (
            _delivery_mod.contract_field(body or "", "contract_hash").strip()
            or _delivery_mod.contract_field(body or "", "intake_contract_hash").strip()
            or None
        )
        milestone = (
            _delivery_mod.contract_field(body or "", "milestone").strip()
            or _delivery_mod.contract_field(body or "", "milestone_id").strip()
            or None
        )
    except Exception:
        order_id = None
        outcome_ref = None
        gap_key = None
        contract_version = None
        milestone = None
    changed = md.get("changed_files") or md.get("changed_paths") or md.get("artifacts")
    return {
        "schema": "AROVA-NATIVE-DELIVERY-EVIDENCE-V1",
        "task_id": task_id,
        "run_id": run_id,
        "order_id": order_id,
        "outcome_ref": outcome_ref,
        "gap_key": gap_key,
        "contract_version": contract_version,
        "milestone": milestone,
        "publish_ref": "refs/heads/main",
        "publish_commit": commit,
        "publish_at": publish.get("published_at"),
        "ancestry": "ANCESTOR",
        "test_command": " ; ".join(" ".join(str(a) for a in cmd) for cmd in commands) or None,
        "exit_code": 0,
        "passed": tally["passed"] if tally_ok else None,
        "failed": 0 if tally_ok else None,
        "total": tally["total"] if tally_ok else None,
        "test_tally": tally["tally"] if tally_ok else "UNKNOWN",
        "tally_source": tally.get("source") if tally_ok else None,
        "changed_paths": [str(p) for p in changed] if isinstance(changed, (list, tuple)) else None,
        "deployment_source": acceptance.get("deployment_source"),
        "source_sha": acceptance.get("source_sha"),
        "pass_satisfied": ["declared_tests", "publish=MAIN"],
        "remaining_gap": str(md.get("remaining_gap") or md.get("remaining") or "UNKNOWN"),
    }


def complete_task(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    result: Optional[str] = None,
    summary: Optional[str] = None,
    metadata: Optional[dict] = None,
    created_cards: Optional[Iterable[str]] = None,
    expected_run_id: Optional[int] = None,
) -> bool:
    """Transition ``running|ready -> done`` and record ``result``.

    Accepts a task that is merely ``ready`` too, so a manual CLI
    completion (``hermes kanban complete <id>``) works without requiring
    a claim/start/complete sequence.

    ``summary`` and ``metadata`` are stored on the closing run (if any)
    and surfaced to downstream children via :func:`build_worker_context`.
    When ``summary`` is omitted we fall back to ``result`` so single-run
    callers do not have to pass both. ``metadata`` is a free-form dict
    (e.g. ``{"changed_files": [...], "tests_run": [...]}``) — workers
    are encouraged to use it for structured handoff facts.

    ``created_cards`` is an optional list of task ids the completing
    worker claims to have created. Each id is verified against
    ``tasks.created_by``. If any id is phantom (does not exist or was
    not created by this worker's assignee profile), completion is blocked
    with a ``HallucinatedCardsError`` and a
    ``completion_blocked_hallucination`` event is emitted so the rejected
    attempt is auditable. When all ids verify, they are recorded on the
    ``completed`` event payload.

    After a successful completion, ``summary`` and ``result`` are scanned
    for prose references like ``t_deadbeefcafe`` that do not resolve.
    Any suspected phantom references are recorded as a
    ``suspected_hallucinated_references`` event. This pass is advisory
    and never blocks.
    """
    now = int(time.time())

    # Gate: verify created_cards BEFORE the main write txn. A rejected
    # completion still needs an auditable event, so we emit it in a
    # tiny dedicated txn, then raise. The caller is responsible for
    # surfacing HallucinatedCardsError to the worker; this function
    # never mutates task state on a phantom-card rejection.
    if created_cards:
        verified_cards, phantom_cards = _verify_created_cards(
            conn, task_id, created_cards
        )
        if phantom_cards:
            with write_txn(conn):
                _append_event(
                    conn, task_id, "completion_blocked_hallucination",
                    {
                        "phantom_cards": phantom_cards,
                        "verified_cards": verified_cards,
                        "summary_preview": (
                            (summary or result or "").strip().splitlines()[0][:200]
                            if (summary or result)
                            else None
                        ),
                    },
                )
            raise HallucinatedCardsError(phantom_cards, task_id)
    else:
        verified_cards = []

    # Gate: delivery acceptance. A card that declares its own runnable test
    # in the contract (`PASS:`) may not close unless that test really ran and
    # passed in the card's workspace. Rejection keeps the card in flight so
    # the worker fixes the real cause in the same run — there is no timer,
    # no repair episode and no second scheduler involved.
    acceptance: Optional[dict] = None
    receipt_run_id = None
    try:
        from hermes_cli import kanban_delivery as _delivery
    except Exception:  # pragma: no cover - import path is always available
        _delivery = None
    if _delivery is not None and _delivery.acceptance_enabled():
        row = conn.execute(
            "SELECT id, title, status, body, workspace_path, current_run_id FROM tasks WHERE id = ?",
            (task_id,),
        ).fetchone()
        if row is not None and row["status"] == "running":
            receipt_run_id = row["current_run_id"]
            try:
                acceptance = _delivery.evaluate_completion(
                    row["body"] or "",
                    row["workspace_path"],
                    delivery_receipt=result,
                    task_id=task_id,
                    run_id=receipt_run_id,
                    order_id=(
                        _delivery.contract_field(row["body"] or "", "order_id").strip()
                        or None
                    ),
                )
                _check_receipt_handoff(conn, row, acceptance)
                _verify_native_main_receipt(row, acceptance)
            except _delivery.DeliveryEvidenceError as ded:
                with write_txn(conn):
                    _append_event(
                        conn, task_id, "completion_blocked_acceptance",
                        {
                            "code": ded.code,
                            "command": ded.command,
                            "output_tail": (ded.output or "")[-4000:],
                            "repair_targets": getattr(ded, "repair_targets", []),
                            "body_sha256": hashlib.sha256((row["body"] or "").encode()).hexdigest(),
                        },
                        run_id=receipt_run_id,
                    )
                raise

    # Persist the minimal construction receipt (implemented / artifacts /
    # version / tests / remaining / next) into the native task body. The
    # projection in order_pool.py reads exactly this line; without a producer
    # it stayed UNKNOWN forever even when the worker had reported the facts.
    _receipt = _material_section_for_completion(
        summary=summary, result=result, metadata=metadata,
    )
    _body_row = conn.execute(
        "SELECT body FROM tasks WHERE id = ?", (task_id,)
    ).fetchone()
    _existing_body = (_body_row["body"] if _body_row is not None else "") or ""
    _append_receipt = bool(
        _receipt and "material_section " not in _existing_body.lower()
    )

    with write_txn(conn):
        tested_commit = (acceptance or {}).get("tested_main_commit")
        if (
            tested_commit
            and (acceptance or {}).get("tested_native_task") == task_id
            and receipt_run_id is not None
        ):
            # Scope evidence to the originally tested Run and contract even
            # when the caller uses the compatible unfenced completion form.
            active = conn.execute(
                "SELECT t.body, t.workspace_path FROM tasks t "
                "JOIN task_runs r ON r.id = t.current_run_id AND r.task_id = t.id "
                "WHERE t.id = ? AND t.current_run_id = ? "
                "AND t.status = 'running' AND r.status = 'running'",
                (task_id, receipt_run_id),
            ).fetchone()
            tokens = {
                token.split("=", 1)[0]
                for token in (result or "").replace("|", " ").split()
                if "=" in token
            }
            if (
                active is not None
                and (expected_run_id is None or expected_run_id == receipt_run_id)
                and active["body"] == row["body"]
                and active["workspace_path"] == row["workspace_path"]
                and tokens.isdisjoint({"publish_ref", "publish_commit", "publish_at", "test"})
            ):
                receipt = _canonical_delivery_receipt(acceptance, task_id, receipt_run_id, row["body"])
                if receipt:
                    result = f"{result}\n{receipt}" if result else receipt
        adoption = (acceptance or {}).get("adoption")
        adoption_line = (
            _adoption_receipt_line(adoption) if isinstance(adoption, dict) else ""
        )
        if adoption_line and receipt_run_id is not None:
            # Same Run/contract/workspace scoping as the publication receipt,
            # but the source commit is never reattributed to this order.
            active = conn.execute(
                "SELECT t.body, t.workspace_path FROM tasks t "
                "JOIN task_runs r ON r.id = t.current_run_id AND r.task_id = t.id "
                "WHERE t.id = ? AND t.current_run_id = ? "
                "AND t.status = 'running' AND r.status = 'running'",
                (task_id, receipt_run_id),
            ).fetchone()
            tokens = {
                token.split("=", 1)[0]
                for token in (result or "").replace("|", " ").split()
                if "=" in token
            }
            if (
                active is not None
                and (expected_run_id is None or expected_run_id == receipt_run_id)
                and active["body"] == row["body"]
                and active["workspace_path"] == row["workspace_path"]
                and tokens.isdisjoint({"publish_ref", "publish_commit", "publish_at"})
            ):
                kept = "\n".join(
                    line
                    for line in (result or "").splitlines()
                    if "adopt_ref=" not in line
                ).strip()
                result = f"{kept}\n{adoption_line}" if kept else adoption_line
        if expected_run_id is None:
            cur = conn.execute(
                """
                UPDATE tasks
                   SET status       = 'done',
                       result       = ?,
                       body         = CASE WHEN ? THEN coalesce(body, '') || char(10) || ? ELSE body END,
                       completed_at = ?,
                       claim_lock   = NULL,
                       claim_expires= NULL,
                       worker_pid   = NULL
                 WHERE id = ?
                   AND status IN ('running', 'ready', 'blocked')
                """,
                (result, 1 if _append_receipt else 0, _receipt, now, task_id),
            )
        else:
            cur = conn.execute(
                """
                UPDATE tasks
                   SET status       = 'done',
                       result       = ?,
                       body         = CASE WHEN ? THEN coalesce(body, '') || char(10) || ? ELSE body END,
                       completed_at = ?,
                       claim_lock   = NULL,
                       claim_expires= NULL,
                       worker_pid   = NULL
                 WHERE id = ?
                   AND status IN ('running', 'ready', 'blocked')
                   AND current_run_id = ?
                """,
                (result, 1 if _append_receipt else 0, _receipt, now, task_id,
                 int(expected_run_id)),
            )
        if cur.rowcount != 1:
            return False
        # Persist the same proven evidence on the closing Run so consumers
        # that read task_runs.metadata can reuse it without re-running tests.
        if isinstance(metadata, dict):
            _run_evidence = _delivery_evidence_record(
                acceptance, task_id, receipt_run_id, row["body"], metadata,
            )
            if _run_evidence is not None:
                metadata = {**metadata, "delivery_evidence": _run_evidence}
        # Persist the acceptance audit event atomically with the successful
        # completion and at most once per (task, run, kind). A rejected or
        # duplicate completion attempt can therefore never emit a second
        # acceptance_passed event for the same Run.
        if receipt_run_id is not None and acceptance is not None:
            if acceptance.get("gate") == "passed":
                event_kind = "acceptance_passed"
                commands = acceptance.get("commands") or (
                    [acceptance.get("command")] if acceptance.get("command") else []
                )
                event_payload = {
                    "command": acceptance.get("command"),
                    "commands": commands,
                    "gate": "passed",
                    "tests": acceptance.get("tests") or {
                        "status": "passed", "commands": commands,
                    },
                }
                if acceptance.get("publish") is not None:
                    event_payload["publish"] = acceptance.get("publish")
                if acceptance.get("tested_main_commit"):
                    event_payload["tested_main_commit"] = acceptance.get("tested_main_commit")
                if acceptance.get("tested_native_task"):
                    event_payload["tested_native_task"] = acceptance.get("tested_native_task")
                if acceptance.get("adoption"):
                    event_payload["adoption"] = acceptance.get("adoption")
                if acceptance.get("deployment_source"):
                    event_payload["deployment_source"] = acceptance.get("deployment_source")
                    event_payload["source_sha"] = acceptance.get("source_sha")
                structured = _delivery_evidence_record(
                    acceptance, task_id, receipt_run_id, row["body"], metadata,
                )
                if structured is not None:
                    event_payload["delivery_evidence"] = structured
            else:
                event_kind = "acceptance_not_applicable"
                event_payload = acceptance
            existing_event = conn.execute(
                "SELECT 1 FROM task_events WHERE task_id = ? AND run_id IS ? "
                "AND kind = ? LIMIT 1",
                (task_id, receipt_run_id, event_kind),
            ).fetchone()
            if existing_event is None:
                _append_event(
                    conn, task_id, event_kind, event_payload,
                    run_id=receipt_run_id,
                )
        run_id = _end_run(
            conn, task_id,
            outcome="completed", status="done",
            summary=summary if summary is not None else result,
            metadata=metadata,
        )
        # If complete_task was called on a never-claimed task (ready or
        # blocked → done with no run in flight), synthesize a
        # zero-duration run so the handoff fields are persisted in
        # attempt history instead of silently lost.
        if run_id is None and (summary or metadata or result):
            run_id = _synthesize_ended_run(
                conn, task_id,
                outcome="completed",
                summary=summary if summary is not None else result,
                metadata=metadata,
            )
        # Carry the handoff summary in the event payload so gateway
        # notifiers and dashboard WS consumers can render it without a
        # second SQL round-trip. First line only, 400 char cap — the
        # full summary stays on the run row.
        ev_summary = (summary if summary is not None else result) or ""
        ev_summary = ev_summary.strip().splitlines()[0][:400] if ev_summary else ""
        completed_payload: dict = {
            "result_len": len(result) if result else 0,
            "summary": ev_summary or None,
        }
        _event_section = (
            _receipt if _append_receipt
            else _material_section_from_body(_existing_body)
        )
        if _event_section:
            completed_payload["material_section"] = _event_section
        if verified_cards:
            completed_payload["verified_cards"] = verified_cards
        # Carry artifact paths in the event payload so the gateway
        # notifier can upload them as native attachments alongside the
        # completion message. Workers pass these via
        # ``kanban_complete(artifacts=[...])`` which stashes the list in
        # ``metadata["artifacts"]`` — we promote it onto the event so
        # consumers don't have to fetch the run row to find it.
        if isinstance(metadata, dict):
            md_artifacts = metadata.get("artifacts")
            if isinstance(md_artifacts, (list, tuple)):
                cleaned_artifacts = [
                    str(p).strip() for p in md_artifacts if isinstance(p, str) and str(p).strip()
                ]
                if cleaned_artifacts:
                    completed_payload["artifacts"] = cleaned_artifacts
        _append_event(
            conn, task_id, "completed",
            completed_payload,
            run_id=run_id,
        )
    # Prose-scan the summary + result for t_<hex> references that do
    # not resolve. Advisory — does not block the completion. Runs in
    # its own txn so the completion itself is already durable by the
    # time we emit the warning.
    scan_text = " ".join(filter(None, [summary, result]))
    if scan_text:
        phantom_refs = _scan_prose_for_phantom_ids(conn, scan_text)
        # Drop any phantom refs that were already flagged as verified
        # above (shouldn't happen — verified means they exist — but
        # belt-and-suspenders).
        phantom_refs = [p for p in phantom_refs if p not in set(verified_cards)]
        if phantom_refs:
            with write_txn(conn):
                _append_event(
                    conn, task_id, "suspected_hallucinated_references",
                    {
                        "phantom_refs": phantom_refs,
                        "source": "completion_summary",
                    },
                    run_id=run_id,
                )
    # Successful completion — wipe the consecutive-failures counter.
    # Failure history stays on the event log for audit; the counter
    # just tracks "is there a current pathology the breaker should
    # care about", and a success resets that question.
    _clear_failure_counter(conn, task_id)
    # Recompute ready status for dependents (separate txn so children see done).
    recompute_ready(conn)
    # Clean up the scratch workspace and any stale tmux session for the worker.
    _cleanup_workspace(conn, task_id)
    _done_task = get_task(conn, task_id)
    # A real successful run proves the profile is usable again; clear any
    # quota-wall cooldown recorded by a prior failed attempt.
    if _done_task and _done_task.assignee:
        clear_provider_quota_cooldown(_done_task.assignee)
        # Elastic concurrency evidence counts ONLY dispatcher-spawned worker
        # runs (the worker process carries HERMES_KANBAN_TASK == its task id).
        # Administrative order closures from a bare CLI call must never look
        # like clean capacity evidence and ratchet a bucket level up.
        if str(os.environ.get("HERMES_KANBAN_TASK") or "").strip() == str(_done_task.id):
            try:
                from hermes_cli import elastic_concurrency as _elastic

                _elastic.note_clean_completion(_done_task.assignee)
            except Exception:
                pass
    _fire_kanban_lifecycle_hook(
        "kanban_task_completed",
        task_id,
        board=get_current_board(),
        assignee=_done_task.assignee if _done_task else None,
        run_id=run_id,
        summary=(summary if summary is not None else result),
    )
    return True


# ---------------------------------------------------------------------------
# Workspace / tmux cleanup
# ---------------------------------------------------------------------------

def _is_managed_scratch_path(p: Path) -> bool:
    """Return True iff *p* is a strict descendant of a kanban-managed scratch root.

    A managed root is exclusively a ``workspaces/`` directory — never the
    broader kanban home, a board root, or sibling subtrees like ``logs/`` or
    ``boards/<slug>/`` itself. Allowed roots:

    * ``HERMES_KANBAN_WORKSPACES_ROOT`` when set (worker-side override
      injected by the dispatcher).
    * ``<kanban_home>/kanban/workspaces`` — legacy default-board scratch root.
    * ``<kanban_home>/kanban/boards/<slug>/workspaces`` for each board slug
      that currently exists on disk.

    The check requires strict descendancy: a path equal to one of these
    roots is NOT managed (deleting the workspaces root would wipe every
    task's scratch dir at once), and a path that resolves to ``<kanban_home>
    /kanban`` itself, ``<kanban_home>/kanban/logs``, or
    ``<kanban_home>/kanban/boards/<slug>`` is rejected because those
    subtrees hold Hermes' own DB, metadata, and logs, not task workspaces.

    Used by :func:`_cleanup_workspace` to refuse to ``shutil.rmtree`` paths
    outside Hermes-managed storage. A board ``default_workdir`` pointing at a
    real source tree can otherwise pair with ``workspace_kind='scratch'`` and
    cause task completion to delete user data (#28818).
    """
    try:
        p_abs = p.resolve(strict=False)
    except OSError:
        return False
    roots: list[Path] = []
    override = os.environ.get("HERMES_KANBAN_WORKSPACES_ROOT", "").strip()
    if override:
        try:
            roots.append(Path(override).expanduser().resolve(strict=False))
        except OSError:
            pass
    try:
        home = kanban_home()
    except OSError:
        home = None
    if home is not None:
        try:
            roots.append((home / "kanban" / "workspaces").resolve(strict=False))
        except OSError:
            pass
        try:
            boards_parent = (home / "kanban" / "boards").resolve(strict=False)
        except OSError:
            boards_parent = None
        if boards_parent is not None:
            try:
                entries = list(boards_parent.iterdir())
            except OSError:
                entries = []
            for entry in entries:
                try:
                    if not entry.is_dir():
                        continue
                except OSError:
                    continue
                try:
                    roots.append((entry / "workspaces").resolve(strict=False))
                except OSError:
                    continue
    for root in roots:
        if p_abs == root:
            continue
        try:
            if p_abs.is_relative_to(root):
                return True
        except ValueError:
            continue
    return False


def _cleanup_workspace(conn: sqlite3.Connection, task_id: str) -> None:
    """Remove a task's scratch workspace dir and kill its stale tmux session.

    Called from :func:`complete_task` after the DB transaction commits.
    Best-effort — any error is swallowed so cleanup never blocks task completion.
    Only ``scratch`` workspaces are removed; ``worktree`` and ``dir`` workspaces
    are intentionally preserved.
    """
    try:
        row = conn.execute(
            "SELECT workspace_kind, workspace_path FROM tasks WHERE id = ?",
            (task_id,),
        ).fetchone()
        if not row:
            return
        kind: Optional[str] = row["workspace_kind"]
        path: Optional[str] = row["workspace_path"]
        if kind != "scratch" or not path:
            # This task's own workspace isn't a removable scratch dir, but its
            # completion may still unblock a deferred parent scratch cleanup
            # (e.g. a 'dir' child whose scratch parent was waiting on it). #33774
            _try_cleanup_parent_workspaces(conn, task_id)
            return
        # Check if this task has children that still need the workspace.
        # If any child is not yet done/archived, defer cleanup so the
        # child can read handoff artifacts from the scratch dir (#33774).
        _active_children = conn.execute(
            "SELECT 1 FROM task_links l "
            "JOIN tasks t ON t.id = l.child_id "
            "WHERE l.parent_id = ? AND t.status NOT IN ('done', 'archived', 'failed', 'cancelled') "
            "LIMIT 1",
            (task_id,),
        ).fetchone()
        if _active_children:
            _log.debug(
                "Deferring scratch workspace cleanup for task %s: "
                "active children still need workspace at %s",
                task_id, path,
            )
            return
        import shutil
        wp = Path(path)
        if wp.is_dir():
            # Containment guard (#28818): a board's ``default_workdir`` can
            # pair ``workspace_kind='scratch'`` with a user-supplied path
            # pointing at a real source tree. Without this check, task
            # completion would unconditionally ``shutil.rmtree`` that path
            # and silently delete the user's source data.
            if _is_managed_scratch_path(wp):
                shutil.rmtree(wp, ignore_errors=True)
                _log.debug("Removed scratch workspace: %s", wp)
            else:
                _log.warning(
                    "Refusing to remove out-of-scratch workspace for task %s: %s "
                    "(workspace_kind='scratch' but path is outside any "
                    "kanban-managed workspaces root)",
                    task_id, wp,
                )
        # Also kill the tmux session for the worker that owned this task,
        # if the tmux session is now dead (worker process exited).
        _cleanup_worker_tmux(conn, task_id)
        # After cleaning up this task's workspace, check if any parent
        # tasks now have all children done — their deferred cleanup can
        # proceed (#33774).
        _try_cleanup_parent_workspaces(conn, task_id)
    except Exception:
        pass  # best-effort — never block completion


def _try_cleanup_parent_workspaces(conn: sqlite3.Connection, task_id: str) -> None:
    """Clean up parent scratch workspaces now that *task_id* completed.

    When a parent task's cleanup was deferred because it had active children,
    this function is called after each child completes.  If all children of a
    parent are now done/archived/failed/cancelled, the parent's scratch
    workspace is removed (#33774).
    """
    try:
        parents = conn.execute(
            "SELECT parent_id FROM task_links WHERE child_id = ?",
            (task_id,),
        ).fetchall()
        for (parent_id,) in parents:
            row = conn.execute(
                "SELECT workspace_kind, workspace_path FROM tasks WHERE id = ?",
                (parent_id,),
            ).fetchone()
            if not row or row["workspace_kind"] != "scratch" or not row["workspace_path"]:
                continue
            # Check if ALL children of this parent are terminal
            active = conn.execute(
                "SELECT 1 FROM task_links l "
                "JOIN tasks t ON t.id = l.child_id "
                "WHERE l.parent_id = ? AND t.status NOT IN ('done', 'archived', 'failed', 'cancelled') "
                "LIMIT 1",
                (parent_id,),
            ).fetchone()
            if active:
                continue  # still has active children
            # All children done — safe to clean up parent workspace
            import shutil
            wp = Path(row["workspace_path"])
            if wp.is_dir() and _is_managed_scratch_path(wp):
                shutil.rmtree(wp, ignore_errors=True)
                _log.debug("Deferred cleanup: removed parent %s scratch workspace: %s", parent_id, wp)
    except Exception:
        pass  # best-effort


def _cleanup_worker_tmux(conn: sqlite3.Connection, task_id: str) -> None:
    """Kill the tmux session associated with a task's assignee, if dead."""
    try:
        row = conn.execute(
            "SELECT assignee FROM tasks WHERE id = ?", (task_id,)
        ).fetchone()
        if not row or not row["assignee"]:
            return
        assignee: str = row["assignee"]
        # Workers named swarm1-12 use tmux sessions named swarm-swarm1 etc.
        session = f"swarm-{assignee}"
        # Check if session exists and pane is dead before killing
        out = subprocess.run(
            ["tmux", "list-panes", "-t", session, "-F", "#{pane_dead}"],
            capture_output=True, text=True, timeout=5,
        )
        if out.stdout.strip() == "1":
            subprocess.run(
                ["tmux", "kill-session", "-t", session],
                capture_output=True, timeout=5,
            )
            _log.debug("Killed stale tmux session: %s", session)
    except Exception:
        pass  # best-effort — never block completion


# ---------------------------------------------------------------------------
# First-use tip for scratch workspaces
# ---------------------------------------------------------------------------
#
# Scratch workspaces are intentionally ephemeral — ``_cleanup_workspace``
# removes them as soon as ``complete_task`` runs.  New users often don't
# realize that and lose worker output (community report, May 2026).  The
# behavior is right; the lack of warning is the bug.
#
# On the FIRST scratch workspace materialization across the whole install
# we:
#   1. Log a warning line on the dispatcher logger.
#   2. Append a ``tip_scratch_workspace`` event on the task so it's visible
#      via ``hermes kanban show <id>`` and the dashboard.
#   3. Touch a sentinel file under ``kanban_home() / '.scratch_tip_shown'``
#      so we don't repeat the tip — once you know, you know.
#
# Scope is per-install, not per-board: a user creating a second board
# already learned the lesson on board #1.

_SCRATCH_TIP_SENTINEL_NAME = ".scratch_tip_shown"

_SCRATCH_TIP_MESSAGE = (
    "scratch workspaces are ephemeral — they're deleted when the task "
    "completes. Use --workspace worktree: (git worktree) or "
    "--workspace dir:/abs/path (existing dir) to preserve worker output."
)


def _scratch_tip_sentinel_path() -> Path:
    """Path to the per-install scratch-workspace-tip sentinel file."""
    return kanban_home() / _SCRATCH_TIP_SENTINEL_NAME


def _scratch_tip_shown() -> bool:
    """True iff the scratch-workspace tip has already been emitted on this
    install. Best-effort — any error means we re-emit, which is the safer
    failure mode for a help message."""
    try:
        return _scratch_tip_sentinel_path().exists()
    except OSError:
        return False


def _mark_scratch_tip_shown() -> None:
    """Touch the sentinel so future scratch workspaces stay silent.

    Best-effort: a failure here just means the tip might appear once more,
    which is preferable to crashing dispatch over a help message.
    """
    try:
        path = _scratch_tip_sentinel_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        path.touch(exist_ok=True)
    except OSError:
        pass


def _maybe_emit_scratch_tip(
    conn: sqlite3.Connection,
    task_id: str,
    workspace_kind: Optional[str],
) -> None:
    """Emit the first-use scratch-workspace tip exactly once per install.

    Called from the dispatcher right after a scratch workspace is
    materialized. No-op for ``worktree`` / ``dir`` workspaces (they're
    preserved by design) and no-op after the sentinel exists.
    """
    if (workspace_kind or "scratch") != "scratch":
        return
    if _scratch_tip_shown():
        return
    try:
        _log.warning("kanban: %s (task %s)", _SCRATCH_TIP_MESSAGE, task_id)
        with write_txn(conn):
            _append_event(
                conn, task_id, "tip_scratch_workspace",
                {"message": _SCRATCH_TIP_MESSAGE},
            )
    except Exception:
        # Best-effort — never block the spawn loop over a help message.
        pass
    finally:
        _mark_scratch_tip_shown()


def edit_completed_task_result(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    result: str,
    summary: Optional[str] = None,
    metadata: Optional[dict] = None,
) -> bool:
    """Backfill the user-visible result for an already completed task."""
    handoff_summary = summary if summary is not None else result
    with write_txn(conn):
        row = conn.execute(
            "SELECT status FROM tasks WHERE id = ?", (task_id,),
        ).fetchone()
        if not row or row["status"] != "done":
            return False
        conn.execute(
            "UPDATE tasks SET result = ? WHERE id = ?",
            (result, task_id),
        )
        run = conn.execute(
            """
            SELECT id FROM task_runs
             WHERE task_id = ?
               AND outcome = 'completed'
             ORDER BY COALESCE(ended_at, started_at, 0) DESC, id DESC
             LIMIT 1
            """,
            (task_id,),
        ).fetchone()
        run_id = int(run["id"]) if run else None
        if run_id is None:
            run_id = _synthesize_ended_run(
                conn, task_id,
                outcome="completed",
                summary=handoff_summary,
                metadata=metadata,
            )
        else:
            conn.execute(
                "UPDATE task_runs SET summary = ? WHERE id = ?",
                (handoff_summary, run_id),
            )
            if metadata is not None:
                # Native run identity (AROVA #590): merge caller metadata
                # with the existing identity record instead of clobbering it.
                prior = conn.execute(
                    "SELECT metadata FROM task_runs WHERE id = ?",
                    (run_id,),
                ).fetchone()
                prior_meta = {}
                if prior and prior["metadata"]:
                    try:
                        parsed = json.loads(prior["metadata"])
                    except Exception:
                        parsed = None
                    if isinstance(parsed, dict):
                        prior_meta = parsed
                merged_meta = dict(prior_meta)
                if isinstance(metadata, dict):
                    merged_meta.update(metadata)
                conn.execute(
                    "UPDATE task_runs SET metadata = ? WHERE id = ?",
                    (json.dumps(merged_meta, ensure_ascii=False), run_id),
                )
        ev_summary = (
            handoff_summary.strip().splitlines()[0][:400]
            if handoff_summary else ""
        )
        _append_event(
            conn, task_id, "edited",
            {
                "fields": (
                    ["result", "summary"]
                    + (["metadata"] if metadata is not None else [])
                ),
                "result_len": len(result) if result else 0,
                "summary": ev_summary or None,
            },
            run_id=run_id,
        )
    return True



DOT_REPAIR_EVIDENCE_ONLY = frozenset(
    {"", "NONE", "UNKNOWN", "NO_EVIDENCE", "EVIDENCE_GAP"}
)
DOT_REPAIR_REAL_DEFECTS = frozenset(
    {
        "DECLARED_PATH_NOT_IN_COMMIT",
        "DECLARED_PATH_MISSING",
        "COMMIT_NOT_ON_REF",
        "DELIVERY_CONTRACT_MISMATCH",
    }
)


def verify_dot_rework_evidence(
    conn: sqlite3.Connection,
    task_id: str,
    dot_evidence: Optional[dict],
    authorization: Optional[dict],
    *,
    trusted_actors,
) -> Optional[str]:
    """Execution-entry verification of a DOT REPAIR and its authorization.

    Candidate filtering (``taskReworkEligibility`` / gap scan) is NOT authority.
    The execution entry itself must prove that a real DOT consumer recorded a
    genuine failure verdict for THIS card, and that a trusted actor was granted
    a bounded, in-domain mandate by a real native order. Any missing or
    self-asserted field fails closed; no raw-SQL bypass is accepted.
    """
    if not isinstance(dot_evidence, dict):
        return "reopen-for-rework requires DOT_REPAIR evidence object"
    if not isinstance(authorization, dict):
        return "reopen-for-rework requires a trusted authorization object"

    verdict = str(dot_evidence.get("verdict", "")).upper()
    defect = str(dot_evidence.get("defect", "")).upper()
    if verdict != "REPAIR":
        return f"DOT verdict is {verdict!r}, not REPAIR; refuse reopen"
    if defect in DOT_REPAIR_EVIDENCE_ONLY or defect not in DOT_REPAIR_REAL_DEFECTS:
        return f"DOT defect {defect!r} is not a real failure; refuse reopen"
    if dot_evidence.get("source_task") != task_id:
        return "DOT evidence names a different source_task; refuse cross-card reopen"
    contract = conn.execute(
        "SELECT body FROM tasks WHERE id = ?", (task_id,)
    ).fetchone()
    if contract is None:
        return "DOT evidence source_task is not a real card"
    contract_body = contract["body"] or ""
    if str(dot_evidence.get("gap_key") or "") not in contract_body:
        return "DOT evidence gap_key is outside the original card contract"
    gap_key = str(dot_evidence.get("gap_key") or "").strip()
    if not gap_key:
        return "DOT evidence has no gap_key"
    paths = dot_evidence.get("allowed_paths")
    if not isinstance(paths, list) or not paths or not all(
        isinstance(p, str) and p.strip() for p in paths
    ):
        return "DOT evidence has no concrete allowed_paths"
    outside = [p for p in paths if p not in contract_body]
    if outside:
        return (
            "DOT evidence write domain exceeds the original card contract: "
            + ", ".join(outside)
        )
    base_sha = str(dot_evidence.get("base_sha") or "")
    if not re.fullmatch(r"[0-9a-f]{7,40}", base_sha):
        return "DOT evidence base_sha is not a git SHA"

    # The verdict must be backed by a REAL recorded DOT consumer run/event on
    # this board — never by a caller-supplied object alone.
    run_id = dot_evidence.get("dot_run_id")
    run_row = None
    if run_id is not None and str(run_id).isdigit():
        run_row = conn.execute(
            "SELECT metadata, outcome FROM task_runs WHERE id = ? LIMIT 1",
            (int(run_id),),
        ).fetchone()
    event_row = conn.execute(
        """SELECT payload FROM task_events
            WHERE task_id = ? AND kind IN ('dot_repair_verdict','dot_consumed')
            ORDER BY id DESC LIMIT 1""",
        (task_id,),
    ).fetchone()
    backed = False
    for raw in (run_row["metadata"] if run_row else None,
                event_row["payload"] if event_row else None):
        try:
            meta = json.loads(raw or "{}")
        except (ValueError, TypeError):
            continue
        if (
            str(meta.get("gap_key") or "") == gap_key
            and str(meta.get("source_task") or task_id) == task_id
            and str(meta.get("verdict") or "REPAIR").upper() == "REPAIR"
            and str(meta.get("defect") or "").upper() == defect
        ):
            backed = True
            break
    if not backed:
        return "DOT REPAIR is not backed by a real recorded DOT run/event; refuse reopen"

    # Trusted authorization: actor and grantor in the allow-list, bounded scope,
    # in-domain paths, real issuing native order, not expired.
    trusted = {str(a).strip() for a in (trusted_actors or ()) if str(a).strip()}
    if not trusted:
        trusted = {"foreman-gpt"}
    grant_actor = str(authorization.get("actor") or "")
    granted_by = str(authorization.get("granted_by") or "")
    if grant_actor not in trusted or granted_by not in trusted:
        return "reopen authorization actor/grantor is not a trusted actor"
    if str(authorization.get("scope") or "") != "dot-rework":
        return "reopen authorization scope is not 'dot-rework'"
    auth_paths = authorization.get("allowed_paths")
    if not isinstance(auth_paths, list) or not set(auth_paths).issubset(set(paths)):
        return "reopen authorization paths exceed the DOT defect's write domain"
    expires = authorization.get("expires_at_ms")
    if not isinstance(expires, (int, float)) or expires <= time.time() * 1000:
        return "reopen authorization is missing or expired"
    source_order = str(authorization.get("source_order") or "")
    if not source_order:
        return "reopen authorization has no issuing native order"
    order = conn.execute(
        "SELECT status, body FROM tasks WHERE id = ? LIMIT 1", (source_order,)
    ).fetchone()
    if order is None or order["status"] not in ("done", "running"):
        return "reopen authorization issuing order is not a real terminal/active order"
    order_body = order["body"] or ""
    if gap_key not in order_body:
        return "reopen authorization issuing order does not carry this gap_key"
    return None


def reopen_task_rework(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    actor: str,
    reason: str,
    dot_evidence: Optional[dict],
    authorization: Optional[dict],
    trusted_actors=None,
    allowed_write_domain: Optional[str] = None,
    max_rework_depth: int = 3,
    dry_run: bool = False,
) -> tuple[bool, Optional[str]]:
    """Legally re-open an already-``done`` task for rework, in-lifecycle.

    A delivered card can fail real acceptance after it was closed (e.g. a
    DOT review proves the declared path was never in the completion
    commit). The honest recovery is to resume the SAME card - preserving
    its id, assignee, idempotency key, result/summary artefacts, task
    links and full run history - rather than minting a duplicate order or
    editing state with raw SQL.

    Caller contract (who may trigger): ONLY the authorized DOT rework
    consumer, after a `REPAIR` verdict names this card and eligibility was
    proven. This function is not an arbitrary reopen switch: it applies
    the same guards independently so a rogue caller cannot reopen a
    random Done card.

    Guards, all checked BEFORE any write:
      * ``status == 'done'`` and a non-empty delivered ``result``;
      * non-empty ``actor`` and ``reason`` (audit provenance);
      * optional ``allowed_write_domain``: the task body must name it,
        so rework stays inside the original contract's write domain;
      * no in-flight / unfinished run (unknown effect -> refuse, never
        silently stack a second worker on top of a live one);
      * parent dependencies either satisfied (terminal) or explicitly
        forced by the caller, mirroring ``promote_task``;
      * rework depth below ``max_rework_depth`` (no infinite loops).

    The whole state change is one IMMEDIATE transaction. A closed
    ``outcome='reopened'`` run row is the lifecycle boundary marker; the
    prior ``completed`` run, links and result are left untouched.
    ``dry_run=True`` validates without mutating anything.
    """
    if not (actor or "").strip():
        return False, "reopen-for-rework requires a non-empty actor"
    if not (reason or "").strip():
        return False, "reopen-for-rework requires a non-empty reason"
    # Execution-entry gate: real DOT failure evidence + trusted authorization.
    verify_err = verify_dot_rework_evidence(
        conn, task_id, dot_evidence, authorization,
        trusted_actors=trusted_actors,
    )
    if verify_err:
        return False, verify_err

    idem_key = json.dumps(
        {
            "gap_key": str(dot_evidence.get("gap_key") or ""),
            "defect": str(dot_evidence.get("defect") or ""),
            "dot_run_id": dot_evidence.get("dot_run_id"),
        },
        sort_keys=True,
    )
    # Idempotence comes BEFORE the done-only check: a replay after the card was
    # reopened must be a no-op, not a "not done" error or a second cycle.
    last_reopen = conn.execute(
        """SELECT payload FROM task_events
            WHERE task_id = ? AND kind = 'reopened_for_rework'
            ORDER BY id DESC LIMIT 1""",
        (task_id,),
    ).fetchone()
    if last_reopen:
        try:
            last_payload = json.loads(last_reopen["payload"] or "{}")
        except (ValueError, TypeError):
            last_payload = {}
        current = conn.execute(
            "SELECT status FROM tasks WHERE id = ?", (task_id,)
        ).fetchone()
        if (
            last_payload.get("idempotence_key") == idem_key
            and current is not None
            and current["status"] in ("ready", "running")
        ):
            return True, None

    row = conn.execute(
        """SELECT status, result, assignee, current_step_key,
                  idempotency_key, body
             FROM tasks WHERE id = ?""",
        (task_id,),
    ).fetchone()
    if row is None:
        return False, f"task {task_id} not found"
    if row["status"] != "done":
        return False, (
            f"task {task_id} is {row['status']!r}; "
            "reopen-for-rework only applies to 'done'"
        )
    if not (row["result"] or "").strip():
        return False, (
            f"task {task_id} has no delivered result; "
            "nothing to rework (use normal promote for empty cards)"
        )

    # Unknown-effect protection: never reopen while a run is still active
    # for this card. A live worker may be about to write the real result.
    live = conn.execute(
        "SELECT COUNT(*) AS n FROM task_runs "
        "WHERE task_id = ? AND status IN ('running','claimed')",
        (task_id,),
    ).fetchone()["n"]
    if live:
        return False, (
            f"task {task_id} has {live} in-flight run(s); "
            "unknown effect — refuse reopen until they settle"
        )

    # Write-domain protection: the authorized caller passes the gap's
    # allowed_paths domain; the original task body must carry it.
    if allowed_write_domain:
        if allowed_write_domain not in (row["body"] or ""):
            return False, (
                f"task {task_id} original contract does not name write domain "
                f"{allowed_write_domain!r}; refusing cross-domain reopen"
            )

    # Dependency protection: mirror promote_task — unsatisfied parents
    # block reopen so we do not resume work whose prerequisites are gone.
    parents = conn.execute(
        """SELECT t.id, t.status FROM tasks t
             JOIN task_links l ON l.parent_id = t.id
            WHERE l.child_id = ?""",
        (task_id,),
    ).fetchall()
    unsatisfied = [
        pr["id"] for pr in parents
        if pr["status"] not in ("done", "archived")
    ]
    if unsatisfied:
        return False, (
            "unsatisfied parent dependencies: " + ", ".join(unsatisfied)
        )

    prior_runs = conn.execute(
        "SELECT COUNT(*) AS n FROM task_runs WHERE task_id = ?",
        (task_id,),
    ).fetchone()["n"]
    prior_reopens = conn.execute(
        "SELECT COUNT(*) AS n FROM task_events "
        "WHERE task_id = ? AND kind = 'reopened_for_rework'",
        (task_id,),
    ).fetchone()["n"]
    if prior_reopens >= max_rework_depth:
        return False, (
            f"task {task_id} rework depth {prior_reopens} >= "
            f"limit {max_rework_depth}; refusing unbounded reopen"
        )
    if dry_run:
        return True, None

    # Idempotence under concurrency: claim the done->ready transition with
    # a CAS inside the transaction; no `return False` inside write_txn —
    # returning normally would COMMIT partial writes, so a lost CAS raises.
    now = int(time.time())
    try:
        with write_txn(conn):
            upd = conn.execute(
                """UPDATE tasks
                      SET status = 'ready', current_run_id = NULL,
                          consecutive_failures = 0, last_failure_error = NULL
                    WHERE id = ? AND status = 'done'""",
                (task_id,),
            )
            if upd.rowcount != 1:
                raise _ReopenRace(f"task {task_id} status changed during reopen")
            # Re-check concurrency/dependencies INSIDE the same IMMEDIATE txn:
            # a worker or parent may have changed between the early read and
            # the write. A changed effect fails closed and rolls the txn back.
            live_now = conn.execute(
                "SELECT COUNT(*) AS n FROM task_runs "
                "WHERE task_id = ? AND status IN ('running','claimed')",
                (task_id,),
            ).fetchone()["n"]
            if live_now:
                raise _ReopenRace(
                    f"task {task_id} gained {live_now} in-flight run during reopen"
                )
            unsat_now = conn.execute(
                """SELECT t.id FROM tasks t JOIN task_links l ON l.parent_id = t.id
                    WHERE l.child_id = ? AND t.status NOT IN ('done','archived')""",
                (task_id,),
            ).fetchall()
            if unsat_now:
                raise _ReopenRace(
                    "parent dependencies changed during reopen: "
                    + ", ".join(r["id"] for r in unsat_now)
                )

            conn.execute(
                """INSERT INTO task_runs (
                        task_id, profile, step_key,
                        status, outcome, summary, metadata,
                        started_at, ended_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    task_id,
                    row["assignee"],
                    row["current_step_key"],
                    "done",
                    "reopened",
                    reason.strip().splitlines()[0][:400],
                    json.dumps(
                        {
                            "actor": actor,
                            "reason": reason,
                            "rework_depth": prior_reopens + 1,
                            "prior_run_count": prior_runs,
                            "reopens_task_id": task_id,
                            "allowed_write_domain": allowed_write_domain,
                            "idempotence_key": idem_key,
                            "dot_run_id": dot_evidence.get("dot_run_id"),
                            "gap_key": dot_evidence.get("gap_key"),
                            "defect": dot_evidence.get("defect"),
                            "authorization_source_order": authorization.get(
                                "source_order"
                            ),
                        },
                        ensure_ascii=False,
                    ),
                    now,
                    now,
                ),
            )
            _append_event(
                conn,
                task_id,
                "reopened_for_rework",
                {
                    "actor": actor,
                    "reason": reason,
                    "rework_depth": prior_reopens + 1,
                    "prior_run_count": prior_runs,
                    "preserved_result": True,
                    "allowed_write_domain": allowed_write_domain,
                    "idempotence_key": idem_key,
                    "dot_run_id": dot_evidence.get("dot_run_id"),
                    "gap_key": dot_evidence.get("gap_key"),
                    "defect": dot_evidence.get("defect"),
                    "authorization_source_order": authorization.get("source_order"),
                },
            )
    except _ReopenRace as exc:
        return False, str(exc)
    return True, None


class _ReopenRace(Exception):
    """Internal: CAS lost during reopen; forces write_txn to roll back."""



# --- AROVA native contract amendment (PASS-only) ---

# Text fields AROVA's direct-native intake reads back from a card body
# (``scripts/arova-native-direct-intake-v0.mjs``: ``taskBodyField`` /
# ``parseTaskContractFromBody``). Order is the fingerprint's JSON key order.
_CONTRACT_TEXT_FIELDS = (
    "task_key", "GOAL", "PASS", "allowed_paths", "billing_policy", "data_scope",
    "authorization_ref", "WHO", "BOUNDARY", "RETURN", "outcome_ref", "gap_key",
    "milestone_id", "publish", "priority", "difficulty", "worker_max_turns",
    "worker_timeout_ms",
)
# Optional fields AROVA renders through ``Number()``. Only plain integers keep
# JS and Python JSON byte-identical, so anything else is refused.
_CONTRACT_NUMERIC_FIELDS = ("priority", "worker_max_turns", "worker_timeout_ms")
_CONTRACT_REQUIRED_FIELDS = ("task_key", "GOAL", "PASS", "allowed_paths")
# A card is pre-acceptance only in these columns. ``review`` waits for a
# verdict, ``done``/``archived`` are closed and any custom workflow column is
# unknown to this kernel, so all of them are refused (fail closed) instead of
# guessing that an amendment is still meaningful.
_CONTRACT_AMENDABLE_STATUSES = frozenset({"triage", "todo", "scheduled", "ready", "blocked"})
_CONTRACT_AMENDABLE_FIELDS = frozenset({"PASS", "BILLING_POLICY"})
_BILLING_POLICY_AUTHORIZED_REF = "#568/7309189798"
# Legacy no-order-id/no-ACK re-anchor: only an exact trusted Owner decision
# reference may authorize the one-time CAS re-anchor. No ACK is fabricated.
_TRUSTED_OWNER_DECISION_REFS = frozenset({"#568/7309189798"})
_BILLING_POLICY_VALUES = frozenset({"FREE_ONLY", "AUTHORIZED_SPEND"})
_CONTRACT_AMEND_EVENT = "contract_amended"
# v2 payload: chain-anchored, caller-context separated from the claimed actor.
_CONTRACT_AMEND_SCHEMA_VERSION = 2
_CONTRACT_AMEND_ACK_SCHEMA = "AROVA-NATIVE-DIRECT-INTAKE-ACK-V1"
_CONTRACT_ACK_ROOT_ENV = "AROVA_DIRECT_INTAKE_ACK_ROOT"
_PASS_MIN_CHARS = 8
_PASS_MAX_CHARS = 4000
_MAX_AUTHORIZATION_REF_CHARS = 512
PASS_AMEND_FILE_MAX_BYTES = 64 * 1024
_JS_SAFE_INT = 2 ** 53 - 1


class ContractAmendError(ValueError):
    """A PASS-only contract amendment was refused; nothing was written."""


# ECMAScript WhiteSpace + LineTerminator: exactly the set String.prototype.trim
# removes. Python's str.strip() differs on U+001C..U+001F and U+0085 (it strips
# them, JS does not) and U+FEFF (JS strips it, Python does not).
_JS_WHITESPACE = (
    "\t\n\v\f\r \u00a0\u1680"
    "\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a"
    "\u2028\u2029\u202f\u205f\u3000\ufeff"
)


def _js_trim(value: Any) -> str:
    """JS ``trimString``: only strings are trimmed; every other type reads as ''."""
    return value.strip(_JS_WHITESPACE) if isinstance(value, str) else ""


def _body_content(line: str) -> tuple[str, str]:
    """``(line without its ending, ending)`` for one line of a body."""
    for ending in ("\r\n", "\n", "\r"):
        if line.endswith(ending):
            return line[:-len(ending)], ending
    return line, ""


def _field_matches(content: str, key: str) -> bool:
    """AROVA accepts both ``key=value`` and ``key:value`` on any line."""
    return content.startswith(key + "=") or content.startswith(key + ":")


def parse_contract_body(body: Optional[str]) -> dict[str, str]:
    """Rebuild AROVA's contract text fields from a task body.

    Mirrors ``taskBodyField`` (first matching line wins, value trimmed) but
    refuses an ambiguous body: a field repeated on several lines has no
    lossless reading, so the amendment stops instead of guessing.
    """
    lines = [_body_content(line)[0] for line in (body or "").split("\n")]

    def one(key: str) -> str:
        hits = [line for line in lines if _field_matches(line, key)]
        if len(hits) > 1:
            raise ContractAmendError(
                f"contract body repeats {key!r} on {len(hits)} lines; refusing an ambiguous amendment"
            )
        return _js_trim(hits[0][len(key) + 1:]) if hits else ""

    fields = {key: one(key) for key in _CONTRACT_TEXT_FIELDS}
    if not fields["task_key"]:
        fields["task_key"] = one("task_id/work_key")
    for key in _CONTRACT_NUMERIC_FIELDS:
        raw = fields[key]
        if raw and (not re.fullmatch(r"-?[0-9]+", raw) or abs(int(raw)) > _JS_SAFE_INT):
            raise ContractAmendError(
                f"contract field {key}={raw!r} is not a JS-safe integer; "
                "a byte-compatible fingerprint is impossible"
            )
    missing = [key for key in _CONTRACT_REQUIRED_FIELDS if not fields[key]]
    if missing:
        raise ContractAmendError(
            f"body is not a complete AROVA contract (missing {', '.join(missing)})"
        )
    return fields


def _js_sort_key(value: str) -> bytes:
    """JS ``Array.sort`` compares UTF-16 code units; compare the same units."""
    return value.encode("utf-16-be", "surrogatepass")


def normalize_contract(fields: Mapping[str, str]) -> dict[str, Any]:
    """The exact object AROVA's ``contractFingerprint`` hashes, in insertion order."""
    raw_paths = fields.get("allowed_paths") or ""
    values = raw_paths if isinstance(raw_paths, (list, tuple)) else str(raw_paths).split(",")
    allowed_paths = sorted({_js_trim(p) for p in values if _js_trim(p)}, key=_js_sort_key)
    norm: dict[str, Any] = {
        "task_key": _js_trim(fields.get("task_key")),
        "GOAL": _js_trim(fields.get("GOAL")),
        "PASS": _js_trim(fields.get("PASS")),
        "allowed_paths": allowed_paths,
        "billing_policy": _js_trim(fields.get("billing_policy")) or "AUTHORIZED_SPEND",
        "data_scope": _js_trim(fields.get("data_scope")) or "ORDINARY_NON_SENSITIVE",
        "authorization_ref": _js_trim(fields.get("authorization_ref")),
        "WHO": _js_trim(fields.get("WHO")),
        "BOUNDARY": _js_trim(fields.get("BOUNDARY")),
        "RETURN": _js_trim(fields.get("RETURN")),
    }
    for key in ("outcome_ref", "gap_key", "milestone_id", "publish"):
        value = _js_trim(fields.get(key))
        if value:
            norm[key] = value
    for key in ("priority", "difficulty", "worker_max_turns", "worker_timeout_ms"):
        value = _js_trim(fields.get(key))
        if value:
            norm[key] = value if key == "difficulty" else int(value)
    return norm


def _js_json(value: Any) -> str:
    """``JSON.stringify`` for the fingerprint object: compact, raw unicode, insertion order."""
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def contract_fingerprint(fields: Mapping[str, str]) -> str:
    """AROVA ``contractFingerprint`` sha256, byte-compatible with the intake script."""
    return hashlib.sha256(_js_json(normalize_contract(fields)).encode("utf-8")).hexdigest()


def _is_contract_hash(value: Any) -> bool:
    return bool(re.fullmatch(r"[0-9a-f]{64}", _js_trim(value)))


def _contract_db_text(value: Any) -> str:
    """Decode a SQLite text value without letting an odd row crash the check."""
    if value is None:
        return ""
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    return str(value)


def _contract_event_payload(row: sqlite3.Row) -> Any:
    raw = row["payload"]
    if raw is None:
        return None
    text = _contract_db_text(raw)
    if not text:
        return None
    try:
        return json.loads(text)
    except (TypeError, ValueError):
        return None


def _body_field_value(body: Optional[str], key: str, *, required: bool = True) -> str:
    """Read exactly one ``key=value`` / ``key:value`` body line (fail closed)."""
    hits = [
        _body_content(line)[0] for line in (body or "").split("\n")
        if _field_matches(_body_content(line)[0], key)
    ]
    if len(hits) > 1:
        raise ContractAmendError(
            f"body has {len(hits)} {key} lines; exactly one is required"
        )
    if not hits:
        if required:
            raise ContractAmendError(
                f"body has no {key} line; contract amendment is refused"
            )
        return ""
    value = _js_trim(hits[0][len(key) + 1:])
    if required and not value:
        raise ContractAmendError(
            f"body {key} line is empty; contract amendment is refused"
        )
    return value


def _body_contract_hash(body: Optional[str], *, required: bool = True) -> str:
    """The ``contract_hash=`` line: the normalized body fingerprint anchor.

    On new dual-hash cards ``contract_hash=`` is the normalized card-body
    fingerprint and the ACK canonical hash is carried separately on
    ``intake_contract_hash=``. It is deliberately not part of
    :func:`contract_fingerprint` (the original anchor is kept after an
    amendment), so it is read separately and never treated as the current
    contract hash.
    """
    value = _body_field_value(body, "contract_hash", required=required)
    if not value and not required:
        return ""
    if not _is_contract_hash(value):
        raise ContractAmendError("body contract_hash line is not a 64 lowercase hex fingerprint")
    return value


def _body_intake_contract_hash(body: Optional[str], *, allow_legacy: bool = False) -> str:
    """The ``intake_contract_hash=`` line: the ACK canonical contract hash.

    New dual-hash cards carry it explicitly. Legacy cards created before the
    dual-hash intake fix did not carry this field; they stay read-only unless
    the caller is the explicit one-time Owner-authorized legacy re-anchor
    (``allow_legacy``, still bound to a matching ACK).
    """
    value = _body_field_value(body, "intake_contract_hash", required=False)
    if not value:
        if allow_legacy:
            return ""
        raise ContractAmendError(
            "legacy card has no intake_contract_hash anchor; contract amendment is refused (read-only)"
        )
    if not _is_contract_hash(value):
        raise ContractAmendError(
            "body intake_contract_hash line is not a 64 lowercase hex fingerprint"
        )
    return value


def _contract_ack_root(ack_root: Optional[str] = None) -> Path:
    """Trusted AROVA direct-intake ACK root (never caller-content authority)."""
    if ack_root:
        return Path(ack_root).expanduser()
    override = os.environ.get(_CONTRACT_ACK_ROOT_ENV, "").strip()
    if override:
        return Path(override).expanduser()
    return kanban_home() / "arova-native-direct-intake" / "acks"


def _verify_contract_ack(
    task_id: str,
    body: str,
    fields: Mapping[str, str],
    authorization: str,
    *,
    ack_root: Optional[str] = None,
    legacy_single_hash: bool = False,
    require_authorization_ref: bool = True,
    legacy_contract_fingerprint: Optional[str] = None,
) -> dict[str, str]:
    """Bind body identity, dual hashes and authorization_ref to the trusted ACK.

    The ACK is the intake-produced file for the card's ``order_id``. It must
    match the task identity, normalized body fingerprint, ACK canonical hash
    and ``authorization_ref``; a missing/legacy/mismatched ACK is refused before
    any write.
    """
    try:
        order_id = _body_field_value(body, "order_id")
    except ContractAmendError:
        order_id = ""
    trusted_owner_decision_ref = (
        legacy_single_hash
        and bool(_js_trim(authorization))
        and _js_trim(authorization) in _TRUSTED_OWNER_DECISION_REFS
        and _js_trim(fields.get("authorization_ref")) == _js_trim(authorization)
    )
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,191}", order_id):
        if trusted_owner_decision_ref and not _body_intake_contract_hash(body, allow_legacy=True):
            # Legacy no-order-id/no-ACK contract card: the card carries no
            # intake ACK identity. Re-anchor is allowed only when the Owner
            # decision reference is the exact trusted authorization evidence.
            # No ACK is fabricated and no direct DB write is performed.
            anchor = _body_contract_hash(body, required=False) or (legacy_contract_fingerprint or "")
            if not _is_contract_hash(anchor):
                raise ContractAmendError(
                    "legacy no-order-id card has neither a contract_hash line nor a verified original fingerprint"
                )
            return {
                "order_id": "",
                "ack_contract_hash": anchor,
                "anchor_contract_hash": anchor,
                "legacy_single_hash": True,
                "no_order_id_reanchor": True,
            }
        raise ContractAmendError("body order_id is not a safe ACK file identifier")
    write_key = _body_field_value(body, "write_key")
    body_fingerprint = _body_contract_hash(body)
    if legacy_single_hash:
        # Legacy single-hash cards stored the ACK canonical hash in
        # ``contract_hash``; there is no separate intake anchor yet.
        intake_hash = body_fingerprint
    else:
        intake_hash = _body_intake_contract_hash(body)
    ack_path = _contract_ack_root(ack_root) / f"{order_id}.json"
    if ack_path.is_symlink() or not ack_path.is_file():
        if trusted_owner_decision_ref and not _body_intake_contract_hash(body, allow_legacy=True):
            # Legacy no-ACK card (order_id present but no ACK file): allow
            # one-time CAS re-anchor only with the exact trusted Owner
            # decision reference. No ACK is fabricated.
            anchor = _body_contract_hash(body)
            return {
                "order_id": order_id,
                "ack_contract_hash": anchor,
                "anchor_contract_hash": anchor,
                "legacy_single_hash": True,
                "no_order_id_reanchor": True,
            }
        raise ContractAmendError(
            f"trusted ACK not found for {order_id}: {ack_path}"
        )
    try:
        ack = json.loads(ack_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ContractAmendError(
            f"trusted ACK is unreadable for {order_id}: {exc}"
        ) from exc
    if not isinstance(ack, dict):
        raise ContractAmendError(f"trusted ACK for {order_id} is not a JSON object")
    ack_schema = _js_trim(ack.get("schema"))
    if ack_schema != _CONTRACT_AMEND_ACK_SCHEMA:
        raise ContractAmendError(
            f"trusted ACK schema mismatch for {order_id}: {ack_schema!r}"
        )
    pairs = (
        ("order_id", _js_trim(ack.get("order_id")), order_id, "order_id"),
        ("native_task_id", _js_trim(ack.get("native_task_id")), task_id, "native_task_id"),
        ("task_key", _js_trim(ack.get("task_key")), _js_trim(fields.get("task_key")), "task_key"),
        ("write_key", _js_trim(ack.get("write_key")), write_key, "write_key"),
        (
            "contract_hash",
            _js_trim(ack.get("contract_hash")),
            intake_hash,
            "contract_hash" if legacy_single_hash else "intake_contract_hash",
        ),
    )
    for field, actual, expected, body_label in pairs:
        if actual != expected:
            raise ContractAmendError(
                f"trusted ACK {field} does not match body {body_label}; amendment refused"
            )
    ack_fingerprint = _js_trim(ack.get("contract_fingerprint"))
    if legacy_single_hash:
        # Legacy ACKs predate the dual-hash intake and carry neither the
        # normalized fingerprint nor authorization_ref. If either is present
        # it must still agree with the body/caller; absence alone is the
        # documented legacy shape the explicit Owner-authorized mode accepts.
        if ack_fingerprint:
            if not _is_contract_hash(ack_fingerprint):
                raise ContractAmendError(
                    "trusted ACK contract_fingerprint is malformed; amendment refused"
                )
            if ack_fingerprint != contract_fingerprint(fields):
                raise ContractAmendError(
                    "trusted ACK contract_fingerprint does not match the body; amendment refused"
                )
    else:
        if not _is_contract_hash(ack_fingerprint):
            raise ContractAmendError(
                "trusted ACK has no valid normalized contract_fingerprint; legacy card is read-only"
            )
        if ack_fingerprint != body_fingerprint:
            raise ContractAmendError(
                "trusted ACK contract_fingerprint does not match body contract_hash; amendment refused"
            )
    ack_authorization = _js_trim(ack.get("authorization_ref"))
    if legacy_single_hash:
        if ack_authorization and ack_authorization != authorization:
            raise ContractAmendError(
                "authorization_ref does not match the trusted ACK authorization_ref"
            )
    else:
        if not ack_authorization and require_authorization_ref:
            raise ContractAmendError(
                "trusted ACK has no authorization_ref; amendment refused"
            )
        if ack_authorization != _js_trim(authorization):
            raise ContractAmendError(
                "authorization_ref does not match the trusted ACK authorization_ref"
            )
    return {
        "order_id": order_id,
        "ack_contract_hash": intake_hash,
        "anchor_contract_hash": body_fingerprint,
        "legacy_single_hash": bool(legacy_single_hash),
    }


def _contract_snapshot_hash(snapshot: Mapping[str, Any]) -> str:
    """``sha256(JSON.stringify(snapshot))`` exactly as AROVA consumers recompute it."""
    return hashlib.sha256(_js_json(snapshot).encode("utf-8")).hexdigest()


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _session_env_value(key: str, default: str = "") -> str:
    try:
        from gateway.session_context import get_session_env

        value = get_session_env(key, default)
        if value:
            return str(value)
    except Exception:
        pass
    return os.environ.get(key, default) or default


def _in_delegated_child_call_stack() -> bool:
    """Detect the runtime's in-process delegate child when no contextvar exists.

    This runtime predates ``agent.delegation_context``; a delegate_task child
    runs ``AIAgent.run_conversation`` inside the parent process with
    ``tools/delegate_tool.py`` on the call stack. Refuse fail-closed there too.
    """
    try:
        frame = sys._getframe(1)
        while frame is not None:
            filename = frame.f_code.co_filename.replace("\\", "/")
            if filename.endswith("/tools/delegate_tool.py") and frame.f_code.co_name in {
                "delegate_task", "_build_child_agent", "_run_single_child",
            }:
                return True
            frame = frame.f_back
    except Exception:
        return False
    return False


def _contract_amend_caller_context() -> dict[str, Any]:
    """Non-forgeable-by-argument call context recorded next to the authorization.

    ``--actor`` is caller-supplied text and never proves anything; these markers
    come from the process/context the call actually runs in.

    This runtime predates ``agent.delegation_context``; when that module is
    present it is authoritative, otherwise the dispatcher worker marker
    (``HERMES_KANBAN_TASK``), the native child platform marker
    (``HERMES_SESSION_PLATFORM`` / ``HERMES_DELEGATED_CHILD_CONTEXT``), and
    the in-process delegate_task call stack are used fail-closed.
    """
    platform = _js_trim(_session_env_value("HERMES_SESSION_PLATFORM", ""))
    try:
        # Optional module: newer runtimes carry the delegation contextvars; this
        # one may not. Imported dynamically so a missing module is a runtime
        # fallback, not a static import error.
        from importlib import import_module

        delegation_context = import_module("agent.delegation_context")
        owned_task = str(delegation_context.owned_kanban_task() or "").strip()
        delegated = bool(delegation_context.is_delegated_child_process_context())
    except Exception:
        owned_task = _js_trim(_session_env_value("HERMES_KANBAN_TASK", ""))
        delegated = bool(
            _js_trim(_session_env_value("HERMES_DELEGATED_CHILD_CONTEXT", ""))
        )
    if platform.strip().lower() in {"subagent", "child", "delegated_child"}:
        delegated = True
    if not delegated and _in_delegated_child_call_stack():
        delegated = True
    return {
        "dispatcher_owned_worker": bool(owned_task),
        "delegated_child": bool(delegated),
        "owned_kanban_task": owned_task or None,
        "os_uid": os.getuid() if hasattr(os, "getuid") else None,
    }


def _trusted_caller_profile() -> str:
    """Profile the call runs for, resolved from the runtime (not from ``--actor``)."""
    for env in ("HERMES_PROFILE_NAME", "HERMES_PROFILE"):
        value = os.environ.get(env)
        if value:
            return value
    try:
        from hermes_cli.profiles import get_active_profile_name

        return get_active_profile_name() or "unknown"
    except Exception:
        return "unknown"


def _assert_contract_amend_authorized(task_id: str) -> dict[str, Any]:
    """Fail closed for dispatcher workers and delegated children.

    A worker owns a board task for the duration of its Run; it may never
    re-contract a card (its own or another) from that context. The Owner-side
    CLI runs outside the dispatcher's task context. This is the library-level
    gate the CLI fast-fail is not.
    """
    context = _contract_amend_caller_context()
    if context["owned_kanban_task"] or context["dispatcher_owned_worker"]:
        raise ContractAmendError(
            f"process is the dispatcher-owned worker for {context['owned_kanban_task'] or task_id}; "
            "a worker cannot amend contracts (Owner-side authorization required)"
        )
    if context["delegated_child"]:
        raise ContractAmendError(
            "delegate_task child contexts cannot amend contracts (Owner-side authorization required)"
        )
    return context


def _assert_body_history_is_amendable(conn: sqlite3.Connection, task_id: str) -> None:
    """Refuse when a prior edit could have changed non-PASS contract fields.

    ``edit --body`` writes an ``edited`` event naming ``body``; the dashboard
    PATCH writes an ``edited`` event with a NULL payload; ``specify`` records
    ``changed_fields``. A NULL/unnamed payload cannot be proven harmless, so it
    is refused too (fail closed).
    """
    for row in conn.execute(
        "SELECT id, kind, payload FROM task_events WHERE task_id = ? ORDER BY id", (task_id,),
    ):
        kind = _contract_db_text(row["kind"])
        if kind not in ("edited", "specified"):
            continue
        payload = _contract_event_payload(row)
        if payload is None:
            raise ContractAmendError(
                f"task {task_id} has an untyped {kind} event (event {row['id']}); "
                "the body may have been changed outside PASS; amendment refused"
            )
        if not isinstance(payload, dict):
            raise ContractAmendError(
                f"task {task_id} has a malformed {kind} event (event {row['id']}); "
                "the body may have been changed outside PASS; amendment refused"
            )
        fields = payload.get("fields") if kind == "edited" else payload.get("changed_fields")
        if not isinstance(fields, (list, tuple)):
            raise ContractAmendError(
                f"task {task_id} has a malformed {kind} event (event {row['id']}); "
                "the body may have been changed outside PASS; amendment refused"
            )
        if "body" in fields:
            raise ContractAmendError(
                f"task {task_id} body was edited (event {row['id']}); "
                "only PASS may change before an amendment"
            )


def _verify_amendment_chain(
    conn: sqlite3.Connection,
    task_id: str,
    body: str,
    current_hash: str,
    *,
    legacy_single_hash: bool = False,
    legacy_contract_fingerprint: Optional[str] = None,
) -> str:
    """Verify the existing v2 chain reaches *body*; return the body anchor.

    Writer-side mirror of AROVA's ``contractAmendmentChain``: the card must
    carry the dual-hash anchors (``contract_hash`` body fingerprint and
    ``intake_contract_hash`` ACK canonical hash, no legacy single-hash cards),
    every event must be PASS-only with four valid hashes and identical snapshot
    key sets, pre/post contract and body hashes must be continuous, and the
    last event must describe the exact current bytes/snapshot. A legacy event
    (pre-v2 payload) cannot be extended because consumers cannot prove it
    PASS-only.
    """
    anchor = _body_contract_hash(body, required=False) or (legacy_contract_fingerprint or "")
    if not _is_contract_hash(anchor):
        raise ContractAmendError("body has no valid contract_hash anchor")
    if legacy_single_hash:
        # A verified legacy-amended chain may be extended under the same Owner
        # authorization; virgin cards keep the one-time re-anchor rule.
        first = conn.execute(
            "SELECT id, payload FROM task_events WHERE task_id = ? AND kind = ? ORDER BY id LIMIT 1",
            (task_id, _CONTRACT_AMEND_EVENT),
        ).fetchone()
        if first is None:
            return anchor
        first_payload = _contract_event_payload(first)
        if not (isinstance(first_payload, dict)
                and first_payload.get("legacy_single_hash") is True
                and first_payload.get("ack_contract_hash") == anchor):
            raise ContractAmendError(
                f"task {task_id} already has a {_CONTRACT_AMEND_EVENT} event "
                f"(event {first['id']}); the legacy re-anchor is one-time "
                "and cannot extend a chain"
            )
    intake_anchor = (
        _body_intake_contract_hash(body, allow_legacy=True) if legacy_single_hash
        else _body_intake_contract_hash(body)
    )
    previous: Optional[dict] = None
    for row in conn.execute(
        "SELECT id, payload FROM task_events WHERE task_id = ? AND kind = ? ORDER BY id",
        (task_id, _CONTRACT_AMEND_EVENT),
    ):
        payload = _contract_event_payload(row)
        if not isinstance(payload, dict) or payload.get("schema_version") != _CONTRACT_AMEND_SCHEMA_VERSION:
            raise ContractAmendError(
                f"task {task_id} has a legacy {_CONTRACT_AMEND_EVENT} event (event {row['id']}); "
                "its chain cannot be proven PASS-only, so it cannot be extended"
            )
        changed_fields = payload.get("changed_fields")
        if (not isinstance(changed_fields, list) or len(changed_fields) != 1
                or changed_fields[0] not in _CONTRACT_AMENDABLE_FIELDS):
            raise ContractAmendError(f"event {row['id']} is not a single allowed amended field; amendment refused")
        changed_field = changed_fields[0]
        snapshot_key = "billing_policy" if changed_field == "BILLING_POLICY" else "PASS"
        if changed_field == "BILLING_POLICY" and _js_trim(payload.get("authorization_ref")) != _BILLING_POLICY_AUTHORIZED_REF:
            raise ContractAmendError(f"event {row['id']} carries an unauthorized billing_policy amendment")
        pre, post = payload.get("pre_contract_hash"), payload.get("post_contract_hash")
        pre_body, post_body = payload.get("pre_body_sha256"), payload.get("post_body_sha256")
        if not all(_is_contract_hash(value) for value in (pre, post, pre_body, post_body)):
            raise ContractAmendError(f"event {row['id']} has invalid contract/body hashes")
        if pre == post:
            raise ContractAmendError(f"event {row['id']} has unchanged contract hashes")
        if payload.get("ack_contract_hash") != (anchor if (legacy_single_hash and not intake_anchor) else intake_anchor):
            raise ContractAmendError(
                f"event {row['id']} ack_contract_hash does not match the body intake_contract_hash"
            )
        if payload.get("anchor_contract_hash") != anchor:
            raise ContractAmendError(
                f"event {row['id']} anchor_contract_hash does not match the body contract_hash"
            )
        before, after = payload.get("before_contract"), payload.get("after_contract")
        if not isinstance(before, dict) or not isinstance(after, dict):
            raise ContractAmendError(f"event {row['id']} has no contract snapshots")
        if set(before.keys()) != set(after.keys()):
            raise ContractAmendError(f"event {row['id']} changed snapshot fields; amendment refused")
        if _contract_snapshot_hash(before) != pre or _contract_snapshot_hash(after) != post:
            raise ContractAmendError(f"event {row['id']} snapshots do not match its hashes")
        if before.get(snapshot_key) == after.get(snapshot_key):
            raise ContractAmendError(f"event {row['id']} changed no {changed_field} value; amendment refused")
        before_other = {k: v for k, v in before.items() if k != snapshot_key}
        after_other = {k: v for k, v in after.items() if k != snapshot_key}
        if before_other != after_other:
            # Narrow legacy re-anchor exception: a legacy single-hash card may
            # lack an authorization_ref line; the one-time re-anchor binds the
            # trusted Owner decision ref into the body. Only that exact fill
            # (empty -> event authorization_ref) is tolerated.
            if payload.get("legacy_single_hash") is True:
                allowed = dict(before_other)
                if not _js_trim(allowed.get("authorization_ref")) and _js_trim(payload.get("authorization_ref")):
                    allowed["authorization_ref"] = _js_trim(payload.get("authorization_ref"))
                if allowed != after_other:
                    raise ContractAmendError(f"event {row['id']} changed an undeclared field; amendment refused")
            else:
                raise ContractAmendError(f"event {row['id']} changed an undeclared field; amendment refused")
        if previous is None:
            # A legacy re-anchor's pre-hash is the computed body fingerprint,
            # while the card's anchor is the ACK canonical hash it was created
            # with; both were verified when the event was written.
            if pre != anchor and not (
                payload.get("legacy_single_hash") and
                (legacy_single_hash or payload.get("legacy_contract_fingerprint") == pre)
            ):
                raise ContractAmendError(
                    f"first amendment starts at {pre}, not the creation contract {anchor}; "
                    "the body was changed before it"
                )
        else:
            if pre != previous.get("post_contract_hash"):
                raise ContractAmendError(f"amendment chain is discontinuous at event {row['id']}")
            if pre_body != previous.get("post_body_sha256"):
                raise ContractAmendError(f"amendment body chain is discontinuous at event {row['id']}")
        previous = payload
    if previous is None:
        if legacy_single_hash:
            return anchor
        if current_hash != anchor:
            raise ContractAmendError(
                "current contract does not match the body's creation contract_hash; "
                "the body was changed outside the amendment path"
            )
    else:
        if previous.get("post_contract_hash") != current_hash:
            raise ContractAmendError("current contract does not continue the amendment chain")
        if previous.get("post_body_sha256") != _sha256_text(body):
            raise ContractAmendError("current body is not the bytes the amendment chain produced")
        current_snapshot = normalize_contract(parse_contract_body(body))
        if _js_json(current_snapshot) != _js_json(previous.get("after_contract")):
            raise ContractAmendError("current contract snapshot does not match the amendment chain")
    return anchor


def _replace_contract_field_line(body: str, field: str, new_value: str) -> str:
    """Rewrite ONLY one declared contract field line; every other byte is preserved."""
    lines = body.split("\n")
    hits = [i for i, line in enumerate(lines) if _field_matches(_body_content(line)[0], field)]
    if len(hits) != 1:
        raise ContractAmendError(f"body has {len(hits)} {field} lines; exactly one is required")
    index = hits[0]
    content, ending = _body_content(lines[index])
    raw = content[len(field) + 1:]
    # Preserve only characters that ECMAScript trim would remove. Python's
    # default lstrip/rstrip also remove U+001C..U+001F and U+0085, which are
    # contract data under AROVA's JavaScript fingerprint semantics.
    lead = raw[: len(raw) - len(raw.lstrip(_JS_WHITESPACE))]
    trail = raw[len(raw.rstrip(_JS_WHITESPACE)):]
    lines[index] = content[: len(field) + 1] + lead + new_value + trail + ending
    return "\n".join(lines)


def _replace_pass_line(body: str, new_pass: str) -> str:
    return _replace_contract_field_line(body, "PASS", new_pass)


def _insert_contract_field_line(body: str, key: str, value: str) -> str:
    """Add a missing ``key=value`` line to a contract body (append at end).

    Only used by the explicit one-time legacy re-anchor so the re-anchored
    dual-hash card gains the authorization_ref anchor. Existing lines and
    every other byte are preserved.
    """
    if _body_field_value(body, key, required=False):
        raise ContractAmendError(f"body already has a {key} line")
    if _js_trim(value) == "":
        raise ContractAmendError(f"{key} to write is empty")
    text = body
    if text.endswith("\n"):
        text = text[:-1]
    return text + "\n" + key + "=" + value


def _insert_intake_contract_hash(body: str, value: str) -> str:
    """Add the missing ``intake_contract_hash`` anchor after ``contract_hash``.

    Only the explicit one-time legacy re-anchor uses this. Every other byte of
    the body is preserved.
    """
    if not _is_contract_hash(value):
        raise ContractAmendError(
            "intake_contract_hash to write is not a 64 lowercase hex fingerprint"
        )
    if _body_field_value(body, "intake_contract_hash", required=False):
        raise ContractAmendError("body already has an intake_contract_hash line")
    lines = body.split("\n")
    hits = [
        i for i, line in enumerate(lines)
        if _field_matches(_body_content(line)[0], "contract_hash")
    ]
    if len(hits) != 1:
        raise ContractAmendError(
            f"body has {len(hits)} contract_hash lines; exactly one is required"
        )
    index = hits[0]
    _, ending = _body_content(lines[index])
    lines.insert(index + 1, "intake_contract_hash=" + value + ending)
    return "\n".join(lines)


def _clean_new_pass(value: Any) -> str:
    text = _js_trim(value)
    if not text:
        raise ContractAmendError("new PASS is empty")
    # The amendment input is the PASS *value*; a caller that pastes the whole
    # "PASS: ..." line must not double the label on the card.
    text = re.sub(r"^PASS\s*[:：]\s*", "", text, count=1)
    if not text:
        raise ContractAmendError("new PASS is empty")
    if "\n" in text or "\r" in text:
        raise ContractAmendError("new PASS must be a single line (the body format is line-oriented)")
    if not _PASS_MIN_CHARS <= len(text) <= _PASS_MAX_CHARS:
        raise ContractAmendError(
            f"new PASS must be {_PASS_MIN_CHARS}..{_PASS_MAX_CHARS} characters, got {len(text)}"
        )
    return text


def amend_task_pass(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    new_pass: str,
    expected_contract_hash: str,
    authorization_ref: str,
    actor: Optional[str] = None,
    ack_root: Optional[str] = None,
    legacy_single_hash: bool = False,
    field: str = "PASS",
) -> dict[str, Any]:
    """Amend exactly one declared field of a dual-hash AROVA contract card, atomically.

    The CAS key is ``(task_id, expected_contract_hash)`` where the hash is
    AROVA's normalized ``contractFingerprint`` rebuilt from the card body
    (the card's ``contract_hash`` line; the ACK canonical hash is carried on
    ``intake_contract_hash``). The amended body and a ``contract_amended`` v2
    event with before/after snapshots are written in one ``BEGIN IMMEDIATE``
    transaction, then the same row and every non-body column are read back
    before COMMIT.

    ``authorization_ref`` must exactly match both the card body and the
    trusted AROVA direct-intake ACK for the card's ``order_id``; the ACK must
    bind the task/order identity, the normalized body fingerprint
    (``contract_fingerprint``), the ACK canonical hash and the authorization
    reference. Legacy single-hash cards without a valid ``intake_contract_hash``
    and matching ACK are refused (read-only), unless the caller passes the
    explicit ``legacy_single_hash=True`` one-time Owner-authorized re-anchor:
    then ``expected_contract_hash`` must equal the card's ``contract_hash``
    (its ACK canonical hash), the ACK must carry that same hash, and the
    amended body gains the ``intake_contract_hash`` anchor. ``actor`` is only a
    self-reported display claim: the trusted caller profile and process
    context are recorded separately and a dispatcher-owned worker or delegated
    child is refused.

    Refused (``ContractAmendError``, nothing written): worker/delegated
    context, missing/mismatched authorization or ACK binding, legacy card,
    hash mismatch, active claim/run, terminal or review/custom card,
    ambiguous/incomplete body, unanchored or legacy amendment chain, prior
    body edit, non-round-tripping replacement.
    """
    if field not in _CONTRACT_AMENDABLE_FIELDS:
        raise ContractAmendError(f"unsupported amendment field {field!r}")
    billing_policy_amendment = field == "BILLING_POLICY"
    if billing_policy_amendment:
        if _js_trim(authorization_ref) != _BILLING_POLICY_AUTHORIZED_REF:
            raise ContractAmendError(
                "billing_policy amendment requires the unified resource authorization "
                + _BILLING_POLICY_AUTHORIZED_REF
            )
        clean_pass = _js_trim(new_pass)
        if clean_pass not in _BILLING_POLICY_VALUES:
            raise ContractAmendError("new billing_policy must be FREE_ONLY or AUTHORIZED_SPEND")
    else:
        clean_pass = _clean_new_pass(new_pass)
    expected = _js_trim(expected_contract_hash)
    if not _is_contract_hash(expected):
        raise ContractAmendError("expected_contract_hash must be 64 lowercase hex characters")
    claimed_actor = _js_trim(actor) or None
    authorization = _js_trim(authorization_ref)
    if not authorization:
        raise ContractAmendError(
            "authorization_ref is required: an --actor string is not Owner authorization"
        )
    if (
        len(authorization) > _MAX_AUTHORIZATION_REF_CHARS
        or "\n" in authorization or "\r" in authorization
    ):
        raise ContractAmendError(
            "authorization_ref must be one line of at most "
            f"{_MAX_AUTHORIZATION_REF_CHARS} characters"
        )
    caller_context = _assert_contract_amend_authorized(task_id)
    caller_profile = _trusted_caller_profile()

    with write_txn(conn):
        before_row = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
        if before_row is None:
            raise ContractAmendError(f"unknown task {task_id}")
        if _contract_db_text(before_row["claim_lock"]) or before_row["current_run_id"] is not None:
            raise ContractAmendError(
                f"task {task_id} has an active claim/run; contract amendment is refused"
            )
        if conn.execute(
            "SELECT 1 FROM task_runs WHERE task_id = ? AND ended_at IS NULL LIMIT 1", (task_id,),
        ).fetchone():
            raise ContractAmendError(
                f"task {task_id} has an open run; contract amendment is refused"
            )
        status = _contract_db_text(before_row["status"])
        if status not in _CONTRACT_AMENDABLE_STATUSES:
            raise ContractAmendError(
                f"task {task_id} is in status {status!r}; only pre-acceptance cards "
                f"({', '.join(sorted(_CONTRACT_AMENDABLE_STATUSES))}) may be amended"
            )

        body = _contract_db_text(before_row["body"])
        before_fields = parse_contract_body(body)
        before_hash = contract_fingerprint(before_fields)
        prior_legacy_events = []
        for row in conn.execute(
            "SELECT payload FROM task_events WHERE task_id = ? AND kind = ?",
            (task_id, _CONTRACT_AMEND_EVENT),
        ):
            payload = _contract_event_payload(row)
            if isinstance(payload, dict):
                prior_legacy_events.append(payload)
        legacy_anchor = ""
        if legacy_single_hash:
            # A card already re-anchored through a legacy_single_hash amendment
            # carries intake_contract_hash but no authorization_ref line. Extend
            # that verified PASS-only chain under the same Owner reference; all
            # chain, ACK and CAS checks stay fail-closed.
            if _body_intake_contract_hash(body, allow_legacy=True) and not any(
                ev.get("legacy_single_hash") is True
                and _js_trim(ev.get("authorization_ref") or "") == authorization
                for ev in prior_legacy_events
            ):
                raise ContractAmendError(
                    f"task {task_id} already carries an intake_contract_hash; "
                    "the legacy re-anchor mode is only for single-hash cards"
                )
            current_anchor = _body_contract_hash(body, required=False)
            if current_anchor:
                if current_anchor != expected:
                    raise ContractAmendError(
                        f"expected_contract_hash mismatch for {task_id}: "
                        f"expected {expected}, current legacy anchor {current_anchor}"
                    )
            else:
                # Virgin legacy card without order_id, ACK or contract_hash line.
                # Re-anchor CAS is the exact normalized fingerprint of the
                # untouched original body, authorized only by an exact trusted
                # Owner decision ref in both the call and the card body.
                declared_auth = _js_trim(before_fields.get("authorization_ref"))
                if (
                    _body_field_value(body, "order_id", required=False)
                    or _js_trim(authorization) not in _TRUSTED_OWNER_DECISION_REFS
                    or declared_auth != authorization
                    or before_hash != expected
                    or prior_legacy_events
                ):
                    raise ContractAmendError(
                        f"task {task_id} has no contract_hash anchor; one-time Owner-authorized "
                        "re-anchor requires an exact trusted decision ref and the original body fingerprint"
                    )
                legacy_anchor = before_hash
        elif before_hash != expected:
            raise ContractAmendError(
                f"expected_contract_hash mismatch for {task_id}: "
                f"expected {expected}, current {before_hash}"
            )
        _assert_body_history_is_amendable(conn, task_id)
        anchor = _verify_amendment_chain(
            conn, task_id, body, before_hash,
            legacy_single_hash=legacy_single_hash,
            legacy_contract_fingerprint=legacy_anchor or None,
        )
        declared_authorization = _js_trim(before_fields.get("authorization_ref"))
        if legacy_single_hash:
            # Legacy cards predate authorization_ref in the body; the caller's
            # reference is still required and recorded in the event.
            if declared_authorization and declared_authorization != authorization:
                raise ContractAmendError(
                    "authorization_ref does not match the contract body authorization_ref"
                )
            if not declared_authorization and prior_legacy_events and not any(
                _js_trim(ev.get("authorization_ref") or "") == authorization
                for ev in prior_legacy_events
            ):
                raise ContractAmendError(
                    "contract has no authorization_ref; amendment refused"
                )
        else:
            if not declared_authorization:
                raise ContractAmendError(
                    "contract has no authorization_ref; amendment refused"
                )
            if declared_authorization != authorization:
                raise ContractAmendError(
                    "authorization_ref does not match the contract body authorization_ref"
                )
        ack_binding = _verify_contract_ack(
            task_id, body, before_fields, authorization, ack_root=ack_root,
            legacy_single_hash=legacy_single_hash,
            legacy_contract_fingerprint=legacy_anchor or None,
        )

        value_key = "billing_policy" if billing_policy_amendment else "PASS"
        if billing_policy_amendment:
            if _js_trim(before_fields.get("billing_policy")) == clean_pass:
                raise ContractAmendError("new billing_policy is identical to the current value; nothing to amend")
        after_fields = {**before_fields, value_key: clean_pass}
        if legacy_single_hash and not _js_trim(after_fields.get("authorization_ref")):
            # A re-anchored legacy card must carry the trusted authorization_ref
            # anchor (the exact Owner decision ref) for the dual-hash card.
            after_fields["authorization_ref"] = authorization
        after_hash = contract_fingerprint(after_fields)
        if after_hash == before_hash:
            raise ContractAmendError(f"new {field} is identical to the current {field}; nothing to amend")

        # Reuse the existing contract_amended chain as the idempotency source:
        # never let a later amendment oscillate back to a body SHA that already
        # appeared in this task's amendment history (event 53595 class).
        seen_body_shas = {_sha256_text(body)}
        for ev in prior_legacy_events:
            for sha_key in ("pre_body_sha256", "post_body_sha256"):
                seen_sha = ev.get(sha_key)
                if isinstance(seen_sha, str) and len(seen_sha) == 64:
                    seen_body_shas.add(seen_sha)
        after_body = _replace_contract_field_line(body, value_key, clean_pass)
        if _sha256_text(after_body) in seen_body_shas:
            raise ContractAmendError(
                f"task {task_id} amended {field} revisits a prior body SHA; "
                "contract amendment oscillation refused"
            )
        if legacy_single_hash and not _body_contract_hash(after_body, required=False):
            line = "contract_hash=" + ack_binding["ack_contract_hash"]
            lines = after_body.split("\n")
            lines.append(line)
            after_body = "\n".join(lines)
        if legacy_single_hash and not _body_intake_contract_hash(after_body, allow_legacy=True):
            after_body = _insert_intake_contract_hash(
                after_body, ack_binding["ack_contract_hash"],
            )
        if legacy_single_hash and not _js_trim(before_fields.get("authorization_ref")):
            after_body = _insert_contract_field_line(
                after_body, "authorization_ref", authorization,
            )
        if parse_contract_body(after_body) != after_fields:
            raise ContractAmendError("amended body does not round-trip; refusing")
        if (
            _body_contract_hash(after_body) != anchor
            or _body_intake_contract_hash(after_body) != ack_binding["ack_contract_hash"]
        ):
            raise ContractAmendError("amended body changed a hash anchor; refusing")
        cursor = conn.execute(
            "UPDATE tasks SET body = ? "
            " WHERE id = ? AND body IS ? AND claim_lock IS NULL AND current_run_id IS NULL",
            (after_body, task_id, body),
        )
        if cursor.rowcount != 1:
            raise ContractAmendError(f"task {task_id} changed concurrently; amendment aborted")

        # In-transaction readback: prove the write landed on THIS task id and
        # that every other column (title, assignee, workspace, status, budget,
        # claim/run identity, ...) is still the pre-image. Any divergence
        # raises and rolls the whole amendment back.
        after_row = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
        if after_row is None:
            raise ContractAmendError("post-write readback: task disappeared")
        if _contract_db_text(after_row["body"]) != after_body:
            raise ContractAmendError("post-write readback: body is not the amended body")
        for column in before_row.keys():
            if column == "body":
                continue
            if after_row[column] != before_row[column]:
                raise ContractAmendError(
                    f"post-write readback: column {column!r} changed during the amendment"
                )

        payload: dict[str, Any] = {
            "schema_version": _CONTRACT_AMEND_SCHEMA_VERSION,
            "actor": caller_profile,
            "actor_claimed": claimed_actor,
            "authorization_ref": authorization,
            "caller_context": caller_context,
            "ack_contract_hash": ack_binding["ack_contract_hash"],
            "anchor_contract_hash": anchor,
            "pre_contract_hash": before_hash,
            "post_contract_hash": after_hash,
            "pre_body_sha256": _sha256_text(body),
            "post_body_sha256": _sha256_text(after_body),
            "changed_fields": [field],
            "before_contract": normalize_contract(before_fields),
            "after_contract": normalize_contract(after_fields),
        }
        if legacy_single_hash:
            payload["legacy_single_hash"] = True
            payload["legacy_ack_contract_hash"] = ack_binding["ack_contract_hash"]
            payload["legacy_contract_fingerprint"] = before_hash
            payload["legacy_pre_body_sha256"] = _sha256_text(body)
        _append_event(conn, task_id, _CONTRACT_AMEND_EVENT, payload)
        event_id = int(conn.execute("SELECT last_insert_rowid()").fetchone()[0])

    return {
        "task_id": task_id,
        "event_id": event_id,
        "actor": caller_profile,
        "actor_claimed": claimed_actor,
        "authorization_ref": authorization,
        "ack_contract_hash": ack_binding["ack_contract_hash"],
        "anchor_contract_hash": anchor,
        "pre_contract_hash": before_hash,
        "post_contract_hash": after_hash,
        "pre_body_sha256": payload["pre_body_sha256"],
        "post_body_sha256": payload["post_body_sha256"],
        "changed_fields": [field],
        "legacy_single_hash": bool(legacy_single_hash),
        "readback_verified": True,
    }


def amend_task_billing_policy(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    new_billing_policy: str,
    expected_contract_hash: str,
    authorization_ref: str,
    actor: Optional[str] = None,
    ack_root: Optional[str] = None,
    legacy_single_hash: bool = False,
) -> dict[str, Any]:
    """Amend ONLY billing_policy under the separate unified resource authorization.

    Reuses the exact same CAS, ACK, body-history, chain, in-flight, terminal,
    readback and immutable event protections as amend_task_pass, but requires
    the dedicated billing-policy authorization ref (#568/7309189798) so a
    PASS-only grant can never rewrite fee policy.

    ``legacy_single_hash=True`` is the explicit one-time Owner-authorized
    re-anchor of a legacy single-hash card (expected_contract_hash must equal
    the card's existing contract_hash), the same narrow mode the PASS-only
    legacy re-anchor uses; it still binds the trusted billing authorization.
    """
    return amend_task_pass(
        conn, task_id,
        new_pass=new_billing_policy,
        expected_contract_hash=expected_contract_hash,
        authorization_ref=authorization_ref,
        actor=actor,
        ack_root=ack_root,
        legacy_single_hash=legacy_single_hash,
        field="BILLING_POLICY",
    )


def _base_sha_delivery_commit(task_id: str, order_id: str, old_base_sha: str,
                              source_repo: Optional[str] = None) -> Optional[str]:
    """Return the exact-bound authoritative origin/main delivery commit.

    Fail closed: requires the exact native task identity AND exact order-id
    token in the commit message, an explicit passing test tally, ancestry in
    origin/main, and descent from the original immutable base_sha.
    """
    repo = (source_repo or os.environ.get("AROVA_HERMES_REPO")
            or "/Users/lulu/Documents/默认项目/hermes")
    if not repo or not os.path.isdir(repo):
        return None
    env = {k: v for k, v in os.environ.items()
           if not k.startswith("NODE_") and k not in ("ELECTRON_RUN_AS_NODE", "DYLD_INSERT_LIBRARIES")}
    env["GIT_NO_LAZY_FETCH"] = "1"
    env["GIT_TERMINAL_PROMPT"] = "0"
    def git(*args):
        try:
            proc = subprocess.run(["git", "-C", repo, *args], capture_output=True,
                                  text=True, timeout=10, env=env)
            return proc.stdout.strip() if proc.returncode == 0 else None
        except (OSError, subprocess.SubprocessError):
            return None
    out = git("log", "origin/main", "-F", f"--grep={task_id}", "-n", "40",
              "--format=%H%x1f%ct%x1f%s%x1f%b%x1e")
    if not out:
        return None
    tally = re.compile(
        r"(?:(?<![0-9])([1-9]\d*)\s*/\s*([1-9]\d*)\s*(?:tests?\s+)?(?:pass|passed|passing|ok)\b"
        r"|\bPASS(?:ED)?\s+(\d+)\s*/\s*(\d+)\b)", re.I)
    fail = re.compile(r"\b(?:failed|failures?|exit[_ ]?code\s*[:=]\s*[1-9]\d*)\b", re.I)
    zero_fail = re.compile(
        r"(?:,\s*)?\b(?:0\s*(?:failed|failures?)|(?:failed|failures?)\s*[:=]\s*0)\b", re.I)
    best = None
    for rec in out.split("\x1e"):
        text = rec.strip()
        if not text:
            continue
        try:
            sha, epoch, subject, body = text.split("\x1f", 3)
        except ValueError:
            continue
        if not re.fullmatch(r"[0-9a-f]{40}", sha):
            continue
        native_bound = bool(
            re.search(r"\[(?:B05\s+)?" + re.escape(task_id) + r"\]", subject)
            or re.search(r"(?m)^(?:B05-Task|Native order):\s*" + re.escape(task_id) + r"\s*$", body))
        order_bound = bool(re.search(
            r"(?<![A-Za-z0-9_-])" + re.escape(order_id) + r"(?![A-Za-z0-9_-])", body))
        if not (native_bound and order_bound):
            continue
        clean_body = zero_fail.sub(" ", body)
        passing = (not fail.search(clean_body)) and any(
            (m.group(1) and m.group(2) and m.group(1) == m.group(2))
            or (m.group(3) and m.group(4) and m.group(3) == m.group(4))
            for m in tally.finditer(clean_body))
        if not passing:
            continue
        if git("merge-base", "--is-ancestor", sha, "origin/main") is None:
            continue
        if git("merge-base", "--is-ancestor", old_base_sha, sha) is None:
            # If the original immutable base still lives in main history, the
            # delivery must descend from it. When main history was rewritten
            # and the old base is no longer an ancestor of origin/main at all,
            # the exact task/order/tally-bound main commit is the authoritative
            # delivery; do not reject it for a severed lineage.
            if git("merge-base", "--is-ancestor", old_base_sha, "origin/main") is not None:
                continue
        if best is None or int(epoch) > best[0]:
            best = (int(epoch), sha)
    return best[1] if best else None


def amend_base_sha(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    new_base_sha: str,
    expected_contract_hash: str,
    expected_old_base_sha: str,
    authorization_ref: str,
    actor: Optional[str] = None,
    ack_root: Optional[str] = None,
    source_repo: Optional[str] = None,
    legacy_single_hash: bool = False,
) -> dict[str, Any]:
    """Owner-authorized, CAS-guarded correction of ONLY `base_sha`.

    Statuses of already-delivered native orders can become stale while the
    authorized fix is published onto origin/main under the same task identity.
    This restricted correction aligns `base_sha` with the exact-bound
    authoritative main delivery commit so claim and evaluate_completion can
    both operate on one workspace HEAD. GOAL/PASS/BOUNDARY/RETURN, hash
    anchors, ACK binding, amendment chain and every non-body column are
    preserved byte-for-byte; the original contract and old base_sha are
    permanently recorded in an append-only `base_sha_corrected` event
    (separate from the PASS-only `contract_amended` chain).
    """
    caller_context = _assert_contract_amend_authorized(task_id)
    caller_profile = _trusted_caller_profile()
    clean_new = _js_trim(new_base_sha)
    expected = _js_trim(expected_contract_hash)
    expected_old = _js_trim(expected_old_base_sha)
    raw_authorization = "" if authorization_ref is None else str(authorization_ref)
    authorization = _js_trim(raw_authorization)
    claimed_actor = _js_trim(actor) or None
    if not re.fullmatch(r"[0-9a-f]{40}", clean_new):
        raise ContractAmendError("new_base_sha must be 40 lowercase hex characters")
    if not _is_contract_hash(expected) or not re.fullmatch(r"[0-9a-f]{40}", expected_old):
        raise ContractAmendError("expected_contract_hash and expected_old_base_sha are required")
    if (not authorization or len(authorization) > _MAX_AUTHORIZATION_REF_CHARS
            or "\n" in raw_authorization or "\r" in raw_authorization):
        raise ContractAmendError("authorization_ref is required and must be a single line")

    with write_txn(conn):
        before_row = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
        if before_row is None:
            raise ContractAmendError(f"unknown task {task_id}")
        status = _contract_db_text(before_row["status"])
        if status not in ("ready", "blocked"):
            raise ContractAmendError(
                f"task {task_id} is in status {status!r}; base_sha correction requires ready/blocked")
        if (_contract_db_text(before_row["claim_lock"])
                or before_row["current_run_id"] is not None
                or before_row["worker_pid"] is not None):
            raise ContractAmendError(f"task {task_id} has an active claim/run/worker; correction refused")
        if conn.execute(
            "SELECT 1 FROM task_runs WHERE task_id = ? AND ended_at IS NULL LIMIT 1", (task_id,),
        ).fetchone():
            raise ContractAmendError(f"task {task_id} has an open run; correction refused")
        reason = _contract_db_text(before_row["last_failure_error"]) or ""
        if re.search(r"\b(?:OWNER_HOLD|SAFETY_HOLD|NO_RESUME|WAITING|UNKNOWN_EFFECT|"
                     r"HEALTHY_IN_FLIGHT|RETRIES_EXHAUSTED)\b", reason, re.I):
            raise ContractAmendError(f"task {task_id} is under a protected status; correction refused")
        limit = before_row["max_retries"] or DEFAULT_FAILURE_LIMIT
        fails = before_row["consecutive_failures"]
        if isinstance(fails, (int, float)) and int(fails) >= int(limit):
            raise ContractAmendError(f"task {task_id} has exhausted retries; correction refused")
        _assert_body_history_is_amendable(conn, task_id)
        body = _contract_db_text(before_row["body"])
        before_fields = parse_contract_body(body)
        anchor = _body_contract_hash(body)
        # Outcome-driven worker-identity decoupling (B0.5-F2): legacy
        # single-hash cards carry only the ACK canonical hash on contract_hash.
        # A verified PASS-only amendment chain under an Owner decision is the
        # authorization authority, so intake-time dual-hash / body
        # authorization_ref is NOT re-required on worker handoff. Fail-closed
        # ACK, amendment-chain, exact-bound delivery and active-state guards
        # below stay intact; no second manual approval is demanded.
        intake_anchor = _body_intake_contract_hash(body, allow_legacy=True)
        prior_amendment_events = []
        for row in conn.execute(
            "SELECT payload FROM task_events WHERE task_id = ? AND kind = ?",
            (task_id, _CONTRACT_AMEND_EVENT),
        ):
            payload = _contract_event_payload(row)
            if isinstance(payload, dict):
                prior_amendment_events.append(payload)
        if legacy_single_hash:
            # A card re-anchored through a verified legacy_single_hash PASS
            # amendment keeps its original ACK canonical hash on contract_hash
            # while the chain records the computed contract fingerprint. Mirror
            # amend_pass: expected_contract_hash is that legacy anchor, and the
            # legacy re-anchor must be one-time and under the same authorization.
            verified_owner_amendment = any(
                ev.get("legacy_single_hash") is True
                and _js_trim(ev.get("authorization_ref") or "") == authorization
                and authorization in _TRUSTED_OWNER_DECISION_REFS
                for ev in prior_amendment_events
            )
            if intake_anchor and not verified_owner_amendment:
                raise ContractAmendError(
                    f"task {task_id} already carries an intake_contract_hash; "
                    "the legacy re-anchor mode is only for single-hash cards"
                )
            if anchor != expected:
                raise ContractAmendError(
                    "expected_contract_hash does not match the legacy card contract_hash")
            chain_hash = contract_fingerprint(before_fields)
        elif intake_anchor:
            # Dual-hash v2 cards keep the creation fingerprint in body
            # contract_hash; PASS-only amendments advance the normalized
            # contract_fingerprint (the chain tip). Require the caller to bind
            # that exact current fingerprint, then let _verify_amendment_chain
            # prove continuity, PASS-only scope and body bytes unchanged.
            chain_hash = contract_fingerprint(before_fields)
            if chain_hash != expected:
                raise ContractAmendError(
                    "expected_contract_hash does not match the dual-hash amendment chain tip")
        else:
            if anchor != expected:
                raise ContractAmendError("expected_contract_hash does not match the card body contract_hash")
            chain_hash = anchor
        # A previous Owner-authorized base_sha correction changes only that
        # one line. Reconstruct the exact pre-correction body bytes so the
        # PASS-only amendment chain remains verifiable on idempotent replay
        # without treating a worker-agnostic binding correction as a new
        # contract edit. Any other body drift fails the byte check below.
        prior_correction = conn.execute(
            "SELECT id, payload FROM task_events WHERE task_id = ? AND kind = 'base_sha_corrected' "
            "ORDER BY id DESC LIMIT 1", (task_id,),
        ).fetchone()
        chain_body = body
        if prior_correction is not None:
            prior_payload = _contract_event_payload(prior_correction) or {}
            prior_new = _js_trim(prior_payload.get("new_base_sha") or "")
            prior_old = _js_trim(prior_payload.get("old_base_sha") or "")
            if (prior_new and prior_old
                    and _body_field_value(body, "base_sha") == prior_new):
                reconstructed = body.replace(f"base_sha={prior_new}", f"base_sha={prior_old}", 1)
                if (_sha256_text(reconstructed) == prior_payload.get("pre_body_sha256")
                        and _body_field_value(reconstructed, "base_sha") == prior_old):
                    chain_body = reconstructed
        anchor = _verify_amendment_chain(
            conn, task_id, chain_body, chain_hash,
            legacy_single_hash=legacy_single_hash,
        )
        declared_authorization = _js_trim(before_fields.get("authorization_ref") or "")
        if legacy_single_hash:
            if declared_authorization and declared_authorization != authorization:
                raise ContractAmendError("authorization_ref does not match the card body authorization_ref")
            if not declared_authorization:
                if authorization not in _TRUSTED_OWNER_DECISION_REFS:
                    raise ContractAmendError(
                        "legacy card without authorization_ref requires a trusted Owner decision reference")
                if not verified_owner_amendment:
                    raise ContractAmendError(
                        "contract has no authorization_ref; base_sha correction refused")
        elif declared_authorization != authorization:
            raise ContractAmendError("authorization_ref does not match the card body authorization_ref")
        ack_binding = _verify_contract_ack(
            task_id, body, before_fields, authorization, ack_root=ack_root,
            legacy_single_hash=legacy_single_hash)
        old_base = _body_field_value(body, "base_sha")
        order_id = _body_field_value(body, "order_id")
        delivery_commit = _base_sha_delivery_commit(task_id, order_id, old_base, source_repo)
        if delivery_commit is None or delivery_commit != clean_new:
            raise ContractAmendError(
                f"new_base_sha {clean_new} is not the exact-bound authoritative origin/main "
                "delivery commit with passing tests")
        prior = prior_correction
        if old_base == clean_new and prior is not None:
            payload = _contract_event_payload(prior) or {}
            if (payload.get("new_base_sha") == clean_new
                    and payload.get("authorization_ref") == authorization
                    and payload.get("expected_old_base_sha", payload.get("old_base_sha")) == expected_old
                    and payload.get("body_authorization_ref", declared_authorization) == declared_authorization
                    and payload.get("anchor_contract_hash") == anchor
                    and (payload.get("intake_contract_hash") or "") == intake_anchor
                    and payload.get("delivery_commit") == delivery_commit):
                return {"task_id": task_id, "event_id": prior["id"], "changed_fields": ["base_sha"],
                        "old_base_sha": payload.get("old_base_sha"), "new_base_sha": clean_new,
                        "delivery_commit": delivery_commit, "authorization_ref": authorization,
                        "idempotent": True, "readback_verified": True}
            raise ContractAmendError("prior base_sha correction does not match the current contract/CAS")
        if old_base != expected_old:
            raise ContractAmendError("expected_old_base_sha does not match the card body base_sha")
        if old_base == clean_new:
            raise ContractAmendError("base_sha already equals new_base_sha without a matching correction event")
        if prior is not None:
            raise ContractAmendError("task already has a base_sha correction; further changes require new Owner decision")

        lines = body.split("\n")
        hits = [i for i, line in enumerate(lines)
                if _field_matches(_body_content(line)[0], "base_sha")]
        if len(hits) != 1:
            raise ContractAmendError(f"body has {len(hits)} base_sha lines; exactly one is required")
        index = hits[0]
        content, ending = _body_content(lines[index])
        raw = content[len("base_sha") + 1:]
        lead = raw[: len(raw) - len(raw.lstrip(_JS_WHITESPACE))]
        trail = raw[len(raw.rstrip(_JS_WHITESPACE)):]
        lines[index] = content[: len("base_sha") + 1] + lead + clean_new + trail + ending
        after_body = "\n".join(lines)
        after_fields = parse_contract_body(after_body)
        if {k: v for k, v in after_fields.items() if k != "base_sha"} != before_fields:
            raise ContractAmendError("corrected body changed a contract field; refusing")
        if _body_field_value(after_body, "base_sha") != clean_new:
            raise ContractAmendError("corrected body does not round-trip; refusing")
        if (_body_contract_hash(after_body) != anchor
                or _body_intake_contract_hash(after_body, allow_legacy=True) != intake_anchor):
            raise ContractAmendError("base_sha correction changed a contract hash anchor; refusing")

        cursor = conn.execute(
            "UPDATE tasks SET body = ? "
            " WHERE id = ? AND body IS ? AND claim_lock IS NULL AND current_run_id IS NULL",
            (after_body, task_id, body),
        )
        if cursor.rowcount != 1:
            raise ContractAmendError("task changed concurrently; base_sha correction aborted")
        after_row = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
        if after_row is None or _contract_db_text(after_row["body"]) != after_body:
            raise ContractAmendError("post-write readback: body is not the corrected body")
        for column in before_row.keys():
            if column != "body" and after_row[column] != before_row[column]:
                raise ContractAmendError(f"post-write readback: column {column!r} changed")
        payload = {
            "schema_version": _CONTRACT_AMEND_SCHEMA_VERSION,
            "kind": "OWNER_AUTHORIZED_BASE_SHA_CORRECTION",
            "actor": caller_profile,
            "actor_claimed": claimed_actor,
            "caller_context": caller_context,
            "authorization_ref": authorization,
            "ack_contract_hash": ack_binding["ack_contract_hash"],
            "anchor_contract_hash": anchor,
            "intake_contract_hash": intake_anchor or None,
            "old_base_sha": old_base,
            "expected_old_base_sha": expected_old,
            "body_authorization_ref": declared_authorization,
            "new_base_sha": clean_new,
            "delivery_commit": delivery_commit,
            "pre_body_sha256": _sha256_text(body),
            "post_body_sha256": _sha256_text(after_body),
            "before_contract": normalize_contract(before_fields),
            "after_contract": normalize_contract(after_fields),
            "changed_fields": ["base_sha"],
            "pass_only_chain_preserved": True,
        }
        _append_event(conn, task_id, "base_sha_corrected", payload)
        event_id = int(conn.execute("SELECT last_insert_rowid()").fetchone()[0])
    return {
        "task_id": task_id, "event_id": event_id, "actor": caller_profile,
        "actor_claimed": claimed_actor, "authorization_ref": authorization,
        "ack_contract_hash": ack_binding["ack_contract_hash"],
        "anchor_contract_hash": anchor, "intake_contract_hash": intake_anchor or None,
        "old_base_sha": old_base, "new_base_sha": clean_new,
        "delivery_commit": delivery_commit, "changed_fields": ["base_sha"],
        "pre_body_sha256": payload["pre_body_sha256"],
        "post_body_sha256": payload["post_body_sha256"],
        "readback_verified": True, "idempotent": False,
    }


# --- Model-neutral root-cause requalification after retry exhaustion ---
# A blocked order whose consecutive-failure counter hit the native limit may
# only resume after the recorded root cause is *verified eliminated in code*.
# This never clears a counter by elapsed time or operator assertion; it emits
# an audited retry_requalified event carrying the prior count and evidence.

REQUALIFY_EVENT = "retry_requalified"
_REQUALIFY_PROTECTED_MARKERS = (
    "owner_hold", "safety_hold", "no_resume", "unknown_effect",
    "effect_unknown", "b05_worker_effect_unknown",
)


class RequalifyError(ValueError):
    """Root-cause requalification refused; nothing was written."""


def _requalification_evidence(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    evidence_kind: str,
    evidence_commit: Optional[str],
    diagnosis_at: int,
) -> dict[str, Any]:
    """Verify root-cause elimination evidence; never trust a bare assertion."""
    kind = _js_trim(evidence_kind).upper()
    if kind not in ("ROUTE_LIVE_VALIDATION", "EXACT_MAIN_COMMIT"):
        raise RequalifyError("evidence_kind must be ROUTE_LIVE_VALIDATION or EXACT_MAIN_COMMIT")
    if kind == "ROUTE_LIVE_VALIDATION":
        task = get_task(conn, task_id)
        profile = _contract_db_text(task.assignee) if task is not None else ""
        if not profile:
            raise RequalifyError("task has no assignee profile for live route validation")
        try:
            from hermes_cli.resource_eligibility import (
                is_managed_profile, resolve_profile_route,
            )
        except Exception as exc:  # noqa: BLE001
            raise RequalifyError(f"managed route resolver unavailable: {exc}") from exc
        if not is_managed_profile(profile):
            raise RequalifyError("assignee is not a managed profile; live route validation refused")
        route = resolve_profile_route(profile)
        if not route.get("eligible"):
            raise RequalifyError("live ledger route not eligible: " + str(route.get("reason") or "UNKNOWN"))
        provider, err, _default_model = _validate_managed_profile_route(
            profile, str(kanban_home()), route,
        )
        if err is not None or provider is None:
            raise RequalifyError("live managed profile route validation failed: " + str(err))
        return {
            "kind": kind,
            "ref": f"{provider}|{route.get('provider')}|{route.get('baseUrl')}|{profile}",
            "verifiedAt": int(time.time()),
        }
    sha = _js_trim(evidence_commit or "")
    if not re.fullmatch(r"[0-9a-f]{40}", sha):
        raise RequalifyError("evidence_commit must be a 40 lowercase hex SHA")
    repo = os.environ.get("AROVA_HERMES_REPO") or "/Users/lulu/Documents/默认项目/hermes"
    if not os.path.isdir(repo):
        raise RequalifyError("authoritative source repo unavailable for commit verification")
    env = {k: v for k, v in os.environ.items()
           if not k.startswith("NODE_") and k not in ("ELECTRON_RUN_AS_NODE", "DYLD_INSERT_LIBRARIES")}
    env["GIT_NO_LAZY_FETCH"] = "1"
    env["GIT_TERMINAL_PROMPT"] = "0"

    def git(*args: str) -> Optional[str]:
        try:
            proc = subprocess.run(["git", "-C", repo, *args], capture_output=True,
                                  text=True, timeout=10, env=env)
            return proc.stdout.strip() if proc.returncode == 0 else None
        except (OSError, subprocess.SubprocessError):
            return None

    info = git("log", "origin/main", "-1", "--format=%H%x1f%ct%x1f%s%x1f%b", sha)
    if info is None:
        raise RequalifyError("evidence_commit is not an exact-bound commit in origin/main")
    try:
        got_sha, epoch, _subject, body = info.split("", 3)
    except ValueError as exc:
        raise RequalifyError("evidence_commit metadata malformed") from exc
    if got_sha != sha or int(epoch) <= int(diagnosis_at):
        raise RequalifyError("evidence_commit is not newer than the exhaustion diagnosis")
    if task_id not in body:
        raise RequalifyError("evidence_commit is not bound to this native task_id")
    tally = re.compile(
        r"(?:(?<![0-9])([1-9]\d*)\s*/\s*([1-9]\d*)\s*(?:tests?\s+)?(?:pass|passed|passing|ok)"
        r"|PASS(?:ED)?\s+(\d+)\s*/\s*(\d+))", re.I)
    clean_body = re.sub(r"(?:,\s*)?(?:0\s*(?:failed|failures?)|(?:failed|failures?)\s*[:=]\s*0)", " ", body)
    if re.search(r"(?:failed|failures?|exit[_ ]?code\s*[:=]\s*[1-9]\d*)", clean_body, re.I):
        raise RequalifyError("evidence_commit reports failures; refusing")
    if not any((m.group(1) and m.group(2) and m.group(1) == m.group(2))
               or (m.group(3) and m.group(4) and m.group(3) == m.group(4))
               for m in tally.finditer(clean_body)):
        raise RequalifyError("evidence_commit has no explicit passing test tally")
    return {"kind": kind, "ref": sha, "verifiedAt": int(time.time())}


def requalify_task_after_root_cause_fix(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    authorization_ref: str,
    evidence_kind: str = "ROUTE_LIVE_VALIDATION",
    evidence_commit: Optional[str] = None,
    actor: Optional[str] = None,
) -> dict[str, Any]:
    """Lawfully requalify one exhausted ordinary-block order after verified fix.

    Fail closed (nothing written) on worker/delegated context, protected holds,
    unknown effect, active claim/run, missing workspace, unsatisfied parents,
    unverified authorization ACK, mismatched exception fingerprint, or
    unverified root-cause evidence. Emits an append-only retry_requalified
    event carrying priorConsecutiveFailures; the CAS transition to ready is
    the only place the failure counter is cleared.
    """
    caller_context = _assert_contract_amend_authorized(task_id)
    caller_profile = _trusted_caller_profile()
    claimed_actor = _js_trim(actor) or None
    authorization = _js_trim(authorization_ref)
    if not authorization or len(authorization) > _MAX_AUTHORIZATION_REF_CHARS or "\n" in authorization:
        raise RequalifyError("authorization_ref is required and must be one bounded line")

    with write_txn(conn):
        row = conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
        if row is None:
            raise RequalifyError(f"unknown task {task_id}")
        status = _contract_db_text(row["status"])
        if status != "blocked":
            raise RequalifyError(f"task {task_id} is {status!r}; requalification requires blocked")
        if (_contract_db_text(row["claim_lock"]) or row["current_run_id"] is not None
                or row["worker_pid"] is not None):
            raise RequalifyError(f"task {task_id} has an active claim/run/worker")
        if conn.execute("SELECT 1 FROM task_runs WHERE task_id = ? AND ended_at IS NULL LIMIT 1",
                        (task_id,)).fetchone():
            raise RequalifyError(f"task {task_id} has an open run")
        prior_failures = int(row["consecutive_failures"] or 0)
        if prior_failures < 1:
            raise RequalifyError(f"task {task_id} is not retry-exhausted")
        reason = _contract_db_text(row["last_failure_error"])
        if any(marker in reason.lower() for marker in _REQUALIFY_PROTECTED_MARKERS):
            raise RequalifyError(f"task {task_id} is under a protected/unknown-effect block")
        undone = conn.execute(
            "SELECT 1 FROM task_links l JOIN tasks p ON p.id = l.parent_id "
            "WHERE l.child_id = ? AND p.status NOT IN ('done', 'archived') LIMIT 1",
            (task_id,),
        ).fetchone()
        if undone:
            raise RequalifyError(f"task {task_id} has unsatisfied parent dependencies")
        workspace = _contract_db_text(row["workspace_path"])
        if workspace and not os.path.isdir(os.path.expanduser(workspace)):
            raise RequalifyError(f"task {task_id} workspace missing")

        body = _contract_db_text(row["body"])
        fields = parse_contract_body(body)
        declared_authorization = _js_trim(fields.get("authorization_ref"))
        if declared_authorization and declared_authorization != authorization:
            raise RequalifyError("authorization_ref does not match contract body")
        legacy = not _body_field_value(body, "intake_contract_hash", required=False)
        ack_binding = _verify_contract_ack(
            task_id, body, fields, authorization, legacy_single_hash=legacy,
        )

        exc_row = conn.execute(
            "SELECT payload, created_at FROM task_events WHERE task_id = ? "
            "AND kind = 'exception_classified' ORDER BY id DESC LIMIT 1",
            (task_id,),
        ).fetchone()
        if exc_row is None:
            raise RequalifyError(f"task {task_id} has no classified exhaustion diagnosis")
        exc = _contract_event_payload(exc_row)
        if not isinstance(exc, dict) or exc.get("class") != EXCEPTION_CLASS_DEFECT:
            raise RequalifyError("requalification requires a classified DEFECT exhaustion")
        fingerprint = _js_trim(exc.get("causeFingerprint") or "")
        if not fingerprint:
            raise RequalifyError("exhaustion diagnosis has no cause fingerprint")

        prior_events = list(conn.execute(
            "SELECT id, payload FROM task_events WHERE task_id = ? AND kind = ? ORDER BY id",
            (task_id, REQUALIFY_EVENT),
        ))
        if prior_events:
            last = _contract_event_payload(prior_events[-1]) or {}
            if int(last.get("at") or 0) > int(exc_row["created_at"] or 0):
                raise RequalifyError("task already requalified after this diagnosis; no new exhaustion")

        evidence = _requalification_evidence(
            conn, task_id, evidence_kind=evidence_kind,
            evidence_commit=evidence_commit,
            diagnosis_at=int(exc_row["created_at"] or 0),
        )
        attempts = conn.execute(
            "SELECT COUNT(*) FROM task_events WHERE task_id = ? AND kind = 'retry_scheduled'",
            (task_id,),
        ).fetchone()[0]
        payload = {
            "actor": caller_profile,
            "actor_claimed": claimed_actor,
            "caller_context": caller_context,
            "authorization_ref": authorization,
            "ack_contract_hash": ack_binding["ack_contract_hash"],
            "causeFingerprint": fingerprint,
            "evidenceKind": evidence["kind"],
            "evidenceRef": evidence["ref"],
            "evidenceVerifiedAt": evidence["verifiedAt"],
            "priorConsecutiveFailures": prior_failures,
            "priorAttempts": attempts,
            "at": int(time.time()),
        }
        upd = conn.execute(
            "UPDATE tasks SET status = 'ready', consecutive_failures = 0, "
            "last_failure_error = NULL, claim_lock = NULL, claim_expires = NULL, worker_pid = NULL "
            "WHERE id = ? AND status = 'blocked' AND consecutive_failures = ?",
            (task_id, prior_failures),
        )
        if upd.rowcount != 1:
            raise RequalifyError("task changed concurrently; requalification aborted")
        after = conn.execute("SELECT status, consecutive_failures FROM tasks WHERE id = ?",
                             (task_id,)).fetchone()
        if after["status"] != "ready" or int(after["consecutive_failures"]) != 0:
            raise RequalifyError("post-write readback mismatch")
        _append_event(conn, task_id, REQUALIFY_EVENT, payload)
        event_id = int(conn.execute("SELECT last_insert_rowid()").fetchone()[0])
    return {
        "task_id": task_id, "event_id": event_id, "status": "ready",
        "actor": caller_profile, "actor_claimed": claimed_actor,
        "authorization_ref": authorization, "causeFingerprint": fingerprint,
        "evidenceKind": evidence["kind"], "evidenceRef": evidence["ref"],
        "priorConsecutiveFailures": prior_failures, "priorAttempts": attempts,
        "readback_verified": True, "idempotent": False,
    }


def block_task(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    reason: Optional[str] = None,
    expected_run_id: Optional[int] = None,
    metadata: Optional[dict] = None,
) -> bool:
    """Transition ``running -> blocked``."""
    with write_txn(conn):
        if expected_run_id is None:
            cur = conn.execute(
                """
                UPDATE tasks
                   SET status       = 'blocked',
                       claim_lock   = NULL,
                       claim_expires= NULL,
                       worker_pid   = NULL
                 WHERE id = ?
                   AND status IN ('running', 'ready')
                """,
                (task_id,),
            )
        else:
            cur = conn.execute(
                """
                UPDATE tasks
                   SET status       = 'blocked',
                       claim_lock   = NULL,
                       claim_expires= NULL,
                       worker_pid   = NULL
                 WHERE id = ?
                   AND status IN ('running', 'ready')
                   AND current_run_id = ?
                """,
                (task_id, int(expected_run_id)),
            )
        if cur.rowcount != 1:
            return False
        run_id = _end_run(
            conn, task_id,
            outcome="blocked", status="blocked",
            summary=reason,
            metadata=metadata,
        )
        # Synthesize a run when blocking a never-claimed task so the
        # reason is preserved in attempt history.
        if run_id is None and reason:
            run_id = _synthesize_ended_run(
                conn, task_id,
                outcome="blocked",
                summary=reason,
            )
        _append_event(conn, task_id, "blocked", {"reason": reason}, run_id=run_id)
        _blocked_task = get_task(conn, task_id)
    _fire_kanban_lifecycle_hook(
        "kanban_task_blocked",
        task_id,
        board=get_current_board(),
        assignee=_blocked_task.assignee if _blocked_task else None,
        run_id=run_id,
        reason=reason,
    )
    return True



def promote_task(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    actor: str,
    reason: Optional[str] = None,
    force: bool = False,
    dry_run: bool = False,
) -> tuple[bool, Optional[str]]:
    """Manually promote a `todo` or `blocked` task to `ready`.

    Mirrors the automatic promotion done by ``recompute_ready`` but
    drives it from a deliberate operator action with an audit-trail
    entry. Refuses to promote if any parent dep is not in a terminal
    state (`done`/`archived`) unless ``force=True``. Does NOT change
    assignee or claim state. Returns ``(True, None)`` on success and
    ``(False, reason)`` if refused. ``dry_run=True`` validates the
    promotion would succeed without mutating state.
    """
    row = conn.execute(
        "SELECT status FROM tasks WHERE id = ?", (task_id,)
    ).fetchone()
    if row is None:
        return False, f"task {task_id} not found"

    cur_status = row["status"]
    if cur_status not in ("todo", "blocked"):
        return False, (
            f"task {task_id} is {cur_status!r}; promote only applies to "
            f"'todo' or 'blocked'"
        )

    if not force:
        parents = conn.execute(
            "SELECT t.id, t.status FROM tasks t "
            "JOIN task_links l ON l.parent_id = t.id "
            "WHERE l.child_id = ?",
            (task_id,),
        ).fetchall()
        unsatisfied = [
            p["id"] for p in parents
            if p["status"] not in ("done", "archived")
        ]
        if unsatisfied:
            return False, (
                f"unsatisfied parent dependencies: "
                f"{', '.join(unsatisfied)} (use --force to override)"
            )

    if dry_run:
        return True, None

    with write_txn(conn):
        upd = conn.execute(
            "UPDATE tasks SET status = 'ready' "
            "WHERE id = ? AND status IN ('todo', 'blocked')",
            (task_id,),
        )
        if upd.rowcount != 1:
            return False, f"task {task_id} status changed during promotion"
        _append_event(
            conn,
            task_id,
            "promoted_manual",
            {"actor": actor, "reason": reason, "forced": force},
        )

    return True, None


def unblock_task(conn: sqlite3.Connection, task_id: str, *, barrier_out: Optional[dict] = None) -> bool:
    """Transition ``blocked``/``scheduled`` -> ready or todo.

    Defensively closes any stale ``current_run_id`` pointer before flipping
    status. In the common path (``block_task`` closed the run already) this
    is a no-op. If a future or external write left the pointer dangling,
    the leaked run is closed as ``reclaimed`` inside the same txn so the
    runs invariant (``current_run_id IS NULL`` ⇔ run row in terminal
    state) holds for the rest of this function's lifetime.
    """
    now = int(time.time())
    with write_txn(conn):
        if _dispatch_excluded(task_id):
            return False
        original = conn.execute(
            "SELECT * FROM tasks WHERE id=? AND status IN ('blocked','scheduled')",
            (task_id,)).fetchone()
        if original is None:
            return False
        # Publication proof needs the real unblocked event. Keep the
        # transition provisional until the claim preflight accepts it.
        conn.execute("SAVEPOINT native_unblock")
        stale = conn.execute(
            "SELECT current_run_id FROM tasks WHERE id = ? AND status IN ('blocked', 'scheduled')",
            (task_id,),
        ).fetchone()
        if stale and stale["current_run_id"]:
            conn.execute(
                """
                UPDATE task_runs
                   SET status = 'reclaimed', outcome = 'reclaimed',
                       summary = COALESCE(summary, 'invariant recovery on unblock'),
                       ended_at = ?,
                       claim_lock = NULL, claim_expires = NULL, worker_pid = NULL
                 WHERE id = ? AND ended_at IS NULL
                """,
                (now, int(stale["current_run_id"])),
            )
        # Re-gate on parent completion before flipping 'blocked' back to
        # 'ready'. Unconditionally setting status='ready' here bypasses the
        # parent-completion invariant (the dispatcher trusts that column);
        # if parents are still in progress the task must wait in 'todo'
        # until recompute_ready picks it up. RCA: Bug 2 at
        # kanban/boards/cookai/workspaces/t_a6acd07d/root-cause.md.
        undone_parents = conn.execute(
            "SELECT 1 FROM task_links l "
            "JOIN tasks p ON p.id = l.parent_id "
            "WHERE l.child_id = ? AND p.status != 'done' LIMIT 1",
            (task_id,),
        ).fetchone()
        new_status = "todo" if undone_parents else "ready"
        cur = conn.execute(
            "UPDATE tasks SET status = ?, current_run_id = NULL, "
            "consecutive_failures = 0, last_failure_error = NULL "
            "WHERE id = ? AND status IN ('blocked', 'scheduled')",
            (new_status, task_id),
        )
        if cur.rowcount != 1:
            return False
        _append_event(
            conn, task_id, "unblocked",
            {"status": new_status} if new_status != "ready" else None,
        )
        if new_status == "ready" and _is_native_direct_order_task(original):
            barrier, proof = _native_claim_preflight(conn, task_id, dict(original, status="ready"))
            if barrier:
                conn.execute("ROLLBACK TO native_unblock")
                conn.execute("RELEASE native_unblock")
                _defer_once(conn, task_id, 'unblock_deferred', barrier)
                # Surface the real refusal to the caller: a barrier-deferred
                # unblock must not be reported as "not blocked/scheduled?"
                # (the task IS blocked; the preflight refused). Callers pass
                # barrier_out to distinguish the two False paths. The
                # defer-once throttle keeps the event stream quiet, so this
                # out-param is the only reliable signal for operators.
                if barrier_out is not None:
                    barrier_out.clear()
                    barrier_out.update(task_id=task_id, barrier=barrier)
                return False
        conn.execute("RELEASE native_unblock")
        return True


def specify_triage_task(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    title: Optional[str] = None,
    body: Optional[str] = None,
    assignee: Optional[str] = None,
    author: Optional[str] = None,
) -> bool:
    """Flesh out a triage task and promote it to ``todo``.

    Atomically updates ``title`` / ``body`` / ``assignee`` (when provided)
    and transitions ``status: triage -> todo`` in a single write txn. Returns
    False when the task is missing or not in the ``triage`` column — callers
    should surface that as "nothing to specify" rather than an error.

    ``todo`` (not ``ready``) is the correct landing column: ``recompute_ready``
    promotes parent-free / parent-done todos to ``ready`` on the next
    dispatcher tick, which keeps the normal parent-gating behaviour intact
    for specified tasks that happen to have open parents.

    ``author`` is recorded on an audit comment only when at least one of
    ``title`` / ``body`` / ``assignee`` actually changed — avoids noisy
    comment spam for status-only promotions.
    """
    if title is not None and not title.strip():
        raise ValueError("title cannot be blank")
    assignee = _canonical_assignee(assignee)
    with write_txn(conn):
        existing = conn.execute(
            "SELECT title, body, assignee FROM tasks WHERE id = ? AND status = 'triage'",
            (task_id,),
        ).fetchone()
        if existing is None:
            return False
        sets: list[str] = ["status = 'todo'"]
        params: list[Any] = []
        changed_fields: list[str] = []
        if title is not None and title.strip() != (existing["title"] or ""):
            sets.append("title = ?")
            params.append(title.strip())
            changed_fields.append("title")
        if body is not None and (body or "") != (existing["body"] or ""):
            sets.append("body = ?")
            params.append(body)
            changed_fields.append("body")
        if assignee is not None and assignee != (existing["assignee"] or None):
            sets.append("assignee = ?")
            params.append(assignee)
            changed_fields.append("assignee")
        params.append(task_id)
        cur = conn.execute(
            f"UPDATE tasks SET {', '.join(sets)} "
            f"WHERE id = ? AND status = 'triage'",
            tuple(params),
        )
        if cur.rowcount != 1:
            return False
        if changed_fields and author and author.strip():
            # Inline INSERT (rather than ``add_comment``) because we're
            # already inside this function's write_txn — nested BEGIN
            # IMMEDIATE would raise OperationalError. We also skip the
            # 'commented' event that ``add_comment`` emits, since the
            # 'specified' event below already records the change.
            conn.execute(
                "INSERT INTO task_comments (task_id, author, body, created_at) "
                "VALUES (?, ?, ?, ?)",
                (
                    task_id,
                    author.strip(),
                    "Specified — updated "
                    + ", ".join(changed_fields)
                    + " and promoted to todo.",
                    int(time.time()),
                ),
            )
        _append_event(
            conn,
            task_id,
            "specified",
            {"changed_fields": changed_fields} if changed_fields else None,
        )
    # Outside the write_txn above, so we don't nest BEGIN IMMEDIATE — the
    # ready-promotion pass opens its own IMMEDIATE txn. This runs the same
    # logic the dispatcher would on its next tick, so a specified task
    # with no open parents flips straight to 'ready' here instead of
    # idling in 'todo' until the next sweep.
    recompute_ready(conn)
    return True


def decompose_triage_task(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    root_assignee: Optional[str],
    children: list[dict],
    author: Optional[str] = None,
    auto_promote: bool = True,
) -> Optional[list[str]]:
    """Fan a triage task out into child tasks and promote the root to ``todo``.

    The root task stays alive and becomes the parent of every child —
    when all children reach ``done``, the root promotes to ``ready`` and
    its assignee (typically the orchestrator profile) wakes back up to
    judge completion or spawn more work.

    ``children`` is a list of dicts, each shaped like::

        {
            "title": "...",
            "body": "...",                     # optional
            "assignee": "profile-name",        # optional, None -> default fallback
            "parents": [0, 2],                 # indices into this same children list
        }

    Returns the list of created child task ids (in input order) on
    success. Returns ``None`` when:
      - The root task does not exist
      - The root task is not in ``triage``
      - A cycle would result (caller built a bad graph)

    Validation of titles/assignees happens inside the same write_txn as
    the inserts so a malformed entry aborts the whole decomposition
    cleanly (no orphan children).
    """
    if not children:
        return None
    if root_assignee is not None:
        root_assignee = _canonical_assignee(root_assignee)

    # Pre-validate the children list shape outside the txn. Cheap checks
    # that don't need DB access. Bad input aborts before we touch the DB.
    for idx, child in enumerate(children):
        if not isinstance(child, dict):
            raise ValueError(f"child[{idx}] is not a dict")
        title = child.get("title")
        if not isinstance(title, str) or not title.strip():
            raise ValueError(f"child[{idx}].title is required")
        parents_idx = child.get("parents") or []
        if not isinstance(parents_idx, list):
            raise ValueError(f"child[{idx}].parents must be a list")
        for p in parents_idx:
            if not isinstance(p, int) or p < 0 or p >= len(children):
                raise ValueError(
                    f"child[{idx}].parents[{p}] is not a valid index into children"
                )
            if p == idx:
                raise ValueError(f"child[{idx}] cannot list itself as a parent")

    # Detect cycles in the sibling parent graph (Kahn's topological sort).
    # link_tasks() calls _would_cycle() for every new edge; here we check
    # the entire sibling graph before touching the DB.  A cycle silently
    # deadlocks every involved child in 'todo' because recompute_ready()
    # can never promote them.
    _in_deg = [0] * len(children)
    _adj: list[list[int]] = [[] for _ in range(len(children))]
    for _i, _c in enumerate(children):
        for _p in (_c.get("parents") or []):
            _adj[_p].append(_i)
            _in_deg[_i] += 1
    _queue = [_i for _i in range(len(children)) if _in_deg[_i] == 0]
    _seen = 0
    while _queue:
        _node = _queue.pop()
        _seen += 1
        for _nb in _adj[_node]:
            _in_deg[_nb] -= 1
            if _in_deg[_nb] == 0:
                _queue.append(_nb)
    if _seen != len(children):
        raise ValueError("cyclic dependency detected in decomposed children list")

    # We do the full decomposition in a SINGLE write_txn so it's
    # atomic: either every child is created AND the root flips to
    # ``todo``, or nothing changes. We deliberately do NOT call any
    # kb helper that opens its own write_txn (create_task, link_tasks,
    # add_comment) from inside this block — see architecture.md
    # write_txn pitfalls. Instead we inline the INSERTs and
    # _append_event calls.
    now = int(time.time())
    child_ids: list[str] = []
    with write_txn(conn):
        root_row = conn.execute(
            "SELECT id, status, tenant, workspace_kind, workspace_path "
            "FROM tasks WHERE id = ?",
            (task_id,),
        ).fetchone()
        if root_row is None:
            return None
        if root_row["status"] != "triage":
            return None
        tenant = root_row["tenant"]
        # Children inherit the root's workspace by default so a fan-out
        # of a code-gen task lands in the parent's project dir/worktree
        # rather than throwaway scratch tmp dirs. A child dict can still
        # override with its own 'workspace_kind' / 'workspace_path'.
        root_ws_kind = root_row["workspace_kind"] or "scratch"
        root_ws_path = root_row["workspace_path"]

        # Create children. Status is 'todo' regardless of parents — we
        # link them under the root AFTER creation so the dispatcher
        # sees a coherent state, and recompute_ready() at the end
        # promotes parent-free children to 'ready'.
        for idx, child in enumerate(children):
            new_id = _new_task_id()
            title = child["title"].strip()
            body = child.get("body")
            assignee = _canonical_assignee(child.get("assignee"))
            # Per-child override wins; otherwise inherit the root's
            # workspace. A child that sets workspace_kind without a path
            # falls back to the root path only when kinds match (so a
            # child can't accidentally point a 'dir' at the root's
            # worktree path or vice versa).
            child_ws_kind = child.get("workspace_kind") or root_ws_kind
            if child.get("workspace_path"):
                child_ws_path = child.get("workspace_path")
            elif child_ws_kind == root_ws_kind:
                child_ws_path = root_ws_path
            else:
                child_ws_path = None
            conn.execute(
                "INSERT INTO tasks "
                "(id, title, body, assignee, status, workspace_kind, "
                " workspace_path, tenant, created_at, created_by) "
                "VALUES (?, ?, ?, ?, 'todo', ?, ?, ?, ?, ?)",
                (
                    new_id,
                    title,
                    body if isinstance(body, str) else None,
                    assignee,
                    child_ws_kind,
                    child_ws_path,
                    tenant,
                    now,
                    (author or "decomposer"),
                ),
            )
            _append_event(
                conn, new_id, "created",
                {"by": author or "decomposer", "from_decompose_of": task_id},
            )
            child_ids.append(new_id)

        # Link children to their sibling parents (within the decomposed graph).
        for idx, child in enumerate(children):
            for p_idx in child.get("parents") or []:
                parent_id = child_ids[p_idx]
                child_id = child_ids[idx]
                conn.execute(
                    "INSERT OR IGNORE INTO task_links (parent_id, child_id) "
                    "VALUES (?, ?)",
                    (parent_id, child_id),
                )
                _append_event(
                    conn, child_id, "linked",
                    {"parent": parent_id, "child": child_id},
                )

        # Link the ROOT task as a child of every leaf child — i.e. the
        # root waits for the whole graph. Simpler than computing leaves:
        # link root under every child. Cycle-free because the root is
        # only ever a child here, never a parent of children.
        for cid in child_ids:
            conn.execute(
                "INSERT OR IGNORE INTO task_links (parent_id, child_id) "
                "VALUES (?, ?)",
                (cid, task_id),
            )

        # Flip the root: triage -> todo, set assignee to the orchestrator.
        sets = ["status = 'todo'"]
        params: list[Any] = []
        if root_assignee is not None:
            sets.append("assignee = ?")
            params.append(root_assignee)
        params.append(task_id)
        conn.execute(
            f"UPDATE tasks SET {', '.join(sets)} WHERE id = ?",
            tuple(params),
        )

        # Audit comment + event on the root so the timeline shows the fan-out.
        if author and author.strip():
            conn.execute(
                "INSERT INTO task_comments (task_id, author, body, created_at) "
                "VALUES (?, ?, ?, ?)",
                (
                    task_id,
                    author.strip(),
                    "Decomposed into "
                    + ", ".join(child_ids)
                    + ". Root will wake when all children complete.",
                    now,
                ),
            )
        _append_event(
            conn, task_id, "decomposed",
            {
                "child_ids": child_ids,
                "root_assignee": root_assignee,
            },
        )

    # Outside the write_txn: promote parent-free children to 'ready'
    # so the dispatcher picks them up on its next tick. Same pattern
    # specify_triage_task uses.  When auto_promote is False children
    # stay in 'todo' until the user manually promotes them — useful
    # for manual-review-first workflows.
    if auto_promote:
        recompute_ready(conn)
    return child_ids


def archive_task(conn: sqlite3.Connection, task_id: str) -> bool:
    with write_txn(conn):
        cur = conn.execute(
            "UPDATE tasks SET status = 'archived', "
            "    claim_lock = NULL, claim_expires = NULL, worker_pid = NULL "
            "WHERE id = ? AND status != 'archived'",
            (task_id,),
        )
        if cur.rowcount != 1:
            return False
        # If archive happened while a run was still in flight (e.g. user
        # archived a running task from the dashboard), close that run with
        # outcome='reclaimed' so attempt history isn't orphaned.
        run_id = _end_run(
            conn, task_id,
            outcome="reclaimed", status="reclaimed",
            summary="task archived with run still active",
        )
        _append_event(conn, task_id, "archived", None, run_id=run_id)
    # ``archived`` parents no longer block children, same as ``done``.
    # Promote newly-unblocked dependents immediately instead of waiting
    # for a later dispatcher tick.
    recompute_ready(conn)
    return True


def delete_archived_task(conn: sqlite3.Connection, task_id: str) -> bool:
    """Permanently remove an already-archived task and its related rows.

    Safety guard: only archived tasks can be deleted. Active / blocked / done
    tasks must be explicitly archived first so accidental data loss requires a
    second deliberate action.
    """
    with write_txn(conn):
        row = conn.execute(
            "SELECT status FROM tasks WHERE id = ?",
            (task_id,),
        ).fetchone()
        if not row or row["status"] != "archived":
            return False
        conn.execute(
            "DELETE FROM task_links WHERE parent_id = ? OR child_id = ?",
            (task_id, task_id),
        )
        conn.execute("DELETE FROM task_comments WHERE task_id = ?", (task_id,))
        conn.execute("DELETE FROM task_events WHERE task_id = ?", (task_id,))
        conn.execute("DELETE FROM task_runs WHERE task_id = ?", (task_id,))
        conn.execute("DELETE FROM kanban_notify_subs WHERE task_id = ?", (task_id,))
        cur = conn.execute("DELETE FROM tasks WHERE id = ?", (task_id,))
        return cur.rowcount == 1


def delete_task(conn: sqlite3.Connection, task_id: str) -> bool:
    """Hard-delete a task and cascade to all related rows.

    Because the schema does not use ``ON DELETE CASCADE`` foreign keys,
    we explicitly delete from child tables first, then the task row.
    This keeps the operation atomic (single ``write_txn``).

    Returns ``True`` if the task existed and was deleted, ``False``
    if the task was not found.
    """
    with write_txn(conn):
        cur = conn.execute("DELETE FROM tasks WHERE id = ?", (task_id,))
        if cur.rowcount != 1:
            return False
        conn.execute("DELETE FROM task_links WHERE parent_id = ? OR child_id = ?", (task_id, task_id))
        conn.execute("DELETE FROM task_comments WHERE task_id = ?", (task_id,))
        conn.execute("DELETE FROM task_events WHERE task_id = ?", (task_id,))
        conn.execute("DELETE FROM task_runs WHERE task_id = ?", (task_id,))
        conn.execute("DELETE FROM kanban_notify_subs WHERE task_id = ?", (task_id,))
    recompute_ready(conn)
    return True


# ---------------------------------------------------------------------------
# Workspace resolution
# ---------------------------------------------------------------------------

def _git_toplevel(path: Path) -> Optional[Path]:
    """Return the git toplevel containing ``path``, or ``None`` if not in a repo."""
    try:
        result = subprocess.run(
            ["git", "-C", str(path), "rev-parse", "--show-toplevel"],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
    except Exception:
        return None
    if result.returncode != 0:
        return None
    out = (result.stdout or "").strip()
    if not out:
        return None
    try:
        return Path(out).expanduser().resolve()
    except Exception:
        return Path(out).expanduser()


def _git_branch_exists(repo_root: Path, branch_name: str) -> bool:
    try:
        result = subprocess.run(
            ["git", "-C", str(repo_root), "show-ref", "--verify", f"refs/heads/{branch_name}"],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
    except Exception:
        return False
    return result.returncode == 0


def _git_common_dir(path: Path) -> Optional[Path]:
    try:
        result = subprocess.run(
            ["git", "-C", str(path), "rev-parse", "--path-format=absolute", "--git-common-dir"],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
    except Exception:
        return None
    if result.returncode != 0:
        return None
    out = (result.stdout or "").strip()
    if not out:
        return None
    return Path(out).expanduser().resolve(strict=False)


def _git_dir(path: Path) -> Optional[Path]:
    try:
        result = subprocess.run(
            ["git", "-C", str(path), "rev-parse", "--path-format=absolute", "--git-dir"],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
    except Exception:
        return None
    if result.returncode != 0:
        return None
    out = (result.stdout or "").strip()
    if not out:
        return None
    return Path(out).expanduser().resolve(strict=False)


def _git_current_branch(path: Path) -> Optional[str]:
    try:
        result = subprocess.run(
            ["git", "-C", str(path), "branch", "--show-current"],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
    except Exception:
        return None
    if result.returncode != 0:
        return None
    branch = (result.stdout or "").strip()
    return branch or None


def _is_linked_worktree_checkout(path: Path) -> bool:
    git_dir = _git_dir(path)
    common_dir = _git_common_dir(path)
    if git_dir is None or common_dir is None:
        return False
    return git_dir != common_dir


def _main_repo_root_from_linked_worktree(path: Path) -> Optional[Path]:
    """Return the primary checkout root behind a linked worktree, or None.

    ``git rev-parse --path-format=absolute --git-common-dir`` inside a linked
    worktree points at ``<primary-checkout>/.git``; its parent is the primary
    checkout root. Used so a linked worktree passed as a workspace anchor is
    never shared directly between tasks.
    """
    common_dir = _git_common_dir(path)
    if common_dir is None:
        return None
    try:
        candidate = common_dir.parent.resolve()
    except Exception:
        candidate = common_dir.parent
    if (common_dir / "HEAD").is_file() and _git_toplevel(candidate) == candidate:
        return candidate
    return None


def _nearest_existing_path(path: Path) -> Path:
    current = path
    while not current.exists() and current != current.parent:
        current = current.parent
    return current


def _repo_root_for_worktree_target(path: Path) -> Optional[Path]:
    current = _nearest_existing_path(path).resolve(strict=False)
    while True:
        repo_root = _git_toplevel(current)
        if repo_root is not None:
            return repo_root
        if current == current.parent:
            return None
        current = current.parent


def _worktree_admin_dir(repo_common: Path, target: Path) -> Path:
    """Admin directory git keeps for a linked worktree of ``target``."""
    return repo_common / "worktrees" / target.name


def _git_worktree_is_locked(repo_root: Path, target: Path) -> bool:
    try:
        result = subprocess.run(
            ["git", "-C", str(repo_root), "worktree", "list", "--porcelain"],
            capture_output=True, text=True, timeout=30, check=False,
        )
    except Exception:
        return False
    if result.returncode != 0:
        return False
    wants = str(target.resolve(strict=False))
    current_path = None
    for line in (result.stdout or "").splitlines():
        if line.startswith("worktree "):
            current_path = line[len("worktree "):].strip()
        elif line.strip() == "locked" and current_path:
            try:
                if str(Path(current_path).resolve(strict=False)) == wants:
                    return True
            except Exception:
                continue
    return False


def _lock_git_worktree(repo_root: Path, target: Path, *, task_id: str = "") -> None:
    """Pin a task worktree against the global ``git worktree prune``.

    A prune run in the anchor repo deletes admin dirs whose ``gitdir`` file
    momentarily fails to resolve (observed when another process held the
    worktree). Once the admin dir is gone the checkout's ``.git`` pointer is
    dangling and the card is unusable. Locking is the native mechanism that
    makes prune skip the entry, and it is idempotent — an already-locked
    worktree is a no-op, never an error.
    """
    if not target.exists():
        return
    if _git_worktree_is_locked(repo_root, target):
        return
    reason = f"kanban task {task_id}".strip() if task_id else "kanban task worktree"
    try:
        subprocess.run(
            ["git", "-C", str(repo_root), "worktree", "lock",
             "--reason", reason, str(target)],
            capture_output=True, text=True, timeout=30, check=False,
        )
    except Exception:
        _log.debug("kanban worktree lock failed for %s", target, exc_info=True)


def _heal_orphaned_worktree(
    repo_root: Path, repo_common: Path, target: Path, branch_name: str
) -> bool:
    """Re-register a checkout whose admin dir was pruned; keep its files.

    Only the *git plumbing* is rebuilt (``.git`` pointer, ``worktrees/<name>``
    admin dir, HEAD, index). Working-tree files are never touched — they are
    the card's in-flight product and the reason this function exists instead
    of a fresh ``worktree add``.
    """
    if not target.is_dir():
        return False
    dot_git = target / ".git"
    if dot_git.exists():
        # A resolvable pointer means this is a healthy checkout of some other
        # repo; do not rewrite it, let ``git worktree add`` fail loudly.
        if dot_git.is_file():
            try:
                text = dot_git.read_text(encoding="utf-8").strip()
            except Exception:
                text = ""
            if text.startswith("gitdir:"):
                pointed = text.split(":", 1)[1].strip()
                if pointed and (target / pointed).exists():
                    return False
                if pointed and Path(pointed).exists():
                    return False
    admin = _worktree_admin_dir(repo_common, target)
    head_ref = f"refs/heads/{branch_name}"
    has_branch = subprocess.run(
        ["git", "-C", str(repo_root), "rev-parse", "--verify", "--quiet", head_ref],
        capture_output=True, text=True, timeout=30, check=False,
    ).returncode == 0
    if not has_branch:
        # Fall back to the anchor's HEAD so the index still matches the tree
        # the checkout was created from.
        head = subprocess.run(
            ["git", "-C", str(repo_root), "rev-parse", "HEAD"],
            capture_output=True, text=True, timeout=30, check=False,
        )
        if head.returncode != 0:
            return False
        head_value = (head.stdout or "").strip()
        if not head_value:
            return False
        head_content = head_value + "\n"
    else:
        head_content = f"ref: {head_ref}\n"
    try:
        admin.mkdir(parents=True, exist_ok=True)
        (admin / "gitdir").write_text(str(target / ".git") + "\n", encoding="utf-8")
        (admin / "commondir").write_text("../..\n", encoding="utf-8")
        (admin / "HEAD").write_text(head_content, encoding="utf-8")
        dot_git.parent.mkdir(parents=True, exist_ok=True)
        dot_git.write_text(f"gitdir: {admin}\n", encoding="utf-8")
    except Exception:
        _log.warning("kanban worktree heal: could not rewrite plumbing for %s", target, exc_info=True)
        return False
    # Index only; the working tree files stay exactly as the worker left them.
    rebuilt = subprocess.run(
        ["git", "-C", str(target), "read-tree", "HEAD"],
        capture_output=True, text=True, timeout=60, check=False,
    )
    if rebuilt.returncode != 0:
        _log.warning(
            "kanban worktree heal: read-tree failed for %s: %s",
            target, (rebuilt.stderr or rebuilt.stdout or "").strip()[:300],
        )
    # Repair authoritative links in both directions where git supports it.
    subprocess.run(
        ["git", "-C", str(repo_root), "worktree", "repair", str(target)],
        capture_output=True, text=True, timeout=60, check=False,
    )
    _log.info("kanban worktree heal: re-registered orphaned checkout %s", target)
    return True


def _ensure_git_worktree(repo_root: Path, target: Path, branch_name: str) -> None:
    """Materialize ``target`` as a linked git worktree under ``repo_root``."""
    target = target.expanduser()
    repo_common = _git_common_dir(repo_root)
    if target.exists() and repo_common is not None:
        target_common = _git_common_dir(target)
        if target_common == repo_common:
            _lock_git_worktree(repo_root, target, task_id=target.name)
            return
        if _heal_orphaned_worktree(repo_root, repo_common, target, branch_name):
            _lock_git_worktree(repo_root, target, task_id=target.name)
            return
    target.parent.mkdir(parents=True, exist_ok=True)
    if _git_branch_exists(repo_root, branch_name):
        cmd = ["git", "-C", str(repo_root), "worktree", "add", str(target), branch_name]
    else:
        cmd = [
            "git", "-C", str(repo_root), "worktree", "add", "-b", branch_name,
            str(target), "HEAD",
        ]
    result = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    if result.returncode != 0:
        stderr = (result.stderr or result.stdout or "").strip()
        raise RuntimeError(
            f"git worktree add failed for {target} on branch {branch_name}: {stderr}"
        )
    _lock_git_worktree(repo_root, target, task_id=target.name)


def _resolve_worktree_workspace(
    task: Task, *, board: Optional[str] = None
) -> tuple[Path, str]:
    """Resolve + materialize a linked git worktree for ``task``.

    When ``task.workspace_path`` is unset, the anchor is the board's
    ``default_workdir`` (a persistent project checkout). This keeps every
    worktree task under a meaningful, board-owned repo — ``<repo>/.worktrees/
    <task-id>`` — instead of silently landing under the dispatcher's current
    working directory (which is whatever directory the gateway happened to be
    launched from, e.g. the Hermes checkout). If no anchor is configured
    anywhere, we fail loudly rather than guess.
    """
    branch_name = (task.branch_name or "").strip() or f"wt/{task.id}"
    if not task.workspace_path:
        # Anchor on the board's configured default_workdir, not Path.cwd().
        # The dispatcher's CWD is incidental (gateway launch dir) and using it
        # scatters worktrees under whatever repo the gateway started in.
        board_slug = board if board else get_current_board()
        board_default = (read_board_metadata(board_slug).get("default_workdir") or "").strip()
        if not board_default:
            raise ValueError(
                f"task {task.id} has workspace_kind=worktree but no workspace_path, "
                f"and board {board_slug!r} has no default_workdir set. Set a board "
                "default workdir (a git repo) or create the task with "
                "--workspace worktree:<absolute-repo-path>."
            )
        anchor = Path(board_default).expanduser()
        if not anchor.is_absolute():
            raise ValueError(
                f"board {board_slug!r} default_workdir {board_default!r} is not "
                "absolute; use an absolute path to a git repo"
            )
        repo_root = _git_toplevel(anchor)
        if repo_root is None:
            raise ValueError(
                f"task {task.id} has workspace_kind=worktree but board "
                f"{board_slug!r} default_workdir {board_default!r} is not inside a git repo"
            )
        target = repo_root / ".worktrees" / task.id
        _ensure_git_worktree(repo_root, target, branch_name)
        return target, branch_name

    requested = Path(task.workspace_path).expanduser()
    if not requested.is_absolute():
        raise ValueError(
            f"task {task.id} has non-absolute worktree path "
            f"{task.workspace_path!r}; use an absolute path"
        )
    requested_resolved = requested.resolve(strict=False)

    if requested.exists() and _is_linked_worktree_checkout(requested):
        # A linked worktree used as an anchor must never be handed to the worker
        # as-is: that would let multiple tasks share one checkout and destroy
        # write isolation. Only accept it when it is already THIS task's own
        # persisted linked worktree; otherwise resolve the primary checkout
        # root and materialize <root>/.worktrees/<task-id> for this task.
        if (
            requested_resolved.parent.name == ".worktrees"
            and requested_resolved.name == task.id
        ):
            actual_branch = _git_current_branch(requested)
            return requested_resolved, actual_branch or branch_name
        repo_root = _main_repo_root_from_linked_worktree(requested)
        if repo_root is not None:
            target = repo_root / ".worktrees" / task.id
            _ensure_git_worktree(repo_root, target, branch_name)
            return target, branch_name
        actual_branch = _git_current_branch(requested)
        return requested_resolved, actual_branch or branch_name

    repo_root = _git_toplevel(requested)
    if repo_root is not None and requested_resolved == repo_root:
        target = repo_root / ".worktrees" / task.id
        _ensure_git_worktree(repo_root, target, branch_name)
        return target, branch_name

    repo_root = _repo_root_for_worktree_target(requested.parent)
    if repo_root is None:
        raise ValueError(
            f"task {task.id} worktree path {task.workspace_path!r} is not inside a git repo "
            "and does not point at a git repo root"
        )
    _ensure_git_worktree(repo_root, requested, branch_name)
    return requested, branch_name


def resolve_workspace(task: Task, *, board: Optional[str] = None) -> Path:
    """Resolve (and create if needed) the workspace for a task.

    - ``scratch``: a fresh dir under ``<board-root>/workspaces/<id>/``,
      where ``<board-root>`` is the active board's root. The path is the
      same for the dispatcher and every profile worker, so handoff is
      path-stable.
    - ``dir:<path>``: the path stored in ``workspace_path``.  Created
      if missing.  MUST be absolute — relative paths are rejected to
      prevent confused-deputy traversal where ``../../../tmp/attacker``
      resolves against the dispatcher's CWD instead of a meaningful
      root.  Users who want a kanban-root-relative workspace should
      compute the absolute path themselves.
    - ``worktree``: a real linked git worktree. If ``workspace_path`` names
      a repo root, Hermes treats it as an anchor and materializes a linked
      worktree at ``<repo>/.worktrees/<task-id>``. If ``workspace_path`` names
      a concrete target path, Hermes creates/reuses that linked worktree. With
      no ``workspace_path``, Hermes anchors on the board's ``default_workdir``
      and materializes ``<repo>/.worktrees/<task-id>`` per task; if no
      ``default_workdir`` is configured it raises rather than guessing from the
      dispatcher's CWD. When ``branch_name`` is empty, Hermes uses
      ``wt/<task-id>``.

    Persist the resolved path back to the task row via ``set_workspace_path``
    so subsequent runs reuse the same directory.
    """
    kind = task.workspace_kind or "scratch"
    if kind == "scratch":
        if task.workspace_path:
            # Legacy scratch tasks that were set to an explicit path get the
            # same absolute-path guard as dir: — consistent with the
            # threat model.
            p = Path(task.workspace_path).expanduser()
            if not p.is_absolute():
                raise ValueError(
                    f"task {task.id} has non-absolute workspace_path "
                    f"{task.workspace_path!r}; workspace paths must be absolute"
                )
        else:
            p = workspaces_root(board=board) / task.id
        p.mkdir(parents=True, exist_ok=True)
        return p
    if kind == "dir":
        if not task.workspace_path:
            raise ValueError(
                f"task {task.id} has workspace_kind=dir but no workspace_path"
            )
        p = Path(task.workspace_path).expanduser()
        if not p.is_absolute():
            raise ValueError(
                f"task {task.id} has non-absolute workspace_path "
                f"{task.workspace_path!r}; use an absolute path "
                f"(relative paths are ambiguous against the dispatcher's CWD)"
            )
        p.mkdir(parents=True, exist_ok=True)
        return p
    if kind == "worktree":
        p, _branch_name = _resolve_worktree_workspace(task, board=board)
        return p
    raise ValueError(f"unknown workspace_kind: {kind}")


def set_workspace_path(
    conn: sqlite3.Connection, task_id: str, path: Path | str
) -> None:
    with write_txn(conn):
        conn.execute(
            "UPDATE tasks SET workspace_path = ? WHERE id = ?",
            (str(path), task_id),
        )


def set_branch_name(
    conn: sqlite3.Connection, task_id: str, branch_name: str
) -> None:
    with write_txn(conn):
        conn.execute(
            "UPDATE tasks SET branch_name = ? WHERE id = ?",
            (str(branch_name), task_id),
        )


# ---------------------------------------------------------------------------
def schedule_task(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    reason: Optional[str] = None,
    expected_run_id: Optional[int] = None,
) -> bool:
    """Park a task in ``scheduled`` so it is waiting on time, not human input.

    ``scheduled`` tasks are intentionally not dispatchable; an external cron,
    human action, or automation can later call ``unblock_task`` to re-gate them
    to ``ready`` (or ``todo`` if parents are still incomplete).
    """
    with write_txn(conn):
        params: list[Any] = [task_id]
        sql = """
            UPDATE tasks
               SET status       = 'scheduled',
                   claim_lock   = NULL,
                   claim_expires= NULL,
                   worker_pid   = NULL
             WHERE id = ?
               AND status IN ('todo', 'ready', 'running', 'blocked')
        """
        if expected_run_id is not None:
            sql += " AND current_run_id = ?"
            params.append(int(expected_run_id))
        cur = conn.execute(sql, params)
        if cur.rowcount != 1:
            return False
        run_id = _end_run(
            conn, task_id,
            outcome="scheduled", status="scheduled",
            summary=reason,
        )
        if run_id is None and reason:
            run_id = _synthesize_ended_run(
                conn, task_id,
                outcome="scheduled",
                summary=reason,
            )
        _append_event(conn, task_id, "scheduled", {"reason": reason}, run_id=run_id)
        return True


# Dispatcher (one-shot pass)
# ---------------------------------------------------------------------------

# After this many consecutive non-success attempts on a task/profile, the
# dispatcher stops retrying and parks the task in ``blocked`` with a reason so
# a human can investigate. Prevents retry storms when a worker repeatedly times
# out, crashes, or cannot spawn.
DEFAULT_FAILURE_LIMIT = 2
# Legacy alias — callers / tests still reference the old name.
DEFAULT_SPAWN_FAILURE_LIMIT = DEFAULT_FAILURE_LIMIT

# Max bytes to keep in a single worker log file. The dispatcher truncates
# and rotates on spawn if the file is larger than this at spawn time.
DEFAULT_LOG_ROTATE_BYTES = 2 * 1024 * 1024   # 2 MiB
DEFAULT_LOG_BACKUP_COUNT = 1

# Keep a little wall-clock budget for the worker to observe a terminal timeout
# and call kanban_block/kanban_complete before max_runtime_seconds kills it.
KANBAN_TERMINAL_TIMEOUT_GRACE_SECONDS = 30

# ---------------------------------------------------------------------------
# Respawn guard constants
# ---------------------------------------------------------------------------

# Patterns in last_failure_error that indicate a quota / auth blocker.
# These errors won't resolve by retrying immediately — auto-block instead.
_RESPAWN_BLOCKER_RE = re.compile(
    r"\b(quota|rate[\s_\-]?limit|429|403|auth\w*|"
    r"unauthorized|forbidden|billing|subscription|"
    r"access[\s_]denied|permission[\s_]denied|"
    r"invalid[\s_]api[\s_]key)\b",
    re.IGNORECASE,
)

# Within this window a completed run counts as "recent proof"; don't re-spawn.
_RESPAWN_GUARD_SUCCESS_WINDOW = 3600  # 1 hour

# Cooldown after a rate-limited (quota-wall) requeue before the dispatcher
# re-spawns the worker. Without this, a task released by the rate-limit path
# would be re-spawned on the very next tick and immediately bounce off the
# same quota wall, burning a worker slot every tick for hours. The cooldown
# spaces retries out so the board keeps cheaply probing whether quota is back
# without thrashing. Overridable via ``HERMES_KANBAN_RATE_LIMIT_COOLDOWN_SECONDS``
# for operators who want a tighter/looser probe cadence.
DEFAULT_RATE_LIMIT_COOLDOWN_SECONDS = 300  # 5 minutes

# Within this window a GitHub PR URL in a comment blocks re-spawn.
_RESPAWN_GUARD_PR_WINDOW = 86400  # 24 hours

# Pattern matching a GitHub PR URL in task comments.
_RESPAWN_GUARD_PR_URL_RE = re.compile(
    r"https?://github\.com/[^/\s]+/[^/\s]+/pull/\d+",
    re.IGNORECASE,
)


@dataclass
class DispatchResult:
    """Outcome of a single ``dispatch`` pass."""

    reclaimed: int = 0
    promoted: int = 0
    spawned: list[tuple[str, str, str]] = field(default_factory=list)
    """List of ``(task_id, assignee, workspace_path)`` triples."""
    skipped_unassigned: list[str] = field(default_factory=list)
    """Ready task ids skipped because they have no assignee at all.
    Operator-actionable — usually a misfiled task waiting for routing."""
    auto_assigned_default: list[str] = field(default_factory=list)
    """Task ids that were unassigned in the DB and had
    ``kanban.default_assignee`` applied this tick before spawning (#27145).
    Surfaces the auto-assignment to telemetry / CLI / dashboard so the
    operator can see when the dispatcher is acting on the fallback rule
    rather than on explicit per-task assignments."""
    skipped_nonspawnable: list[str] = field(default_factory=list)
    """Ready task ids skipped because their assignee names a control-plane
    lane (a Claude Code terminal like ``orion-cc``) rather than a Hermes
    profile. Expected steady-state on multi-lane setups; NOT an
    operator-actionable failure. Tracked separately so health telemetry
    can distinguish "real stuck" (nothing spawned but spawnable work
    available) from "correctly idle" (nothing spawnable in the queue)."""
    skipped_per_profile_capped: list[tuple[str, str, int]] = field(default_factory=list)
    """Tasks deferred this tick because their assignee is already at
    ``kanban.max_in_progress_per_profile`` (#21582). Each entry is
    ``(task_id, assignee, current_running_count)``. NOT an
    operator-actionable failure — the task will be picked up on a
    subsequent tick when the assignee has capacity. Separate bucket so
    telemetry / dashboards can show "this profile is busy" vs
    "task is genuinely stuck"."""
    spilled: list[tuple[str, str, str]] = field(default_factory=list)
    """Tasks moved from a saturated pool member to an idle one this tick
    (``kanban.pool_spillover``). Each entry is ``(task_id, from, to)``.
    Distinct from ``spawned`` so telemetry can show *dynamic re-selection*
    (the work moved to another worker) rather than a plain spawn."""
    skipped_pool_blocked: list[tuple[str, str, str]] = field(default_factory=list)
    """Tasks deferred because their assignee belongs to a resource-ledger
    pool that is not green / is cooling down, and no legal green pool member
    was available. Entry is ``(task_id, assignee, pool_status_reason)``.
    Prevents the dispatcher from burning paid/free quota on a lane the
    operator has already taken out of the candidate set."""
    skipped_write_domain_conflict: list[tuple[str, str]] = field(default_factory=list)
    """Tasks deferred because another running/same-tick worker already owns
    the same explicit write domain (workspace path). Entry is
    ``(task_id, write_domain_key)``. Prevents duplicate concurrent writes."""
    crashed: list[str] = field(default_factory=list)
    """Task ids reclaimed because their worker PID disappeared."""
    auto_blocked: list[str] = field(default_factory=list)
    """Task ids auto-blocked by the spawn-failure circuit breaker."""
    timed_out: list[str] = field(default_factory=list)
    """Task ids whose workers exceeded ``max_runtime_seconds``."""
    retried: list[tuple[str, str, str]] = field(default_factory=list)
    """Tasks auto-returned to the queue after a retryable block, as
    ``(task_id, cause, new_assignee)``. Bounded by ``kanban.retry_cap`` and
    never reset by elapsed time — a card that keeps failing the same way
    stops here with ``retry_cap_exhausted`` instead of looping on a timer."""
    stale: list[str] = field(default_factory=list)
    """Task ids reclaimed because no progress (heartbeat) was seen
    within ``dispatch_stale_timeout_seconds``."""
    synthetic_archived: list[str] = field(default_factory=list)
    """Explicitly provenance-tagged synthetic test orders archived by the
    native dispatcher. Never inferred from worker names or NULL workspaces."""
    respawn_guarded: list[tuple[str, str]] = field(default_factory=list)
    """Tasks skipped by the respawn guard, as ``(task_id, reason)`` pairs.

    Reasons: ``"blocker_auth"`` (quota/auth error — also auto-blocked),
    ``"recent_success"`` (completed run within guard window),
    ``"active_pr"`` (GitHub PR URL in a recent comment)."""
    rate_limited: list[str] = field(default_factory=list)
    """Task ids whose workers bailed on a provider rate-limit / quota wall
    (EX_TEMPFAIL sentinel exit) and were released back to ``ready`` WITHOUT
    counting a failure. These never trip the circuit breaker — a long quota
    window just makes the task bounce cheaply until the window clears."""
    skipped_locked: bool = False
    """True when this tick was skipped because another process already held
    the board's dispatch lock (issue #35240). A losing dispatcher does no
    DB writes this tick — the lock holder is making progress on the same
    board. This is the steady-state signal that a single-writer guard is
    actively preventing two dispatchers from racing on ``kanban.db``."""
    skipped_meta_cap: list[str] = field(default_factory=list)
    """Meta-work task ids deferred this tick by ``kanban.meta_ratio_cap``:
    the in-flight meta share (running + this tick's spawns) already met the
    cap, so these candidates were left ready instead of spawned. Deliberately
    never blocked — the task retries next tick. When ALL candidates are meta
    the fleet idles by design: the idle slots surface the product-spec supply
    gap instead of burning the whole chain on self-maintenance."""


# Bounded registry of recently-reaped worker child exits, populated by the
# reap loop at the top of ``dispatch_once`` and consulted by
# ``detect_crashed_workers`` to classify a dead-pid task.
#
# Entry: ``pid -> (raw_wait_status, reaped_at_epoch)``. We keep raw status
# so both ``os.WIFEXITED`` / ``os.WEXITSTATUS`` and ``os.WIFSIGNALED`` can
# be consulted. Entries are trimmed by age (and total size cap as a
# belt-and-braces against unbounded growth on exotic platforms).
_RECENT_WORKER_EXIT_TTL_SECONDS = 600
_RECENT_WORKER_EXITS_MAX = 4096
_recent_worker_exits: "dict[int, tuple[int, float]]" = {}


def _record_worker_exit(pid: int, raw_status: int) -> None:
    """Record a reaped child's exit status for later classification.

    Called from the reap loop in ``dispatch_once``. Safe to call many
    times; duplicate pids overwrite (pids can cycle, latest wins).
    """
    if not pid or pid <= 0:
        return
    now = time.time()
    _recent_worker_exits[int(pid)] = (int(raw_status), now)
    # Age-based trim: drop entries older than the TTL.
    if len(_recent_worker_exits) > _RECENT_WORKER_EXITS_MAX // 2:
        cutoff = now - _RECENT_WORKER_EXIT_TTL_SECONDS
        for _pid in [p for p, (_s, t) in _recent_worker_exits.items() if t < cutoff]:
            _recent_worker_exits.pop(_pid, None)
    # Size cap as a final guard.
    if len(_recent_worker_exits) > _RECENT_WORKER_EXITS_MAX:
        # Drop oldest half.
        ordered = sorted(_recent_worker_exits.items(), key=lambda kv: kv[1][1])
        for _pid, _ in ordered[: len(ordered) // 2]:
            _recent_worker_exits.pop(_pid, None)


def _classify_worker_exit(pid: int) -> "tuple[str, Optional[int]]":
    """Classify a recently-reaped worker by pid.

    Returns ``(kind, code)`` where ``kind`` is one of:

    * ``"clean_exit"`` — ``WIFEXITED`` with ``WEXITSTATUS == 0``. When the
      task is still ``running`` in the DB, this is a protocol violation
      (worker exited without calling ``kanban_complete`` / ``kanban_block``)
      and should be auto-blocked immediately — retrying will just loop.
    * ``"rate_limited"`` — ``WIFEXITED`` with status
      ``KANBAN_RATE_LIMIT_EXIT_CODE``. The worker bailed because the
      provider rate-limited / exhausted quota, NOT because the task failed.
      ``detect_crashed_workers`` releases the task back to ``ready`` without
      counting a failure, so a long quota window can't trip the breaker.
    * ``"nonzero_exit"`` — ``WIFEXITED`` with non-zero status. Real error.
    * ``"signaled"`` — ``WIFSIGNALED`` (OOM killer, SIGKILL, etc). Real crash.
    * ``"unknown"`` — pid was not in the reap registry (either reaped by
      something else, or died between reap tick and liveness check). Fall
      back to existing crashed-counter behavior.

    ``code`` is the exit status (for ``clean_exit`` / ``rate_limited`` /
    ``nonzero_exit``) or the signal number (for ``signaled``), or ``None``
    for ``unknown``.
    """
    entry = _recent_worker_exits.get(int(pid))
    if entry is None:
        return ("unknown", None)
    raw, _ = entry
    try:
        if os.WIFEXITED(raw):
            code = os.WEXITSTATUS(raw)
            if code == 0:
                return ("clean_exit", 0)
            if code == KANBAN_RATE_LIMIT_EXIT_CODE:
                return ("rate_limited", code)
            return ("nonzero_exit", code)
        if os.WIFSIGNALED(raw):
            return ("signaled", os.WTERMSIG(raw))
    except Exception:
        pass
    return ("unknown", None)


def reap_worker_zombies() -> "list[int]":
    """Reap all zombie children of this process without blocking.

    Returns the list of reaped PIDs. Safe to call when there are no
    children (returns []). No-op on Windows.
    """
    reaped: "list[int]" = []
    if os.name != "nt":
        try:
            while True:
                try:
                    pid, status = os.waitpid(-1, os.WNOHANG)
                except ChildProcessError:
                    break
                if pid == 0:
                    break
                _record_worker_exit(pid, status)
                reaped.append(pid)
        except Exception:
            pass
    return reaped


def _pid_alive(pid: Optional[int]) -> bool:
    """Return True if ``pid`` is still running on this host.

    Cross-platform: uses ``OpenProcess`` + ``WaitForSingleObject`` on
    Windows (via ``gateway.status._pid_exists``) and ``os.kill(pid, 0)``
    on POSIX. Returns False for falsy PIDs or on any OS error.

    **DO NOT** use ``os.kill(pid, 0)`` directly on Windows — Python's
    Windows ``os.kill`` treats ``sig=0`` as ``CTRL_C_EVENT`` (bpo-14484)
    and will broadcast it to the target's console group, potentially
    killing unrelated processes.

    **Zombie handling:** the existence check succeeds against zombie
    processes (post-exit, pre-reap) because the process table entry
    still exists. A worker that exits without being reaped by its
    parent would stay "alive" to the dispatcher forever. Dispatcher
    workers are started via ``start_new_session=True`` + intentional
    Popen handle abandonment, so init reaps them quickly — but during
    the window between exit and reap, we'd otherwise see stale "alive"
    signals. On Linux we peek at ``/proc/<pid>/status`` and treat
    ``State: Z`` as dead. On macOS we ask ``ps`` for the BSD ``stat``
    field and treat values containing ``Z`` as dead.
    """
    if not pid or pid <= 0:
        return False
    from gateway.status import _pid_exists
    if not _pid_exists(int(pid)):
        return False
    # Still here → process exists. Check for zombie on platforms
    # where we have a cheap, deterministic process-state probe.
    if sys.platform == "linux":
        try:
            with open(f"/proc/{int(pid)}/status", "r", encoding="utf-8") as f:
                for line in f:
                    if line.startswith("State:"):
                        # "State:\tZ (zombie)" → dead
                        if "Z" in line.split(":", 1)[1]:
                            return False
                        break
        except (FileNotFoundError, PermissionError, OSError):
            # proc entry gone → already reaped; treat as dead.
            # PermissionError shouldn't happen for our own children but
            # be defensive.
            pass
    elif sys.platform == "darwin":
        try:
            proc = subprocess.run(
                ["ps", "-o", "stat=", "-p", str(int(pid))],
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                text=True,
                timeout=1,
                check=False,
            )
            if proc.returncode != 0:
                return False
            if "Z" in (proc.stdout or "").strip():
                return False
        except (OSError, subprocess.SubprocessError, TimeoutError):
            # If the secondary probe fails, keep the kill(0) answer.
            pass
    return True


def _terminate_reclaimed_worker(
    pid: Optional[int],
    claim_lock: Optional[str],
    *,
    signal_fn=None,
) -> dict[str, Any]:
    """Best-effort host-local worker termination for reclaim paths."""
    import signal

    info: dict[str, Any] = {
        "prev_pid": int(pid) if pid else None,
        "host_local": False,
        "termination_attempted": False,
        "terminated": False,
        "sigkill": False,
    }
    if not pid or pid <= 0 or not claim_lock:
        return info

    host_prefix = f"{_claimer_id().split(':', 1)[0]}:"
    if not str(claim_lock).startswith(host_prefix):
        return info
    info["host_local"] = True

    kill = signal_fn if signal_fn is not None else (
        os.kill if hasattr(os, "kill") else None
    )
    if kill is None:
        return info

    info["termination_attempted"] = True
    try:
        kill(int(pid), signal.SIGTERM)
    except ProcessLookupError:
        # Process is already gone — that's a successful termination, not a
        # survival. Leaving terminated=False here would make the reclaim guard
        # misread a dead worker as still-alive and defer forever.
        info["terminated"] = True
        return info
    except OSError:
        return info

    for _ in range(10):
        if not _pid_alive(pid):
            info["terminated"] = True
            return info
        time.sleep(0.5)

    if _pid_alive(pid):
        try:
            # signal.SIGKILL doesn't exist on Windows; fall back to SIGTERM
            # (which maps to TerminateProcess via the stdlib shim).
            _sigkill = getattr(signal, "SIGKILL", signal.SIGTERM)
            kill(int(pid), _sigkill)
            info["sigkill"] = True
        except (ProcessLookupError, OSError):
            return info

    info["terminated"] = not _pid_alive(pid)
    return info


def _worker_survived_termination(termination: dict) -> bool:
    """True when we tried to kill our own host-local worker and it is still alive.

    Reclaiming in this state would release the claim and let the dispatcher
    spawn a second worker while the first is still running — the duplication
    loop. Only host-local workers we actually signalled count: a non-local
    claim lock or a no-op attempt (no ``os.kill`` available) must fall through
    to the normal release path, since we cannot manage that worker anyway.
    """
    return bool(
        termination.get("termination_attempted")
        and termination.get("host_local")
        and not termination.get("terminated")
    )


def _defer_reclaim_for_live_worker(
    conn: sqlite3.Connection,
    task_id: str,
    claim_lock: Optional[str],
    now: int,
    termination: dict,
    *,
    reason: str,
) -> None:
    """Hold a claim whose worker survived termination instead of releasing it.

    Extends ``claim_expires`` by ``RECLAIM_DEFER_GRACE_SECONDS`` so the task
    stays ``running`` (no duplicate spawn) and records a ``reclaim_deferred``
    event so the hold is visible in ``hermes kanban tail``. The next dispatch
    tick retries the kill; this is self-correcting because not spawning a
    duplicate is what lets the throttled worker finally die.
    """
    grace = now + RECLAIM_DEFER_GRACE_SECONDS
    with write_txn(conn):
        cur = conn.execute(
            "UPDATE tasks SET claim_expires = ? "
            "WHERE id = ? AND status = 'running' AND claim_lock IS ?",
            (grace, task_id, claim_lock),
        )
        if cur.rowcount != 1:
            return
        run_id = _current_run_id(conn, task_id)
        if run_id is not None:
            conn.execute(
                "UPDATE task_runs SET claim_expires = ? WHERE id = ?",
                (grace, run_id),
            )
        payload = {
            "reason": reason,
            "claim_lock": claim_lock,
            "claim_expires_now": grace,
        }
        payload.update(termination)
        _append_event(conn, task_id, "reclaim_deferred", payload, run_id=run_id)


def heartbeat_worker(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    note: Optional[str] = None,
    expected_run_id: Optional[int] = None,
) -> bool:
    """Record a ``heartbeat`` event + touch ``last_heartbeat_at``.

    Called by long-running workers as a liveness signal orthogonal to
    the PID check. A worker that forks a long-lived child (train loop,
    video encode, web crawl) can have its Python still alive while the
    actual work process is stuck; periodic heartbeats catch that.

    Returns True on success, False if the task is not in a state that
    should be heartbeating (not running, or claim expired).
    """
    now = int(time.time())
    with write_txn(conn):
        if expected_run_id is None:
            cur = conn.execute(
                "UPDATE tasks SET last_heartbeat_at = ? "
                "WHERE id = ? AND status = 'running'",
                (now, task_id),
            )
        else:
            cur = conn.execute(
                "UPDATE tasks SET last_heartbeat_at = ? "
                "WHERE id = ? AND status = 'running' AND current_run_id = ?",
                (now, task_id, int(expected_run_id)),
            )
        if cur.rowcount != 1:
            return False
        run_id = (
            int(expected_run_id)
            if expected_run_id is not None
            else _current_run_id(conn, task_id)
        )
        if run_id is not None:
            conn.execute(
                "UPDATE task_runs SET last_heartbeat_at = ? WHERE id = ?",
                (now, run_id),
            )
        _append_event(
            conn, task_id, "heartbeat",
            {"note": note} if note else None,
            run_id=run_id,
        )
    return True


def _default_max_runtime_seconds() -> "Optional[int]":
    """Default runtime bound for running tasks with no explicit limit.

    A3 (2026-12-31): ``max_runtime_seconds`` used to be strictly opt-in per
    task, so a wedged worker could hold a scarce slot indefinitely (a real
    6h+ Run on 2026-12-31 starved the dispatcher of its only healthy pool).
    Default 14400s (4h); a task's explicit value always wins. Set
    ``AROVA_KANBAN_DEFAULT_MAX_RUNTIME_SECONDS`` to a positive number to
    override, or to ``0``/a negative number to disable the default bound
    entirely (explicit per-task limits are still enforced either way).
    Timed-out tasks drop back to ``ready`` and re-spawn from their persisted
    workspace — the same lossless-continuation contract as explicit limits.
    """
    default = 14400
    raw = os.environ.get("AROVA_KANBAN_DEFAULT_MAX_RUNTIME_SECONDS", "").strip()
    if raw:
        try:
            value = int(float(raw))
        except (TypeError, ValueError):
            return default
        return value if value > 0 else None
    return default


def enforce_max_runtime(
    conn: sqlite3.Connection,
    *,
    signal_fn=None,
) -> list[str]:
    """Terminate workers whose per-task ``max_runtime_seconds`` has elapsed.

    Sends SIGTERM, waits a short grace window, then SIGKILL. Emits a
    ``timed_out`` event and drops the task back to ``ready`` so the next
    dispatcher tick re-spawns it — unless the spawn-failure circuit
    breaker has already given up, in which case the task stays blocked
    where ``_record_spawn_failure`` parked it.

    Runs host-local: only tasks claimed by this host are candidates
    (same reasoning as ``detect_crashed_workers``). ``signal_fn`` is a
    test hook; defaults to ``os.kill`` on POSIX.

    Tasks without an explicit ``max_runtime_seconds`` fall back to
    ``_default_max_runtime_seconds()`` (4h; env-overridable, ``0``
    disables) so a wedged worker cannot hold a slot indefinitely.
    """
    import signal
    timed_out: list[str] = []
    now = int(time.time())
    host_prefix = f"{_claimer_id().split(':', 1)[0]}:"
    default_limit = _default_max_runtime_seconds()

    if default_limit is not None:
        rows = conn.execute(
            "SELECT t.id, t.worker_pid, "
            "       COALESCE(r.started_at, t.started_at) AS active_started_at, "
            "       t.max_runtime_seconds, t.claim_lock "
            "FROM tasks t "
            "LEFT JOIN task_runs r ON r.id = t.current_run_id "
            "WHERE t.status = 'running' "
            "  AND COALESCE(r.started_at, t.started_at) IS NOT NULL "
            "  AND t.worker_pid IS NOT NULL"
        ).fetchall()
    else:
        rows = conn.execute(
            "SELECT t.id, t.worker_pid, "
            "       COALESCE(r.started_at, t.started_at) AS active_started_at, "
            "       t.max_runtime_seconds, t.claim_lock "
            "FROM tasks t "
            "LEFT JOIN task_runs r ON r.id = t.current_run_id "
            "WHERE t.status = 'running' AND t.max_runtime_seconds IS NOT NULL "
            "  AND COALESCE(r.started_at, t.started_at) IS NOT NULL "
            "  AND t.worker_pid IS NOT NULL"
        ).fetchall()
    for row in rows:
        lock = row["claim_lock"] or ""
        if not lock.startswith(host_prefix):
            continue
        limit_seconds = row["max_runtime_seconds"]
        if limit_seconds is None:
            if default_limit is None:
                continue
            limit_seconds = default_limit
        # Runtime is per attempt, not lifetime-of-task. ``tasks.started_at``
        # intentionally records the first time a task ever started, so retries
        # must be measured from the active task_runs row when present.
        elapsed = now - int(row["active_started_at"])
        if elapsed < int(limit_seconds):
            continue

        pid = int(row["worker_pid"])
        tid = row["id"]
        # SIGTERM then SIGKILL. Keep it simple: 5 s grace. Workers that
        # want a cleaner shutdown can install their own SIGTERM handler
        # before the grace expires.
        killed = False
        kill = signal_fn if signal_fn is not None else (
            os.kill if hasattr(os, "kill") else None
        )
        if kill is not None:
            try:
                kill(pid, signal.SIGTERM)
            except (ProcessLookupError, OSError):
                pass
            # Short polling wait — no time.sleep on the write txn.
            for _ in range(10):
                if not _pid_alive(pid):
                    break
                time.sleep(0.5)
            if _pid_alive(pid):
                try:
                    # signal.SIGKILL doesn't exist on Windows.
                    _sigkill = getattr(signal, "SIGKILL", signal.SIGTERM)
                    kill(pid, _sigkill)
                    killed = True
                except (ProcessLookupError, OSError):
                    pass

        with write_txn(conn):
            cur = conn.execute(
                "UPDATE tasks SET status = 'ready', claim_lock = NULL, "
                "claim_expires = NULL, worker_pid = NULL, "
                "last_heartbeat_at = NULL "
                "WHERE id = ? AND status = 'running' "
                "  AND worker_pid = ? AND claim_lock IS ?",
                (tid, pid, row["claim_lock"]),
            )
            if cur.rowcount == 1:
                payload = {
                    "pid": pid,
                    "elapsed_seconds": int(elapsed),
                    "limit_seconds": int(limit_seconds),
                    "default_limit_applied": row["max_runtime_seconds"] is None,
                    "sigkill": killed,
                }
                run_id = _end_run(
                    conn, tid,
                    outcome="timed_out", status="timed_out",
                    error=f"elapsed {int(elapsed)}s > limit {int(limit_seconds)}s",
                    metadata=payload,
                )
                _append_event(
                    conn, tid, "timed_out", payload, run_id=run_id,
                )
                timed_out.append(tid)
        # Increment the unified failure counter. Outside the write_txn
        # above because ``_record_task_failure`` opens its own. If the
        # breaker trips, this flips the task ``ready → blocked`` and
        # emits a ``gave_up`` event on top of the ``timed_out`` we
        # already emitted.
        if cur.rowcount == 1:
            _record_task_failure(
                conn, tid,
                error=f"elapsed {int(elapsed)}s > limit {int(limit_seconds)}s",
                outcome="timed_out",
                release_claim=False,
                end_run=False,
                event_payload_extra={"pid": pid, "sigkill": killed},
            )
    return timed_out


# Heartbeat staleness heartbeat gap — if a running task hasn't sent a
# heartbeat in this many seconds it's considered inactive regardless of
# the ``dispatch_stale_timeout_seconds`` threshold.  Hardcoded at 1 hour
# to match the original spec (">4h started + no commits in 1h").
_STALE_HEARTBEAT_GAP_SECONDS = 3600


def detect_stale_running(
    conn: sqlite3.Connection,
    *,
    stale_timeout_seconds: int = 0,
    signal_fn=None,
) -> list[str]:
    """Reclaim ``running`` tasks that show no progress (heartbeat) within the
    staleness window.

    A task is considered stale when BOTH of these hold:

    1. It has been running for longer than ``stale_timeout_seconds``
       (measured from the active run's ``started_at``, falling back to
       ``tasks.started_at`` on older runs).
    2. Its ``last_heartbeat_at`` is older than
       ``_STALE_HEARTBEAT_GAP_SECONDS`` (or NULL — never sent a heartbeat).

    On reclaim the task is reset to ``ready``, the run is closed with
    ``outcome='stale'``, and the host-local worker (if still running) is
    terminated.

    Only considers ``status='running'`` tasks. Blocked tasks are never
    candidates.  Returns the list of reclaimed task IDs.

    ``stale_timeout_seconds=0`` disables the check entirely (returns ``[]``
    immediately).  ``signal_fn`` is a test hook; defaults to ``os.kill``
    on POSIX.
    """
    if stale_timeout_seconds <= 0:
        return []


    now = int(time.time())
    host_prefix = f"{_claimer_id().split(':', 1)[0]}:"
    reclaimed: list[str] = []

    rows = conn.execute(
        "SELECT t.id, t.worker_pid, t.last_heartbeat_at, t.claim_lock, "
        "       COALESCE(r.started_at, t.started_at) AS active_started_at "
        "FROM tasks t "
        "LEFT JOIN task_runs r ON r.id = t.current_run_id "
        "WHERE t.status = 'running'"
    ).fetchall()

    for row in rows:
        # Skip if no started_at (shouldn't happen for running, but be safe).
        if row["active_started_at"] is None:
            continue

        elapsed = now - int(row["active_started_at"])
        if elapsed < stale_timeout_seconds:
            continue  # not old enough to check

        last_hb = row["last_heartbeat_at"]
        hb_age = (now - int(last_hb)) if last_hb is not None else None
        if hb_age is not None and hb_age < _STALE_HEARTBEAT_GAP_SECONDS:
            continue  # recent heartbeat → still alive

        pid = row["worker_pid"]
        tid = row["id"]
        lock = row["claim_lock"] or ""

        if not lock.startswith(host_prefix) and _matching_local_worker(pid, tid):
            continue
        # Terminate the worker if it's still host-local.
        termination = _terminate_reclaimed_worker(
            pid, lock, signal_fn=signal_fn,
        )

        # Never release a claim while our own worker is still alive: that would
        # spawn a duplicate beside it. Hold the claim and retry next tick.
        if _worker_survived_termination(termination):
            _defer_reclaim_for_live_worker(
                conn, tid, lock, now, termination,
                reason="heartbeat_stale_worker_alive",
            )
            continue

        with write_txn(conn):
            cur = conn.execute(
                "UPDATE tasks SET status = 'ready', claim_lock = NULL, "
                "claim_expires = NULL, worker_pid = NULL, "
                "last_heartbeat_at = NULL "
                "WHERE id = ? AND status = 'running' "
                "  AND claim_lock IS ?",
                (tid, row["claim_lock"]),
            )
            if cur.rowcount != 1:
                continue

            payload = {
                "elapsed_seconds": int(elapsed),
                "last_heartbeat_at": (
                    int(last_hb) if last_hb is not None else None
                ),
                "heartbeat_age_seconds": (
                    int(hb_age) if hb_age is not None else None
                ),
                "timeout_seconds": stale_timeout_seconds,
                "pid": int(pid) if pid else None,
            }
            payload.update(termination)

            run_id = _end_run(
                conn, tid,
                outcome="stale", status="stale",
                error=(
                    f"no heartbeat for {int(hb_age)}s "
                    if hb_age is not None
                    else "no heartbeat ever"
                ) + f" after {int(elapsed)}s running",
                metadata=payload,
            )
            _append_event(
                conn, tid, "stale", payload, run_id=run_id,
            )
            reclaimed.append(tid)

        # Intentionally NOT calling _record_task_failure here. Stale reclaim
        # is dispatcher-side detection of an absent heartbeat; the task is
        # going straight back to ``ready`` for re-dispatch. Counting it as
        # a worker failure would let two legitimately-long-running tasks
        # (>4h without explicit heartbeat) trip the circuit breaker and
        # auto-block, even though no worker actually failed. The 'stale'
        # event already lives in task_events for auditability; that's the
        # right surface for "this happened" without conflating with the
        # spawn_failed / timed_out / crashed counters.

    return reclaimed


def _error_fingerprint(error_text: str) -> str:
    """Normalize an error message for grouping identical failures.

    Strips host-specific details (PIDs, timestamps) so that errors
    with the same root cause produce the same fingerprint.
    """
    fp = re.sub(r'\bpid \d+\b', 'pid N', error_text[:80])
    fp = re.sub(r'\b\d{10,}\b', '<TS>', fp)
    return fp.lower().strip()


def detect_crashed_workers(conn: sqlite3.Connection) -> list[str]:
    """Reclaim ``running`` tasks whose worker PID is no longer alive.

    Appends a ``crashed`` event and drops the task back to ``ready``.
    Different from ``release_stale_claims``: this checks liveness
    immediately rather than waiting for the claim TTL.

    Only considers tasks claimed by *this host* — PIDs from other hosts
    are meaningless here. The host-local check is enough because
    ``_default_spawn`` always runs the worker on the same host as the
    dispatcher (the whole design is single-host).

    When the reap registry shows the worker exited cleanly (rc=0) but
    the task was still ``running`` in the DB, treat it as a protocol
    violation (worker answered conversationally without calling
    ``kanban_complete`` / ``kanban_block``) and trip the circuit breaker
    on the first occurrence — retrying a worker whose CLI keeps
    returning 0 without a terminal transition just loops forever.

    When the reap registry shows the worker exited with the rate-limit
    sentinel (``KANBAN_RATE_LIMIT_EXIT_CODE``), the worker bailed on a
    provider quota wall, NOT a task failure. Such tasks are released back
    to ``ready`` WITHOUT counting a failure (so a long quota window can't
    trip the breaker) and stamped with a quota-blocker error so
    ``check_respawn_guard`` defers their respawn until the window clears.
    The ids are returned via the ``_last_rate_limited`` function attribute
    (the public return stays the crashed-only ``list[str]``).
    """
    crashed: list[str] = []
    rate_limited: list[str] = []
    # Per-crash details collected inside the main txn, used after it
    # closes to run ``_record_task_failure`` (which needs its own
    # write_txn so can't nest). ``protocol_violation`` flags the
    # clean-exit-but-still-running case so we can trip the breaker
    # immediately instead of incrementing by 1.
    crash_details: list[tuple[str, int, str, bool, str]] = []
    # (task_id, pid, claimer, protocol_violation, error_text)
    # (task_id, profile, detail) — quota walls to record in the resource
    # ledger after the txn (mirrors crash_details handling).
    rate_limited_walls: list[tuple[str, str, str]] = []
    with write_txn(conn):
        rows = conn.execute(
            "SELECT id, worker_pid, claim_lock, started_at, assignee FROM tasks "
            "WHERE status = 'running' AND worker_pid IS NOT NULL"
        ).fetchall()
        host_prefix = f"{_claimer_id().split(':', 1)[0]}:"
        for row in rows:
            # Only check liveness for claims owned by this host.
            lock = row["claim_lock"] or ""
            if not lock.startswith(host_prefix):
                continue
            # Skip liveness check inside the launch-window grace period
            # so a freshly-spawned worker isn't reclaimed before its PID
            # is visible on /proc.
            started_at = row["started_at"] if "started_at" in row.keys() else None
            if started_at is not None:
                grace = _resolve_crash_grace_seconds()
                if time.time() - started_at < grace:
                    continue
            if _pid_alive(row["worker_pid"]):
                continue

            pid = int(row["worker_pid"])
            kind, code = _classify_worker_exit(pid)
            rate_limited_exit = False
            if kind == "clean_exit":
                # Worker subprocess returned 0 but its task is still
                # ``running`` in the DB — it exited without calling
                # ``kanban_complete`` / ``kanban_block``. Retrying won't
                # help.
                protocol_violation = True
                error_text = (
                    "worker exited cleanly (rc=0) without calling "
                    "kanban_complete or kanban_block — protocol violation"
                )
                event_kind = "protocol_violation"
                event_payload = {
                    "pid": pid,
                    "claimer": row["claim_lock"],
                    "exit_code": code,
                }
            elif kind == "rate_limited":
                # Worker bailed because the provider rate-limited / exhausted
                # quota (EX_TEMPFAIL sentinel). This is NOT a task failure —
                # the task is fine, the account just hit a wall. Release it
                # back to ``ready`` so the respawn guard defers it until the
                # quota window clears, and crucially do NOT count a failure
                # (skip ``_record_task_failure``) so a long quota window can't
                # trip the circuit breaker and permanently block the card.
                protocol_violation = False
                rate_limited_exit = True
                error_text = (
                    f"pid {pid} exited rate-limited (quota wall) — "
                    f"requeued without counting a failure"
                )
                event_kind = "rate_limited"
                event_payload = {
                    "pid": pid,
                    "claimer": row["claim_lock"],
                    "exit_code": code,
                }
            else:
                protocol_violation = False
                if kind == "nonzero_exit":
                    error_text = f"pid {pid} exited with code {code}"
                elif kind == "signaled":
                    error_text = f"pid {pid} killed by signal {code}"
                else:
                    error_text = f"pid {pid} not alive"
                event_kind = "crashed"
                event_payload = {"pid": pid, "claimer": row["claim_lock"]}
                if code is not None and kind != "unknown":
                    event_payload["exit_kind"] = kind
                    event_payload["exit_code"] = code

            cur = conn.execute(
                "UPDATE tasks SET status = 'ready', claim_lock = NULL, "
                "claim_expires = NULL, worker_pid = NULL "
                "WHERE id = ? AND status = 'running' "
                "  AND worker_pid = ? AND claim_lock IS ?",
                (row["id"], pid, row["claim_lock"]),
            )
            if cur.rowcount == 1:
                # Rate-limited requeues are a clean release, not a crash —
                # record the run outcome as ``rate_limited`` so the board
                # history doesn't show a phantom crash for a quota wall.
                _run_outcome = "rate_limited" if rate_limited_exit else "crashed"
                run_id = _end_run(
                    conn, row["id"],
                    outcome=_run_outcome, status=_run_outcome,
                    error=error_text,
                    metadata=dict(event_payload),
                )
                _append_event(
                    conn, row["id"], event_kind,
                    event_payload,
                    run_id=run_id,
                )
                if rate_limited_exit:
                    # Stamp the failure-error column so ``check_respawn_guard``
                    # recognizes this as a quota blocker and defers the
                    # respawn until the window clears — WITHOUT touching
                    # ``consecutive_failures`` (that's the whole point: no
                    # breaker trip on a throttle).
                    conn.execute(
                        "UPDATE tasks SET last_failure_error = ? WHERE id = ?",
                        (error_text[:500], row["id"]),
                    )
                    rate_limited.append(row["id"])
                    # Collect for post-txn ledger recording so the profile
                    # that just hit the wall cools down for ALL pending
                    # cards, not just this one (mirrors the worker-side
                    # dead-end classifier, which already records here).
                    rate_limited_walls.append(
                        (row["id"], row["assignee"] or "", error_text)
                    )
                else:
                    crashed.append(row["id"])
                    crash_details.append(
                        (row["id"], pid, row["claim_lock"],
                         protocol_violation, error_text)
                    )
    # Outside the main txn: increment the unified failure counter for
    # each crashed task. If the breaker trips, the task transitions
    # ready → blocked with a ``gave_up`` event on top of the ``crashed``
    # event we already emitted.
    #
    # Protocol-violation crashes force an immediate trip (failure_limit=1)
    # because clean-exit-without-transition is deterministic: the next
    # respawn will do exactly the same thing. Better to surface to a
    # human with a clear reason than to loop ``DEFAULT_FAILURE_LIMIT``
    # times first.
    auto_blocked: list[str] = []
    if crash_details:
        # Fingerprint errors to detect systemic failures.
        _fp_counts: dict[str, int] = {}
        for _, _, _, _, err_text in crash_details:
            fp = _error_fingerprint(err_text)
            _fp_counts[fp] = _fp_counts.get(fp, 0) + 1
        for tid, pid, claimer, protocol_violation, error_text in crash_details:
            fp = _error_fingerprint(error_text)
            is_systemic = (
                not protocol_violation
                and _fp_counts.get(fp, 0) >= 3
            )
            tripped = _record_task_failure(
                conn, tid,
                error=error_text,
                outcome="crashed",
                failure_limit=1 if (protocol_violation or is_systemic) else None,
                release_claim=False,
                end_run=False,
                event_payload_extra={"pid": pid, "claimer": claimer},
            )
            if tripped:
                auto_blocked.append(tid)
    # Stash auto-blocked ids on the function for the dispatch loop to pick up.
    # Keeps the public return type (``list[str]``) stable for direct callers
    # and tests that destructure the result; ``dispatch_once`` reads this
    # side-channel attribute to populate ``DispatchResult.auto_blocked``.
    detect_crashed_workers._last_auto_blocked = auto_blocked  # type: ignore[attr-defined]
    # Same side-channel for rate-limited requeues — these did NOT count a
    # failure and are NOT crashes, so they stay out of the ``crashed`` return.
    detect_crashed_workers._last_rate_limited = rate_limited  # type: ignore[attr-defined]
    # Outside the main txn: record each quota wall in the resource ledger so
    # the dispatcher's profile cooldown stops re-picking the wall-hitting
    # profile for other ready cards. Failures here are best-effort — the
    # task-level respawn guard still applies even if the ledger is busy.
    for _tid, _profile, _err in rate_limited_walls:
        if not _profile:
            continue
        try:
            record_provider_quota_wall(_profile, detail=_err)
        except Exception:
            pass
    return crashed


def _record_task_failure(
    conn: sqlite3.Connection,
    task_id: str,
    error: str,
    *,
    outcome: str,
    failure_limit: int = None,
    release_claim: bool = False,
    end_run: bool = False,
    event_payload_extra: Optional[dict] = None,
) -> bool:
    """Record a non-success outcome (spawn_failed / crashed / timed_out)
    and maybe trip the circuit breaker.

    Unified replacement for the old spawn-only ``_record_spawn_failure``.
    Every path that ends a task with a non-success outcome funnels
    through here so the ``consecutive_failures`` counter and the
    auto-block threshold stay consistent.

    Returns True when the task was auto-blocked (counter reached
    ``failure_limit``), False when it was just updated in place.

    Modes:

    * ``release_claim=True, end_run=True`` — spawn-failure path.
      Caller has a running task with an open run; this transitions
      it back to ``ready`` (or ``blocked`` when the breaker trips),
      releases the claim, and closes the run with ``outcome=<outcome>``.

    * ``release_claim=False, end_run=False`` — timeout/crash path.
      Caller has ALREADY flipped the task to ``ready`` and closed the
      run with the appropriate outcome. This just increments the
      counter; if the breaker trips, the task is re-transitioned
      ``ready → blocked`` and a ``gave_up`` event is emitted.

    ``event_payload_extra`` merges into the ``gave_up`` event payload
    when the breaker trips, so callers can include outcome-specific
    context (e.g. pid on crash, elapsed on timeout).

    Resolution order for the effective threshold:
      1. per-task ``max_retries`` if set (nothing else overrides)
      2. caller-supplied ``failure_limit`` (gateway passes the config
         value from ``kanban.failure_limit``; tests pass fixed values)
      3. ``DEFAULT_FAILURE_LIMIT``
    """
    if failure_limit is None:
        failure_limit = DEFAULT_FAILURE_LIMIT
    blocked = False
    with write_txn(conn):
        row = conn.execute(
            "SELECT consecutive_failures, status, max_retries "
            "FROM tasks WHERE id = ?", (task_id,),
        ).fetchone()
        if row is None:
            return False
        failures = int(row["consecutive_failures"]) + 1
        cur_status = row["status"]

        # Per-task override wins over both caller-supplied and default
        # thresholds. None (the common case) falls through.
        task_override = (
            row["max_retries"] if "max_retries" in row.keys() else None
        )
        if task_override is not None:
            effective_limit = int(task_override)
            limit_source = "task"
        else:
            effective_limit = int(failure_limit)
            limit_source = "dispatcher"

        if failures >= effective_limit:
            # Trip the breaker.
            if release_claim:
                # Spawn path: still running, also clear claim state.
                conn.execute(
                    "UPDATE tasks SET status = 'blocked', claim_lock = NULL, "
                    "claim_expires = NULL, worker_pid = NULL, "
                    "consecutive_failures = ?, last_failure_error = ? "
                    "WHERE id = ? AND status IN ('running', 'ready')",
                    (failures, error[:500], task_id),
                )
            else:
                # Timeout/crash path: task is already at ``ready``
                # with claim cleared; just flip to blocked + update
                # counter fields.
                conn.execute(
                    "UPDATE tasks SET status = 'blocked', "
                    "consecutive_failures = ?, last_failure_error = ? "
                    "WHERE id = ? AND status IN ('ready', 'running')",
                    (failures, error[:500], task_id),
                )
            run_id = None
            if end_run:
                # Only the spawn path has an open run to close.
                run_id = _end_run(
                    conn, task_id,
                    outcome="gave_up", status="gave_up",
                    error=error[:500],
                    metadata={
                        "failures": failures,
                        "trigger_outcome": outcome,
                        "effective_limit": effective_limit,
                        "limit_source": limit_source,
                    },
                )
            payload = {
                "failures": failures,
                "effective_limit": effective_limit,
                "limit_source": limit_source,
                "error": error[:500],
                "trigger_outcome": outcome,
            }
            if event_payload_extra:
                payload.update(event_payload_extra)
            _append_event(
                conn, task_id, "gave_up", payload, run_id=run_id,
            )
            blocked = True
        else:
            # Below threshold.
            if release_claim:
                # Spawn path: transition running → ready + clear claim.
                conn.execute(
                    "UPDATE tasks SET status = 'ready', claim_lock = NULL, "
                    "claim_expires = NULL, worker_pid = NULL, "
                    "consecutive_failures = ?, last_failure_error = ? "
                    "WHERE id = ? AND status = 'running'",
                    (failures, error[:500], task_id),
                )
            else:
                # Timeout/crash path: task is already at ``ready`` via
                # its own UPDATE. Just bookkeep the counter + last error.
                conn.execute(
                    "UPDATE tasks SET consecutive_failures = ?, "
                    "last_failure_error = ? WHERE id = ?",
                    (failures, error[:500], task_id),
                )
            if end_run:
                # Spawn path: close the open run with outcome.
                run_id = _end_run(
                    conn, task_id,
                    outcome=outcome, status=outcome,
                    error=error[:500],
                    metadata={"failures": failures},
                )
                _append_event(
                    conn, task_id, outcome,
                    {"error": error[:500], "failures": failures},
                    run_id=run_id,
                )
            # Timeout/crash path's caller already emitted its own event.
    return blocked


# Backward-compat alias. Old name is referenced from tests and possibly
# third-party callers. New code should call ``_record_task_failure``.
def _record_spawn_failure(
    conn: sqlite3.Connection,
    task_id: str,
    error: str,
    *,
    failure_limit: int = None,
) -> bool:
    return _record_task_failure(
        conn, task_id, error,
        outcome="spawn_failed",
        failure_limit=failure_limit,
        release_claim=True,
        end_run=True,
    )


def _set_worker_pid(conn: sqlite3.Connection, task_id: str, pid: int) -> None:
    """Record the spawned child's pid + emit a ``spawned`` event.

    The event's payload carries the pid so a human reading ``hermes kanban
    tail`` can correlate log lines with OS-level traces without opening
    the drawer.
    """
    with write_txn(conn):
        conn.execute(
            "UPDATE tasks SET worker_pid = ? WHERE id = ?",
            (int(pid), task_id),
        )
        run_id = _current_run_id(conn, task_id)
        if run_id is not None:
            conn.execute(
                "UPDATE task_runs SET worker_pid = ? WHERE id = ?",
                (int(pid), run_id),
            )
        _append_event(conn, task_id, "spawned", {"pid": int(pid)}, run_id=run_id)


def _clear_failure_counter(conn: sqlite3.Connection, task_id: str) -> None:
    """Reset the unified consecutive-failures counter.

    Called from ``complete_task`` on successful completion — a fresh
    success means the task + profile combination is working and any
    past failures are history. NOT called on spawn success anymore:
    a successful spawn proves the worker could start but says nothing
    about whether the run will succeed, so we need to let timeouts and
    crashes accumulate across spawn boundaries.
    """
    with write_txn(conn):
        conn.execute(
            "UPDATE tasks SET consecutive_failures = 0, "
            "last_failure_error = NULL WHERE id = ?",
            (task_id,),
        )


# Legacy alias for test-code and anything else that still imports it.
_clear_spawn_failures = _clear_failure_counter


# ---------------------------------------------------------------------------
# Failure attribution (task-level last_failure_error -> originating run)
# ---------------------------------------------------------------------------

_FAILURE_ATTRIBUTION_STOPWORDS = frozenset({
    "the", "and", "for", "with", "from", "that", "this", "into", "when",
    "then", "than", "have", "has", "had", "was", "were", "are", "is", "be",
    "been", "being", "not", "but", "or", "of", "to", "in", "on", "at",
    "by", "as", "it", "its", "a", "an", "worker", "pid", "exited",
})


def _failure_error_tokens(text: Optional[str]) -> set[str]:
    """Return comparable tokens for a failure text.

    The task-level ``last_failure_error`` is a shortened copy of a run's
    error (the rate-limit path stamps a human summary, not the raw provider
    message). Token overlap is therefore a better attribution signal than
    exact string equality.
    """
    if not text:
        return set()
    tokens: set[str] = set()
    for raw in re.findall(r"[a-z0-9]+", str(text).lower()):
        if len(raw) < 3 or raw in _FAILURE_ATTRIBUTION_STOPWORDS:
            continue
        tokens.add(raw)
    return tokens


def _failure_error_run_attribution(
    conn: sqlite3.Connection, task_id: str, error: Optional[str]
) -> Optional[int]:
    """Return the run id whose error most likely produced ``error``.

    ``tasks.last_failure_error`` is denormalized across attempts. Without
    attribution a stale quota/auth string from an old run keeps blocking
    every newer run forever. We resolve the owning run from the persisted
    ``task_runs.error`` values; no schema change and no direct DB writes.
    """
    target = _failure_error_tokens(error)
    if not target:
        return None
    best_id: Optional[int] = None
    best_score = 0.0
    rows = conn.execute(
        "SELECT id, error FROM task_runs "
        "WHERE task_id = ? AND error IS NOT NULL "
        "ORDER BY id DESC",
        (task_id,),
    ).fetchall()
    for row in rows:
        candidate = _failure_error_tokens(row["error"])
        if not candidate:
            continue
        score = len(target & candidate) / float(len(target))
        if score > best_score:
            best_id = int(row["id"])
            best_score = score
    # 0.75 keeps a short stamped summary attributable while rejecting
    # unrelated crash/auth texts from other attempts.
    return best_id if best_score >= 0.75 else None


def _independent_rate_handoff(conn, task_id, target):
    """Only a different, uniquely identified free quota can take over early."""
    last = conn.execute(
        "SELECT profile, outcome FROM task_runs WHERE task_id=? AND ended_at IS NOT NULL "
        "ORDER BY ended_at DESC, id DESC LIMIT 1", (task_id,)
    ).fetchone()
    if not last or last["outcome"] != "rate_limited" or not last["profile"] or last["profile"] == target:
        return False
    # Burst cap: an early handoff is a cheap probe of ONE other quota group.
    # If the task already burned ≥2 rate_limited runs inside the cooldown
    # window, every remaining group is almost certainly walled too — stop
    # probing and let the plain cooldown space the next attempt instead of
    # sweeping the whole fleet in a one-minute burst.
    window = _resolve_rate_limit_cooldown_seconds()
    if window > 0:
        rl_recent = conn.execute(
            "SELECT COUNT(*) FROM task_runs WHERE task_id=? AND outcome='rate_limited' "
            "AND ended_at IS NOT NULL AND ended_at >= ?",
            (task_id, int(time.time()) - window),
        ).fetchone()[0]
        if rl_recent >= 2:
            return False
    try:
        from hermes_cli.resource_eligibility import eligibility, pool_profiles, pool_quota_identity
        ledger = json.loads(_ledger_path().read_text())
        if _b05_ledger_validation_error(ledger) or _b05_ledger_identity_conflicts(ledger):
            return False
        if not eligibility(ledger, profile=target, now=time.time(), allow_paid=False)["eligible"]:
            return False
        def group_ids(profile):
            return {pool_quota_identity(p) for p in ledger["pools"] if profile in pool_profiles(p)}
        old, new = group_ids(last["profile"]), group_ids(target)
        return None not in old | new and len(old) == len(new) == 1 and old.isdisjoint(new)
    except (KeyError, ValueError, TypeError, OSError, RuntimeError):
        return False


def check_respawn_guard(conn: sqlite3.Connection, task_id: str) -> Optional[str]:
    """Return a guard reason if ``task_id`` should NOT be re-spawned, else None.

    Called per ready task in ``dispatch_once`` before any claim attempt.
    Returning a reason defers the spawn this tick; the task stays in
    ``ready`` and gets another chance on the next dispatcher tick.

    Checks in priority order:

    ``"rate_limit_cooldown"``
        The task's most recent run ended with the ``rate_limited`` outcome
        (a worker bailed on a provider quota wall via the EX_TEMPFAIL
        sentinel) within ``_resolve_rate_limit_cooldown_seconds()``. The
        quota almost certainly hasn't reset yet, so defer the respawn until
        the cooldown elapses — then allow a cheap probe. This is checked
        BEFORE ``blocker_auth`` because the rate-limit requeue stamps a
        quota-flavored ``last_failure_error`` that would otherwise match the
        auth-blocker regex and park the task forever (the rate-limit path
        never increments ``consecutive_failures``, so the breaker can't free
        it). Once the cooldown elapses the task falls through and respawns.

    ``"blocker_auth"``
        The task's last failure error matches a quota / authentication
        pattern. Retrying immediately is unlikely to help (rate limits
        reset on a timer; auth needs human action), so we defer to the
        next tick. The existing ``consecutive_failures`` counter still
        trips the auto-block circuit breaker after ``failure_limit``
        consecutive failures, so a persistent auth error eventually
        blocks via the normal path — but a transient 429 gets a few
        ticks of recovery first.

    ``"recent_success"``
        A completed run exists within ``_RESPAWN_GUARD_SUCCESS_WINDOW``
        seconds.  Useful work already succeeded for this task; wait for
        human review rather than immediately re-spawning.

    ``"active_pr"``
        A GitHub PR URL appears in a recent task comment (within
        ``_RESPAWN_GUARD_PR_WINDOW`` seconds).  A prior worker already
        opened a PR; re-spawning risks a duplicate PR on the same task.

    Stale / dead claim locks are NOT a guard reason — they are handled
    by ``release_stale_claims`` and ``detect_crashed_workers`` which
    reset the task to ``ready`` only after verifying the lock is
    genuinely dead (no live PID on this host).
    """
    row = conn.execute(
        "SELECT last_failure_error FROM tasks WHERE id = ?",
        (task_id,),
    ).fetchone()
    if row is None:
        return None

    now = int(time.time())

    # 1. Rate-limit cooldown. The most recent run ended ``rate_limited``
    #    (quota wall) — defer while inside the cooldown window, then allow a
    #    cheap probe. Must run BEFORE the blocker_auth regex check, because a
    #    rate-limit requeue stamps a quota-flavored last_failure_error that
    #    the regex would otherwise match → defer forever (no failure counter
    #    increment on this path means the breaker can never free it).
    #
    #    We look at the LATEST run only (ORDER BY ended_at DESC LIMIT 1): if a
    #    newer crash/completion superseded the rate-limit run, this guard
    #    no longer applies and the normal paths take over.
    rl_cooldown = _resolve_rate_limit_cooldown_seconds()
    latest_run = conn.execute(
        "SELECT id, outcome, ended_at, error FROM task_runs "
        "WHERE task_id = ? AND ended_at IS NOT NULL "
        "ORDER BY ended_at DESC, id DESC LIMIT 1",
        (task_id,),
    ).fetchone()
    if (
        latest_run is not None
        and latest_run["outcome"] == "rate_limited"
    ):
        if rl_cooldown <= 0:
            # Cooldown disabled — respawn immediately, and skip the
            # blocker_auth regex so the stamped rate-limit text doesn't
            # re-trap the task.
            return None
        ended_at = latest_run["ended_at"]
        if ended_at is not None and (now - int(ended_at)) < rl_cooldown:
            return "rate_limit_cooldown"
        # Cooldown elapsed — allow the respawn. Return early so the
        # blocker_auth check below doesn't catch the rate-limit text we
        # stamped on the task; this path intentionally retries forever
        # (cheaply, spaced by the cooldown) until quota returns or a real
        # crash/completion supersedes it.
        return None

    # 2. Quota / auth blocker: retrying immediately will not help.
    #
    #    The task-level error is a denormalized copy. Attribute it to the
    #    run that produced it before blocking: a newer run that already
    #    ended (for example ``blocked`` after a protocol slip) must not be
    #    held forever by an older run's quota/auth text. A blocker recorded
    #    by the latest run itself is still current and still blocks.
    err = row["last_failure_error"]
    if err and _RESPAWN_BLOCKER_RE.search(err):
        latest_error = latest_run["error"] if latest_run is not None else None
        latest_is_current_blocker = bool(
            latest_error and _RESPAWN_BLOCKER_RE.search(latest_error)
        )
        attributed_run_id = _failure_error_run_attribution(conn, task_id, err)
        stale_history = (
            attributed_run_id is not None
            and latest_run is not None
            and int(latest_run["id"]) > int(attributed_run_id)
        )
        if latest_is_current_blocker or not stale_history:
            return "blocker_auth"

    # 3. Completed run within guard window — proof of recent success.
    cutoff = now - _RESPAWN_GUARD_SUCCESS_WINDOW
    if conn.execute(
        "SELECT id FROM task_runs "
        "WHERE task_id = ? AND outcome = 'completed' AND ended_at >= ?",
        (task_id, cutoff),
    ).fetchone():
        return "recent_success"

    # 4. GitHub PR URL in a recent comment — prior worker already opened a PR.
    pr_cutoff = now - _RESPAWN_GUARD_PR_WINDOW
    for c in conn.execute(
        "SELECT body FROM task_comments WHERE task_id = ? AND created_at >= ?",
        (task_id, pr_cutoff),
    ).fetchall():
        if c["body"] and _RESPAWN_GUARD_PR_URL_RE.search(c["body"]):
            return "active_pr"

    return None


def has_spawnable_ready(conn: sqlite3.Connection) -> bool:
    """Return True iff there is at least one ready+assigned+unclaimed task
    whose assignee maps to a real Hermes profile.

    Used by the gateway- and CLI-embedded dispatchers' health telemetry to
    decide whether ``0 spawned`` is a "stuck" condition (real spawnable
    work waiting) or a "correctly idle" condition (only control-plane
    lanes like ``orion-cc`` / ``orion-research`` waiting on terminals
    that pull tasks via ``claim_task`` directly).

    Falls back to "any ready+assigned" if ``profile_exists`` is not
    importable (e.g. partial install) — preserves the old behavior so
    the warning still fires in degraded environments.
    """
    rows = conn.execute(
        "SELECT DISTINCT assignee FROM tasks "
        "WHERE status = 'ready' AND assignee IS NOT NULL "
        "    AND claim_lock IS NULL"
    ).fetchall()
    if not rows:
        return False
    try:
        from hermes_cli.profiles import profile_exists  # local import: avoids cycle
    except Exception:
        # Can't introspect — assume spawnable, preserve legacy behavior.
        return True
    for row in rows:
        if profile_exists(row["assignee"]):
            return True
    return False


def has_spawnable_review(conn: sqlite3.Connection) -> bool:
    """Return True iff there is at least one review+assigned+unclaimed task
    whose assignee maps to a real Hermes profile.

    Mirror of :func:`has_spawnable_ready` for the review column —
    used by the health telemetry to decide whether the dispatcher
    should have spawned a review agent.
    """
    rows = conn.execute(
        "SELECT DISTINCT assignee FROM tasks "
        "WHERE status = 'review' AND assignee IS NOT NULL "
        "    AND claim_lock IS NULL"
    ).fetchall()
    if not rows:
        return False
    try:
        from hermes_cli.profiles import profile_exists  # local import: avoids cycle
    except Exception:
        return True
    for row in rows:
        if profile_exists(row["assignee"]):
            return True
    return False


# ---------------------------------------------------------------------------
# Retry policy for honestly-blocked cards
# ---------------------------------------------------------------------------
# A worker that ends its turn without calling the lifecycle tool, or that is
# reclaimed from a dead claim, leaves a card `blocked` that is retryable in
# principle. Historically that job belonged to a separate B0.5 dispatcher with
# a 45-minute repair window, which had a bad failure mode: the window expired,
# the counter reset, and the same unfixed cause was retried forever — so time
# passing was mistaken for the problem being solved.
#
# The policy here has no clock at all:
#   * only causes on the whitelist are eligible,
#   * a card may be auto-retried at most ``kanban.retry_cap`` times in its
#     whole life (default 2), never replenished by elapsed time,
#   * two consecutive identical causes with no successful run in between stop
#     the card immediately (root cause demonstrably not eliminated),
#   * each retry goes to a different executor when one is available, so a
#     single model's quirk does not condemn the card.
DEFAULT_RETRY_CAP = 2

RETRYABLE_BLOCK_PREFIXES: tuple[str, ...] = (
    "worker ended its turn without kanban_complete/kanban_block",
    "worker interrupted during API call",
    "B05_ORPHANED_CLAIM_DEAD_WORKER",
    "B05_WORKER_EFFECT_UNKNOWN",
    "B05_VERIFIER_REPAIR_EXHAUSTED",
    "PASS_AMENDMENT_VERIFIER_DEFECT_ELIMINATED",
    "Iteration budget exhausted",
    "Contract deliverable missing",
    "delivery acceptance failed",
)

# The self-improvement review fork runs with a memory/skill-only thread
# whitelist. In production the main worker has occasionally observed that
# denial in its own turn ("review phase of this run denied file-edit tools")
# and blocked a card whose implementation was already verified. That is a
# harness-side restriction leak, not a card defect — treat it as retryable so
# the same card resumes under the normal bounded retry policy.
RETRYABLE_BLOCK_MARKERS: tuple[str, ...] = (
    "review phase of this run denied",
    "background review denied",
    # 2026-12-12: live workers phrased the same harness-side leak differently.
    # The worker's own tool calls in that run succeeded; it self-diagnosed
    # "review layer" revocation and blocked a verified delta. Keep these
    # retryable so the original card resumes instead of parking forever.
    "tool access denied by review layer",
    "terminal/write_file/patch",
    "tool mode revoked",
)

# Causes that are explicitly NOT retried: they need a human decision, a
# contract fix, or a credential change — retrying only burns quota.
NON_RETRYABLE_MARKERS: tuple[str, ...] = (
    "PASS cannot be verified",
    "unauthorized",
    "authentication required",
    "provider authentication required",
    "session/prompt failed",
    "401",
    "403",
    "invalid api key",
    "quota exhausted",
    "B05_ELIGIBILITY",
)

# Closed, desensitised exception classes for blocked-event reconciliation.
# The dispatcher records only the class, a cause fingerprint and the next
# action; raw cause text is never copied into the classification event.
EXCEPTION_CLASS_SAFE_TRANSIENT = "SAFE_TRANSIENT"
EXCEPTION_CLASS_WAITING_RESOURCE = "WAITING_RESOURCE"
EXCEPTION_CLASS_DEFECT = "CONTRACT_VERIFIER_WORKSPACE_DEPENDENCY"
EXCEPTION_CLASS_PROTECTED = "OWNER_SAFETY_NO_RESUME"
EXCEPTION_CLASS_RETRY_EXHAUSTED = "RETRY_EXHAUSTED"
EXCEPTION_CLASS_UNKNOWN_EFFECT = "UNKNOWN_EFFECT"
EXCEPTION_CLASS_UNKNOWN = "UNKNOWN"

EXCEPTION_NEXT_ACTIONS: dict[str, str] = {
    EXCEPTION_CLASS_SAFE_TRANSIENT: "EXISTING_NATIVE_RETRY_WITHIN_CAP",
    EXCEPTION_CLASS_WAITING_RESOURCE: "APPLY_EXISTING_RESOURCE_COOLDOWN_OR_WAIT",
    EXCEPTION_CLASS_DEFECT: "FIX_CONTRACT_VERIFIER_WORKSPACE_OR_DEPENDENCY",
    EXCEPTION_CLASS_PROTECTED: "KEEP_OWNER_SAFETY_NO_RESUME_HOLD",
    EXCEPTION_CLASS_RETRY_EXHAUSTED: "STOP_AUTO_RETRY_REQUIRES_ROOT_CAUSE_FIX",
    EXCEPTION_CLASS_UNKNOWN_EFFECT: "RECONCILE_UNKNOWN_EFFECT_NO_RETRY",
    EXCEPTION_CLASS_UNKNOWN: "WAKE_EXISTING_HERMES_BOT_INVESTIGATION",
}

# Ordered high-to-low precedence: a safe-transient prefix never overrides a
# concrete protected, unknown-effect, waiting/resource, or defect marker.
EXCEPTION_CLASS_MARKERS: tuple[tuple[str, tuple[str, ...]], ...] = (
    (EXCEPTION_CLASS_UNKNOWN_EFFECT, (
        "unknown_effect", "unknown effect", "effect_unknown",
        "effect unknown", "b05_worker_effect_unknown",
    )),
    (EXCEPTION_CLASS_PROTECTED, (
        "owner_hold", "owner hold", "safety_hold", "safety hold",
        "no_resume", "no resume", "safety stop", "owner decision",
    )),
    (EXCEPTION_CLASS_RETRY_EXHAUSTED, (
        "retry_cap_exhausted", "retry cap exhausted", "retries exhausted",
        "retry budget exhausted", "retry limit reached", "attempts exhausted",
    )),
    (EXCEPTION_CLASS_WAITING_RESOURCE, (
        "authentication required", "provider authentication required",
        "session/prompt failed", "no longer owns this run",
        "quota wall", "quota exhausted", "rate limit", "rate-limit",
        "round_credit_cap_exhausted", "frequency limit", "usage limit",
        "429", "cooling", "cooldown",
        "provider quota", "at capacity", "capacity reached", "entitlement",
        "unauthorized", "invalid api key", "permission denied",
        "credential rejected", "credential expired", "credential unavailable",
        "missing credential", "api key rejected", "waiting", "parked",
        "scheduled",
    )),
    (EXCEPTION_CLASS_DEFECT, (
        "pass cannot be verified", "missing_test_verifier",
        "missing test verifier", "verifier", "contract", "workspace",
        "worktree", "allowed_paths", "allowed paths", "base_sha",
        "dependency", "missing dependency", "not_published",
        "publish=main", "publish failed", "review-required",
        "test conflict", "adoption consumer", "worktree gitdir",
        "skipped_not_a_repo", "canary", "unproven", "not executed",
        "provider_mismatch", "publish_rebase_conflict", "publish_blocked",
        "publish not authorized",
        "pass boundaries", "pass boundary", "empty card", "worktree metadata",
        "npx vitest", "tests_not_executed", "not alive", "pid ",
    )),
)

EXCEPTION_GROUPS: dict[str, str] = {
    EXCEPTION_CLASS_UNKNOWN_EFFECT: "UNKNOWN_EFFECT_RECONCILE",
    EXCEPTION_CLASS_PROTECTED: "PROTECTED_HOLD",
    EXCEPTION_CLASS_RETRY_EXHAUSTED: "RETRY_BUDGET_EXHAUSTED",
    EXCEPTION_CLASS_WAITING_RESOURCE: "RESOURCE_WAITING_WALL",
    EXCEPTION_CLASS_DEFECT: "DEFECT_CONTRACT_VERIFIER_WORKSPACE",
    EXCEPTION_CLASS_SAFE_TRANSIENT: "SAFE_TRANSIENT",
    EXCEPTION_CLASS_UNKNOWN: "UNKNOWN_CAUSE",
}


def exception_group(klass: str, cause_low: str) -> str:
    """Deterministic same-cause grouping key for aggregate governance.

    Keeps the closed seven-class taxonomy while letting the native dispatcher
    merge identical root causes without creating new orders or repeating work.
    """
    if klass == EXCEPTION_CLASS_DEFECT:
        if "missing_test_verifier" in cause_low or "test verifier" in cause_low or "npx vitest" in cause_low:
            return "DEFECT_MISSING_TEST_VERIFIER"
        if "provider_mismatch" in cause_low:
            return "DEFECT_PROVIDER_MISMATCH"
        if "publish" in cause_low or "worktree" in cause_low or "gitdir" in cause_low or "not_published" in cause_low:
            return "DEFECT_PUBLISH_WORKTREE"
        if "empty card" in cause_low:
            return "DEFECT_EMPTY_CARD"
        if "not alive" in cause_low or "pid " in cause_low:
            return "DEFECT_WORKER_CRASH"
        return "DEFECT_CONTRACT_VERIFIER_WORKSPACE"
    if klass == EXCEPTION_CLASS_WAITING_RESOURCE:
        if any(_has_marker(cause_low, m) for m in ("authentication required", "unauthorized", "401", "403")):
            return "RESOURCE_WAITING_AUTH"
        if any(_has_marker(cause_low, m) for m in ("429", "quota", "rate limit", "cooling", "cooldown")):
            return "RESOURCE_WAITING_QUOTA"
    return EXCEPTION_GROUPS.get(klass, "UNKNOWN_CAUSE")


def _has_marker(low: str, marker: str) -> bool:
    """Match a marker without mistaking hex IDs / order IDs for HTTP status."""
    if len(marker) == 3 and marker.isdigit():
        return re.search(
            r"(?<![0-9a-f])" + re.escape(marker) + r"(?![0-9a-f])", low
        ) is not None
    return marker in low


def _cause_fingerprint_text(low: str) -> str:
    """Strip volatile request/session identifiers before hashing a root cause.

    Production 429 walls (t_95d95d9b events 53491/53565) carry a fresh
    ``request_id: chatcmpl-<hex>`` every attempt. Hashing the raw text gave
    two different ``causeFingerprint`` values for one identical quota wall,
    so ``exception_classified`` and ``record_provider_quota_wall`` were
    replayed instead of being idempotent. HTTP status codes and the stable
    cause words are preserved.
    """
    text = re.sub(
        r"(request[_\s-]?id\s*[:=]?\s*)[\w-]{6,}", r"\1<request_id>", low
    )
    text = re.sub(r"\bchatcmpl-[0-9a-f]+\b", "<request_id>", text)
    text = re.sub(r"(?<![0-9a-z])[0-9a-f]{7,40}(?![0-9a-z])", "<hex>", text)
    return re.sub(r"\s+", " ", text).strip()


def classify_blocked_exception(cause: str) -> dict:
    """Classify one blocked cause into the closed exception taxonomy.

    Deterministic, side-effect free, and safe to replay. Only an explicit
    SAFE_TRANSIENT match from the existing retry whitelist may enter the
    native retry path; every other class is recorded and left untouched.
    """
    text = re.sub(r"\s+", " ", str(cause or "")).strip()
    low = text.lower()
    klass = EXCEPTION_CLASS_UNKNOWN
    if text.startswith("PASS_AMENDMENT_VERIFIER_DEFECT_ELIMINATED"):
        klass = EXCEPTION_CLASS_SAFE_TRANSIENT
    elif low:
        matched = False
        for name, markers in EXCEPTION_CLASS_MARKERS:
            if any(_has_marker(low, marker) for marker in markers):
                klass = name
                matched = True
                break
        if not matched and _is_retryable(text):
            klass = EXCEPTION_CLASS_SAFE_TRANSIENT
    stable = _cause_fingerprint_text(low)
    fingerprint = (
        hashlib.sha256(stable.encode("utf-8", "replace")).hexdigest()[:16]
        if stable else "empty"
    )
    return {
        "class": klass,
        "nextAction": EXCEPTION_NEXT_ACTIONS[klass],
        "fingerprint": fingerprint,
        "causeKnown": klass != EXCEPTION_CLASS_UNKNOWN,
        "effectKnown": klass != EXCEPTION_CLASS_UNKNOWN_EFFECT,
        "exceptionGroup": exception_group(klass, low),
        "needsReconciliation": klass == EXCEPTION_CLASS_UNKNOWN_EFFECT,
    }


_EXCEPTION_RESOURCE_WALL_MARKERS: tuple[str, ...] = (
    "authentication required", "provider authentication required",
    "session/prompt failed", "no longer owns this run", "quota wall",
    "quota exhausted", "rate limit", "rate-limit", "frequency limit",
    "usage limit", "429", "provider quota", "cooling", "cooldown",
    "at capacity", "capacity reached", "entitlement", "unauthorized",
    "invalid api key", "permission denied", "credential rejected",
    "credential expired", "credential unavailable", "missing credential",
    "api key rejected",
)


def _is_resource_wall_cause(cause: str) -> bool:
    low = re.sub(r"\s+", " ", str(cause or "")).lower()
    return any(_has_marker(low, marker) for marker in _EXCEPTION_RESOURCE_WALL_MARKERS)


def _exception_event_exists(
    conn: sqlite3.Connection, task_id: str, kind: str, dedupe_key: str
) -> bool:
    rows = conn.execute(
        "SELECT payload FROM task_events WHERE task_id = ? AND kind = ? "
        "ORDER BY id DESC LIMIT 100",
        (task_id, kind),
    ).fetchall()
    for row in rows:
        try:
            payload = json.loads(row["payload"] or "{}")
        except (TypeError, ValueError):
            continue
        if isinstance(payload, dict) and payload.get("dedupeKey") == dedupe_key:
            return True
    return False


def _record_exception_event(
    conn: sqlite3.Connection,
    task_id: str,
    kind: str,
    payload: dict,
    dedupe_key: str,
) -> bool:
    """Insert one idempotent classification event; replay is a no-op."""
    with write_txn(conn):
        if _exception_event_exists(conn, task_id, kind, dedupe_key):
            return False
        data = dict(payload)
        data["dedupeKey"] = dedupe_key
        _append_event(conn, task_id, kind, data)
        return True


def _qualified_rotation_candidates(
    conn: sqlite3.Connection, candidates: Iterable[str]
) -> list[str]:
    """Filter executor rotation to profiles that are actually qualified now.

    Reuses the existing resource ledger guards; an unmanaged profile with no
    ledger entry remains eligible. A cooled/quota-blocked/capped profile must
    not be chosen just to be bounced back by the resource-pool guard.
    """
    pool = [c for c in candidates if c]
    if not pool:
        return []
    try:
        blocked = _b05_blocked_profile_reasons(conn=conn)
    except Exception:
        blocked = {}
    try:
        limits = _b05_pool_dispatch_limits(conn)
    except Exception:
        limits = {}
    out: list[str] = []
    for profile in pool:
        if profile in blocked:
            continue
        info = limits.get(profile) if isinstance(limits, dict) else None
        if isinstance(info, dict) and int(info.get("available") or 0) <= 0:
            continue
        out.append(profile)
    return out


def _retry_cap_from_config() -> int:
    try:
        from hermes_cli.config import load_config
        cfg = load_config() or {}
        raw = ((cfg.get("kanban") or {}).get("retry_cap"))
        if raw is None:
            return DEFAULT_RETRY_CAP
        return max(0, int(raw))
    except Exception:
        return DEFAULT_RETRY_CAP


def _terminal_cause_from_payload(payload) -> str:
    try:
        data = json.loads(payload or "{}")
    except Exception:
        return str(payload or "")
    if isinstance(data, dict):
        return str(data.get("reason") or data.get("error") or "")
    return str(data)


def _latest_block_reason(conn: sqlite3.Connection, task_id: str) -> str:
    row = conn.execute(
        "SELECT payload FROM task_events "
        "WHERE task_id = ? AND kind IN ('blocked', 'auto_blocked', "
        "'gave_up', 'spawn_failed', 'crashed') "
        "ORDER BY created_at DESC, id DESC LIMIT 1",
        (task_id,),
    ).fetchone()
    return _terminal_cause_from_payload(row["payload"]) if row is not None else ""


def _is_retryable(cause: str) -> bool:
    low = cause.lower()
    if any(marker.lower() in low for marker in NON_RETRYABLE_MARKERS):
        return False
    if any(marker.lower() in low for marker in RETRYABLE_BLOCK_MARKERS):
        return True
    return any(cause.startswith(prefix) for prefix in RETRYABLE_BLOCK_PREFIXES)


def _blocked_causes(conn: sqlite3.Connection, task_id: str) -> list[str]:
    rows = conn.execute(
        "SELECT payload FROM task_events "
        "WHERE task_id = ? AND kind IN ('blocked', 'auto_blocked') "
        "ORDER BY created_at DESC, id DESC LIMIT 4",
        (task_id,),
    ).fetchall()
    if not rows:
        # Cards that end via gave_up/spawn_failed/crashed never wrote a
        # blocked event; classify their deterministic terminal cause on the
        # existing dispatcher tick instead of leaving them UNKNOWN.
        rows = conn.execute(
            "SELECT payload FROM task_events "
            "WHERE task_id = ? AND kind IN ('gave_up', 'spawn_failed', 'crashed') "
            "ORDER BY created_at DESC, id DESC LIMIT 4",
            (task_id,),
        ).fetchall()
    return [_terminal_cause_from_payload(row["payload"]) for row in rows]


# --- Stale verifier classification after a lawful PASS-only amendment ---
# A chain-verified PASS-only amendment can eliminate the historical
# missing_test_verifier / unsupported_verifier gate. Workers sometimes quote the
# pre-amendment diagnosis (or another order's exhausted retry budget) in a later
# blocked reason; reusing that historical text keeps emitting
# DEFECT_MISSING_TEST_VERIFIER / RETRY_EXHAUSTED although the CURRENT contract
# already parses cleanly. Only a v2 amendment whose post-image equals the
# CURRENT body byte-for-byte can clear a stale verifier class.
_STALE_VERIFIER_CAUSE_MARKERS: tuple[str, ...] = (
    "missing_test_verifier",
    "missing test verifier",
    "pass cannot be verified",
    "unsupported_verifier",
    "unsupported verifier",
    "no explicit supported verifier",
    "acceptance_gate_missing_test_verifier",
    "npx vitest run",
)
_AMENDMENT_INDEPENDENT_BLOCKER_MARKERS: tuple[str, ...] = (
    "owner_hold", "owner hold", "safety_hold", "safety hold",
    "no_resume", "no resume", "unknown_effect", "unknown effect",
    "effect_unknown", "b05_worker_effect_unknown",
    "429", "rate limit", "rate-limit", "quota wall", "quota exhausted",
    "round_credit_cap_exhausted", "authentication required", "cooldown",
    "cooling", "allowed_paths", "allowed paths", "base_sha",
    "worktree gitdir", "workspace git broken", "not a git repository",
    "not_published", "publish=main requires", "publish failed",
    "publish_rebase_conflict", "publish_blocked",
    "head is not contained in origin/main", "precondition+publish",
    "required exact commit", "contract requires exact-commit",
    "reviewer independence", "stale (external", "empty card",
    "missing dependency",
)
_AMENDMENT_RECOVERY_CAUSE = (
    "PASS_AMENDMENT_VERIFIER_DEFECT_ELIMINATED_AWAITING_NATIVE_RETRY"
)


def _verifier_amendment_event_id(conn: sqlite3.Connection, task_id: str, body: str) -> Optional[int]:
    """Return the latest chain-verified PASS-only amendment ending at ``body``."""
    from hermes_cli.kanban_delivery import parse_declared_tests
    try:
        fields = parse_contract_body(body)
        current_fp = contract_fingerprint(fields)
    except Exception:
        return None
    if parse_declared_tests(body).get("error") is not None:
        return None
    current_sha = _sha256_text(body)
    verified: Optional[int] = None
    for row in conn.execute(
        "SELECT id, payload FROM task_events WHERE task_id = ? AND kind = ? ORDER BY id",
        (task_id, _CONTRACT_AMEND_EVENT),
    ):
        payload = _contract_event_payload(row)
        if not isinstance(payload, dict) or payload.get("schema_version") != 2:
            continue
        if not _js_trim(payload.get("authorization_ref") or ""):
            continue
        if payload.get("changed_fields") != ["PASS"]:
            continue
        if payload.get("post_body_sha256") != current_sha:
            continue
        if payload.get("post_contract_hash") != current_fp:
            continue
        verified = int(row["id"])
    return verified


def _effective_retry_causes(
    conn: sqlite3.Connection, task_id: str, body: str, raw_causes: list[str],
) -> tuple[list[str], bool]:
    """Re-evaluate the current root cause after a lawful PASS-only amendment.

    Returns ``([cause, ...], amended)``. When a chain-verified amendment
    postdates the historical blocked event that cited a verifier defect AND the
    current PASS parses cleanly, a stale verifier or old-retry-budget diagnosis
    is replaced by a canonical safe-transient retry cause. Protected holds,
    unknown effects, active runs, retry exhaustion and any independent current
    blocker keep the original raw cause and classification (fail closed).
    """
    if not raw_causes:
        return raw_causes, False
    amend_id = _verifier_amendment_event_id(conn, task_id, body)
    if amend_id is None:
        return raw_causes, False
    stale_before_amend = False
    for row in conn.execute(
        "SELECT id, payload FROM task_events WHERE task_id = ? "
        "AND kind IN ('blocked', 'auto_blocked', 'gave_up', 'spawn_failed', 'crashed') "
        "ORDER BY id",
        (task_id,),
    ):
        if int(row["id"]) >= amend_id:
            continue
        low = _terminal_cause_from_payload(row["payload"]).lower()
        if any(marker in low for marker in _STALE_VERIFIER_CAUSE_MARKERS):
            stale_before_amend = True
            break
    if not stale_before_amend:
        return raw_causes, False
    # Consider the newest terminal event of ANY kind (gave_up/spawn_failed can
    # be newer than the last blocked event) and the task's last_failure_error,
    # so a genuine credit/quota wall or publish conflict is never mistaken for
    # an eliminated verifier defect.
    latest_terminal = conn.execute(
        "SELECT payload FROM task_events WHERE task_id = ? "
        "AND kind IN ('blocked', 'auto_blocked', 'gave_up', 'spawn_failed', 'crashed') "
        "ORDER BY created_at DESC, id DESC LIMIT 1",
        (task_id,),
    ).fetchone()
    task_row = conn.execute(
        "SELECT last_failure_error FROM tasks WHERE id = ?", (task_id,)
    ).fetchone()
    independent_evidence = " ".join([
        _terminal_cause_from_payload(latest_terminal["payload"]) if latest_terminal else "",
        _contract_db_text(task_row["last_failure_error"]) if task_row else "",
    ]).strip()
    current_evidence = (raw_causes[0] + " " + independent_evidence).lower()
    if any(marker in current_evidence for marker in _AMENDMENT_INDEPENDENT_BLOCKER_MARKERS):
        # The amendment is real, but an independent current blocker remains.
        # Classify THAT actual cause instead of the stale verifier text; no
        # recovery is granted because the resulting class is not SAFE_TRANSIENT.
        return [independent_evidence or raw_causes[0]], True
    if (
        any(marker in raw_causes[0].lower() for marker in _REQUALIFY_PROTECTED_MARKERS)
        or any(marker in (body or "").lower() for marker in _REQUALIFY_PROTECTED_MARKERS)
    ):
        return raw_causes, False
    exc = conn.execute(
        "SELECT payload FROM task_events WHERE task_id = ? "
        "AND kind = 'exception_classified' ORDER BY id DESC LIMIT 1",
        (task_id,),
    ).fetchone()
    exc_payload = _contract_event_payload(exc) if exc is not None else None
    if isinstance(exc_payload, dict) and exc_payload.get("class") in (
        EXCEPTION_CLASS_PROTECTED, EXCEPTION_CLASS_UNKNOWN_EFFECT,
    ):
        return raw_causes, False
    return [_AMENDMENT_RECOVERY_CAUSE], True


# --- Automatic requalification after a verified root-cause elimination ---
# Owner 2026-12-28 controlled-continuation policy: once a technical root cause
# is verified eliminated in the live runtime, every exhausted ordinary order
# blocked by that same cause is requalified once through the native Gateway
# tick. This never clears a retry counter, never bypasses a protected hold,
# never invents authorization, and never creates a new order or scheduler.

AUTO_REQUALIFY_CAUSE_MARKERS: tuple[str, ...] = ("provider_mismatch",)
AUTO_REQUALIFY_RESOURCE_WAIT_MARKERS: tuple[str, ...] = (
    "429", "too many requests", "rate limit", "rate-limit", "quota",
    "cooling", "cooldown", "free_campaign_global_limit",
)


def _resource_wait_requalification_target(
    conn: sqlite3.Connection, task_id: str, row: sqlite3.Row, body: str,
    *, diagnosis_at: int,
) -> Optional[tuple[Optional[str], dict]]:
    """Verify that a resource-waiting order now has a qualified live resource.

    Returns ``(None, evidence)`` when the original profile's cooldown ended
    and its live managed route validates cleanly; ``(replacement, evidence)``
    when the original is still cooling but an interchangeable default-pool
    member is qualified; ``None`` when no qualified resource exists (safe
    wait). Uses ONLY the existing resource ledger and dispatcher pool guards.
    """
    original = _contract_db_text(row["assignee"])
    blocked = _b05_blocked_profile_reasons(conn=conn)
    limits = _b05_pool_dispatch_limits(conn)
    original_available = (
        bool(original)
        and original not in blocked
        and int((limits.get(original) or {}).get("available") or 0) > 0
    )
    if original_available:
        try:
            evidence = _requalification_evidence(
                conn, task_id, evidence_kind="ROUTE_LIVE_VALIDATION",
                evidence_commit=None, diagnosis_at=diagnosis_at,
            )
            return None, evidence
        except RequalifyError:
            pass
    if _body_field_value(body, "model_override", required=False):
        return None
    try:
        board = get_current_board()
        defaults = read_board_metadata(board).get("default_assignees") or []
    except Exception:
        defaults = []
    if not defaults:
        try:
            from hermes_cli.config import load_config
            defaults = ((load_config() or {}).get("kanban") or {}).get("default_assignees") or []
        except Exception:
            defaults = []
    if original not in defaults or len(defaults) < 2:
        return None
    candidates = _qualified_rotation_candidates(
        conn, [p for p in defaults if p != original]
    )
    try:
        from hermes_cli.resource_eligibility import resolve_profile_route
    except Exception:
        return None
    for candidate in candidates:
        route = resolve_profile_route(candidate)
        if not isinstance(route, dict) or not route.get("eligible"):
            continue
        pool_id = (limits.get(candidate) or {}).get("pool_id") or route.get("poolId") or "UNKNOWN"
        return candidate, {
            "kind": "RESOURCE_POOL_QUALIFIED_REPLACEMENT",
            "ref": f"{candidate}|{pool_id}|native-pool-guard",
            "verifiedAt": int(time.time()),
        }
    return None


def reconcile_root_cause_eliminated_blocks(
    conn: sqlite3.Connection, *, retry_cap: Optional[int] = None
) -> list[str]:
    """Requalify blocked orders whose verified root cause is eliminated.

    Scans the existing ``blocked`` set on the native Gateway tick. Two closed
    root-cause families are handled through the same append-only
    ``retry_requalified`` CAS transition: (1) a ``provider_mismatch`` DEFECT
    whose live managed route now validates cleanly, and (2) a
    ``WAITING_RESOURCE`` quota/cooldown wall whose original profile recovered
    or whose default pool offers an interchangeable qualified replacement on
    the SAME card. Contract ACK and ``authorization_ref`` must bind to the
    card. ``consecutive_failures`` and all history are preserved. Protected
    holds, unknown effects, active claims/runs, missing workspaces,
    unsatisfied parents and missing authorization all fail closed; no
    qualified resource keeps the card safely blocked.
    """
    cap = _retry_cap_from_config() if retry_cap is None else max(0, int(retry_cap))
    if cap == 0:
        return []
    requalified: list[str] = []
    rows = conn.execute(
        "SELECT id, assignee, status, consecutive_failures, claim_lock, "
        "current_run_id, worker_pid, workspace_path, last_failure_error "
        "FROM tasks WHERE status = 'blocked' ORDER BY priority DESC, created_at ASC"
    ).fetchall()
    for row in rows:
        task_id = row["id"]
        if _dispatch_excluded(task_id):
            continue
        causes = _blocked_causes(conn, task_id)
        evidence_text = " ".join(causes + [_contract_db_text(row["last_failure_error"])]).lower()
        body = _contract_db_text(
            conn.execute("SELECT body FROM tasks WHERE id = ?", (task_id,)).fetchone()["body"]
        )
        exc_row = conn.execute(
            "SELECT payload, created_at FROM task_events WHERE task_id = ? "
            "AND kind = 'exception_classified' ORDER BY id DESC LIMIT 1",
            (task_id,),
        ).fetchone()
        exc = _contract_event_payload(exc_row) if exc_row is not None else None
        is_defect = any(marker in evidence_text for marker in AUTO_REQUALIFY_CAUSE_MARKERS)
        is_resource_wait = (
            isinstance(exc, dict)
            and exc.get("class") == EXCEPTION_CLASS_WAITING_RESOURCE
            and any(_has_marker(evidence_text, m)
                    for m in AUTO_REQUALIFY_RESOURCE_WAIT_MARKERS)
        )
        if not (is_defect or is_resource_wait):
            continue
        if any(marker in evidence_text for marker in _REQUALIFY_PROTECTED_MARKERS):
            continue
        if (row["claim_lock"] or row["current_run_id"] is not None
                or row["worker_pid"] is not None):
            continue
        if conn.execute(
            "SELECT 1 FROM task_runs WHERE task_id = ? AND ended_at IS NULL LIMIT 1",
            (task_id,),
        ).fetchone():
            continue
        undone = conn.execute(
            "SELECT 1 FROM task_links l JOIN tasks p ON p.id = l.parent_id "
            "WHERE l.child_id = ? AND p.status NOT IN ('done', 'archived') LIMIT 1",
            (task_id,),
        ).fetchone()
        if undone:
            continue
        workspace = _contract_db_text(row["workspace_path"])
        if workspace and not os.path.isdir(os.path.expanduser(workspace)):
            continue
        if exc_row is None or not isinstance(exc, dict):
            continue
        expected_class = EXCEPTION_CLASS_DEFECT if is_defect else EXCEPTION_CLASS_WAITING_RESOURCE
        if exc.get("class") != expected_class:
            continue
        fingerprint = _js_trim(exc.get("causeFingerprint") or "")
        if not fingerprint:
            continue
        prior = conn.execute(
            "SELECT id, payload FROM task_events WHERE task_id = ? AND kind = ? ORDER BY id",
            (task_id, REQUALIFY_EVENT),
        ).fetchall()
        if prior:
            last = _contract_event_payload(prior[-1]) or {}
            if int(last.get("at") or 0) > int(exc_row["created_at"] or 0):
                continue
        dedupe_key = f"{fingerprint}:{int(exc_row['created_at'] or 0)}"
        if _exception_event_exists(conn, task_id, REQUALIFY_EVENT, dedupe_key):
            continue
        diagnosis_at = int(exc_row["created_at"] or 0)
        replacement: Optional[str] = None
        if is_resource_wait:
            target = _resource_wait_requalification_target(
                conn, task_id, row, body, diagnosis_at=diagnosis_at,
            )
            if target is None:
                continue
            replacement, evidence = target
        else:
            try:
                evidence = _requalification_evidence(
                    conn, task_id, evidence_kind="ROUTE_LIVE_VALIDATION",
                    evidence_commit=None, diagnosis_at=diagnosis_at,
                )
            except RequalifyError:
                continue
        fields = parse_contract_body(body)
        authorization = _js_trim(fields.get("authorization_ref"))
        if not authorization:
            _record_exception_event(
                conn, task_id, "authorization_evidence_required",
                {
                    "class": expected_class,
                    "causeFingerprint": fingerprint,
                    "evidenceKind": evidence["kind"],
                    "evidenceRef": evidence["ref"],
                    "nextAction": "PROVIDE_EXISTING_AUTHORIZATION_REF_NO_AUTO_CLAIM",
                },
                dedupe_key,
            )
            continue
        legacy = not _body_field_value(body, "intake_contract_hash", required=False)
        try:
            ack_binding = _verify_contract_ack(
                task_id, body, fields, authorization, legacy_single_hash=legacy,
            )
        except ContractAmendError:
            _record_exception_event(
                conn, task_id, "authorization_evidence_required",
                {
                    "class": expected_class,
                    "causeFingerprint": fingerprint,
                    "evidenceKind": evidence["kind"],
                    "evidenceRef": evidence["ref"],
                    "nextAction": "TRUSTED_ACK_VERIFICATION_REQUIRED_NO_AUTO_CLAIM",
                },
                dedupe_key,
            )
            continue
        attempts = conn.execute(
            "SELECT COUNT(*) FROM task_events WHERE task_id = ? AND kind = 'retry_scheduled'",
            (task_id,),
        ).fetchone()[0]
        payload = {
            "actor": "native-gateway-tick",
            "authorization_ref": authorization,
            "ack_contract_hash": ack_binding["ack_contract_hash"],
            "causeFingerprint": fingerprint,
            "evidenceKind": evidence["kind"],
            "evidenceRef": evidence["ref"],
            "evidenceVerifiedAt": evidence["verifiedAt"],
            "priorConsecutiveFailures": int(row["consecutive_failures"] or 0),
            "priorAttempts": attempts,
            "retryCap": cap,
            "recoveryKind": "RESOURCE_WAIT" if is_resource_wait else "PROVIDER_MISMATCH_DEFECT",
            "targetAssignee": replacement or row["assignee"],
            "at": int(time.time()),
            "dedupeKey": dedupe_key,
        }
        with write_txn(conn):
            if replacement:
                upd = conn.execute(
                    "UPDATE tasks SET status = 'ready', assignee = ?, "
                    "claim_lock = NULL, claim_expires = NULL, worker_pid = NULL "
                    "WHERE id = ? AND status = 'blocked'",
                    (replacement, task_id),
                )
            else:
                upd = conn.execute(
                    "UPDATE tasks SET status = 'ready', claim_lock = NULL, "
                    "claim_expires = NULL, worker_pid = NULL "
                    "WHERE id = ? AND status = 'blocked'",
                    (task_id,),
                )
            if upd.rowcount != 1:
                continue
            if replacement:
                _append_event(conn, task_id, "reassigned", {
                    "from": row["assignee"], "to": replacement,
                    "source": "kanban.resource_wait_requalification",
                    "reason": evidence["ref"],
                })
            _append_event(conn, task_id, REQUALIFY_EVENT, payload)
        requalified.append(task_id)
    return requalified


def _next_executor(current: Optional[str], candidates: Iterable[str]) -> Optional[str]:
    pool = [c for c in candidates if c and c != current]
    if not pool:
        return None
    try:
        from hermes_cli.profiles import profile_exists  # local: avoid import cycle
    except Exception:
        profile_exists = None  # type: ignore[assignment]
    for name in pool:
        if profile_exists is None or profile_exists(name):
            return name
    return None


def reconcile_retryable_blocks(
    conn: sqlite3.Connection, *, retry_cap: Optional[int] = None
) -> list[tuple[str, str, str]]:
    """Return retryable blocked cards to the queue, without a clock.

    See the policy comment above. Returns ``[(task_id, cause, assignee)]``.
    """
    cap = _retry_cap_from_config() if retry_cap is None else max(0, int(retry_cap))
    if cap == 0:
        return []
    try:
        board = get_current_board()
        defaults = read_board_metadata(board).get("default_assignees") or []
    except Exception:
        defaults = []
    if not defaults:
        try:
            from hermes_cli.config import load_config
            defaults = ((load_config() or {}).get("kanban") or {}).get("default_assignees") or []
        except Exception:
            defaults = []

    retried: list[tuple[str, str, str]] = []
    rows = conn.execute(
        "SELECT id, assignee, model_override, claim_lock, current_run_id, worker_pid "
        "FROM tasks WHERE status = 'blocked' "
        "ORDER BY priority DESC, created_at ASC"
    ).fetchall()
    for row in rows:
        task_id = row["id"]
        if _dispatch_excluded(task_id):
            continue
        raw_causes = _blocked_causes(conn, task_id)
        if not raw_causes:
            continue
        body = _contract_db_text(
            conn.execute("SELECT body FROM tasks WHERE id = ?", (task_id,)).fetchone()["body"]
        )
        causes, amended = _effective_retry_causes(conn, task_id, body, raw_causes)
        cause = causes[0]
        # Protected holds, unknown effects and healthy in-flight runs never
        # enter the native retry path, even when a PASS amendment exists.
        if (
            row["claim_lock"] or row["current_run_id"] is not None
            or row["worker_pid"] is not None
        ):
            continue
        if conn.execute(
            "SELECT 1 FROM task_runs WHERE task_id = ? AND ended_at IS NULL LIMIT 1",
            (task_id,),
        ).fetchone():
            continue
        if any(marker in raw_causes[0].lower() for marker in _REQUALIFY_PROTECTED_MARKERS):
            continue
        attempts = conn.execute(
            "SELECT COUNT(*) FROM task_events WHERE task_id = ? AND kind = 'retry_scheduled'",
            (task_id,),
        ).fetchone()[0]
        classification = classify_blocked_exception(cause)
        exhausted_event = conn.execute(
            "SELECT 1 FROM task_events WHERE task_id = ? "
            "AND kind = 'retry_cap_exhausted' LIMIT 1",
            (task_id,),
        ).fetchone()
        if (
            exhausted_event and not amended
            and classification["class"] == EXCEPTION_CLASS_SAFE_TRANSIENT
        ):
            classification = {
                **classification,
                "class": EXCEPTION_CLASS_RETRY_EXHAUSTED,
                "nextAction": EXCEPTION_NEXT_ACTIONS[EXCEPTION_CLASS_RETRY_EXHAUSTED],
                "exceptionGroup": EXCEPTION_GROUPS[EXCEPTION_CLASS_RETRY_EXHAUSTED],
                "needsReconciliation": False,
            }
        dedupe_key = f"{classification['class']}:{classification['fingerprint']}"
        classified_new = _record_exception_event(
            conn, task_id, "exception_classified",
            {
                "class": classification["class"],
                "nextAction": classification["nextAction"],
                "causeFingerprint": classification["fingerprint"],
                "causeKnown": classification["causeKnown"],
                "effectKnown": classification["effectKnown"],
                "exceptionGroup": classification["exceptionGroup"],
                "needsReconciliation": classification["needsReconciliation"],
                "attempts": attempts,
                "retryCap": cap,
            },
            dedupe_key,
        )
        if (
            classified_new
            and classification["class"] == EXCEPTION_CLASS_WAITING_RESOURCE
            and _is_resource_wall_cause(cause)
            and row["assignee"]
        ):
            # Feed the existing resource ledger once per cause fingerprint so
            # the credential/quota wall cools this profile instead of letting
            # rotation pick the same wall again on the next tick. Replay of the
            # same fingerprint is a no-op and cannot extend/inflate the cooldown.
            try:
                record_provider_quota_wall(
                    row["assignee"],
                    detail=(
                        "native blocked-exception resource wall: "
                        + " ".join(str(cause or "").split())[:240]
                    ),
                )
            except Exception:
                pass
        if classification["class"] == EXCEPTION_CLASS_UNKNOWN:
            # Unknown causes are the only class that asks the existing
            # Hermes Bot investigation/notification consumer for attention.
            # It is an idempotent event on the SAME card; no new task,
            # dispatcher, queue or state ledger is created.
            _record_exception_event(
                conn, task_id, "investigation_requested",
                {
                    "class": classification["class"],
                    "nextAction": classification["nextAction"],
                    "causeFingerprint": classification["fingerprint"],
                    "causeKnown": classification["causeKnown"],
                    "exceptionGroup": classification["exceptionGroup"],
                },
                dedupe_key,
            )
        if classification["class"] == EXCEPTION_CLASS_UNKNOWN_EFFECT:
            # Effect unknown: reconcile from credible terminal evidence before
            # any recovery. Never retry, unblock or promote on this class.
            _record_exception_event(
                conn, task_id, "effect_reconciliation_required",
                {
                    "class": classification["class"],
                    "nextAction": classification["nextAction"],
                    "causeFingerprint": classification["fingerprint"],
                    "exceptionGroup": classification["exceptionGroup"],
                },
                dedupe_key,
            )
        if classification["class"] != EXCEPTION_CLASS_SAFE_TRANSIENT:
            continue
        if not _is_retryable(cause):
            continue
        # Two consecutive identical causes means the retry did not change
        # anything; stop and say so instead of pretending elapsed time fixed it.
        if len(causes) >= 2 and causes[0][:160] == causes[1][:160]:
            if attempts >= 1:
                # Emit the diagnosis once per card, not once per 60-second
                # tick. Production showed the same card writing this event
                # every minute for hours — pure log/DB churn with no new fact.
                existing = conn.execute(
                    "SELECT 1 FROM task_events WHERE task_id = ? "
                    "AND kind = 'retry_cap_exhausted' LIMIT 1",
                    (task_id,),
                ).fetchone()
                if not existing:
                    with write_txn(conn):
                        _append_event(
                            conn, task_id, "retry_cap_exhausted",
                            {"cause": cause[:400], "attempts": attempts,
                             "reason": "identical cause repeated with no successful run"},
                        )
                continue
        if attempts >= cap:
            existing = conn.execute(
                "SELECT 1 FROM task_events WHERE task_id = ? AND kind = 'retry_cap_exhausted'",
                (task_id,),
            ).fetchone()
            if not existing:
                with write_txn(conn):
                    _append_event(
                        conn, task_id, "retry_cap_exhausted",
                        {"cause": cause[:400], "attempts": attempts},
                    )
            continue
        new_assignee = row["assignee"]
        if not row["model_override"] and new_assignee in defaults:
            qualified = _qualified_rotation_candidates(conn, defaults)
            new_assignee = _next_executor(new_assignee, qualified) or new_assignee
        with write_txn(conn):
            cur = conn.execute(
                "UPDATE tasks SET status = 'todo', claim_lock = NULL, "
                "claim_expires = NULL, worker_pid = NULL, assignee = ? "
                "WHERE id = ? AND status = 'blocked'",
                (new_assignee, task_id),
            )
            if cur.rowcount != 1:
                continue
            _append_event(
                conn, task_id, "retry_scheduled",
                {
                    "attempt": attempts + 1,
                    "cap": cap,
                    "cause": cause[:400],
                    "from_assignee": row["assignee"],
                    "to_assignee": new_assignee,
                },
            )
            if new_assignee != row["assignee"]:
                _append_event(
                    conn, task_id, "reassigned",
                    {"from": row["assignee"], "to": new_assignee,
                     "source": "kanban.retry_executor_rotation"},
                )
        retried.append((task_id, cause[:200], new_assignee or ""))
    return retried


_QUOTA_COOLDOWN_SECONDS = 1800


def _ledger_path() -> Path:
    return kanban_home() / "kanban" / "resource-state.json"


def _discovery_path() -> Path:
    """Sibling archive for the ledger's static ``freeOfferDiscovery`` section.

    B-1 (2026-12-31): that ~283KB section is static discovery data with zero
    runtime consumers, yet the 60s observation tick re-serialized it under
    the ledger lock on every write. The archive file is owned by the same
    single writer (``persist_resource_watch_snapshot``) under the same
    ``resource-state.json.lock`` — it is the same ledger's static section,
    physically split, not a second state account. Owner ledger edits always
    win and are re-archived on the next tick; data is never deleted.
    """
    return _ledger_path().with_name("resource-discovery.json")


def record_provider_quota_wall(
    profile: str, detail: str = "", *, cooldown_seconds: int = _QUOTA_COOLDOWN_SECONDS,
) -> bool:
    """Record a real provider quota/entitlement wall for one profile.

    Writes into the existing resource ledger (no second ledger, no scheduler).
    The pool's Owner-set ``status`` is preserved; a profile-level cooldown stops
    new spawns and the 5-minute task-level retry from burning the same wall over
    and over. A later successful run clears it (see
    :func:`clear_provider_quota_cooldown`).
    """
    profile = (profile or "").strip()
    if not profile:
        return False
    path = _ledger_path()
    lock_path = path.with_suffix(path.suffix + ".lock")
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(lock_path, "a+", encoding="utf-8") as lockf:
            try:
                import fcntl
                fcntl.flock(lockf.fileno(), fcntl.LOCK_EX)
            except (ImportError, OSError):
                pass
            try:
                ledger = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, ValueError, TypeError):
                ledger = {}
            if not isinstance(ledger, dict):
                ledger = {}
            now = time.time()
            cooldowns = ledger.get("profileQuotaCooldowns")
            if not isinstance(cooldowns, dict):
                cooldowns = {}
            prior = cooldowns.get(profile)
            failures = 1
            if isinstance(prior, dict):
                try:
                    failures = int(prior.get("failures") or 0) + 1
                except (TypeError, ValueError):
                    failures = 1
            # Repeated quota walls against the same exhausted bucket use a
            # bounded one-step backoff (base 30m -> doubled, capped at 1h) so
            # cooldown expiry does not blindly re-hit an unrecovered wall every
            # 30 minutes; the first wall keeps the caller's exact cooldown.
            base = max(60, int(cooldown_seconds))
            effective = base if failures <= 1 else min(base * 2, 3600)
            until_ts = now + effective
            stamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now))
            clean_detail = " ".join(str(detail or "").split())[:500]
            cooldowns[profile] = {
                "until": until_ts,
                "cooldown_seconds": effective,
                "at": stamp,
                "failures": failures,
                "reason": "provider quota/entitlement wall",
                "detail": clean_detail,
            }
            # Shared-account bucket: cool sibling L1 profiles of the same
            # quotaPoolId so one 429 incident does not let the next profile
            # walk straight back into the same wall.
            try:
                siblings = _b05_shared_group_sibling_profiles(ledger, profile)
            except Exception:
                siblings = []
            for sibling in siblings:
                prior_sib = cooldowns.get(sibling)
                sib_until = until_ts
                if isinstance(prior_sib, dict):
                    old_until = prior_sib.get("until")
                    if isinstance(old_until, (int, float)) and not isinstance(old_until, bool):
                        sib_until = max(float(old_until), sib_until)
                cooldowns[sibling] = {
                    "until": sib_until,
                    "cooldown_seconds": effective,
                    "at": stamp,
                    "failures": failures,
                    "reason": "shared quota/entitlement wall",
                    "detail": clean_detail,
                    "shared_account_wall_from": profile,
                }
            ledger["profileQuotaCooldowns"] = cooldowns
            # A wall hit is also a REAL pool observation (the pool's state
            # was just actively checked) — stamp pools owning this profile
            # inside the same lock/throttle semantics.
            for pool in ledger.get("pools") or []:
                if not isinstance(pool, dict):
                    continue
                profiles = pool.get("profiles")
                if not isinstance(profiles, list) or profile not in profiles:
                    continue
                prior = _b05_parse_utc_timestamp(pool.get("observed_at"))
                if prior is not None and (now - prior) < _POOL_OBSERVATION_THROTTLE_SECONDS:
                    continue
                pool["observed_at"] = stamp
            tmp = path.with_suffix(path.suffix + f".tmp.{os.getpid()}")
            tmp.write_text(json.dumps(ledger, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            os.replace(tmp, path)
    except OSError:
        return False
    # Feed the elastic concurrency controller AFTER releasing the ledger lock
    # (flock is per open file description; re-entering the same lock
    # in-process blocks). Only a real rate/quota wall is evidence about the
    # concurrency ceiling: credential/auth or entitlement-expiry walls also
    # cool the profile, but must not shrink the observed limit.
    try:
        from hermes_cli.resource_eligibility import is_concurrency_wall_failure

        if is_concurrency_wall_failure("", detail):
            from hermes_cli import elastic_concurrency as _elastic

            _elastic.note_quota_wall(profile, detail=detail)
    except Exception:
        pass
    return True


_POOL_OBSERVATION_THROTTLE_SECONDS = 600


def stamp_pool_observation(profile: str, *, reason: str = "dispatch") -> bool:
    """Stamp ``observed_at`` on every ledger pool that owns ``profile``.

    The dispatcher performs REAL pool observations every tick — a successful
    spawn proves the pool is usable right now, a recorded quota wall proves
    its state was just checked. Until this function existed, pool-level
    ``observed_at`` had NO automated writer at all, so
    ``facts_freshness.pools_without_observed_at`` / ``oldest_pool_observation_age``
    depended on ad-hoc manual ledger edits and reported honest but useless
    staleness for pools that were demonstrably alive.

    Throttled per pool (10 minutes) so a busy dispatch day does not turn
    into a ledger write storm; 10min still keeps any active pool's stamp
    far fresher than the manual-edit reality it replaces. A fresher
    existing stamp (e.g. a recent Owner edit) wins via the throttle skip.
    """
    profile = (profile or "").strip()
    if not profile:
        return False
    path = _ledger_path()
    lock_path = path.with_suffix(path.suffix + ".lock")
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(lock_path, "a+", encoding="utf-8") as lockf:
            try:
                import fcntl
                fcntl.flock(lockf.fileno(), fcntl.LOCK_EX)
            except (ImportError, OSError):
                pass
            try:
                ledger = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, ValueError, TypeError):
                return False
            if not isinstance(ledger, dict):
                return False
            now = time.time()
            stamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now))
            touched = 0
            for pool in ledger.get("pools") or []:
                if not isinstance(pool, dict):
                    continue
                profiles = pool.get("profiles")
                if not isinstance(profiles, list) or profile not in profiles:
                    continue
                prior = _b05_parse_utc_timestamp(pool.get("observed_at"))
                if prior is not None and (now - prior) < _POOL_OBSERVATION_THROTTLE_SECONDS:
                    continue
                pool["observed_at"] = stamp
                touched += 1
            if not touched:
                return False
            tmp = path.with_suffix(path.suffix + f".tmp.{os.getpid()}")
            tmp.write_text(json.dumps(ledger, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            os.replace(tmp, path)
    except OSError:
        return False
    return True


def clear_provider_quota_cooldown(profile: str) -> bool:
    """Clear a profile quota cooldown after a real successful run."""
    profile = (profile or "").strip()
    if not profile:
        return False
    path = _ledger_path()
    lock_path = path.with_suffix(path.suffix + ".lock")
    try:
        with open(lock_path, "a+", encoding="utf-8") as lockf:
            try:
                import fcntl
                fcntl.flock(lockf.fileno(), fcntl.LOCK_EX)
            except (ImportError, OSError):
                pass
            ledger = json.loads(path.read_text(encoding="utf-8"))
            cooldowns = ledger.get("profileQuotaCooldowns") if isinstance(ledger, dict) else None
            if not isinstance(cooldowns, dict) or profile not in cooldowns:
                return False
            cooldowns.pop(profile, None)
            if not cooldowns:
                ledger.pop("profileQuotaCooldowns", None)
            tmp = path.with_suffix(path.suffix + f".tmp.{os.getpid()}")
            tmp.write_text(json.dumps(ledger, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            os.replace(tmp, path)
            return True
    except (OSError, ValueError, TypeError):
        return False


# --- B0.5 Resource Watch tick writer ----------------------------------------
# The Gateway dispatch tick already derives real capacity every tick from the
# resource ledger, real ``task_runs`` evidence, a real host-pressure read and
# the live channel readback, then publishes ``capacity.json``. The function
# below is the ONE system writer that recomposes that same observation into
# the SAME Owner ledger (no second ledger, no new scheduler, no polling loop):
# ``updated_at`` becomes the real observation time again, backed by
# recomposed content — never a bare timestamp bump. Owner policy fields pass
# through untouched, so this never overrules the Owner, and an absent,
# unreadable or integrity-invalid ledger is never repaired here (those states
# stay fail-closed for the consumers).

def _b05_compose_resource_watch_observation(detail: Any, *, now: float) -> dict:
    """Compose the tick's Resource Watch lanes from the real detail dict.

    The host-pressure lane carries per-source timestamps that are re-read
    every tick, so the composed snapshot is genuinely recomposed content:
    the SHA-256 ``snapshotHash`` changes whenever the observed reality
    changes. Derived capacity numbers ride along as a bounded summary; the
    authoritative full projection stays ``capacity.json``.
    """
    pressure = detail.get("host_pressure") if isinstance(detail, dict) else None
    if not isinstance(pressure, dict):
        pressure = {}
    host_observation = dict(pressure)
    host_observation["observedAtMs"] = int(now * 1000)
    watch: dict = {
        "schema": "AROVA-B05-RESOURCE-WATCH-SNAPSHOT-V1",
        "observedAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)),
        "observedAtMs": int(now * 1000),
        "source": (
            "gateway dispatch tick: real host-pressure read + real task_runs "
            "independent-run evidence + resource ledger readback; per-lane "
            "observedAt fields stay authoritative for their own lane"
        ),
        "hostResourceObservation": host_observation,
        "dispatchBasis": (
            detail.get("dispatch_basis")
            if isinstance(detail.get("dispatch_basis"), dict) else None
        ),
        "channels": (
            detail.get("channels")
            if isinstance(detail.get("channels"), list) else None
        ),
        "capacitySummary": {
            key: detail.get(key)
            for key in (
                "board", "effective", "pool_slots", "dispatch_mode",
                "dispatch_max_spawn", "queue_depth", "ceiling",
                "ledger_freshness", "ledger_status", "facts_freshness",
                "binding_cap", "pressure_applied",
                "host_pressure_sources_missing", "elastic_controller",
            )
            if key in detail
        },
    }
    hashed = {
        key: value for key, value in watch.items() if key != "snapshotHash"
    }
    digest = hashlib.sha256(
        json.dumps(hashed, ensure_ascii=False, sort_keys=True,
                   separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    watch["snapshotHash"] = digest
    return watch


def persist_resource_watch_snapshot(detail: Any, *, now: Optional[float] = None) -> dict:
    """Persist one real Resource Watch observation into the existing ledger.

    Reads the ledger inside the same advisory lock the quota-wall writers
    use, recomposes the observation lanes from the tick's real evidence,
    advances ``updated_at``/``updated_by`` to the real observation, then
    atomically replaces the file with a rolling backup and a read-back
    verify. On-disk bytes that moved between the read and the replace (a
    concurrent non-locking Owner edit) cause a skip, so an Owner edit can
    never be silently lost; the next tick writes it cleanly.
    """
    current = time.time() if now is None else float(now)
    if not isinstance(detail, dict):
        return {"written": False, "reason": "detail_not_a_dict"}
    pressure = detail.get("host_pressure")
    if not isinstance(pressure, dict) or not isinstance(pressure.get("sources"), dict):
        # No real observation anchor this tick: never write a timestamp-only
        # "fresh" snapshot.
        return {"written": False, "reason": "no_host_pressure_observation"}
    path = _ledger_path()
    lock_path = path.with_suffix(path.suffix + ".lock")
    try:
        import stat as stat_module
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(lock_path, "a+", encoding="utf-8") as lockf:
            try:
                import fcntl
                fcntl.flock(lockf.fileno(), fcntl.LOCK_EX)
            except (ImportError, OSError):
                pass
            try:
                before_bytes = path.read_bytes()
                ledger = json.loads(before_bytes.decode("utf-8"))
            except (OSError, ValueError, TypeError):
                return {"written": False, "reason": "ledger_unreadable"}
            if not isinstance(ledger, dict):
                return {"written": False, "reason": "not_a_json_object"}
            problem = _b05_ledger_validation_error(ledger, now=current)
            if problem is not None:
                return {"written": False, "reason": problem}
            watch = _b05_compose_resource_watch_observation(detail, now=current)
            try:
                if path.read_bytes() != before_bytes:
                    return {"written": False, "reason": "concurrent_modification"}
            except OSError:
                return {"written": False, "reason": "ledger_unreadable"}
            prev_updated_by = ledger.get("updated_by")
            if "policyUpdatedAt" not in ledger or (
                    prev_updated_by != "gateway-resource-watch-tick-v1"):
                # ``updated_at`` used to BE the Owner policy-edit time; the
                # first observation write must carry that fact into its own
                # field instead of erasing it. Every later non-tick write
                # (a fresh Owner edit, a lifecycle change, a quota wall) is a
                # policy-layer change and refreshes the recorded policy time;
                # tick writes never do, so the observation clock cannot
                # masquerade as policy provenance.
                ledger["policyUpdatedAt"] = ledger.get("updated_at")
                ledger["policyUpdatedBy"] = prev_updated_by
            ledger["updated_at"] = watch["observedAt"]
            ledger["updated_by"] = "gateway-resource-watch-tick-v1"
            ledger["hostResourceObservation"] = watch["hostResourceObservation"]
            ledger["resourceWatch"] = watch
            # B-1 (2026-12-31): migrate the static freeOfferDiscovery section
            # out of the per-tick rewrite path. The archive file is rewritten
            # only when its content actually changes, so steady-state ticks
            # serialize ~100KB of observation lanes instead of ~380KB. If the
            # archive write fails, put the section back rather than lose it.
            discovery = ledger.pop("freeOfferDiscovery", None)
            if discovery is not None:
                discovery_text = (
                    json.dumps(
                        {"freeOfferDiscovery": discovery},
                        ensure_ascii=False, indent=2,
                    )
                    + "\n"
                )
                try:
                    discovery_path = _discovery_path()
                    try:
                        unchanged = (
                            discovery_path.read_text(encoding="utf-8")
                            == discovery_text
                        )
                    except (OSError, UnicodeError):
                        unchanged = False
                    if not unchanged:
                        import stat as stat_module
                        try:
                            discovery_mode = stat_module.S_IMODE(
                                path.stat().st_mode
                            )
                        except OSError:
                            discovery_mode = 0o644
                        dtmp = discovery_path.with_name(
                            discovery_path.name + f".tmp.{os.getpid()}"
                        )
                        dtmp.write_text(discovery_text, encoding="utf-8")
                        os.chmod(dtmp, discovery_mode)
                        os.replace(dtmp, discovery_path)
                except OSError:
                    ledger["freeOfferDiscovery"] = discovery
            info = path.stat()
            text = json.dumps(ledger, ensure_ascii=False, indent=2) + "\n"
            tmp = path.with_name(path.name + f".tmp.watch.{os.getpid()}")
            tmp.write_text(text, encoding="utf-8")
            os.chmod(tmp, stat_module.S_IMODE(info.st_mode))
            backup = path.with_name(path.name + ".bak-watch-tick")
            # The rolling backup is a hard link to the previous file's inode,
            # not a second full-size copy: the ledger already carries ~283KB of
            # mostly static freeOfferDiscovery data, and re-copying all 380KB
            # every 60s doubled the per-tick write amplification under the
            # ledger lock. Falls back to a byte copy when hard links are
            # unavailable (e.g. a filesystem that refuses them).
            link_tmp = path.with_name(path.name + f".bak.tmp.watch.{os.getpid()}")
            try:
                try:
                    link_tmp.unlink()
                except OSError:
                    pass
                os.link(path, link_tmp)
                os.replace(link_tmp, backup)
            except OSError:
                try:
                    link_tmp.unlink()
                except OSError:
                    pass
                backup.write_bytes(before_bytes)
                os.chmod(backup, stat_module.S_IMODE(info.st_mode))
            os.replace(tmp, path)
            try:
                # Byte-exact readback is both stronger than a parsed compare
                # and avoids re-parsing the whole 380KB document under lock.
                if path.read_text(encoding="utf-8") != text:
                    raise ValueError("resource watch snapshot read-back mismatch")
            except BaseException:
                os.replace(backup, path)
                return {"written": False, "reason": "readback_mismatch"}
            return {
                "written": True,
                "observedAt": watch["observedAt"],
                "snapshotHash": watch["snapshotHash"],
            }
    except OSError as exc:
        return {"written": False, "reason": f"io_error:{exc}"}


# --- B0.5 resource-ledger trust boundary -----------------------------------
# The resource ledger is Owner-authoritative, but its consumers must not treat
# an absent, corrupt, unreadable or identity-ambiguous file as "no profiles are
# blocked". Age is NOT a blocking condition: an old-but-valid ledger is still
# the Owner's latest declared fact, so staleness is reported (capacity.json)
# and never stops ordinary production by itself. Keep one trust-boundary helper
# here and let both the native dispatcher and the Gateway capacity reader use it.
B05_LEDGER_FRESHNESS_SECONDS = 300
B05_LEDGER_FUTURE_SKEW_SECONDS = 60
# Independent completed-Run evidence window (seconds). A STALE ledger
# cannot qualify resources by itself (contract GOAL/PASS); a natural Run
# that actually completed on the profile within this window is the fresh
# independent evidence that keeps ordinary production running.
B05_RUN_EVIDENCE_SECONDS = 86400.0
B05_RUN_EVIDENCE_SECONDS_MAX = 604800.0
# Profiles known to be governed by the existing production resource ledger.
# This is a dependency registry for fail-closed handling only — never a source
# of quota, model identity, or eligibility. A fresh ledger supplies the live
# profile -> pool mapping; this fallback is used only when that mapping cannot
# be verified. Operators can extend it with comma-separated profile names in
# AROVA_B05_MANAGED_PROFILES (or AROVA_B05_LEDGER_MANAGED_PROFILES).
B05_LEDGER_MANAGED_PROFILES = frozenset({
    "b05-iceman-worker",
    "siliconflow-xing",
    "teleaixing4-0-29b-a4b",
    "teleaichat3-438b-a24b",
    "tencent-hy41-flash",
    "tencent-glm53-flash",
    "tencent-dsv41-flash",
})
_b05_managed_profiles_cache: dict[str, frozenset[str]] = {}


def _b05_ledger_freshness_seconds() -> float:
    """Advisory freshness window; it never gates dispatch."""
    raw = os.environ.get("AROVA_B05_LEDGER_FRESHNESS_SECONDS", "").strip()
    if raw:
        try:
            value = float(raw)
        except (TypeError, ValueError, OverflowError):
            value = 0.0
        if value > 0 and math.isfinite(value):
            return value
    return float(B05_LEDGER_FRESHNESS_SECONDS)


def _b05_parse_utc_timestamp(value: Any) -> Optional[float]:
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.timestamp()


def _b05_ledger_validation_error(
    ledger: Any, *, now: Optional[float] = None
) -> Optional[str]:
    """Return None for a structurally valid resource ledger.

    Age is deliberately NOT an error: staleness is advisory freshness and
    must not block ordinary production. Only a missing/unparsable observation
    time or an impossible future timestamp is rejected here, because those are
    integrity defects rather than age. Callers must treat any returned reason
    as UNKNOWN resource qualification and fail closed for ledger-managed
    profiles. Independent profiles are not part of that dependency registry.
    """
    if not isinstance(ledger, dict):
        return "not_a_json_object"
    pools = ledger.get("pools")
    if not isinstance(pools, list) or not pools:
        return "empty_pools"
    for index, pool in enumerate(pools):
        if not isinstance(pool, dict):
            return "invalid_pool_entry"
        # A half-valid list is not a valid ledger: one malformed record must
        # block managed profiles instead of being silently ignored.
        if _b05_pool_identity(pool, index) is None:
            return "pool_identity_missing"
        status = pool.get("status")
        if not isinstance(status, str) or not status.strip():
            return "invalid_pool_status"
        raw_concurrency = pool.get("concurrency")
        if isinstance(raw_concurrency, bool) or not isinstance(
            raw_concurrency, (int, float)
        ):
            return "invalid_pool_concurrency"
        concurrency_value = float(raw_concurrency)
        if (
            not math.isfinite(concurrency_value)
            or concurrency_value < 0
            or concurrency_value != int(concurrency_value)
        ):
            return "invalid_pool_concurrency"
        until = pool.get("cooldown_until")
        if until is not None:
            if isinstance(until, bool):
                return "invalid_pool_cooldown"
            try:
                until_value = float(until)
            except (TypeError, ValueError, OverflowError):
                return "invalid_pool_cooldown"
            if not math.isfinite(until_value):
                return "invalid_pool_cooldown"
        profiles = pool.get("profiles")
        if profiles is not None:
            if not isinstance(profiles, list):
                return "invalid_pool_profiles"
            for name in profiles:
                if not isinstance(name, str) or not name.strip():
                    return "invalid_pool_profiles"
    cooldowns = ledger.get("profileQuotaCooldowns")
    if cooldowns is not None:
        if not isinstance(cooldowns, dict):
            return "invalid_profile_quota_cooldowns"
        for profile, row in cooldowns.items():
            if not isinstance(profile, str) or not profile.strip():
                return "invalid_profile_quota_cooldowns"
            if not isinstance(row, dict):
                return f"invalid_profile_quota_cooldown:{profile.strip()}"
            raw_until = row.get("until")
            if isinstance(raw_until, bool) or not isinstance(
                raw_until, (int, float)
            ):
                return f"invalid_profile_quota_cooldown:{profile.strip()}"
            if not math.isfinite(float(raw_until)):
                return f"invalid_profile_quota_cooldown:{profile.strip()}"
    current = time.time() if now is None else float(now)
    observed = _b05_parse_utc_timestamp(ledger.get("updated_at"))
    if observed is None:
        return "invalid_or_missing_updated_at"
    if observed - current > B05_LEDGER_FUTURE_SKEW_SECONDS:
        return "future_updated_at"
    return None


def _b05_ledger_facts_freshness(
    ledger: Any, *, now: Optional[float] = None
) -> dict:
    """Advisory age of the ledger's RESOURCE FACTS, separate from heartbeat.

    The 60s Resource Watch tick rewrites ``updated_at`` so the ledger always
    looks fresh while the gateway lives; that clock measures observer
    liveness, not how recently the pool/entitlement facts were verified.
    ``policyUpdatedAt`` is the last non-heartbeat writer time (Owner edit,
    lifecycle change, quota wall) and per-pool ``observed_at`` values record
    earlier live checks. This block publishes that age honestly; it is
    advisory and never changes the existing dispatch gate.
    """
    current = time.time() if now is None else float(now)
    window = _b05_ledger_freshness_seconds()
    source = ledger.get("policyUpdatedAt") if isinstance(ledger, dict) else None
    facts_base = "policyUpdatedAt"
    observed = _b05_parse_utc_timestamp(source)
    if observed is None:
        facts_base = "updated_at"
        observed = (
            _b05_parse_utc_timestamp(ledger.get("updated_at"))
            if isinstance(ledger, dict) else None
        )
    if observed is None:
        status = "UNKNOWN"
        age = None
    else:
        age = round(max(0.0, current - observed), 3)
        status = "FRESH" if age <= window else "STALE"
    pools = ledger.get("pools") if isinstance(ledger, dict) else None
    pools = pools if isinstance(pools, list) else []
    oldest = None
    missing = 0
    for pool in pools:
        if not isinstance(pool, dict):
            continue
        stamp = _b05_parse_utc_timestamp(pool.get("observed_at"))
        if stamp is None:
            missing += 1
            continue
        if oldest is None or stamp < oldest:
            oldest = stamp
    return {
        "status": status,
        "facts_updated_at": source if observed is not None and facts_base == "policyUpdatedAt" else (
            ledger.get("updated_at") if isinstance(ledger, dict) else None
        ),
        "age_seconds": age,
        "freshness_window_seconds": window,
        "basis": facts_base,
        "oldest_pool_observed_at": (
            time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(oldest))
            if oldest is not None else None
        ),
        "oldest_pool_observation_age_seconds": (
            round(max(0.0, current - oldest), 3) if oldest is not None else None
        ),
        "pools_without_observed_at": missing,
        "advisory": True,
    }


def _b05_ledger_freshness(
    ledger: Any, *, now: Optional[float] = None
) -> dict:
    """Freshness readback with field-level timeliness.

    Structural validity stays in :func:`_b05_ledger_validation_error`; age is
    reported here and consumed by the contract STALE gate: a STALE ledger
    qualifies resources only through independent fresh Run evidence (see
    ``_b05_fresh_run_evidence``). Callers publish this so a dashboard shows
    STALE/age honestly instead of faking a fresh timestamp.
    """
    current = time.time() if now is None else float(now)
    window = _b05_ledger_freshness_seconds()
    observed = (
        _b05_parse_utc_timestamp(ledger.get("updated_at"))
        if isinstance(ledger, dict) else None
    )
    if observed is None:
        return {
            "status": "UNKNOWN",
            "updated_at": None,
            "age_seconds": None,
            "freshness_window_seconds": window,
        }
    age = max(0.0, current - observed)
    return {
        "status": "FRESH" if age <= window else "STALE",
        "updated_at": ledger.get("updated_at"),
        "age_seconds": round(age, 3),
        "freshness_window_seconds": window,
    }


def _b05_run_evidence_seconds() -> float:
    """Freshness window for independent completed-Run evidence.

    The override is capped at seven days: a window larger than that would
    let stale Run rows qualify a stale ledger indefinitely, silently
    disabling the contract's STALE fail-closed gate.
    """
    raw = os.environ.get("AROVA_B05_RUN_EVIDENCE_SECONDS", "").strip()
    if raw:
        try:
            value = float(raw)
        except (TypeError, ValueError, OverflowError):
            value = 0.0
        if value > 0 and math.isfinite(value):
            return min(value, B05_RUN_EVIDENCE_SECONDS_MAX)
    return float(B05_RUN_EVIDENCE_SECONDS)


def _b05_fresh_run_evidence(
    conn: "Optional[sqlite3.Connection]",
    profile: str,
    *,
    now: Optional[float] = None,
) -> Optional[float]:
    """Epoch of the freshest completed natural Run for ``profile``, or None.

    Independent of the resource ledger: a ``task_runs`` row with
    ``status='done'`` and ``outcome='completed'`` is an observed fact that the
    profile's resource actually served work within the evidence window — not a
    declaration. Returns None when there is no usable board connection, the
    runs table is unavailable, or the freshest completed run is older than the
    window; callers must treat None as "no independent evidence" and fail
    closed against a STALE ledger. Read-only: never mutates the board.
    """
    if conn is None or not isinstance(profile, str) or not profile.strip():
        return None
    current = time.time() if now is None else float(now)
    try:
        row = conn.execute(
            "SELECT MAX(COALESCE(ended_at, started_at)) FROM task_runs "
            "WHERE profile = ? AND status = 'done' AND outcome = 'completed'",
            (profile.strip(),),
        ).fetchone()
    except Exception:
        # Any failure to read the board is "no independent evidence": the
        # caller must fail closed instead of guessing. Broad on purpose — a
        # broken connection wrapper must never be read as a green light.
        return None
    if not row or row[0] is None:
        return None
    try:
        latest = float(row[0])
    except (TypeError, ValueError):
        return None
    if not math.isfinite(latest) or latest <= 0:
        return None
    if latest - current > B05_LEDGER_FUTURE_SKEW_SECONDS:
        # A future Run completion cannot prove past service and would extend
        # the qualification window; align with the ledger future_updated_at
        # skew instead of letting forged timestamps mint evidence.
        return None
    if current - latest > _b05_run_evidence_seconds():
        return None
    return latest


def _b05_pool_quota_identity(pool: dict) -> Optional[str]:
    """Declared QUOTA identity of one ledger pool record.

    ``resource_id`` names a model/SKU; ``quotaPoolId`` names the account bucket
    that actually limits concurrency. Only quota/account fields are read here,
    so a resource id can never be mistaken for a quota pool (or vice versa).

    Alias normalization: ``quotaPoolId`` and ``quota_pool_id`` are the SAME
    semantic identity (``quota:<value>``); ``account`` and ``account_id`` are
    the SAME semantic identity (``account:<value>``). An explicit quota field
    always wins over an account field when both are present.
    """
    for key in ("quota_pool_id", "quotaPoolId"):
        value = pool.get(key)
        if isinstance(value, str) and value.strip():
            return f"quota:{value.strip().casefold()}"
    for key in ("account_id", "account"):
        value = pool.get(key)
        if isinstance(value, str) and value.strip():
            return f"account:{value.strip().casefold()}"
    return None


def _b05_pool_resource_ids(pool: dict) -> set[str]:
    """Model RESOURCE identities declared by a pool record (never quotas)."""
    ids: set[str] = set()
    for key in ("resource_id", "resourceId"):
        value = pool.get(key)
        if isinstance(value, str) and value.strip():
            ids.add(value.strip())
    for key in ("resource_ids", "resourceIds"):
        value = pool.get(key)
        if isinstance(value, list):
            for item in value:
                if isinstance(item, str) and item.strip():
                    ids.add(item.strip())
    return ids


def _b05_pool_exact_resource_id(pool: dict, model: str = "") -> str:
    """Pick the exact SKU resource id a pool served; never return the pool id.

    A quota pool is an account bucket, a resource id names one model/SKU, so
    they must never be conflated. One declared resource id is unambiguous;
    with several, only an exact model-suffix match qualifies. Otherwise the
    answer is UNKNOWN, which is honest.
    """
    ids = sorted(_b05_pool_resource_ids(pool))
    if not ids:
        return "UNKNOWN"
    if len(ids) == 1:
        return ids[0]
    wanted = (model or "").strip().lower()
    if wanted:
        matches = [
            rid for rid in ids
            if wanted.endswith(rid.rsplit(":", 1)[-1].strip().lower())
        ]
        if len(matches) == 1:
            return matches[0]
    return "UNKNOWN"


def _b05_pool_profiles(pool: dict) -> set[str]:
    profiles = pool.get("profiles")
    names: set[str] = set()
    if isinstance(profiles, list):
        for name in profiles:
            if isinstance(name, str) and name.strip():
                names.add(name.strip())
    return names


def _b05_pool_tier_rank(pool: dict) -> int:
    """Unified resource tier order: L1 free (0) < L2 subscription/prepaid (1) < L3 (2).

    Missing tier defaults to L1 for backward compatibility with historical
    ledgers. L3 is interface-only and never admitted by the dispatch guard.
    """
    if not isinstance(pool, dict):
        return 0
    tier = str(pool.get("resource_tier") or "").strip().upper()
    if tier.startswith("L3") or str(pool.get("dispatch") or "").strip().upper() == "INTERFACE_ONLY_DISABLED":
        return 2
    if tier.startswith("L2"):
        return 1
    return 0


def _b05_pool_identity(pool: dict, index: int) -> Optional[str]:
    """Quota identity used to avoid double-counting one shared account pool.

    Prefers an explicit quota/account identity; the ledger ``id`` is the pool
    label fallback. A ``resource_id`` is NEVER used here: two SKUs on one
    account must collapse, while the same SKU on two accounts must stay
    distinguishable. No positional ``index:N`` identity is ever synthesized:
    a record without a stable identity is rejected by the trust boundary.
    """
    quota = _b05_pool_quota_identity(pool)
    if quota:
        # L1 and L2 on one shared account are separate tier groups so an L1
        # free-quota cooldown triggers L2 fallback instead of blocking it.
        # Real quota identity is still preserved in _b05_ledger_identity_conflicts.
        if _b05_pool_tier_rank(pool) == 1:
            return f"{quota}::L2"
        return quota
    value = pool.get("id")
    if isinstance(value, str) and value.strip():
        return f"id:{value.strip().casefold()}"
    return None


def _b05_pool_entries(pools: list) -> list[dict]:
    """Group duplicate/shared-account pool records under one identity."""
    groups: dict[str, dict] = {}
    for index, pool in enumerate(pools):
        if not isinstance(pool, dict):
            continue
        identity = _b05_pool_identity(pool, index)
        if identity is None:
            # The trust boundary rejects identity-less records; skipping them
            # here keeps this helper safe when called directly.
            continue
        group = groups.setdefault(
            identity,
            {"id": str(pool.get("id") or identity), "pools": []},
        )
        group["pools"].append(pool)
    return list(groups.values())


def _b05_shared_group_sibling_profiles(ledger: Any, profile: str) -> list[str]:
    """Other L1 profiles sharing one quota bucket with ``profile``.

    A shared-account wall (e.g. one codebuddy account shared by several free
    profiles) applies to the whole bucket: writing the cooldown only on the
    profile that happened to report the 429 leaves sibling profiles free to
    be dispatched straight into the same wall. L2/L3 groups and single-member
    groups return an empty list so paid fallback and solo seats are untouched.
    """
    name = (profile or "").strip()
    if not name or not isinstance(ledger, dict):
        return []
    pools = ledger.get("pools")
    if not isinstance(pools, list):
        return []
    try:
        groups = _b05_pool_entries(pools)
    except Exception:
        return []
    for group in groups:
        members = [p for p in group.get("pools", []) if isinstance(p, dict)]
        if not members:
            continue
        profiles: set[str] = set()
        for pool in members:
            profiles |= _b05_pool_profiles(pool)
        if name not in profiles:
            continue
        if any(_b05_pool_tier_rank(pool) != 0 for pool in members):
            return []
        return sorted(other for other in profiles if other != name)
    return []


def _b05_pool_paid_path_violation(pool: dict) -> Optional[str]:
    """Return a violation reason for unauthorized paid/overage or L3 auto-dispatch.

    Explicitly classified L2 subscription/prepaid pools are admitted only when
    they deduct already-owned credits, carry the unified-pool Owner authorization
    reference and forbid paid_fallback/overage/auto top-up. L3 pay-as-you-go is
    interface-only and always rejected. L1 pools keep the existing FREE_ONLY
    boundary, so an L1 record can never silently switch to paid spend.
    """
    if not isinstance(pool, dict):
        return "paid_path_invalid_pool"
    tier = str(pool.get("resource_tier") or "").strip().upper()
    if _b05_pool_tier_rank(pool) == 2:
        return "l3_pay_as_you_go_disabled"
    is_l2 = tier.startswith("L2")
    if is_l2:
        if pool.get("credits_only") is not True or pool.get("no_auto_topup") is not True:
            return "l2_credits_only_required"
        ref = pool.get("authorization_ref") or pool.get("authorizationRef")
        if not isinstance(ref, str) or not ref.strip():
            return "l2_authorization_ref_required"
        for bad in ("auto_topup", "autoTopup", "autoTopUp", "recharge_enabled", "rechargeEnabled"):
            if pool.get(bad) is True:
                return "paid_path_forbidden"
    for key in (
        "paid_fallback", "paidFallback", "paid_reroute", "paidReroute",
        "overageEnabled", "overage_enabled",
    ):
        if pool.get(key) is True:
            return "paid_path_forbidden"
    for key in ("free_only", "freeOnly"):
        if pool.get(key) is False:
            return "paid_path_forbidden"
    for key in ("billing_policy", "billingPolicy", "billing_mode", "billingMode"):
        value = pool.get(key)
        if isinstance(value, str) and value.strip():
            upper = value.strip().upper()
            if "PAID" in upper or "OVERAGE" in upper or "PREPAID" in upper:
                if not (is_l2 and _b05_pool_tier_rank(pool) == 1):
                    return "paid_path_forbidden"
    entitlement = pool.get("entitlement")
    if isinstance(entitlement, str) and entitlement.strip():
        upper = entitlement.strip().upper()
        if "FREE" not in upper and any(
            token in upper for token in ("PAID", "OVERAGE", "PREPAID", "BILLABLE")
        ):
            if not (is_l2 and _b05_pool_tier_rank(pool) == 1):
                return "paid_path_forbidden"
    return None


def _b05_pool_group_assessment(
    group: dict, now: float, *, ledger: Any = None
) -> tuple[Optional[str], int]:
    """Return (unavailable_reason, effective_concurrency) for pool group.

    A shared-account group is healthy only when every record is green, not
    cooling, FREE_ONLY (no paid/overage path), lifecycle-ACTIVE, and has
    positive capacity.
    Concurrency is the minimum across the group's records, never a sum, so the
    same account quota cannot be counted twice. Cooldown expiry is evaluated on
    every read. When ``ledger`` is supplied, an L1 free group's effective
    ceiling is overlaid with the closed-loop elastic controller level stored
    in that ledger (see ``hermes_cli.elastic_concurrency``).
    """
    capacities: list[int] = []
    for pool in group.get("pools", []):
        if pool.get("id") == "xfyun:account-maas" or "xfyun-spark-x26-4b" in _b05_pool_profiles(pool):
            from cron.arova_spark_price import spark_free
            if not spark_free(pool, now, 1800):
                return "spark_free_window_unavailable", 0
        paid_violation = _b05_pool_paid_path_violation(pool)
        if paid_violation is not None:
            return paid_violation, 0
        # Resource lifecycle is part of the same ledger fact (install-tree
        # protection, preserved): a DRAINED resource stops accepting NEW work,
        # DETACHED leaves the candidate set, and an unknown value fails
        # closed. In-flight Runs keep their pinned resource identity.
        from hermes_cli.resource_eligibility import pool_lifecycle_state

        lifecycle = pool_lifecycle_state(pool)
        if lifecycle != "ACTIVE":
            return f"lifecycle={lifecycle.lower()}", 0
        status = str(pool.get("status") or "").strip().lower()
        if status != "green":
            return f"status={status or 'UNKNOWN'}", 0
        until = pool.get("cooldown_until")
        if until is not None:
            if isinstance(until, bool):
                return "cooldown_invalid", 0
            try:
                until_value = float(until)
            except (TypeError, ValueError, OverflowError):
                return "cooldown_invalid", 0
            if not math.isfinite(until_value):
                return "cooldown_invalid", 0
            if until_value > now:
                return "cooldown_active", 0
        raw_concurrency = pool.get("concurrency")
        if isinstance(raw_concurrency, bool):
            concurrency = 0
        else:
            try:
                concurrency = int(raw_concurrency or 0)
            except (TypeError, ValueError, OverflowError):
                concurrency = 0
        if concurrency <= 0:
            return "zero_concurrency", 0
        # Descriptor-synchronized free entitlement expiry (AROVA #349/#851):
        # a verified free window ends at an exclusive instant. Evaluated on
        # every read so an expired free lane drops out automatically and the
        # dispatcher fails closed instead of falling through to paid spend.
        if "verifiedEntitlementUntilMs" in pool and pool.get("verifiedEntitlementUntilMs") is not None:
            raw_expiry = pool.get("verifiedEntitlementUntilMs")
            if isinstance(raw_expiry, bool):
                return "entitlement_expiry_invalid", 0
            try:
                if isinstance(raw_expiry, str):
                    expiry_ms = datetime.fromisoformat(
                        raw_expiry.strip().replace("Z", "+00:00")
                    ).timestamp() * 1000.0
                else:
                    expiry_ms = float(raw_expiry)
                    if abs(expiry_ms) < 1e11:
                        expiry_ms *= 1000.0
            except (TypeError, ValueError, OverflowError):
                return "entitlement_expiry_invalid", 0
            if not math.isfinite(expiry_ms):
                return "entitlement_expiry_invalid", 0
            if now * 1000.0 >= expiry_ms:
                return "entitlement_expired", 0
        capacities.append(concurrency)
    effective = min(capacities) if capacities else 0
    # Closed-loop elastic concurrency (Owner 2026-12-31): the shared-account
    # ceiling is a time-varying observed limit, not a fixed seat count. The
    # controller level (kept in the same ledger) may sit above the configured
    # base after clean evidence, or below it after an observed quota wall.
    # Only L1 free groups are governed; L2 fallback stays static. A missing or
    # stale controller state falls back to the configured base (fail-safe).
    if effective > 0 and isinstance(ledger, dict) and group.get("pools"):
        try:
            from hermes_cli import elastic_concurrency as _elastic

            members = [p for p in group["pools"] if isinstance(p, dict)]
            if members and all(_b05_pool_tier_rank(p) == 0 for p in members):
                key = _b05_pool_identity(members[0], 0)
                if key:
                    effective = _elastic.group_limit(ledger, key, effective)
        except Exception:
            pass
    return None, effective


def _b05_active_profile_cooldowns(
    ledger: Any, *, now: Optional[float] = None
) -> set[str]:
    """Profiles whose quota cooldown is active or malformed (fail-closed)."""
    active: set[str] = set()
    if not isinstance(ledger, dict):
        return active
    cooldowns = ledger.get("profileQuotaCooldowns")
    if not isinstance(cooldowns, dict):
        return active
    current = time.time() if now is None else float(now)
    for profile, row in cooldowns.items():
        if not isinstance(profile, str) or not profile.strip():
            continue
        name = profile.strip()
        if not isinstance(row, dict):
            active.add(name)
            continue
        raw_until = row.get("until")
        if raw_until in (None, "") or isinstance(raw_until, bool):
            active.add(name)
            continue
        try:
            until = float(raw_until)
        except (TypeError, ValueError, OverflowError):
            active.add(name)
            continue
        if not math.isfinite(until) or until > current:
            active.add(name)
    return active


def _b05_pool_dispatch_limits(
    conn: sqlite3.Connection, *, now: Optional[float] = None
) -> dict[str, dict]:
    """Per-profile view of its quota pool's remaining concurrency.

    Each quota pool is enforced independently: a pool with concurrency 2 never
    absorbs a third worker just because another pool has spare slots. Shared
    account records are grouped first (minimum concurrency), and running tasks
    of every profile in the group count against that one group. A fully cooling
    pool contributes no limits (and no capacity). Returns ``{}`` when the
    ledger is untrusted; the profile guard then fails closed for managed
    profiles.
    """
    current = time.time() if now is None else float(now)
    try:
        ledger = json.loads(_ledger_path().read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return {}
    if _b05_ledger_validation_error(ledger, now=current) is not None:
        return {}
    if _b05_ledger_identity_conflicts(ledger):
        return {}
    pools = ledger.get("pools")
    if not isinstance(pools, list):
        return {}
    active_cooldowns = _b05_active_profile_cooldowns(ledger, now=current)
    limits: dict[str, dict] = {}
    conflicted: set[str] = set()
    from hermes_cli.resource_eligibility import declared_pool_skus, usable_pool_skus
    for group in _b05_pool_entries(pools):
        reason, cap = _b05_pool_group_assessment(group, current, ledger=ledger)
        if reason is not None or cap <= 0:
            continue
        # A pool with declared SKUs but zero usable SKU (all cooling, retired
        # or disabled) is not dispatchable capacity, even while its Owner
        # status field remains green.
        if any(
            declared_pool_skus(pool) and not usable_pool_skus(ledger, pool, current)
            for pool in group["pools"]
        ):
            continue
        profiles: set[str] = set()
        for pool in group["pools"]:
            profiles |= _b05_pool_profiles(pool)
        if not profiles or profiles <= active_cooldowns:
            continue
        group_info = {
            "pool_id": group["id"],
            "tier_rank": min(_b05_pool_tier_rank(p) for p in group["pools"]),
            "cap": cap,
            "used": 0,
            "available": cap,
        }
        for profile in profiles:
            existing = limits.get(profile)
            if existing is None:
                # Every profile served by one quota bucket (shared account)
                # references the SAME mutable info object: spawning on one
                # profile decrements the bucket's remaining availability for
                # its siblings inside the same dispatch tick. Independent
                # per-profile copies would let a 1-seat shared account spawn
                # one worker per sibling profile in the same tick.
                limits[profile] = group_info
            elif existing["pool_id"] != group_info["pool_id"]:
                # One profile claimed by two quota pools is ambiguous: keep
                # the tighter cap and force zero availability for this tick.
                # Copy-on-write: `existing` may be the shared object of
                # another bucket's profiles, so never mutate it through this
                # alias.
                conflicted.add(profile)
                merged = dict(existing)
                merged["cap"] = min(merged["cap"], group_info["cap"])
                merged["pool_id"] = (
                    f"{merged['pool_id']}+{group_info['pool_id']}"
                )
                limits[profile] = merged
    if not limits:
        return {}
    if _b05_ledger_freshness(ledger, now=current)["status"] == "STALE":
        # Contract STALE fail-closed: a stale ledger grants a profile only
        # through a fresh independent completed-Run record.
        limits = {
            profile: info
            for profile, info in limits.items()
            if _b05_fresh_run_evidence(conn, profile, now=current) is not None
        }
        if not limits:
            return {}
    try:
        rows = conn.execute(
            "SELECT assignee, COUNT(*) FROM tasks "
            "WHERE status = 'running' AND assignee IS NOT NULL "
            "GROUP BY assignee"
        ).fetchall()
    except sqlite3.Error:
        # Unknown use must not read as zero use.
        for info in limits.values():
            info["available"] = 0
        return limits
    used_by_pool: dict[str, int] = {}
    for row in rows:
        assignee, count = row[0], int(row[1])
        info = limits.get(assignee)
        if info is None:
            continue
        for pool_id in info["pool_id"].split("+"):
            used_by_pool[pool_id] = used_by_pool.get(pool_id, 0) + count
    for profile, info in limits.items():
        used = max(
            (used_by_pool.get(pool_id, 0) for pool_id in info["pool_id"].split("+")),
            default=0,
        )
        info["used"] = used
        info["available"] = max(0, info["cap"] - used)
        if profile in conflicted:
            info["available"] = 0
    _exclude_exhausted_round(limits)
    _prefer_l1_free_capacity(limits)
    return limits


def _prefer_l1_free_capacity(limits):
    """Free-first dispatch: wait for free L1 instead of spilling to paid L2.

    Unified resource policy (tierPolicy.freeFirst, L1 FREE = DEFAULT_PREFERRED,
    L2 prepaid = AUTOMATIC_FALLBACK_WHEN_L1_UNAVAILABLE): as long as ANY
    healthy L1 free pool exists this tick -- spare slot or merely busy -- the
    L2/L3 tier is held at zero availability. Paid credits are only touched
    when every L1 free pool is truly unavailable (cooling / red / detached),
    i.e. the free lane is broken, not merely queued. A task that was assigned
    (or left sticky-assigned) to an L2 profile while L1 was cooling therefore
    stops draining paid credits the moment L1 recovers: zeroing the paid
    tier's availability lets the existing dispatch path treat it as
    pool-blocked and re-select the green L1 default-pool member for the same
    card, without ever touching a running worker.
    """
    if not isinstance(limits, dict):
        return
    if any(
        isinstance(info, dict) and int(info.get("tier_rank") or 0) == 0
        for info in limits.values()
    ):
        for info in limits.values():
            if not isinstance(info, dict):
                continue
            if int(info.get("tier_rank") or 0) > 0 and int(info.get("available") or 0) > 0:
                info["available"] = 0
                info["blocked_reason"] = "L1_FREE_POOL_HEALTHY"


def _exclude_exhausted_round(limits):
    paid = limits.get("tencent-hy41-flash-paid")
    if not paid:
        return
    from hermes_cli.task_credit_budget import check_round_cap_available
    try:
        exhausted = not check_round_cap_available()
    except (OSError, TypeError, ValueError, KeyError, ArithmeticError):
        exhausted = True
    if exhausted:
        paid["available"] = 0
        paid["blocked_reason"] = "ROUND_CREDIT_CAP_EXHAUSTED"


def _b05_ledger_identity_conflicts(ledger: Any) -> list[dict]:
    """Detect ambiguous resource/quota identities. Any hit is fail-closed.

    Two distinct facts are checked, never conflated:

    * one ``resource_id`` claimed by more than one ``quotaPoolId``;
    * one ledger pool ``id`` claimed by more than one ``quotaPoolId``.

    Multiple resource ids under ONE quota pool are legal (a shared account).
    """
    if not isinstance(ledger, dict):
        return []
    pools = ledger.get("pools")
    if not isinstance(pools, list):
        return []
    resource_entries: dict[str, list[dict]] = {}
    pool_entries: dict[str, list[dict]] = {}
    for index, pool in enumerate(pools):
        if not isinstance(pool, dict):
            continue
        quota = _b05_pool_quota_identity(pool) or _b05_pool_identity(pool, index)
        if quota is None:
            continue
        entry = {
            "quota": quota,
            "profiles": _b05_pool_profiles(pool),
            "pool_id": str(pool.get("id") or quota),
        }
        for resource_id in _b05_pool_resource_ids(pool):
            resource_entries.setdefault(resource_id, []).append(entry)
        pool_id = pool.get("id")
        if isinstance(pool_id, str) and pool_id.strip():
            pool_entries.setdefault(pool_id.strip(), []).append(entry)

    conflicts: list[dict] = []
    for resource_id, entries in sorted(resource_entries.items()):
        quotas = sorted({entry["quota"] for entry in entries})
        if len(quotas) < 2:
            continue
        profiles: set[str] = set()
        for entry in entries:
            profiles |= entry["profiles"]
        conflicts.append({
            "kind": "RESOURCE_QUOTA_CONFLICT",
            "resource_id": resource_id,
            "quota_pool_ids": quotas,
            "profiles": sorted(profiles),
            "reason": (
                f"resource_id {resource_id} maps to multiple quotaPoolIds {quotas}"
            ),
        })
    for pool_id, entries in sorted(pool_entries.items()):
        quotas = sorted({entry["quota"] for entry in entries})
        if len(quotas) < 2:
            continue
        profiles: set[str] = set()
        for entry in entries:
            profiles |= entry["profiles"]
        conflicts.append({
            "kind": "POOL_QUOTA_CONFLICT",
            "pool_id": pool_id,
            "quota_pool_ids": quotas,
            "profiles": sorted(profiles),
            "reason": f"pool id {pool_id} maps to multiple quotaPoolIds {quotas}",
        })
    return conflicts


def _b05_configured_managed_profiles() -> set[str]:
    profiles = set(B05_LEDGER_MANAGED_PROFILES)
    for env_name in (
        "AROVA_B05_MANAGED_PROFILES",
        "AROVA_B05_LEDGER_MANAGED_PROFILES",
    ):
        for item in os.environ.get(env_name, "").split(","):
            if item.strip():
                profiles.add(item.strip())
    return profiles


def _b05_ledger_profile_names(ledger: Any) -> set[str]:
    names: set[str] = set()
    if not isinstance(ledger, dict):
        return names
    pools = ledger.get("pools")
    if isinstance(pools, list):
        for pool in pools:
            if not isinstance(pool, dict):
                continue
            profiles = pool.get("profiles")
            if not isinstance(profiles, list):
                continue
            for name in profiles:
                if isinstance(name, str) and name.strip():
                    names.add(name.strip())
    cooldowns = ledger.get("profileQuotaCooldowns")
    if isinstance(cooldowns, dict):
        for name in cooldowns:
            if isinstance(name, str) and name.strip():
                names.add(name.strip())
    return names


def _b05_remember_managed_profiles(path: Path, names: set[str]) -> None:
    if not names:
        return
    key = str(path)
    prior = _b05_managed_profiles_cache.get(key, frozenset())
    _b05_managed_profiles_cache[key] = frozenset(set(prior) | set(names))


def _b05_blocked_profile_reasons(
    now: Optional[float] = None,
    *,
    conn: Optional[sqlite3.Connection] = None,
) -> dict[str, str]:
    """Read the resource ledger and return fail-closed profile blocks.

    The ledger (``<kanban-home>/kanban/resource-state.json``) is the single
    source of truth for which model pools may take work. A RED/cooling/zero
    pool or an active profile quota cooldown blocks its profiles. When the
    ledger is missing, unreadable, corrupt, structurally empty, or otherwise
    unverifiable, every ledger-managed profile is blocked instead of
    defaulting to green. A structurally valid but STALE ledger cannot
    qualify resources by itself (contract GOAL/PASS): it fails closed
    unless a fresh independent completed-Run record for the profile proves
    the resource is currently serving work; ``conn`` supplies that board
    read, and without one every stale-managed profile is blocked until the
    ledger is refreshed through the legal maintenance entry. An ambiguous
    resource/quota identity blocks the affected profiles. Independent
    profiles are not in the dependency registry and remain untouched.
    (Contract semantics since the supplement-3 gate; the historical
    "advisory age" wording applied to the pre-contract candidate only.)

    Pool membership is read only from the ledger's explicit ``profiles``
    mapping. Profile names are never used to infer a model or provider.
    """
    current = time.time() if now is None else float(now)
    path = _ledger_path()
    ledger: Any = None
    failure: Optional[str] = None
    try:
        raw = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        failure = "missing"
    except PermissionError:
        failure = "unreadable"
    except (OSError, UnicodeError):
        failure = "unreadable"
    else:
        try:
            ledger = json.loads(raw)
        except (ValueError, TypeError):
            failure = "corrupt_json"
        else:
            failure = _b05_ledger_validation_error(ledger, now=current)

    ledger_profiles = _b05_ledger_profile_names(ledger)
    if ledger_profiles:
        _b05_remember_managed_profiles(path, ledger_profiles)

    if failure is not None:
        managed = _b05_configured_managed_profiles()
        managed |= set(_b05_managed_profiles_cache.get(str(path), ()))
        reason = f"resource ledger untrusted: {failure}"
        return {profile: reason for profile in sorted(managed)}

    pools = ledger.get("pools")
    blocked: dict[str, str] = {}
    active_cooldowns = _b05_active_profile_cooldowns(ledger, now=current)
    granted: set[str] = set()
    conflicts = _b05_ledger_identity_conflicts(ledger)
    if conflicts:
        affected: set[str] = set()
        for conflict in conflicts:
            affected |= set(conflict.get("profiles") or ())
        if not affected:
            affected = _b05_configured_managed_profiles()
            affected |= set(_b05_managed_profiles_cache.get(str(path), ()))
        conflict_reason = "resource ledger identity conflict: " + "; ".join(
            str(conflict.get("reason") or conflict.get("kind"))
            for conflict in conflicts
        )[:400]
        for name in sorted(affected):
            blocked[name] = conflict_reason
    from hermes_cli.resource_eligibility import declared_pool_skus, usable_pool_skus
    for group in _b05_pool_entries(pools):
        reason, concurrency = _b05_pool_group_assessment(group, current, ledger=ledger)
        group_profiles: set[str] = set()
        unusable_profiles: set[str] = set()
        for pool in group["pools"]:
            group_profiles |= _b05_pool_profiles(pool)
            declared = declared_pool_skus(pool)
            if declared and not usable_pool_skus(ledger, pool, current):
                unusable_profiles |= _b05_pool_profiles(pool)
        for name in unusable_profiles:
            blocked.setdefault(name, f"pool {group['id']} all_skus_cooling")
        if reason is not None:
            for name in group_profiles:
                blocked.setdefault(name, f"pool {group['id']} {reason}")
            continue
        if concurrency <= 0:
            continue
        usable_profiles = group_profiles - unusable_profiles
        if not usable_profiles:
            continue
        if group_profiles and group_profiles <= active_cooldowns:
            # Every profile in the pool is cooling: it grants nothing.
            continue
        granted |= usable_profiles - active_cooldowns

    quota_cooldowns = ledger.get("profileQuotaCooldowns")
    if isinstance(quota_cooldowns, dict):
        for profile, row in quota_cooldowns.items():
            if not isinstance(profile, str) or not profile.strip():
                continue
            name = profile.strip()
            if not isinstance(row, dict):
                blocked[name] = "profile quota cooldown malformed"
                continue
            raw_until = row.get("until")
            if raw_until in (None, ""):
                until = 0.0
            elif isinstance(raw_until, bool):
                until = None
            else:
                try:
                    until = float(raw_until)
                except (TypeError, ValueError, OverflowError):
                    until = None
            if until is None or not math.isfinite(until):
                blocked[name] = "profile quota cooldown malformed"
            elif until > current:
                blocked[name] = (
                    f"profile quota cooldown until {int(until)} "
                    f"({row.get('reason') or 'provider wall'})"
                )

    # Contract STALE fail-closed: a structurally valid but expired ledger
    # cannot qualify resources on its own. Dispatch continues only for
    # profiles with a fresh independent completed-Run record (observed fact
    # that the resource actually served work); everything else is blocked
    # until the ledger is refreshed through the legal maintenance entry.
    # This never blocks a FRESH ledger and never turns a RED pool green.
    freshness = _b05_ledger_freshness(ledger, now=current)
    if freshness["status"] == "STALE":
        stale_age = freshness.get("age_seconds")
        for name in sorted(granted):
            if _b05_fresh_run_evidence(conn, name, now=current) is None:
                granted.discard(name)
                blocked.setdefault(
                    name,
                    "resource ledger stale unqualified: "
                    f"age_seconds={stale_age} independent_run_evidence=none",
                )
    managed = _b05_configured_managed_profiles()
    managed |= set(_b05_managed_profiles_cache.get(str(path), ()))
    for name in sorted(managed):
        if name not in granted and name not in blocked:
            blocked[name] = "not granted by any valid green resource pool"
    # Supplier-level common Xfyun qualification: expire only individual SKU
    # profiles whose own free window ended, never a blanket per-model drain.
    try:
        from cron.arova_spark_price import xfyun_expired_profiles as _xfyun_expired
        for _name, _reason in _xfyun_expired(ledger, current).items():
            blocked.setdefault(_name, _reason)
    except (ImportError, ValueError, TypeError, OverflowError):
        pass
    return blocked


def _write_domain_key(task_id: object, workspace_kind: object, workspace_path: object) -> str:
    """Stable write-domain key for one task.

    Worktrees and auto-created scratch workspaces receive a per-task domain;
    an explicit shared directory/workspace path is the same domain for every
    task naming it, so two workers can never write it concurrently.
    """
    path = workspace_path.strip() if isinstance(workspace_path, str) else workspace_path
    kind = str(workspace_kind or "").strip().lower()
    if not path or kind == "worktree":
        return f"task:{task_id}"
    try:
        resolved = Path(str(path)).expanduser().resolve(strict=False)
        return f"path:{resolved}"
    except (OSError, RuntimeError, ValueError):
        return f"path:{path}"


# ---------------------------------------------------------------------------
# Meta-work share cap (AROVA-META-CAP-V1, 2026-12-31)
# ---------------------------------------------------------------------------
# The ready queue can silently fill with construction-chain self-maintenance
# ("meta") orders — cost research, readback audits, ledger reconciliation —
# while genuine product specs wait, or are never written, because every
# worker slot is busy polishing the chain itself. ``kanban.meta_ratio_cap``
# bounds the share of in-flight workers (running + this tick's spawns) that
# may be spent on meta work:
#   * ``1.0`` disables the cap (every slot may be meta — old behavior);
#   * ``0.0`` forbids meta dispatch entirely;
#   * default ``0.5`` — chain self-repair may use at most half the fleet.
# Classification is a deliberately dumb, transparent keyword match on the
# task title, fail-open: a title that matches nothing is PRODUCT work and is
# never blocked by the cap. Env ``HERMES_KANBAN_META_RATIO_CAP`` and config
# ``kanban.meta_ratio_cap`` let the operator retune without a code change.
META_TITLE_KEYWORDS: tuple[str, ...] = (
    "research", "audit", "rereview", "independent-review", "cost",
    "kanban", "governance", "dispatch", "ledger", "readback",
    "telemetry", "schema", "gateway", "dispatcher", "runtime-port",
    "reconcil", "amend", "supply", "capacity", "resource",
    "continuation", "successor", "recovery", "unblock", "policy",
    "projection", "entitlement", "qualification", "parity",
    "acceptance", "handoff", "verify", "attribution",
)

DEFAULT_META_RATIO_CAP = 0.5


def is_meta_work_title(title: object) -> bool:
    """Return True when the title looks like construction-chain meta work.

    Deliberately naive lowercase substring matching: transparent, cheap and
    testable. ``None``/empty titles classify as product (fail-open)."""
    if not title:
        return False
    lowered = str(title).lower()
    return any(keyword in lowered for keyword in META_TITLE_KEYWORDS)


def meta_ratio_cap() -> float:
    """Resolve the meta-work share cap, clamped to ``[0.0, 1.0]``.

    Resolution order: env ``HERMES_KANBAN_META_RATIO_CAP`` wins, then
    config ``kanban.meta_ratio_cap``, then ``DEFAULT_META_RATIO_CAP``.
    Unparseable values fall back to the default rather than crashing a
    dispatch tick."""
    raw = os.environ.get("HERMES_KANBAN_META_RATIO_CAP", "").strip()
    if not raw:
        try:
            from hermes_cli.config import load_config
            raw = str(
                ((load_config() or {}).get("kanban") or {}).get("meta_ratio_cap") or ""
            ).strip()
        except Exception:
            raw = ""
    try:
        cap = float(raw)
    except (TypeError, ValueError):
        cap = DEFAULT_META_RATIO_CAP
    return min(1.0, max(0.0, cap))


def dispatch_once(
    conn: sqlite3.Connection,
    *,
    spawn_fn=None,
    ttl_seconds: Optional[int] = None,
    dry_run: bool = False,
    max_spawn: Optional[int] = None,
    max_in_progress: Optional[int] = None,
    failure_limit: int = DEFAULT_SPAWN_FAILURE_LIMIT,
    stale_timeout_seconds: int = 0,
    board: Optional[str] = None,
    default_assignee: Optional[object] = None,
    max_in_progress_per_profile: Optional[int] = None,
    exclusive_write_domains: bool = True,
    first_start_only: bool = False,
) -> DispatchResult:
    """Run one dispatcher tick under the board's single-writer lock.

    Thin wrapper around :func:`_dispatch_once_locked`. It acquires a
    non-blocking, board-scoped dispatch lock (issue #35240) so that two
    dispatchers pointed at the same ``kanban.db`` — e.g. the service-
    managed gateway and a shell-spawned orphan that escaped the service
    cgroup — can never run a reclaim/spawn/write tick concurrently and
    race on WAL frames. The losing dispatcher returns an empty
    ``DispatchResult`` with ``skipped_locked=True`` and does no DB writes;
    the holder is already making progress on the same board.

    The lock is keyed off the board's resolved DB path, so unrelated
    boards tick in parallel. See :func:`_dispatch_tick_lock` for the
    cross-process / cross-platform mechanics.
    """
    try:
        db_path = kanban_db_path(board=board)
    except Exception:
        if first_start_only:
            raise
        # Path resolution should never fail, but if it somehow does we
        # must not lose the tick — fall through to an unguarded dispatch
        # rather than dropping work.
        return _dispatch_once_locked(
            conn,
            spawn_fn=spawn_fn,
            ttl_seconds=ttl_seconds,
            dry_run=dry_run,
            max_spawn=max_spawn,
            max_in_progress=max_in_progress,
            failure_limit=failure_limit,
            stale_timeout_seconds=stale_timeout_seconds,
            board=board,
            default_assignee=default_assignee,
            max_in_progress_per_profile=max_in_progress_per_profile,
            exclusive_write_domains=exclusive_write_domains,
            first_start_only=first_start_only,
        )
    with _dispatch_tick_lock(db_path) as held:
        if not held:
            return DispatchResult(skipped_locked=True)
        return _dispatch_once_locked(
            conn,
            spawn_fn=spawn_fn,
            ttl_seconds=ttl_seconds,
            dry_run=dry_run,
            max_spawn=max_spawn,
            max_in_progress=max_in_progress,
            failure_limit=failure_limit,
            stale_timeout_seconds=stale_timeout_seconds,
            board=board,
            default_assignee=default_assignee,
            max_in_progress_per_profile=max_in_progress_per_profile,
            exclusive_write_domains=exclusive_write_domains,
            first_start_only=first_start_only,
        )


def _dispatch_once_locked(
    conn: sqlite3.Connection,
    *,
    spawn_fn=None,
    ttl_seconds: Optional[int] = None,
    dry_run: bool = False,
    max_spawn: Optional[int] = None,
    max_in_progress: Optional[int] = None,
    failure_limit: int = DEFAULT_SPAWN_FAILURE_LIMIT,
    stale_timeout_seconds: int = 0,
    board: Optional[str] = None,
    default_assignee: Optional[object] = None,
    max_in_progress_per_profile: Optional[int] = None,
    exclusive_write_domains: bool = True,
    first_start_only: bool = False,
) -> DispatchResult:
    """Run one dispatcher tick.

    Steps:
      1. Reclaim stale running tasks (TTL expired).
      2. Reclaim stale running tasks (no recent heartbeat).
      3. Reclaim crashed running tasks (host-local PID no longer alive).
      3. Promote todo -> ready where all parents are done.
      4. For each ready task with an assignee, atomically claim and call
         ``spawn_fn(task, workspace_path, board) -> Optional[int]``. The
         return value (if any) is recorded as ``worker_pid`` so subsequent
         ticks can detect crashes before the TTL expires.

    Spawn failures are counted per-task. After ``failure_limit`` consecutive
    failures the task is auto-blocked with the last error as its reason —
    prevents the dispatcher from thrashing forever on an unfixable task.

    ``max_spawn`` is a **live concurrency cap**, not a per-tick spawn budget:
    it counts tasks already in ``status='running'`` plus this tick's spawns
    against the limit. So ``max_spawn=4`` means "at most 4 workers running
    at any time across the whole board" — matching the gateway's stated
    intent ("limit concurrent kanban tasks"). With a per-tick interpretation
    a 60-second tick interval could grow concurrency by N every minute on a
    busy board and accumulate without bound.

    ``spawn_fn`` defaults to ``_default_spawn``. Tests pass a stub.
    ``board`` pins workspace/log/db resolution for this tick to a specific
    board. When omitted, the current-board resolution chain is used.
    """
    # Reap zombie children from previously spawned workers. See
    # reap_worker_zombies() for the full rationale.
    reap_worker_zombies()

    result = DispatchResult()
    # A first-start tick must leave all lifecycle transitions to the resident gateway.
    if not first_start_only:
        result.synthetic_archived = archive_synthetic_test_orders(conn)
        result.reclaimed = release_stale_claims(conn)
        result.stale = detect_stale_running(
            conn, stale_timeout_seconds=stale_timeout_seconds,
        )
        result.crashed = detect_crashed_workers(conn)
        # detect_crashed_workers stashes protocol-violation auto-blocks on
        # itself so the public list-return stays stable. Pull them into the
        # DispatchResult here so telemetry / tests see the trip.
        _crash_auto_blocked = getattr(
            detect_crashed_workers, "_last_auto_blocked", []
        )
        if _crash_auto_blocked:
            result.auto_blocked.extend(_crash_auto_blocked)
        # Rate-limited requeues (quota wall, no failure counted) — surface for
        # telemetry / tests. These tasks went back to ``ready`` and the respawn
        # guard will defer them until the quota window clears.
        _crash_rate_limited = getattr(
            detect_crashed_workers, "_last_rate_limited", []
        )
        if _crash_rate_limited:
            result.rate_limited.extend(_crash_rate_limited)
        result.timed_out = enforce_max_runtime(conn)
        result.retried = reconcile_retryable_blocks(conn)
        result.promoted = recompute_ready(conn, failure_limit=failure_limit)
        try:
            result.requalified = reconcile_root_cause_eliminated_blocks(conn)
        except Exception:
            result.requalified = []
        # Native publish stage: publish verified MAIN artifacts that stopped at
        # the completion publish gate through the existing authorized publisher,
        # then requalify them for a receipt-only completion run.
        try:
            _native_publish_requalified_stage(conn)
        except Exception as exc:
            _log.warning('native publish stage failed: %s', exc)

    # Write-domain occupancy from real RUNNING tasks (fail-safe: a read error
    # only disables this extra guard; the unique claim/atomic workspace rules
    # remain unchanged).
    _active_write_domains: set[str] = set()
    if exclusive_write_domains:
        try:
            for _wrow in conn.execute(
                "SELECT id, workspace_kind, workspace_path FROM tasks "
                "WHERE status = 'running'"
            ):
                _wkey = _write_domain_key(
                    _wrow["id"], _wrow["workspace_kind"], _wrow["workspace_path"]
                )
                if _wkey:
                    _active_write_domains.add(_wkey)
        except sqlite3.Error:
            _active_write_domains = set()

    # Count tasks already running so max_spawn enforces concurrency rather
    # than a per-tick spawn budget. See the docstring above for the full
    # rationale; the short version is that a 60-second tick interval with a
    # per-tick budget of N would grow concurrency by N every tick on a busy
    # board, since "running" tasks aren't reclaimed by completion alone —
    # they sit in status='running' until the worker calls
    # kanban_complete/kanban_block (or the dispatcher TTL-reclaims them).
    running_count = 0
    if max_spawn is not None:
        running_count = int(
            conn.execute(
                "SELECT COUNT(*) FROM tasks WHERE status = 'running'"
            ).fetchone()[0]
        )

    first_filter = (
        "AND title LIKE 'Native order %' AND assignee IS NOT NULL AND assignee != '' "
        "AND NOT EXISTS (SELECT 1 FROM task_runs WHERE task_id = tasks.id) "
        if first_start_only else ""
    )
    ready_rows = conn.execute(
        "SELECT id, assignee, model_override, title, workspace_kind, workspace_path FROM tasks "
        "WHERE status = 'ready' AND claim_lock IS NULL "
        + first_filter + "ORDER BY priority DESC, created_at ASC"
    ).fetchall()
    # Meta-work share cap (AROVA-META-CAP-V1): when the cap is active, count
    # how many of the currently running workers are on meta work so the
    # per-candidate check below can bound the share across the whole fleet.
    _meta_share_cap = meta_ratio_cap()
    _meta_cap_active = _meta_share_cap < 1.0 and max_spawn is not None
    _running_total_count = 0
    _running_meta_count = 0
    if _meta_cap_active:
        _running_titles = conn.execute(
            "SELECT title FROM tasks WHERE status = 'running'"
        ).fetchall()
        _running_total_count = len(_running_titles)
        _running_meta_count = sum(
            1 for _rrow in _running_titles
            if is_meta_work_title(_rrow["title"])
        )
    _spawned_total = 0
    _spawned_meta = 0
    # Honour kanban.max_in_progress: if the board already has enough running
    # tasks, skip spawning this tick so slow workers (local LLMs,
    # resource-constrained hosts) can finish what they have before more tasks
    # pile up and time out.
    if max_in_progress is not None and ready_rows:
        in_progress = conn.execute(
            "SELECT COUNT(*) FROM tasks WHERE status = 'running'"
        ).fetchone()[0]
        if in_progress >= max_in_progress:
            return result
        # Only spawn enough to reach the cap, respecting max_spawn too.
        remaining = max_in_progress - in_progress
        if max_spawn is None or max_spawn > remaining:
            max_spawn = remaining
    spawned = 0
    # Per-profile concurrency cap (#21582): when set, track how many
    # workers each assignee already has in flight, and refuse to spawn
    # when this would push that assignee past the cap. Prevents
    # fan-out workloads from melting a single profile's local model /
    # API quota / browser pool while leaving other profiles idle.
    # Tasks blocked this way go to skipped_per_profile_capped (not
    # skipped_unassigned — the operator-actionable signal is different:
    # "this profile is busy, try again later" not "this needs routing").
    _per_profile_cap = max_in_progress_per_profile if (
        isinstance(max_in_progress_per_profile, int)
        and max_in_progress_per_profile > 0
    ) else None
    _per_profile_running: dict[str, int] = {}
    if _per_profile_cap is not None:
        for prow in conn.execute(
            "SELECT assignee, COUNT(*) AS n FROM tasks "
            "WHERE status = 'running' AND assignee IS NOT NULL "
            "GROUP BY assignee"
        ):
            _per_profile_running[prow["assignee"]] = int(prow["n"])
    # Normalize default_assignee once: accept a single string or a list/pool.
    # A pool distributes unassigned ready tasks across eligible profiles with
    # available per-profile capacity, enabling multi-model native worker slots.
    if isinstance(default_assignee, (list, tuple)):
        _default_assignee_pool = [str(x).strip() for x in default_assignee if str(x).strip()]
    else:
        _one = (default_assignee or "").strip() if isinstance(default_assignee, str) else ""
        _default_assignee_pool = [_one] if _one else []
    try:
        from hermes_cli.profiles import profile_exists as _pe
    except Exception:
        _pe = None  # type: ignore[assignment]
    _default_assignee_pool = [
        p for p in _default_assignee_pool
        if _pe is None or bool(_pe(p))
    ]
    _default_assignee = _default_assignee_pool[0] if len(_default_assignee_pool) == 1 else None
    _default_assignee_resolved = bool(_default_assignee_pool)

    def _has_slot(profile):
        limit = _pool_limits.get(profile)
        return limit is None or limit.get("available", 0) > 0

    def _pick_default_assignee() -> str | None:
        if not _default_assignee_pool:
            return None
        eligible = []
        for p in _default_assignee_pool:
            if p in _blocked_profiles or not _has_slot(p):
                continue
            if _per_profile_cap is not None:
                if _per_profile_running.get(p, 0) >= _per_profile_cap:
                    continue
            eligible.append(p)
        if not eligible:
            return None
        return min(
            eligible,
            key=lambda p: (
                (_pool_limits.get(p) or {}).get("tier_rank", 0),
                _per_profile_running.get(p, 0),
            ),
        )

    def _pick_pool_spillover(current_assignee: str) -> str | None:
        """Pick an idle pool member to take over a capped assignee's task.

        Only pool members are interchangeable: a task explicitly assigned
        to a profile *outside* ``kanban.default_assignees`` keeps its
        owner and waits (its model/skills are part of the contract).
        Returns ``None`` when no candidate has spare capacity.
        """
        if len(_default_assignee_pool) < 2:
            return None
        if current_assignee not in _default_assignee_pool:
            return None
        eligible = [
            p for p in _default_assignee_pool
            if p != current_assignee
            and p not in _blocked_profiles and _has_slot(p)
            and (
                _per_profile_cap is None
                or _per_profile_running.get(p, 0) < _per_profile_cap
            )
        ]
        if not eligible:
            return None
        return min(eligible, key=lambda p: _per_profile_running.get(p, 0))

    # Resource-ledger guard: a task's explicit assignee may name a pool the
    # operator has already marked RED (quota exhausted, entitlement withdrawn)
    # or put on cooldown. Spawning it is a guaranteed wasted attempt. Move the
    # original card (same id, same workspace) to a legal green default pool
    # member when one has capacity; otherwise leave it ready and report why.
    _blocked_profiles = _b05_blocked_profile_reasons(conn=conn)
    # Per-pool remaining concurrency for this tick (shared account records are
    # already grouped). Empty when the ledger is untrusted; managed profiles
    # then fail closed through _blocked_profiles above.
    _pool_limits = _b05_pool_dispatch_limits(conn)

    for row in ready_rows:
        if max_spawn is not None and running_count + spawned >= max_spawn:
            break
        # Meta-work share cap (AROVA-META-CAP-V1): admit a meta candidate
        # only while the in-flight meta count stays under
        # ``max(1, round(cap * in-flight total))`` — an idle fleet may keep
        # exactly one meta worker alive so the chain stays minimally
        # repairable, but it can never regrow to a fully self-consuming
        # fleet. ``cap == 0.0`` forbids meta outright. Product candidates
        # are never touched by this gate (fail-open classification).
        if _meta_cap_active and is_meta_work_title(row["title"]):
            if _meta_share_cap <= 0.0:
                result.skipped_meta_cap.append(row["id"])
                continue
            _inflight_total = _running_total_count + _spawned_total
            _inflight_meta = _running_meta_count + _spawned_meta
            if _inflight_meta >= max(
                1, round(_meta_share_cap * _inflight_total)
            ):
                result.skipped_meta_cap.append(row["id"])
                continue
        # Gate before any pool choice. Claim still repeats the checks inside
        # its transaction. A publication proof is consumed only by claim.
        if _dispatch_excluded(row["id"]):
            continue
        candidate = conn.execute(
            "SELECT * FROM tasks WHERE id=? AND status='ready' AND claim_lock IS NULL",
            (row["id"],)).fetchone()
        if candidate is None or candidate["assignee"] != row["assignee"]:
            continue
        if _is_native_direct_order_task(candidate):
            barrier, _ = _native_claim_preflight(conn, row["id"], candidate)
            barrier = barrier or _native_order_write_domain_block_reason(
                conn, row["id"], candidate["title"], candidate["body"])
            if barrier == 'MAIN_ARTIFACT_DIVERGED':
                # Leave the original claim transaction to record divergence.
                # Never route it to another profile or consume a pool slot.
                if not dry_run:
                    with write_txn(conn):
                        fresh = conn.execute("SELECT * FROM tasks WHERE id=? AND status='ready' AND claim_lock IS NULL",
                                             (row["id"],)).fetchone()
                        if fresh:
                            deferred = {}
                            _native_claim_preflight(conn, row["id"], fresh, deferred=deferred)
                            if deferred:
                                conn.execute("UPDATE tasks SET status='blocked' WHERE id=?", (row["id"],))
                                _append_event(conn, row["id"], 'publish_deferred', dict(deferred, reason=barrier))
                continue
            if barrier:
                if not dry_run and barrier != 'OWNER_EXCLUDED':
                    with write_txn(conn):
                        if conn.execute("SELECT 1 FROM tasks WHERE id=? AND status='ready' AND claim_lock IS NULL",
                                        (row["id"],)).fetchone():
                            _defer_once(conn, row["id"], 'claim_preflight_deferred', barrier)
                continue
        row_assignee = row["assignee"]
        if not row_assignee:
            # Honour kanban.default_assignee: when the dispatcher hits an
            # unassigned ready task and an operator-configured fallback
            # exists, persist the assignment and proceed. This removes the
            # dashboard footgun where a task created without an assignee
            # parks in 'ready' forever even though the operator's intent
            # ("default") was perfectly clear (#27145). Mutating the row
            # (not just the in-memory view) keeps diagnostics and the
            # board state consistent: the task is now legitimately owned
            # by the selected default assignee, not "unassigned but secretly
            # routed". A pool picks the least-loaded eligible profile.
            _picked = _pick_default_assignee()
            if _picked and _default_assignee_resolved:
                # Dry-run: show what WOULD happen (auto-assign + spawn) without
                # mutating the DB. Real run: mutate the row + emit the
                # 'assigned' event so the board state matches what just happened.
                if not dry_run:
                    try:
                        with write_txn(conn):
                            conn.execute(
                                "UPDATE tasks SET assignee = ? WHERE id = ? "
                                "AND (assignee IS NULL OR assignee = '')",
                                (_picked, row["id"]),
                            )
                            _append_event(
                                conn, row["id"], "assigned",
                                {
                                    "assignee": _picked,
                                    "source": "kanban.default_assignee",
                                },
                            )
                    except Exception:
                        _log.debug(
                            "kanban dispatch: failed to apply default_assignee=%r "
                            "to task %s",
                            _picked, row["id"], exc_info=True,
                        )
                        result.skipped_unassigned.append(row["id"])
                        continue
                row_assignee = _picked
                result.auto_assigned_default.append(row["id"])
            else:
                result.skipped_unassigned.append(row["id"])
                continue
        # Skip ready tasks whose assignee is not a real Hermes profile.
        # `_default_spawn` invokes ``hermes -p <assignee>`` which fails
        # with "Profile 'X' does not exist" when the assignee names a
        # control-plane lane (e.g. an interactive Claude Code terminal
        # like ``orion-cc`` / ``orion-research``) rather than a Hermes
        # profile. Those task lanes are pulled by terminals via
        # ``claim_task`` directly and should NEVER auto-spawn — the
        # subprocess would crash on startup, get reaped as a zombie,
        # the task would loop back to ``ready`` on next tick, and we'd
        # burn CPU forever (#kanban-dispatcher-crash-loop 2026-05-05).
        try:
            from hermes_cli.profiles import profile_exists  # local import: avoids cycle
        except Exception:
            profile_exists = None  # type: ignore[assignment]
        if profile_exists is not None and not profile_exists(row_assignee):
            # Bucket separately from skipped_unassigned: the operator
            # cannot fix this by assigning a profile (the assignee IS the
            # intended owner — a terminal lane). Health telemetry uses
            # this distinction to suppress spurious "stuck" warnings on
            # multi-lane setups where the ready queue is steadily full
            # of human-pulled work.
            result.skipped_nonspawnable.append(row["id"])
            continue
        # Resource-ledger guard (see _b05_blocked_profile_reasons). A RED or
        # cooling pool must not be spawned even when the card names it
        # explicitly. Move the SAME card to a legal green pool member; the
        # original id, workspace and contract are preserved.
        _blocked_reason = _blocked_profiles.get(row_assignee)
        if not _blocked_reason and not _has_slot(row_assignee):
            # Name the specific pool cap when that is the reason: the shared
            # account quota of THIS pool is exhausted, which is actionable
            # information, not a vague "quota pool at capacity". (Only
            # profiles with a ledger limit entry can fail _has_slot.)
            _limited = _pool_limits.get(row_assignee)
            if _limited is not None:
                _blocked_reason = (
                    f"pool {_limited['pool_id']} concurrency cap "
                    f"{_limited['cap']} reached"
                )
            else:
                _blocked_reason = "quota pool at capacity"
        if _blocked_reason:
            # Only interchangeable members of the operator's default pool may
            # be re-selected. An explicit assignment outside that pool keeps
            # its resource contract: stay ready on the original profile and
            # record why, never silently move to a different resource.
            if row["model_override"] or row_assignee not in _default_assignee_pool:
                result.skipped_pool_blocked.append(
                    (row["id"], row_assignee, _blocked_reason)
                )
                continue
            _green_target = None if first_start_only else _pick_default_assignee()
            if _green_target is None:
                result.skipped_pool_blocked.append(
                    (row["id"], row_assignee, _blocked_reason)
                )
                continue
            if not dry_run:
                try:
                    with write_txn(conn):
                        cur = conn.execute(
                            "UPDATE tasks SET assignee = ? WHERE id = ? "
                            "AND assignee = ?",
                            (_green_target, row["id"], row_assignee),
                        )
                        if cur.rowcount:
                            _append_event(
                                conn, row["id"], "reassigned",
                                {
                                    "from": row_assignee,
                                    "to": _green_target,
                                    "source": "kanban.resource_pool_guard",
                                    "reason": _blocked_reason,
                                },
                            )
                except Exception:
                    _log.debug(
                        "kanban dispatch: resource-pool reassign failed for %s",
                        row["id"], exc_info=True,
                    )
                    result.skipped_pool_blocked.append(
                        (row["id"], row_assignee, _blocked_reason)
                    )
                    continue
            result.spilled.append((row["id"], row_assignee, _green_target))
            row_assignee = _green_target
        # Per-pool concurrency cap: one shared account quota must never be
        # over-subscribed because a DIFFERENT pool has spare global slots.
        _pool_limit = _pool_limits.get(row_assignee)
        if _pool_limit is not None and _pool_limit.get("available", 0) <= 0:
            result.skipped_pool_blocked.append(
                (
                    row["id"],
                    row_assignee,
                    f"pool {_pool_limit['pool_id']} concurrency cap "
                    f"{_pool_limit['cap']} reached",
                )
            )
            continue
        # Per-profile concurrency cap (#21582): even if there's global
        # headroom, refuse to spawn for an assignee that's already at
        # its in-flight cap. Prevents one profile's local model / API
        # quota / browser pool from being overwhelmed by a fan-out
        # while the global max_in_progress / max_spawn caps still allow
        # work on OTHER profiles.
        if _per_profile_cap is not None:
            current = _per_profile_running.get(row_assignee, 0)
            if current >= _per_profile_cap:
                # Pool spillover: when the assignee names a member of the
                # operator's shared default pool, and that profile is at
                # its in-flight cap, the task is *interchangeable work*
                # — move it to the least-loaded idle pool member instead
                # of parking it in ready forever. Without this, a pool
                # with N profiles and a per-profile cap of 1 stalls as
                # soon as the first N ready tasks happen to be assigned
                # to the same N (or fewer) profiles: the dispatcher then
                # reports "ready queue non-empty for N consecutive ticks
                # but 0 workers spawned" while idle capacity sits unused
                # (observed 2026-12-04: 4 ready, 2 running, 3 idle
                # profiles, 0 spawns for 11 consecutive ticks).
                _spill_target = None if first_start_only or row["model_override"] else _pick_pool_spillover(row_assignee)
                if _spill_target is None:
                    result.skipped_per_profile_capped.append(
                        (row["id"], row_assignee, current)
                    )
                    continue
                if not dry_run:
                    try:
                        with write_txn(conn):
                            cur = conn.execute(
                                "UPDATE tasks SET assignee = ? WHERE id = ? "
                                "AND assignee = ?",
                                (_spill_target, row["id"], row_assignee),
                            )
                            if cur.rowcount:
                                _append_event(
                                    conn, row["id"], "reassigned",
                                    {
                                        "from": row_assignee,
                                        "to": _spill_target,
                                        "source": "kanban.pool_spillover",
                                        "reason": "per_profile_cap",
                                    },
                                )
                    except Exception:
                        _log.debug(
                            "kanban dispatch: pool spillover failed for task %s",
                            row["id"], exc_info=True,
                        )
                        result.skipped_per_profile_capped.append(
                            (row["id"], row_assignee, current)
                        )
                        continue
                result.spilled.append(
                    (row["id"], row_assignee, _spill_target)
                )
                row_assignee = _spill_target
                _pool_limit = _pool_limits.get(row_assignee)
        # Respawn guard: refuse to re-spawn when useful work is already
        # in-flight/recent, or when the last failure is a deterministic
        # blocker (quota / auth). The guard defers the spawn this tick so
        # the task gets a chance to clear (rate limits often reset in
        # seconds-to-minutes); the existing consecutive_failures counter
        # still trips the auto-block circuit breaker after failure_limit
        # consecutive failures, so a persistent auth error eventually
        # blocks via the normal path rather than on first occurrence.
        guard_reason = check_respawn_guard(conn, row["id"])
        if (guard_reason == "rate_limit_cooldown" and not row["model_override"]
                and row_assignee in _default_assignee_pool and row_assignee not in _blocked_profiles
                and _pool_limit and _pool_limit["available"] > 0
                and _independent_rate_handoff(conn, row["id"], row_assignee)):
            guard_reason = None
        if guard_reason is not None:
            result.respawn_guarded.append((row["id"], guard_reason))
            # Emit an event so operators can see why the task was
            # skipped when reading `hermes kanban tail` — without
            # this the task appears stuck in ready with no diagnosis.
            if not dry_run:
                with write_txn(conn):
                    _append_event(
                        conn, row["id"], "respawn_guarded",
                        {"reason": guard_reason},
                    )
            continue
        _row_write_domain = _write_domain_key(
            row["id"], row["workspace_kind"], row["workspace_path"]
        )
        if exclusive_write_domains and _row_write_domain in _active_write_domains:
            result.skipped_write_domain_conflict.append(
                (row["id"], _row_write_domain)
            )
            continue
        if dry_run:
            result.spawned.append((row["id"], row_assignee, ""))
            _spawned_total += 1
            if is_meta_work_title(row["title"]):
                _spawned_meta += 1
            if _row_write_domain:
                _active_write_domains.add(_row_write_domain)
            # Increment per-profile counter even in dry_run so the cap
            # check sees the would-be spawn on subsequent iterations.
            # Without this, dry_run reports every task as spawnable and
            # under-reports the capped subset (#21582).
            if _per_profile_cap is not None and row_assignee:
                _per_profile_running[row_assignee] = (
                    _per_profile_running.get(row_assignee, 0) + 1
                )
            if _pool_limit is not None:
                _pool_limit["available"] = max(0, _pool_limit["available"] - 1)
            continue
        claimed = claim_task(conn, row["id"], ttl_seconds=ttl_seconds)
        if claimed is None:
            continue
        try:
            resolved_branch_name = None
            if claimed.workspace_kind == "worktree":
                workspace, resolved_branch_name = _resolve_worktree_workspace(claimed, board=board)
            else:
                workspace = resolve_workspace(claimed, board=board)
        except Exception as exc:
            auto = _record_spawn_failure(
                conn, claimed.id, f"workspace: {exc}",
                failure_limit=failure_limit,
            )
            if auto:
                result.auto_blocked.append(claimed.id)
            continue
        # Persist the resolved workspace path so the worker can cd there.
        set_workspace_path(conn, claimed.id, str(workspace))
        if claimed.workspace_kind == "worktree":
            set_branch_name(conn, claimed.id, resolved_branch_name or (claimed.branch_name or "").strip() or f"wt/{claimed.id}")
        _maybe_emit_scratch_tip(conn, claimed.id, claimed.workspace_kind)
        # The claim already owns this write domain even when the spawn call
        # below fails: no second worker may enter the same directory during
        # this tick while the claimed run still holds it.
        if _row_write_domain:
            _active_write_domains.add(_row_write_domain)
        _spawn = spawn_fn if spawn_fn is not None else _default_spawn
        try:
            # Back-compat: older spawn_fn signatures accept only
            # (task, workspace). Test stubs in the suite rely on that.
            # Introspect the callable and pass `board` only when supported.
            import inspect
            try:
                sig = inspect.signature(_spawn)
                if "board" in sig.parameters:
                    pid = _spawn(claimed, str(workspace), board=board)
                else:
                    pid = _spawn(claimed, str(workspace))
            except (TypeError, ValueError):
                pid = _spawn(claimed, str(workspace))
            if pid:
                _set_worker_pid(conn, claimed.id, int(pid))
            # NOTE: we intentionally do NOT reset consecutive_failures
            # here. A successful spawn proves the worker can start but
            # doesn't prove the run will succeed. Under unified
            # failure counting, resetting on spawn would let a task
            # that keeps timing out after spawn loop forever. The
            # counter is cleared only on successful completion (see
            # complete_task).
            result.spawned.append((claimed.id, claimed.assignee or "", str(workspace)))
            spawned += 1
            _spawned_total += 1
            if is_meta_work_title(claimed.title):
                _spawned_meta += 1
            # A successful spawn is a REAL pool observation: the pool just
            # proved usable. Stamp its ledger pools (throttled internally).
            try:
                stamp_pool_observation(
                    claimed.assignee or "", reason="dispatch-spawn"
                )
            except Exception:
                pass
            # Track the new in-flight count for this profile so later
            # iterations in this same tick respect the per-profile cap
            # (#21582). Subsequent ticks re-query from the DB.
            if _per_profile_cap is not None and claimed.assignee:
                _per_profile_running[claimed.assignee] = (
                    _per_profile_running.get(claimed.assignee, 0) + 1
                )
            if _pool_limit is not None:
                _pool_limit["available"] = max(0, _pool_limit["available"] - 1)
        except Exception as exc:
            auto = _record_spawn_failure(
                conn, claimed.id, str(exc),
                failure_limit=failure_limit,
            )
            if auto:
                result.auto_blocked.append(claimed.id)

    if first_start_only:
        return result

    # ---- review column dispatch ----
    # Review tasks are tasks that a worker moved to 'review' after
    # creating a PR.  The dispatcher spawns a review agent (loading
    # sdlc-review skill) that verifies the PR and either merges (→ done)
    # or rejects (→ back to running for the worker to fix).
    #
    # Same concurrency model as ready dispatch: review spawns count
    # against max_spawn alongside ready tasks, so the total number of
    # running workers stays bounded.
    review_rows = conn.execute(
        "SELECT id, assignee, workspace_kind, workspace_path FROM tasks "
        "WHERE status = 'review' AND claim_lock IS NULL "
        "ORDER BY priority DESC, created_at ASC"
    ).fetchall()
    for row in review_rows:
        if max_spawn is not None and running_count + spawned >= max_spawn:
            break
        if not row["assignee"]:
            result.skipped_unassigned.append(row["id"])
            continue
        try:
            from hermes_cli.profiles import profile_exists
        except Exception:
            profile_exists = None  # type: ignore[assignment]
        if profile_exists is not None and not profile_exists(row["assignee"]):
            result.skipped_nonspawnable.append(row["id"])
            continue
        # Resource-ledger guard (same fail-closed rule as the ready column):
        # a RED or cooling pool must not take review work either. Do NOT
        # reassign a review card — a reviewer may have to differ from the
        # contributor, so only the green-pool selection rule is safe for
        # ready work. Leave the card in 'review' and let the next tick retry
        # once the pool is green again, instead of burning a guaranteed
        # failed spawn on an unqualified resource.
        _review_blocked = _blocked_profiles.get(row["assignee"])
        if _review_blocked:
            result.skipped_pool_blocked.append(
                (row["id"], row["assignee"], _review_blocked)
            )
            continue
        _review_pool_limit = _pool_limits.get(row["assignee"])
        if (
            _review_pool_limit is not None
            and _review_pool_limit.get("available", 0) <= 0
        ):
            result.skipped_pool_blocked.append(
                (
                    row["id"],
                    row["assignee"],
                    f"pool {_review_pool_limit['pool_id']} concurrency cap "
                    f"{_review_pool_limit['cap']} reached",
                )
            )
            continue
        _row_write_domain = _write_domain_key(
            row["id"], row["workspace_kind"], row["workspace_path"]
        )
        if exclusive_write_domains and _row_write_domain in _active_write_domains:
            result.skipped_write_domain_conflict.append(
                (row["id"], _row_write_domain)
            )
            continue
        if dry_run:
            result.spawned.append((row["id"], row["assignee"], ""))
            if _row_write_domain:
                _active_write_domains.add(_row_write_domain)
            if _review_pool_limit is not None:
                _review_pool_limit["available"] = max(
                    0, _review_pool_limit["available"] - 1
                )
            continue
        claimed = claim_review_task(conn, row["id"], ttl_seconds=ttl_seconds)
        if claimed is None:
            continue
        try:
            resolved_branch_name = None
            if claimed.workspace_kind == "worktree":
                workspace, resolved_branch_name = _resolve_worktree_workspace(claimed, board=board)
            else:
                workspace = resolve_workspace(claimed, board=board)
        except Exception as exc:
            auto = _record_spawn_failure(
                conn, claimed.id, f"workspace: {exc}",
                failure_limit=failure_limit,
            )
            if auto:
                result.auto_blocked.append(claimed.id)
            continue
        # Persist the resolved workspace path so the worker can cd there.
        set_workspace_path(conn, claimed.id, str(workspace))
        if claimed.workspace_kind == "worktree":
            set_branch_name(conn, claimed.id, resolved_branch_name or (claimed.branch_name or "").strip() or f"wt/{claimed.id}")
        _maybe_emit_scratch_tip(conn, claimed.id, claimed.workspace_kind)
        if _row_write_domain:
            _active_write_domains.add(_row_write_domain)
        # Force-load the sdlc-review skill for review agents — it carries
        # the review logic (AC verification, merge, etc.). The mandatory
        # kanban lifecycle is already injected into every worker's system
        # prompt via KANBAN_GUIDANCE, so this is the only extra skill the
        # review agent needs.
        claimed.skills = ["sdlc-review"]
        _spawn = spawn_fn if spawn_fn is not None else _default_spawn
        try:
            import inspect
            try:
                sig = inspect.signature(_spawn)
                if "board" in sig.parameters:
                    pid = _spawn(claimed, str(workspace), board=board)
                else:
                    pid = _spawn(claimed, str(workspace))
            except (TypeError, ValueError):
                pid = _spawn(claimed, str(workspace))
            if pid:
                _set_worker_pid(conn, claimed.id, int(pid))
            result.spawned.append((claimed.id, claimed.assignee or "", str(workspace)))
            spawned += 1
            # Same real-observation stamping as the main dispatch loop.
            try:
                stamp_pool_observation(
                    claimed.assignee or "", reason="review-spawn"
                )
            except Exception:
                pass
            if _review_pool_limit is not None:
                _review_pool_limit["available"] = max(
                    0, _review_pool_limit["available"] - 1
                )
        except Exception as exc:
            auto = _record_spawn_failure(
                conn, claimed.id, str(exc),
                failure_limit=failure_limit,
            )
            if auto:
                result.auto_blocked.append(claimed.id)
    return result


def _positive_int(value: Any, default: int, *, minimum: int = 1) -> int:
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return default
    return parsed if parsed >= minimum else default


def worker_log_rotation_config(kanban_cfg: Optional[dict] = None) -> tuple[int, int]:
    """Return ``(rotate_bytes, backup_count)`` for worker log rotation.

    Defaults preserve the historical behavior: rotate at 2 MiB and keep one
    backup generation (``.log.1``). Operators with long-running workers can
    raise either value from ``config.yaml`` without changing dispatcher code.
    """
    if kanban_cfg is None:
        try:
            from hermes_cli.config import load_config

            kanban_cfg = (load_config().get("kanban") or {})
        except Exception:
            kanban_cfg = {}
    max_bytes = _positive_int(
        (kanban_cfg or {}).get("worker_log_rotate_bytes"),
        DEFAULT_LOG_ROTATE_BYTES,
        minimum=1,
    )
    backup_count = _positive_int(
        (kanban_cfg or {}).get("worker_log_backup_count"),
        DEFAULT_LOG_BACKUP_COUNT,
        minimum=0,
    )
    return max_bytes, backup_count


def _rotated_log_path(log_path: Path, generation: int) -> Path:
    return log_path.with_suffix(log_path.suffix + f".{generation}")


def _rotate_worker_log(
    log_path: Path,
    max_bytes: int,
    backup_count: int = DEFAULT_LOG_BACKUP_COUNT,
) -> None:
    """Rotate ``<log>`` when it exceeds ``max_bytes``.

    ``backup_count=1`` preserves the legacy single-generation behavior:
    ``<log>`` moves to ``<log>.1`` and any previous ``.1`` is replaced.
    Higher values shift older generations up to ``backup_count``.
    """
    try:
        if not log_path.exists():
            return
        if log_path.stat().st_size <= max_bytes:
            return
        backup_count = _positive_int(
            backup_count,
            DEFAULT_LOG_BACKUP_COUNT,
            minimum=0,
        )
        if backup_count == 0:
            log_path.unlink()
            return
        oldest = _rotated_log_path(log_path, backup_count)
        try:
            if oldest.exists():
                oldest.unlink()
        except OSError:
            pass
        for generation in range(backup_count - 1, 0, -1):
            src = _rotated_log_path(log_path, generation)
            if not src.exists():
                continue
            try:
                src.rename(_rotated_log_path(log_path, generation + 1))
            except OSError:
                pass
        log_path.rename(_rotated_log_path(log_path, 1))
    except OSError:
        pass


def _module_hermes_argv() -> list[str]:
    """Return the interpreter-bound Hermes CLI invocation."""
    # ``hermes_cli.main`` is the console-script target declared in
    # pyproject.toml, NOT a top-level ``hermes`` package — there is no
    # ``hermes`` package to import.
    return [sys.executable, "-m", "hermes_cli.main"]


def _absolute_hermes_path(path: str) -> str:
    """Return an absolute filesystem path for a resolved Hermes shim."""
    expanded = os.path.expanduser(path)
    return expanded if os.path.isabs(expanded) else os.path.abspath(expanded)


def _looks_like_path(value: str) -> bool:
    """Return true when a command override is an explicit path, not a name."""
    expanded = os.path.expanduser(value)
    return (
        expanded.startswith("~")
        or os.path.isabs(expanded)
        or bool(os.path.dirname(expanded))
        or "\\" in expanded
        or bool(re.match(r"^[A-Za-z]:", expanded))
    )


def _is_windows_batch_shim(path: str) -> bool:
    """Return true for Windows shell/batch shims that should not be argv[0]."""
    return path.lower().endswith((".cmd", ".bat"))


def _path_search_names(command: str) -> list[str]:
    """Return executable names to try for an unqualified command."""
    if not _IS_WINDOWS or os.path.splitext(command)[1]:
        return [command]
    raw = os.environ.get("PATHEXT") or ".COM;.EXE;.BAT;.CMD"
    exts = [ext for ext in raw.split(";") if ext]
    return [command + ext for ext in exts]


def _safe_which_no_cwd(command: str) -> Optional[str]:
    """Resolve a bare command from PATH without implicit current-dir search.

    ``shutil.which`` follows platform search behavior. On Windows that can
    include the current directory before PATH for bare names, which is not a
    safe dispatcher primitive. This resolver only considers explicit PATH
    entries and skips empty / ``.`` entries.
    """
    path_env = os.environ.get("PATH", "")
    for raw_dir in path_env.split(os.pathsep):
        if not raw_dir or raw_dir == ".":
            continue
        directory = os.path.expanduser(raw_dir)
        for name in _path_search_names(command):
            candidate = os.path.join(directory, name)
            if not os.path.isfile(candidate):
                continue
            if _IS_WINDOWS or os.access(candidate, os.X_OK):
                return candidate
    return None


def _hermes_path_argv(path: str) -> list[str]:
    """Return argv for a resolved Hermes executable path.

    Windows batch shims (`.cmd` / `.bat`) are not safe as argv[0] for
    worker launches because the argument vector includes task-derived
    values. Prefer the interpreter-bound module form whenever the resolved
    executable is only a shell shim.
    """
    if _IS_WINDOWS and _is_windows_batch_shim(path):
        return _module_hermes_argv()
    return [_absolute_hermes_path(path)]


def _resolve_hermes_argv() -> list[str]:
    """Resolve the ``hermes`` invocation as argv parts for ``Popen``.

    Tries in order:

    1. ``$HERMES_BIN`` — explicit operator override. Path-like values are
       normalized to absolute paths; bare command names keep normal PATH
       semantics and never prefer a same-directory file before ``PATH``.
    2. ``shutil.which("hermes")`` — the console-script shim, normalized to
       an absolute path. On Windows, ``which`` can return a relative
       ``.\\hermes.CMD`` when the current directory is on ``PATH``; directly
       launching batch shims is also unsafe with task-derived argv. The
       dispatcher therefore falls back to the interpreter-bound module form
       for implicit ``.cmd`` / ``.bat`` shims.
    3. ``sys.executable -m hermes_cli.main`` — fallback for setups where
       Hermes is launched from a venv and the ``hermes`` shim is not on
       the dispatcher's ``$PATH`` (cron, systemd ``User=`` services,
       launchd jobs, detached processes, etc.). Goes through the running
       interpreter so the result is independent of ``$PATH``.

    Mirrors ``gateway.run._resolve_hermes_bin`` for the same reason. Kept
    local (not imported from gateway) because ``hermes_cli`` sits below
    ``gateway`` in the dependency order.
    """
    import shutil

    env_bin = os.environ.get("HERMES_BIN", "").strip()
    if env_bin:
        if _looks_like_path(env_bin):
            return _hermes_path_argv(env_bin)
        resolved_env_bin = _safe_which_no_cwd(env_bin)
        if resolved_env_bin:
            return _hermes_path_argv(resolved_env_bin)
        return _module_hermes_argv()

    hermes_bin = _safe_which_no_cwd("hermes") if _IS_WINDOWS else shutil.which("hermes")
    if hermes_bin:
        return _hermes_path_argv(hermes_bin)
    return _module_hermes_argv()


def _worker_terminal_timeout_env(
    max_runtime_seconds: Optional[int],
    current_timeout: Optional[str],
) -> Optional[str]:
    """Return a worker-scoped TERMINAL_TIMEOUT override, if needed.

    Kanban's ``max_runtime_seconds`` bounds the whole worker attempt. The
    terminal tool has its own default timeout via ``TERMINAL_TIMEOUT``; when
    the worker runtime is longer, raise only the child process default so a
    long command is not killed by the generic terminal default first.
    """
    if max_runtime_seconds is None:
        return None
    try:
        runtime = int(max_runtime_seconds)
    except (TypeError, ValueError):
        return None
    if runtime <= 0:
        return None

    desired = max(1, runtime - KANBAN_TERMINAL_TIMEOUT_GRACE_SECONDS)
    try:
        existing = int(str(current_timeout).strip()) if current_timeout else 0
    except (TypeError, ValueError):
        existing = 0
    if existing >= desired:
        return None
    return str(desired)


def _resolve_worker_cli_toolsets(hermes_home: Optional[str]) -> Optional[list[str]]:
    """Return the assigned profile's effective CLI toolsets for a worker.

    Dispatcher-spawned workers are launched from a long-lived gateway process,
    then the child re-enters the CLI with ``-p <assignee>``. Resolve the
    assignee profile's CLI tool surface at dispatch time and pass it as an
    explicit ``--toolsets`` pin so worker startup cannot fall back to a stale
    root/active-profile config or a profile whose top-level ``toolsets`` entry
    is only the kanban orchestrator surface. ``model_tools`` still appends the
    task-scoped kanban lifecycle tools when ``HERMES_KANBAN_TASK`` is set,
    but dispatch must also carry the full effective worker surface (kanban,
    file, terminal) so task-scoped execution never loses the terminal tools.
    """
    if not hermes_home:
        return None
    try:
        from hermes_constants import reset_hermes_home_override, set_hermes_home_override
        from hermes_cli.config import load_config
        from hermes_cli.tools_config import _get_platform_tools

        token = set_hermes_home_override(hermes_home)
        try:
            cfg = load_config()
            toolsets = list(sorted(_get_platform_tools(cfg, "cli")))
            # Effective worker surface: always include kanban/file/terminal.
            # A profile may declare only "file" (e.g. Run2241 xfyun spark x2.6-4b)
            # which drops terminal+kanban from the CLI subset and leaves the
            # worker unable to call kanban_complete/kanban_block.
            for required in ("kanban", "file", "terminal"):
                if required not in toolsets:
                    toolsets.append(required)
            if "kanban" not in toolsets:
                raise RuntimeError("DISPATCHER_KANBAN_TOOLSET_MISSING")
        finally:
            reset_hermes_home_override(token)
        return toolsets
    except Exception as exc:
        _log.warning(
            "kanban worker: could not resolve CLI toolsets for HERMES_HOME=%r (%s)",
            hermes_home,
            exc,
        )
        raise


# macOS Keychain-backed credentials a native worker profile may declare via a
# custom provider's ``key_env``. The service/account pair is the existing AROVA
# CredentialProvider identity (server/credential/types.ts
# ``DEFAULT_CREDENTIAL_OPTIONS.serviceName`` = "com.hermes.design-workbench").
# Only FREE_ONLY construction channels admitted by the Owner resource ledger
# are listed here (Qiniu Conatus Free, iFlytek Spark X2.6-4B). Any other
# provider still needs an explicit entry; there is no automatic spread.
_KEYCHAIN_CREDENTIALS: dict[str, tuple[str, str]] = {
    "QINIU_API_KEY": ("com.hermes.design-workbench", "QINIU_API_KEY"),
    "XFYUN_API_KEY": ("com.hermes.design-workbench", "XFYUN_API_KEY"),
}


def _declared_key_env_names(cfg: dict) -> set[str]:
    """Return the provider ``key_env`` names a profile config declares."""
    names: set[str] = set()
    providers = cfg.get("custom_providers")
    if isinstance(providers, list):
        for item in providers:
            if isinstance(item, dict):
                value = item.get("key_env")
                if isinstance(value, str) and value.strip():
                    names.add(value.strip())
    return names


def _read_keychain_secret(service: str, account: str) -> str:
    """Read a generic-password item without exposing it to argv or logs.

    ``security find-generic-password -w`` prints the secret on stdout; the
    secret itself never appears in the command line. Callers keep the returned
    value in process memory only.
    """
    if sys.platform != "darwin":
        raise RuntimeError(f"B05_CREDENTIAL_UNAVAILABLE:{account}: platform {sys.platform}")
    try:
        proc = subprocess.run(
            ["security", "find-generic-password", "-s", service, "-a", account, "-w"],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise RuntimeError(f"B05_CREDENTIAL_UNAVAILABLE:{account}") from exc
    if proc.returncode == 44:  # errSecItemNotFound
        raise RuntimeError(f"B05_CREDENTIAL_NOT_FOUND:{account}")
    if proc.returncode != 0:
        raise RuntimeError(
            f"B05_CREDENTIAL_ACCESS_DENIED:{account}: security exit {proc.returncode}"
        )
    secret = (proc.stdout or "").strip()
    if not secret:
        raise RuntimeError(f"B05_CREDENTIAL_NOT_FOUND:{account}")
    return secret


def _validate_managed_profile_route(
    profile: str, hermes_home: Optional[str], route: dict,
) -> tuple[Optional[str], Optional[str], Optional[str]]:
    """Map the ledger route onto the profile's Provider/Endpoint/Credential.

    The ledger is authoritative for which pool/model is eligible; the profile
    config must be a compatible socket for the same protocol/provider. A
    mismatch fails closed before spawn instead of falling back to a stale
    hardcoded default or an unrelated paid path.
    """
    if not hermes_home:
        return None, "PROFILE_HOME_UNAVAILABLE", None
    try:
        from hermes_constants import reset_hermes_home_override, set_hermes_home_override
        from hermes_cli.config import load_config

        token = set_hermes_home_override(hermes_home)
        try:
            cfg = load_config()
        finally:
            reset_hermes_home_override(token)
    except Exception as exc:  # noqa: BLE001
        return None, f"PROFILE_CONFIG_UNREADABLE:{exc}", None
    if not isinstance(cfg, dict):
        return None, "PROFILE_CONFIG_UNREADABLE", None
    # Prefer the target profile's own provider/endpoint socket over the global
    # management default; fallback to global config when no profile config is
    # readable. The ledger remains authoritative for eligibility and endpoint.
    cfg_provider = ""
    cfg_url = ""
    preferred_model = None
    try:
        import yaml as _yaml
        from hermes_cli import profiles as _profiles

        _profile_dir = _profiles.get_profile_dir(profile)
        _profile_yaml = Path(_profile_dir) / "config.yaml" if _profile_dir else None
        profile_cfg = (
            _yaml.safe_load(_profile_yaml.read_text(encoding="utf-8"))
            if _profile_yaml and _profile_yaml.is_file()
            else None
        )
        if isinstance(profile_cfg, dict) and isinstance(profile_cfg.get("model"), dict):
            pm = profile_cfg["model"]
            cfg_provider = str(pm.get("provider") or "").strip()
            cfg_url = str(pm.get("base_url") or "").strip().rstrip("/")
            preferred_model = (
                str(pm.get("default") or pm.get("model") or "").strip() or None
            )
    except Exception:
        profile_cfg = None
    if not cfg_provider:
        model_cfg = cfg.get("model") if isinstance(cfg.get("model"), dict) else {}
        cfg_provider = str(model_cfg.get("provider") or "").strip()
        cfg_url = str(model_cfg.get("base_url") or "").strip().rstrip("/")
        preferred_model = preferred_model or (
            str(model_cfg.get("default") or model_cfg.get("model") or "").strip() or None
        )
    route_provider = str(route.get("provider") or "").strip()
    route_url = str(route.get("baseUrl") or "").strip().rstrip("/")
    if not route_provider:
        return None, "ROUTE_PROVIDER_MISSING", preferred_model
    # Protocol-equivalent ACP adapter naming: the unified ledger calls the
    # WorkBuddy/CodeBuddy local ACP socket `codebuddy-acp`, while an existing
    # profile config may still name the same `acp://copilot` socket
    # `copilot-acp`. Only accept this alias when the ledger specifically says
    # `codebuddy-acp` and its endpoint is `acp://copilot`; every other provider
    # stays on strict equality.
    _acp_alias_only = (
        route_provider.lower() == "codebuddy-acp"
        and cfg_provider.lower() == "copilot-acp"
        and route_url == "acp://copilot"
        and cfg_url == "acp://copilot"
    )
    chosen_provider: Optional[str] = None
    if cfg_provider and (
        cfg_provider.lower() == route_provider.lower() or _acp_alias_only
    ):
        chosen_provider = cfg_provider
    matched_custom: Optional[dict] = None
    providers = cfg.get("custom_providers")
    if isinstance(providers, list):
        for entry in providers:
            if not isinstance(entry, dict):
                continue
            name = str(entry.get("name") or "").strip()
            entry_url = str(entry.get("base_url") or "").strip().rstrip("/")
            if not name:
                continue
            same_name = route_provider.lower() in {
                name.lower(), f"custom:{name.lower()}",
            }
            if same_name:
                matched_custom = entry
                if chosen_provider is None:
                    if cfg_provider.lower() in {
                        name.lower(), f"custom:{name.lower()}",
                    } or cfg_provider.lower() == f"custom:{name.lower()}":
                        chosen_provider = cfg_provider
                    else:
                        chosen_provider = f"custom:{name}"
                break
    if chosen_provider is None:
        return None, (
            f"PROVIDER_MISMATCH:profile={cfg_provider or 'unset'},"
            f"ledger={route_provider}"
        ), preferred_model
    if route_url and cfg_url and cfg_url != route_url:
        return None, f"ENDPOINT_MISMATCH:profile={cfg_url},ledger={route_url}", preferred_model
    credential_source = str(route.get("credentialSource") or "").strip().upper()
    credential_env = str(route.get("credentialEnv") or "").strip()
    if credential_source == "MACOS_KEYCHAIN":
        if not credential_env:
            return None, "CREDENTIAL_REF_MISSING", preferred_model
        if matched_custom is not None:
            key_env = str(matched_custom.get("key_env") or "").strip()
            if key_env and key_env != credential_env:
                return None, (
                    f"CREDENTIAL_REF_MISMATCH:profile={key_env},"
                    f"ledger={credential_env}"
                ), preferred_model
    return chosen_provider, None, preferred_model


def _inject_route_credential(env: dict, route: dict) -> None:
    """Resolve the selected route's credential reference fail-closed.

    Uses the pool's own ``credential_source`` / ``keychain_service`` /
    ``credential_id`` fields, so a new same-protocol channel needs ledger +
    profile configuration only, never a hardcoded credential-name registry.
    """
    source = str(route.get("credentialSource") or "").strip().upper()
    if source != "MACOS_KEYCHAIN":
        return
    name = str(route.get("credentialEnv") or route.get("credentialId") or "").strip()
    account = str(route.get("credentialId") or name).strip()
    if not name or not account:
        raise RuntimeError("B05_CREDENTIAL_REF_UNRESOLVED")
    service = str(
        route.get("keychainService") or "com.hermes.design-workbench"
    ).strip()
    env.pop(name, None)
    env[name] = _read_keychain_secret(service, account)


def _inject_worker_keychain_credentials(env: dict, hermes_home: Optional[str]) -> None:
    """Inject Keychain-only credentials into a spawned worker's environment.

    Environment fallback is permanently disabled for these credentials: any
    inherited value is removed first, so a stale shell or ``.env`` copy can
    never be used. The value lives only in the child process environment dict
    and is never written to disk, ``argv``, logs or receipts. A profile that
    declares one of these ``key_env`` names fails closed (raises) when its
    Keychain item is missing, denied or unreadable instead of spawning
    unauthenticated.
    """
    if not hermes_home:
        return
    try:
        from hermes_constants import reset_hermes_home_override, set_hermes_home_override
        from hermes_cli.config import load_config

        token = set_hermes_home_override(hermes_home)
        try:
            cfg = load_config()
        finally:
            reset_hermes_home_override(token)
    except Exception as exc:  # noqa: BLE001 - unreadable profile config means no injection
        _log.debug("kanban worker: keychain credential check skipped (%s)", exc)
        return
    for name in sorted(_declared_key_env_names(cfg if isinstance(cfg, dict) else {})):
        spec = _KEYCHAIN_CREDENTIALS.get(name)
        if spec is None:
            continue
        # Environment fallback = false: never inherit a value.
        env.pop(name, None)
        env[name] = _read_keychain_secret(*spec)
        _log.info("kanban worker: resolved %s from macOS Keychain", name)


_RECEIPT_COMPLETION_SCRIPT = (
    "import sys; sys.path.insert(0, sys.argv[1]); "
    "from hermes_cli.kanban_db import _native_receipt_only_complete as run; "
    "run(sys.argv[2])"
)


def _spawn_receipt_completion(
    task: Task, workspace: str, *, board: Optional[str] = None,
) -> Optional[int]:
    """Spawn a deterministic completion runner for a receipt-only claim.

    A receipt-only claim exists only to call ``kanban_complete`` once so the
    completion gate can re-run the declared tests on the published main
    commit. A detached subprocess does that without a model round trip or a
    provider route, and survives a gateway restart mid-gate.
    """
    import subprocess

    env = dict(os.environ)
    env["HERMES_KANBAN_TASK"] = task.id
    if task.current_run_id is not None:
        env["HERMES_KANBAN_RUN_ID"] = str(task.current_run_id)
    env["HERMES_KANBAN_DB"] = str(kanban_db_path(board=board))
    env["HERMES_KANBAN_WORKSPACES_ROOT"] = str(workspaces_root(board=board))
    env["HERMES_KANBAN_BOARD"] = _normalize_board_slug(board) or get_current_board()
    if task.tenant:
        env["HERMES_TENANT"] = task.tenant
    repo_root = str(Path(__file__).resolve().parent.parent)
    cmd = [sys.executable, "-c", _RECEIPT_COMPLETION_SCRIPT, repo_root, task.id]
    log_dir = worker_logs_dir(board=board)
    log_dir.mkdir(parents=True, exist_ok=True)
    log_path = log_dir / f"{task.id}.log"
    rotate_bytes, backup_count = worker_log_rotation_config()
    _rotate_worker_log(log_path, rotate_bytes, backup_count)
    log_f = open(log_path, "ab")
    try:
        proc = subprocess.Popen(  # noqa: S603 -- fixed argv, no model/chat command
            cmd,
            cwd=workspace if os.path.isdir(workspace) else None,
            stdin=subprocess.DEVNULL,
            stdout=log_f,
            stderr=subprocess.STDOUT,
            env=env,
            start_new_session=True,
            creationflags=subprocess.CREATE_NO_WINDOW if _IS_WINDOWS else 0,
        )
    except OSError:
        log_f.close()
        raise
    return proc.pid


def _default_spawn(
    task: Task,
    workspace: str,
    *,
    board: Optional[str] = None,
) -> Optional[int]:
    """Fire-and-forget ``hermes -p <profile> chat -q ...`` subprocess.

    Returns the spawned child's PID so the dispatcher can detect crashes
    before the claim TTL expires. The child's completion is still observed
    via the ``complete`` / ``block`` transitions the worker writes itself;
    the PID check is a safety net for crashes, OOM kills, and Ctrl+C.

    ``board`` pins the child's kanban context to that board: the child's
    ``HERMES_KANBAN_DB`` / ``HERMES_KANBAN_BOARD`` / workspaces_root env
    vars all resolve to the same board the dispatcher claimed the task
    from. Workers cannot accidentally see other boards.
    """
    import subprocess
    if not task.assignee:
        raise ValueError(f"task {task.id} has no assignee")

    from hermes_cli.profiles import normalize_profile_name

    profile_arg = normalize_profile_name(task.assignee)

    receipt_only = getattr(task, '_receipt_only', False) is True
    if receipt_only:
        return _spawn_receipt_completion(task, workspace, board=board)
    prompt = f"work kanban task {task.id}"
    env = dict(os.environ)

    # Inject HERMES_HOME so the worker reads the profile-scoped config.yaml
    # (fallback_providers, toolsets, agent settings, etc.) instead of the root
    # config.  Without this, `env = dict(os.environ)` copies only the parent's
    # env, and when the child process starts `hermes -p <name>` the
    # _apply_profile_override() runs *before* hermes_constants is imported.
    # If HERMES_HOME is absent from the child's env, get_hermes_home() falls
    # back to Path.home() / ".hermes" (the DEFAULT profile root), ignoring the
    # profile-specific config entirely.  Fixes profile-scoped fallback_providers
    # being invisible to kanban workers.
    from hermes_cli.profiles import resolve_profile_env
    try:
        env["HERMES_HOME"] = resolve_profile_env(profile_arg)
    except FileNotFoundError:
        # Profile dir doesn't exist — defer resolution to the CLI's
        # _apply_profile_override() via HERMES_PROFILE (set below).
        # This only happens in test fixtures where the isolated
        # HERMES_HOME never had profiles created.
        pass
    if task.tenant:
        env["HERMES_TENANT"] = task.tenant
    env["HERMES_KANBAN_TASK"] = task.id
    env["HERMES_KANBAN_WORKSPACE"] = workspace
    # Task-level hard credit budget (existing resource ledger path, no new
    # scheduler or ledger). Persisted per task across retries; pre-spawn check
    # refuses to spawn when the budget is already exhausted.
    from hermes_cli.task_credit_budget import (
        budget_state_path,
        check_round_cap_available,
        parse_task_credit_cap,
        read_actual_credits,
        read_state,
    )
    _credit_cap, _credit_worst = parse_task_credit_cap(task.body)
    if _credit_cap is not None:
        # Shared root state: L1 and L2 profiles must not split one task's
        # cumulative cap into two independent budgets.
        _budget_path = budget_state_path(None, task.id)
        _state = read_state(_budget_path)
        _actual = read_actual_credits(cwd=str(workspace), since_ts=time.time() - 86400)
        _max_calls = int(
            (_state or {}).get("max_calls") or (_credit_cap // _credit_worst)
        )
        _calls = int((_state or {}).get("calls") or 0)
        _reserved = float((_state or {}).get("reserved") or 0.0)
        if (
            _calls >= _max_calls
            or _reserved + _credit_worst > _credit_cap
            or _actual + _credit_worst > _credit_cap
        ):
            raise RuntimeError("TASK_CREDIT_CAP_EXHAUSTED")
        env["HERMES_TASK_CREDIT_CAP"] = str(_credit_cap)
        env["HERMES_TASK_CREDIT_WORST_CASE_PER_CALL"] = str(_credit_worst)
        env["HERMES_TASK_CREDIT_BUDGET_FILE"] = str(_budget_path)
        env["HERMES_TASK_START_TS"] = str(time.time())
    # A round-wide cumulative cap covers L2 paid CodeBuddy credits only.
    # Scope the pre-spawn gate to the exact paid SKU/profile boundary
    # (tencent-hy41-flash-paid): free L1 lanes (OpenCode/xfyun/qiniu/hy4.1-flash
    # free) cannot consume those paid credits and must not be serialized by an
    # exhausted paid round cap. Paid-cap enforcement remains unchanged in-worker.
    if profile_arg == "tencent-hy41-flash-paid" and not check_round_cap_available():
        raise RuntimeError("ROUND_CREDIT_CAP_EXHAUSTED")
    # Prevent the task workspace from shadowing installed Hermes Python modules
    # (agent.*, hermes_cli.*) when the worker interpreter is launched with -m
    # or a different shim. The worker must always load the deployed runtime.
    env["PYTHONSAFEPATH"] = "1"
    # Mark the subprocess as a worker for the gateway guard
    # (hermes_cli.worker_guard): a worker may not start or replace the
    # production gateway. The marker is inherited by every tool call the
    # worker makes, which is exactly the blast radius we need to close.
    env["HERMES_WORKER_SANDBOX"] = "1"
    # Pin TERMINAL_CWD to the task's workspace so the worker's file tools and
    # context-file loader anchor on the workspace, not whatever cwd the
    # dispatching gateway happened to export. The worker subprocess is already
    # launched with cwd=workspace, but TERMINAL_CWD takes precedence over the
    # process cwd in both file_tools._resolve_base_dir (#41312 — relative
    # write_file paths were landing in the gateway user's home) and
    # build_context_files_prompt (#34619 — workers loaded the dispatching
    # gateway's AGENTS.md instead of the task's). Setting it to the workspace
    # fixes both: the workspace is where the task's work actually happens.
    # Only pin a real, absolute directory — file_tools rejects relative /
    # sentinel TERMINAL_CWD values, so a non-dir workspace must NOT be set
    # here (leave the inherited value rather than write a meaningless one).
    if workspace and os.path.isabs(workspace) and os.path.isdir(workspace):
        env["TERMINAL_CWD"] = workspace
    if task.branch_name:
        env["HERMES_KANBAN_BRANCH"] = task.branch_name
    if task.current_run_id is not None:
        env["HERMES_KANBAN_RUN_ID"] = str(task.current_run_id)
    if task.claim_lock:
        env["HERMES_KANBAN_CLAIM_LOCK"] = task.claim_lock
    # Goal-loop mode: the worker reads these and wraps its run in the
    # Ralph-style /goal judge loop (see cli.py quiet-mode path). Only set
    # when enabled so non-goal tasks keep a clean env.
    if task.goal_mode:
        env["HERMES_KANBAN_GOAL_MODE"] = "1"
        if task.goal_max_turns is not None:
            env["HERMES_KANBAN_GOAL_MAX_TURNS"] = str(int(task.goal_max_turns))
    terminal_timeout = _worker_terminal_timeout_env(
        task.max_runtime_seconds,
        env.get("TERMINAL_TIMEOUT"),
    )
    if terminal_timeout is not None:
        env["TERMINAL_TIMEOUT"] = terminal_timeout
    foreground_timeout = _worker_terminal_timeout_env(
        task.max_runtime_seconds,
        env.get("TERMINAL_MAX_FOREGROUND_TIMEOUT"),
    )
    if foreground_timeout is not None:
        env["TERMINAL_MAX_FOREGROUND_TIMEOUT"] = foreground_timeout
    # Pin the shared board + workspaces root the dispatcher resolved, so
    # that even when the worker activates a profile (`hermes -p <name>`
    # rewrites HERMES_HOME), its kanban paths still match the
    # dispatcher's. Belt-and-braces with the `get_default_hermes_root()`
    # resolution in `kanban_home()` — symmetric resolution is the norm,
    # but unusual symlink / Docker layouts are caught here too.
    env["HERMES_KANBAN_DB"] = str(kanban_db_path(board=board))
    env["HERMES_KANBAN_WORKSPACES_ROOT"] = str(workspaces_root(board=board))
    # Board slug — the final defense-in-depth pin. If the worker ever
    # resolves kanban paths without the DB / workspaces env vars, the
    # board slug still forces it to the right directory.
    resolved_board = _normalize_board_slug(board) or get_current_board()
    env["HERMES_KANBAN_BOARD"] = resolved_board
    # HERMES_PROFILE is the author the kanban_comment tool defaults to.
    # `hermes -p <assignee>` activates the profile, but the env var is
    # what the tool reads — set it explicitly here so comments are
    # attributed correctly regardless of how the child loads config.
    env["HERMES_PROFILE"] = profile_arg
    # Dynamic resource route: the ONE ledger selects the eligible Provider /
    # Endpoint / Credential reference / Model for this managed profile. The
    # profile config stays a protocol socket, not a hardcoded model list.
    _resource_route: Optional[dict] = None
    if not task.model_override:
        try:
            from hermes_cli.resource_eligibility import (
                is_managed_profile,
                resolve_profile_route,
            )

            if is_managed_profile(profile_arg):
                _resource_route = resolve_profile_route(profile_arg)
                if not _resource_route.get("eligible"):
                    raise RuntimeError(
                        "B05_RESOURCE_NOT_ELIGIBLE:"
                        + str(_resource_route.get("reason") or "UNKNOWN")
                    )
                _profile_provider, _binding_error, _preferred_model = (
                    _validate_managed_profile_route(
                        profile_arg, env.get("HERMES_HOME"), _resource_route,
                    )
                )
                if _binding_error is not None:
                    raise RuntimeError(_binding_error)
                _models = list(_resource_route.get("models") or [])
                if (
                    _preferred_model
                    and _preferred_model in _models
                    and _models[0] != _preferred_model
                ):
                    _models = [_preferred_model] + [
                        m for m in _models if m != _preferred_model
                    ]
                    _resource_route["models"] = _models
                    _resource_route["model"] = _models[0]
                    _resource_route["resourceId"] = (
                        f"native:{_resource_route.get('poolId')}:{_models[0]}"
                    )
                _resource_route["profileProvider"] = _profile_provider
                env["HERMES_KANBAN_RESOURCE_ROUTE"] = json.dumps(
                    _resource_route, ensure_ascii=False, sort_keys=True,
                )
        except RuntimeError:
            raise
        except Exception as _route_exc:  # noqa: BLE001 - fail closed
            raise RuntimeError(
                f"B05_RESOURCE_ROUTE_UNRESOLVED:{type(_route_exc).__name__}"
            ) from _route_exc

    # Keychain-only construction credentials (Qiniu Conatus Free / Xfyun).
    # The value is resolved from the existing macOS Keychain item in THIS
    # process and handed to the child environment only; it is never persisted,
    # logged or placed in argv. Missing/denied credentials abort the spawn.
    _inject_worker_keychain_credentials(env, env.get("HERMES_HOME"))
    if _resource_route is not None:
        _inject_route_credential(env, _resource_route)

    cmd = [
        *_resolve_hermes_argv(),
        "-p", profile_arg,
        # Worker subprocesses switch to a profile-scoped HERMES_HOME above,
        # so they see that profile's shell-hook allowlist instead of the
        # dispatcher's root allowlist. Pass --accept-hooks explicitly so
        # profile-local worker sessions still register configured hooks.
        "--accept-hooks",
    ]
    # Per-task force-loaded skills. Each name goes in its own
    # `--skills X` pair rather than a single comma-joined arg: the CLI
    # accepts both forms (action='append' + comma-split), but
    # per-name pairs are easier to read in `ps` output and avoid any
    # quoting ambiguity if a skill name ever contains unusual chars.
    if task.skills and not receipt_only:
        for sk in task.skills:
            if sk:
                cmd.extend(["--skills", sk])
    _spawn_model = task.model_override or (
        _resource_route.get("model") if _resource_route else None
    )
    if _spawn_model:
        cmd.extend(["-m", _spawn_model])
    worker_toolsets = ["kanban"] if receipt_only else _resolve_worker_cli_toolsets(env.get("HERMES_HOME"))
    if worker_toolsets:
        cmd.extend(["--toolsets", ",".join(worker_toolsets)])
    cmd.extend([
        "chat",
        "-q", prompt,
    ])
    # Redirect output to a per-task log under <board-root>/logs/.
    # Anchored at the board root (not the shared kanban root), so
    # `hermes kanban log` on a specific board reads its own file and
    # logs don't collide across boards that happen to share task ids.
    log_dir = worker_logs_dir(board=board)
    log_dir.mkdir(parents=True, exist_ok=True)
    log_path = log_dir / f"{task.id}.log"
    rotate_bytes, backup_count = worker_log_rotation_config()
    _rotate_worker_log(log_path, rotate_bytes, backup_count)

    # Use 'a' so a re-run on unblock appends rather than overwrites.
    log_f = open(log_path, "ab")
    try:
        proc = subprocess.Popen(  # noqa: S603 -- argv is a fixed list built above
            cmd,
            cwd=workspace if os.path.isdir(workspace) else None,
            stdin=subprocess.DEVNULL,
            stdout=log_f,
            stderr=subprocess.STDOUT,
            env=env,
            start_new_session=True,
            creationflags=subprocess.CREATE_NO_WINDOW if _IS_WINDOWS else 0,
        )
    except FileNotFoundError:
        log_f.close()
        raise RuntimeError(
            "`hermes` executable not found on PATH. "
            "Install Hermes Agent or activate its venv before running the kanban dispatcher."
        )
    # NOTE: we intentionally do NOT close log_f here — we want Popen's
    # child process to keep writing after this function returns.  The
    # handle is kept alive by the child's inheritance.  The parent's
    # reference goes out of scope and is GC'd, but the OS-level FD stays
    # open in the child until the child exits.
    return proc.pid


# ---------------------------------------------------------------------------
# Long-lived dispatcher daemon
# ---------------------------------------------------------------------------

def run_daemon(
    *,
    interval: float = 60.0,
    max_spawn: Optional[int] = None,
    failure_limit: int = DEFAULT_SPAWN_FAILURE_LIMIT,
    stop_event=None,
    on_tick=None,
) -> None:
    """Run the dispatcher in a loop until interrupted.

    Calls :func:`dispatch_once` every ``interval`` seconds. Exits cleanly
    on SIGINT / SIGTERM so ``hermes kanban daemon`` is systemd-friendly.
    ``stop_event`` (a :class:`threading.Event`) and ``on_tick`` (a
    callable receiving the :class:`DispatchResult`) are test hooks.
    """
    import signal
    import threading

    if stop_event is None:
        stop_event = threading.Event()

    def _handle(_signum, _frame):
        stop_event.set()

    # Install handlers only when running on the main thread — tests call
    # this inline from worker threads and signal() would raise there.
    if threading.current_thread() is threading.main_thread():
        for sig_name in ("SIGINT", "SIGTERM"):
            sig = getattr(signal, sig_name, None)
            if sig is not None:
                try:
                    signal.signal(sig, _handle)
                except (ValueError, OSError):
                    pass

    while not stop_event.is_set():
        try:
            with contextlib.closing(connect()) as conn:
                res = dispatch_once(
                    conn,
                    max_spawn=max_spawn,
                    failure_limit=failure_limit,
                )
            if on_tick is not None:
                try:
                    on_tick(res)
                except Exception:
                    pass
        except Exception:
            # Don't let any single tick kill the daemon.
            import traceback
            traceback.print_exc()
        stop_event.wait(timeout=interval)


# ---------------------------------------------------------------------------
# Worker context builder (what a spawned worker sees)
# ---------------------------------------------------------------------------

def _prior_repair_hint(conn, task):
    """Only the most recent completed attempt under the unchanged contract."""
    try:
        from hermes_cli.kanban_delivery import repair_hint
        event = conn.execute(
            """SELECT e.payload FROM task_events e
               JOIN task_runs r ON r.task_id=e.task_id AND r.id=e.run_id
               WHERE e.task_id=? AND e.kind='completion_blocked_acceptance'
                 AND r.id=(SELECT MAX(id) FROM task_runs WHERE task_id=e.task_id AND ended_at IS NOT NULL)
                 AND r.outcome IN ('blocked','failed','crashed')
                 AND NOT EXISTS (SELECT 1 FROM task_events x WHERE x.task_id=e.task_id
                   AND x.id>e.id AND x.kind IN ('contract_amended','completed','acceptance_passed','completion_blocked_acceptance'))
               ORDER BY e.id DESC LIMIT 1""", (task.id,),
        ).fetchone()
        if event:
            payload = json.loads(event[0])
            if payload.get("body_sha256") == hashlib.sha256((task.body or "").encode()).hexdigest():
                return repair_hint(payload.get("repair_targets"), task.body or "")
    except (ImportError, AttributeError, TypeError, ValueError, sqlite3.Error):
        pass
    return ""


def build_worker_context(conn: sqlite3.Connection, task_id: str) -> str:
    """Return the full text a worker should read to understand its task.

    Order:
      1. Task title (mandatory).
      2. Task body (optional opening post, capped at 8 KB).
      3. Prior attempts on THIS task (most recent ``_CTX_MAX_PRIOR_ATTEMPTS``
         shown; older attempts collapsed into a one-line summary).
         Each attempt's ``summary`` / ``error`` / ``metadata`` capped at
         ``_CTX_MAX_FIELD_BYTES`` each.
      4. Structured handoff results of every done parent task. Prefers
         ``run.summary`` / ``run.metadata`` when the parent was executed
         via a run; falls back to ``task.result`` for older data. Same
         per-field cap.
      5. Cross-task role history for the assignee (most recent 5
         completed runs on other tasks).
      6. Comment thread (most recent ``_CTX_MAX_COMMENTS`` shown, older
         collapsed).

    All caps exist so worker prompts stay bounded even on pathological
    boards (retry-heavy tasks, comment storms). The per-field char cap
    prevents a single 1 MB summary from dominating context.
    """
    task = get_task(conn, task_id)
    if not task:
        raise ValueError(f"unknown task {task_id}")

    def _cap(s: Optional[str], limit: int = _CTX_MAX_FIELD_BYTES) -> str:
        """Truncate a string to `limit` chars with a visible ellipsis."""
        if not s:
            return ""
        s = s.strip()
        if len(s) <= limit:
            return s
        return s[:limit] + f"… [truncated, {len(s) - limit} chars omitted]"

    lines: list[str] = []
    lines.append(f"# Kanban task {task.id}: {task.title}")
    lines.append("")
    lines.append(f"Assignee: {task.assignee or '(unassigned)'}")
    lines.append(f"Status:   {task.status}")
    if task.tenant:
        lines.append(f"Tenant:   {task.tenant}")
    lines.append(f"Workspace: {task.workspace_kind} @ {task.workspace_path or '(unresolved)'}")
    if task.max_runtime_seconds is not None:
        terminal_timeout = _worker_terminal_timeout_env(
            task.max_runtime_seconds,
            os.environ.get("TERMINAL_TIMEOUT"),
        )
        effective_terminal_timeout = terminal_timeout or os.environ.get("TERMINAL_TIMEOUT")
        lines.append(f"Max runtime: {task.max_runtime_seconds}s")
        if effective_terminal_timeout:
            lines.append(f"Terminal timeout: {effective_terminal_timeout}s")
    if task.branch_name:
        lines.append(f"Branch:   {task.branch_name}")
    lines.append("")

    if task.body and task.body.strip():
        lines.append("## Body")
        lines.append(_cap(task.body, _CTX_MAX_BODY_BYTES))
        lines.append("")

    if task.current_run_id:
        handoff = _publication_handoff(conn, task.id, task.current_run_id)
        if handoff.get('main_delivery_verified') is True:
            # Do not include unrelated repair prompts, old work orders or
            # previous attempts in a receipt-only context.
            return (f"Task {task.id}, Run {task.current_run_id}. Receipt verification only. "
                    f"Original commit {handoff['head']}, MAIN {handoff.get('published_head', handoff['head'])}. "
                    "Use kanban_complete now. The native verifier runs the original PASS. "
                    "If refused, kanban_block with the exact reason. Never edit, publish or delegate.")
        if handoff:
            lines.extend(["Resume the existing unpublished commit at HEAD. Check current main and prior "
                          "publication evidence first. Preserve work, rerun the original PASS, and use "
                          "the authorized publication path. Do not repeat implementation.", ""])

    focus = _prior_repair_hint(conn, task)
    if focus:
        lines.extend([focus, ""])

    # Attachments — files uploaded to this task (PDFs, source docs,
    # images). Surface the absolute on-disk path so the worker, which has
    # full file-tool access, can read them directly (read_file, terminal
    # `pdftotext`, etc.). On the local terminal backend the path resolves
    # as-is; remote backends need the kanban attachments dir mounted.
    attachments = list_attachments(conn, task_id)
    if attachments:
        lines.append("## Attachments")
        lines.append(
            "Files attached to this task. Read them with the file/terminal "
            "tools at the absolute paths below:"
        )
        for att in attachments:
            size_kb = max(1, (att.size + 1023) // 1024) if att.size else 0
            size_str = f", {size_kb} KB" if size_kb else ""
            ctype = f", {att.content_type}" if att.content_type else ""
            lines.append(f"- `{att.filename}`{ctype}{size_str} → `{att.stored_path}`")
        lines.append("")

    # Prior attempts — show closed runs so a retrying worker sees the
    # history. Skip the currently-active run (that's this worker).
    # Cap at _CTX_MAX_PRIOR_ATTEMPTS most-recent closed runs; older
    # attempts get collapsed into a one-line marker so the worker knows
    # more exist without bloating the prompt.
    all_prior = [r for r in list_runs(conn, task_id) if r.ended_at is not None]
    # list_runs returns ascending by started_at; "most recent" = last N
    if len(all_prior) > _CTX_MAX_PRIOR_ATTEMPTS:
        omitted = len(all_prior) - _CTX_MAX_PRIOR_ATTEMPTS
        shown = all_prior[-_CTX_MAX_PRIOR_ATTEMPTS:]
        first_shown_idx = omitted + 1
    else:
        omitted = 0
        shown = all_prior
        first_shown_idx = 1
    if shown:
        lines.append("## Prior attempts on this task")
        if omitted:
            lines.append(
                f"_({omitted} earlier attempt{'s' if omitted != 1 else ''} "
                f"omitted; showing most recent {len(shown)})_"
            )
        for offset, run in enumerate(shown):
            idx = first_shown_idx + offset
            ts = time.strftime("%Y-%m-%d %H:%M", time.localtime(run.started_at))
            profile = run.profile or "(unknown)"
            outcome = run.outcome or run.status
            lines.append(f"### Attempt {idx} — {outcome} ({profile}, {ts})")
            if run.summary and run.summary.strip():
                lines.append(_cap(run.summary))
            if run.error and run.error.strip():
                lines.append(f"_error_: {_cap(run.error)}")
            if run.metadata:
                try:
                    meta_str = json.dumps(run.metadata, ensure_ascii=False, sort_keys=True)
                    lines.append(f"_metadata_: `{_cap(meta_str)}`")
                except Exception:
                    pass
            lines.append("")

    # Parents: prefer the most-recent 'completed' run's summary + metadata,
    # fall back to ``task.result`` when no run rows exist (legacy DBs,
    # or tasks completed before the runs table landed).
    parent_rows = conn.execute(
        "SELECT parent_id FROM task_links WHERE child_id = ? ORDER BY parent_id",
        (task_id,),
    ).fetchall()
    parent_ids = [r["parent_id"] for r in parent_rows]

    if parent_ids:
        wrote_header = False
        for pid in parent_ids:
            pt = get_task(conn, pid)
            if not pt or pt.status != "done":
                continue
            runs = [r for r in list_runs(conn, pid) if r.outcome == "completed"]
            runs.sort(key=lambda r: r.started_at, reverse=True)
            run = runs[0] if runs else None

            if not wrote_header:
                lines.append("## Parent task results")
                wrote_header = True
            lines.append(f"### {pid}")

            body_lines: list[str] = []
            if run is not None and run.summary and run.summary.strip():
                body_lines.append(_cap(run.summary))
            elif pt.result:
                body_lines.append(_cap(pt.result))
            else:
                body_lines.append("(no result recorded)")

            if run is not None and run.metadata:
                try:
                    meta_str = json.dumps(run.metadata, ensure_ascii=False, sort_keys=True)
                    body_lines.append(f"_metadata_: `{_cap(meta_str)}`")
                except Exception:
                    pass
            lines.extend(body_lines)
            lines.append("")

    # Cross-task role history: what else has THIS assignee completed
    # recently? Gives the worker implicit continuity — "I'm the reviewer
    # and my last three reviews focused on security" — without forcing
    # the user to wire anything into SOUL.md / MEMORY.md. Bounded to the
    # most recent 5 completed runs, excluding this task so the retry
    # section above isn't duplicated. Safe on assignee=None (skipped).
    if task.assignee:
        role_rows = conn.execute(
            "SELECT t.id, t.title, r.summary, r.ended_at "
            "FROM task_runs r JOIN tasks t ON r.task_id = t.id "
            "WHERE r.profile = ? AND r.task_id != ? "
            "  AND r.outcome = 'completed' "
            "ORDER BY r.ended_at DESC LIMIT 5",
            (task.assignee, task_id),
        ).fetchall()
        if role_rows:
            lines.append(f"## Recent work by @{task.assignee}")
            for row in role_rows:
                ts = time.strftime(
                    "%Y-%m-%d %H:%M", time.localtime(int(row["ended_at"]))
                )
                s = (row["summary"] or "").strip().splitlines()
                first = s[0][:200] if s else "(no summary)"
                lines.append(f"- {row['id']} — {row['title']} ({ts}): {first}")
            lines.append("")

    # Comments: cap at the most-recent _CTX_MAX_COMMENTS so
    # comment-storm tasks don't blow out the worker's prompt. Older
    # comments summarised in a one-line marker like prior attempts.
    all_comments = list_comments(conn, task_id)
    if len(all_comments) > _CTX_MAX_COMMENTS:
        omitted_c = len(all_comments) - _CTX_MAX_COMMENTS
        shown_c = all_comments[-_CTX_MAX_COMMENTS:]
    else:
        omitted_c = 0
        shown_c = all_comments
    if shown_c:
        lines.append("## Comment thread")
        if omitted_c:
            lines.append(
                f"_({omitted_c} earlier comment{'s' if omitted_c != 1 else ''} "
                f"omitted; showing most recent {len(shown_c)})_"
            )
        for c in shown_c:
            ts = time.strftime("%Y-%m-%d %H:%M", time.localtime(c.created_at))
            # Render author with explicit "comment from worker" framing so
            # operator-controlled HERMES_PROFILE values like "hermes-system"
            # or "operator" can't be misread by the next worker as a system
            # directive above the (attacker-influenceable) comment body.
            # Defense-in-depth — the LLM-controlled author-forgery surface
            # was already closed in #22435. See #22452.
            safe_author = (c.author or "").replace("`", "")
            lines.append(f"comment from worker `{safe_author}` at {ts}:")
            lines.append(_cap(c.body, _CTX_MAX_COMMENT_BYTES))
            lines.append("")

    return "\n".join(lines).rstrip() + "\n"


# ---------------------------------------------------------------------------
# Stats + SLA helpers
# ---------------------------------------------------------------------------

def board_stats(conn: sqlite3.Connection) -> dict:
    """Per-status + per-assignee counts, plus the oldest ``ready`` age in
    seconds (the clearest staleness signal for a router or HUD).
    """
    by_status: dict[str, int] = {}
    for row in conn.execute(
        "SELECT status, COUNT(*) AS n FROM tasks "
        "WHERE status != 'archived' GROUP BY status"
    ):
        by_status[row["status"]] = int(row["n"])

    by_assignee: dict[str, dict[str, int]] = {}
    for row in conn.execute(
        "SELECT assignee, status, COUNT(*) AS n FROM tasks "
        "WHERE status != 'archived' AND assignee IS NOT NULL "
        "GROUP BY assignee, status"
    ):
        by_assignee.setdefault(row["assignee"], {})[row["status"]] = int(row["n"])

    oldest_row = conn.execute(
        "SELECT MIN(created_at) AS ts FROM tasks WHERE status = 'ready'"
    ).fetchone()
    now = int(time.time())
    oldest_ready_age = (
        (now - int(oldest_row["ts"]))
        if oldest_row and oldest_row["ts"] is not None else None
    )

    # Additive only. Unknown and unclassified events stay separate.
    blocked = {}
    for event in conn.execute(
        "SELECT e.payload FROM tasks t LEFT JOIN task_events e ON e.id=("
        "SELECT max(x.id) FROM task_events x WHERE x.task_id=t.id AND x.kind IN "
        "('exception_classified','publish_deferred','blocked','unblocked','claimed')) "
        "WHERE t.status='blocked'"
    ):
        payload = _contract_event_payload(event)
        category = payload.get('class') if isinstance(payload, dict) else None
        key = category if isinstance(category, str) and category else "UNCLASSIFIED"
        blocked[key] = blocked.get(key, 0) + 1
    return {
        "blocked_by_class": blocked,
        "by_status": by_status,
        "by_assignee": by_assignee,
        "oldest_ready_age_seconds": oldest_ready_age,
        "now": now,
    }


def _to_epoch(val) -> Optional[int]:
    """Normalise a timestamp to unix epoch seconds.

    Accepts ints (pass-through), numeric strings, and ISO-8601 strings.
    Returns ``None`` for ``None`` / empty values.
    """
    if val is None:
        return None
    if isinstance(val, int):
        return val
    if isinstance(val, float):
        return int(val)
    s = str(val).strip()
    if not s:
        return None
    try:
        return int(s)
    except ValueError:
        pass
    # ISO-8601 fallback (e.g. '2026-05-10T15:00:00Z')
    try:
        from datetime import datetime
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        return int(dt.timestamp())
    except (ValueError, OSError):
        return None


def task_age(task: Task) -> dict:
    """Return age metrics for a single task. All values are seconds or None."""
    now = int(time.time())
    _c = _to_epoch(task.created_at)
    _s = _to_epoch(task.started_at)
    _co = _to_epoch(task.completed_at)
    age_since_created = now - _c if _c is not None else None
    age_since_started = now - _s if _s is not None else None
    time_to_complete = (
        _co - (_s or _c) if _co is not None else None
    )
    return {
        "created_age_seconds": age_since_created,
        "started_age_seconds": age_since_started,
        "time_to_complete_seconds": time_to_complete,
    }


# ---------------------------------------------------------------------------
# Notification subscriptions (used by the gateway kanban-notifier)
# ---------------------------------------------------------------------------

def add_notify_sub(
    conn: sqlite3.Connection,
    *,
    task_id: str,
    platform: str,
    chat_id: str,
    thread_id: Optional[str] = None,
    user_id: Optional[str] = None,
    notifier_profile: Optional[str] = None,
) -> None:
    """Register a gateway source that wants terminal-state notifications
    for ``task_id``. Idempotent on (task, platform, chat, thread)."""
    now = int(time.time())
    with write_txn(conn):
        conn.execute(
            """
            INSERT OR IGNORE INTO kanban_notify_subs
                (task_id, platform, chat_id, thread_id, user_id, notifier_profile, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (task_id, platform, chat_id, thread_id or "", user_id, notifier_profile, now),
        )
        if notifier_profile:
            # Self-heal legacy rows that predate notifier ownership by
            # backfilling only when the existing value is unset.
            conn.execute(
                """
                UPDATE kanban_notify_subs
                   SET notifier_profile = ?
                 WHERE task_id = ? AND platform = ? AND chat_id = ? AND thread_id = ?
                   AND (notifier_profile IS NULL OR notifier_profile = '')
                """,
                (notifier_profile, task_id, platform, chat_id, thread_id or ""),
            )


def list_notify_subs(
    conn: sqlite3.Connection, task_id: Optional[str] = None,
) -> list[dict]:
    if task_id is not None:
        rows = conn.execute(
            "SELECT * FROM kanban_notify_subs WHERE task_id = ?", (task_id,),
        ).fetchall()
    else:
        rows = conn.execute("SELECT * FROM kanban_notify_subs").fetchall()
    return [dict(r) for r in rows]


def remove_notify_sub(
    conn: sqlite3.Connection,
    *,
    task_id: str,
    platform: str,
    chat_id: str,
    thread_id: Optional[str] = None,
) -> bool:
    with write_txn(conn):
        cur = conn.execute(
            "DELETE FROM kanban_notify_subs WHERE task_id = ? "
            "AND platform = ? AND chat_id = ? AND thread_id = ?",
            (task_id, platform, chat_id, thread_id or ""),
        )
    return cur.rowcount > 0


def unseen_events_for_sub(
    conn: sqlite3.Connection,
    *,
    task_id: str,
    platform: str,
    chat_id: str,
    thread_id: Optional[str] = None,
    kinds: Optional[Iterable[str]] = None,
) -> tuple[int, list[Event]]:
    """Return ``(new_cursor, events)`` for a given subscription.

    Only events with ``id > last_event_id`` are returned. The subscription's
    cursor is NOT advanced here; call :func:`advance_notify_cursor` after
    the gateway has successfully delivered the notifications.
    """
    row = conn.execute(
        "SELECT last_event_id FROM kanban_notify_subs "
        "WHERE task_id = ? AND platform = ? AND chat_id = ? AND thread_id = ?",
        (task_id, platform, chat_id, thread_id or ""),
    ).fetchone()
    if row is None:
        return 0, []
    cursor = int(row["last_event_id"])
    kind_list = list(kinds) if kinds else None
    q = (
        "SELECT * FROM task_events WHERE task_id = ? AND id > ? "
        + ("AND kind IN (" + ",".join("?" * len(kind_list)) + ") " if kind_list else "")
        + "ORDER BY id ASC"
    )
    params: list[Any] = [task_id, cursor]
    if kind_list:
        params.extend(kind_list)
    rows = conn.execute(q, params).fetchall()
    out: list[Event] = []
    max_id = cursor
    for r in rows:
        try:
            payload = json.loads(r["payload"]) if r["payload"] else None
        except Exception:
            payload = None
        out.append(Event(
            id=r["id"], task_id=r["task_id"], kind=r["kind"],
            payload=payload, created_at=r["created_at"],
            run_id=(int(r["run_id"]) if "run_id" in r.keys() and r["run_id"] is not None else None),
        ))
        max_id = max(max_id, int(r["id"]))
    return max_id, out


def claim_unseen_events_for_sub(
    conn: sqlite3.Connection,
    *,
    task_id: str,
    platform: str,
    chat_id: str,
    thread_id: Optional[str] = None,
    kinds: Optional[Iterable[str]] = None,
) -> tuple[int, int, list[Event]]:
    """Atomically claim unseen notification events for one subscription.

    Returns ``(old_cursor, new_cursor, events)``. When events are returned,
    ``kanban_notify_subs.last_event_id`` has already been advanced to
    ``new_cursor`` inside a ``BEGIN IMMEDIATE`` transaction. That makes the
    notifier's read/claim step single-owner across multiple gateway watcher
    processes pointed at the same board DB: concurrent watchers serialize on
    SQLite's writer lock, and only the first process sees and claims a given
    event range.

    Callers should send the claimed events, then either leave the cursor at
    ``new_cursor`` on success or call :func:`rewind_notify_cursor` if delivery
    failed before any terminal unsubscribe removed the row.
    """
    with write_txn(conn):
        row = conn.execute(
            "SELECT last_event_id FROM kanban_notify_subs "
            "WHERE task_id = ? AND platform = ? AND chat_id = ? AND thread_id = ?",
            (task_id, platform, chat_id, thread_id or ""),
        ).fetchone()
        if row is None:
            return 0, 0, []
        old_cursor = int(row["last_event_id"])
        new_cursor, events = unseen_events_for_sub(
            conn,
            task_id=task_id,
            platform=platform,
            chat_id=chat_id,
            thread_id=thread_id,
            kinds=kinds,
        )
        if not events:
            return old_cursor, old_cursor, []
        conn.execute(
            "UPDATE kanban_notify_subs SET last_event_id = ? "
            "WHERE task_id = ? AND platform = ? AND chat_id = ? AND thread_id = ? "
            "AND last_event_id = ?",
            (int(new_cursor), task_id, platform, chat_id, thread_id or "", int(old_cursor)),
        )
        return old_cursor, new_cursor, events


def advance_notify_cursor(
    conn: sqlite3.Connection,
    *,
    task_id: str,
    platform: str,
    chat_id: str,
    thread_id: Optional[str] = None,
    new_cursor: int,
) -> None:
    with write_txn(conn):
        conn.execute(
            "UPDATE kanban_notify_subs SET last_event_id = ? "
            "WHERE task_id = ? AND platform = ? AND chat_id = ? AND thread_id = ?",
            (int(new_cursor), task_id, platform, chat_id, thread_id or ""),
        )


def rewind_notify_cursor(
    conn: sqlite3.Connection,
    *,
    task_id: str,
    platform: str,
    chat_id: str,
    thread_id: Optional[str] = None,
    claimed_cursor: int,
    old_cursor: int,
) -> bool:
    """Undo a notification claim when delivery fails.

    The CAS guard only rewinds if no later notifier advanced the row after our
    claim. This keeps retry behavior for transient send failures without
    clobbering newer progress.
    """
    with write_txn(conn):
        cur = conn.execute(
            "UPDATE kanban_notify_subs SET last_event_id = ? "
            "WHERE task_id = ? AND platform = ? AND chat_id = ? AND thread_id = ? "
            "AND last_event_id = ?",
            (
                int(old_cursor), task_id, platform, chat_id, thread_id or "",
                int(claimed_cursor),
            ),
        )
    return cur.rowcount > 0


# ---------------------------------------------------------------------------
# Retention + garbage collection
# ---------------------------------------------------------------------------

def gc_events(
    conn: sqlite3.Connection, *, older_than_seconds: int = 30 * 24 * 3600,
) -> int:
    """Delete task_events rows older than ``older_than_seconds`` for tasks
    in a terminal state (``done`` or ``archived``). Returns the number of
    rows deleted. Running / ready / blocked tasks keep their full event
    history."""
    cutoff = int(time.time()) - int(older_than_seconds)
    with write_txn(conn):
        cur = conn.execute(
            "DELETE FROM task_events WHERE created_at < ? AND kind != 'contract_amended' AND task_id IN "
            "(SELECT id FROM tasks WHERE status IN ('done', 'archived'))",
            (cutoff,),
        )
    return int(cur.rowcount or 0)


def gc_worker_logs(
    *, older_than_seconds: int = 30 * 24 * 3600,
    board: Optional[str] = None,
) -> int:
    """Delete worker log files older than ``older_than_seconds``. Returns
    the number of files removed. Kept separate from ``gc_events`` because
    log files live on disk, not in SQLite. Scoped to ``board`` (defaults
    to the active board) — per-board isolation means deleting logs from
    board A cannot touch board B's logs."""
    log_dir = worker_logs_dir(board=board)
    if not log_dir.exists():
        return 0
    cutoff = time.time() - older_than_seconds
    removed = 0
    for p in log_dir.iterdir():
        try:
            if p.is_file() and p.stat().st_mtime < cutoff:
                p.unlink()
                removed += 1
        except OSError:
            continue
    return removed


# ---------------------------------------------------------------------------
# Worker log accessor
# ---------------------------------------------------------------------------

def worker_log_path(task_id: str, *, board: Optional[str] = None) -> Path:
    """Return the path to a worker's log file. The file may not exist
    (task never spawned, or log already GC'd).

    When ``board`` is None, resolves via the active board (env var →
    current-board file → default). The dispatcher always passes the
    board explicitly to avoid any resolution ambiguity when multiple
    boards exist."""
    return worker_logs_dir(board=board) / f"{task_id}.log"


def read_worker_log(
    task_id: str, *, tail_bytes: Optional[int] = None,
    board: Optional[str] = None,
) -> Optional[str]:
    """Read the worker log for ``task_id``. Returns None if the file
    doesn't exist. If ``tail_bytes`` is set, only the last N bytes are
    returned (useful for the dashboard drawer which shouldn't page megabytes)."""
    path = worker_log_path(task_id, board=board)
    if not path.exists():
        return None
    try:
        if tail_bytes is None:
            return path.read_text(encoding="utf-8", errors="replace")
        size = path.stat().st_size
        with open(path, "rb") as f:
            if size > tail_bytes:
                f.seek(size - tail_bytes)
                # Skip a partial line if we tailed mid-line. But if the
                # window has no newline at all (one giant log line),
                # readline() would eat everything — in that case don't
                # skip and return the raw tail.
                probe = f.tell()
                partial = f.readline()
                if not partial.endswith(b"\n") and f.tell() >= size:
                    f.seek(probe)
            data = f.read()
        return data.decode("utf-8", errors="replace")
    except OSError:
        return None


# ---------------------------------------------------------------------------
# Assignee enumeration (known profiles + per-profile board stats)
# ---------------------------------------------------------------------------

def list_profiles_on_disk() -> list[str]:
    """Return the set of assignee/profile names discovered on disk.

    Includes:
    - named profiles under ``<default-root>/profiles/<name>/config.yaml``
    - the implicit ``default`` profile when the default Hermes root exists

    Reads profile paths directly so this module has no import dependency on
    ``hermes_cli.profiles`` (which pulls in a large chunk of the CLI startup
    path).
    """
    try:
        from hermes_constants import get_default_hermes_root
        default_root = get_default_hermes_root()
        profiles_dir = default_root / "profiles"
    except Exception:
        return []

    names: set[str] = set()
    if default_root.exists():
        names.add("default")

    if profiles_dir.is_dir():
        try:
            for entry in sorted(profiles_dir.iterdir()):
                if not entry.is_dir():
                    continue
                if (entry / "config.yaml").is_file():
                    names.add(entry.name)
        except OSError:
            pass

    return sorted(names)


def known_assignees(conn: sqlite3.Connection) -> list[dict]:
    """Return every assignee name known to the board or on disk.

    Each entry is ``{"name": str, "on_disk": bool, "counts": {status: n}}``.
    A name is included when it's a configured profile on disk OR when
    any non-archived task has it as the assignee. Used by:

    - ``hermes kanban assignees`` for the terminal.
    - The dashboard assignee dropdown (so a fresh profile appears in
      the picker even before it's been given any task).
    - Router-profile heuristics ("who's overloaded?") without scanning
      the whole board.
    """
    on_disk = set(list_profiles_on_disk())

    # Count tasks per (assignee, status), excluding archived.
    counts: dict[str, dict[str, int]] = {}
    for row in conn.execute(
        "SELECT assignee, status, COUNT(*) AS n FROM tasks "
        "WHERE status != 'archived' AND assignee IS NOT NULL "
        "GROUP BY assignee, status"
    ):
        counts.setdefault(row["assignee"], {})[row["status"]] = int(row["n"])

    names = sorted(on_disk | set(counts.keys()))
    return [
        {
            "name": name,
            "on_disk": name in on_disk,
            "counts": counts.get(name, {}),
        }
        for name in names
    ]


# ---------------------------------------------------------------------------
# Runs (attempt history on a task)
# ---------------------------------------------------------------------------

def list_runs(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    include_active: bool = True,
    state_type: Optional[str] = None,
    state_name: Optional[str] = None,
) -> list[Run]:
    """Return all runs for ``task_id`` in start order.

    ``include_active=True`` (default) includes the currently-running
    attempt if any. Set False to return only closed runs (useful for
    "how many prior attempts have there been?" checks).

    When ``state_type`` and ``state_name`` are set, restrict to rows
    where that column equals ``state_name`` (``state_type`` is
    ``status`` or ``outcome``). Both must be passed together.
    """
    if (state_type is None) ^ (state_name is None):
        raise ValueError("state_type and state_name must both be set or both omitted")
    if state_type is not None:
        if state_type not in ("status", "outcome"):
            raise ValueError("state_type must be 'status' or 'outcome'")
    q = "SELECT * FROM task_runs WHERE task_id = ?"
    params: list[Any] = [task_id]
    if not include_active:
        q += " AND ended_at IS NOT NULL"
    if state_type is not None:
        q += f" AND {state_type} = ?"
        params.append(state_name)
    q += " ORDER BY started_at ASC, id ASC"
    rows = conn.execute(q, params).fetchall()
    return [Run.from_row(r) for r in rows]


def get_run(conn: sqlite3.Connection, run_id: int) -> Optional[Run]:
    row = conn.execute(
        "SELECT * FROM task_runs WHERE id = ?", (int(run_id),),
    ).fetchone()
    return Run.from_row(row) if row else None


def get_run_identity(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    run_id: Optional[int] = None,
) -> Optional[dict]:
    """Return the durable run-identity record for one run of ``task_id``.

    Native run identity (AROVA #590) readback: maps a task + run to the
    ``{"run_identity": {...}}`` metadata seeded at claim time and extended
    by :func:`bind_run_identity`. When ``run_id`` is omitted the most
    recent run is used. Returns ``None`` when the task has no runs or no
    identity record yet.
    """
    if run_id is None:
        row = conn.execute(
            "SELECT id FROM task_runs WHERE task_id = ? "
            "ORDER BY started_at DESC, id DESC LIMIT 1",
            (task_id,),
        ).fetchone()
        if not row:
            return None
        run_id = int(row["id"])
    row = conn.execute(
        "SELECT metadata FROM task_runs WHERE id = ? AND task_id = ?",
        (int(run_id), task_id),
    ).fetchone()
    if not row or not row["metadata"]:
        return None
    try:
        meta = json.loads(row["metadata"])
    except Exception:
        return None
    return meta.get("run_identity") if isinstance(meta, dict) else None


def bind_run_identity(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    run_id: Optional[int] = None,
    actual: Optional[dict] = None,
    source: Optional[str] = None,
    evidence_digest: Optional[str] = None,
    observed_at: Optional[int] = None,
) -> Optional[dict]:
    """Bind real execution evidence onto a run's identity record.

    Native run identity (AROVA #590): the claim-time record carries
    ``selected`` (configuration facts known up front) and ``actual``
    starting UNKNOWN. Once the worker's real session / model / provider /
    channel / resource evidence lands, call this to merge it into
    ``actual`` WITHOUT guessing — fields absent from ``actual`` stay
    UNKNOWN.

    The write is scoped to the exact ``task_id`` + ``run_id`` pair, and
    preserves every other key already stored in the run metadata (identity
    evidence is merged, never clobbered). A late/stale bind for a prior run
    can only touch that prior run; it can never overwrite a newer run.
    """
    if not isinstance(task_id, str) or not task_id.strip():
        return None
    if run_id is None or isinstance(run_id, bool):
        return None
    try:
        rid = int(run_id)
    except (TypeError, ValueError):
        return None
    if rid <= 0:
        return None
    if actual is not None and not isinstance(actual, dict):
        return None
    row = conn.execute(
        "SELECT metadata FROM task_runs WHERE id = ? AND task_id = ?",
        (rid, task_id),
    ).fetchone()
    if not row or not row["metadata"]:
        return None
    try:
        meta = json.loads(row["metadata"])
    except Exception:
        return None
    if not isinstance(meta, dict):
        return None
    identity = meta.get("run_identity")
    if not isinstance(identity, dict):
        return None
    if identity.get("task_id") not in (None, task_id):
        return None
    if identity.get("run_id") not in (None, rid):
        return None
    identity = dict(identity)
    merged_actual = dict(identity.get("actual") or {})
    for key, value in (actual or {}).items():
        if value is not None:
            merged_actual[str(key)] = value
    identity["actual"] = merged_actual
    if source:
        identity["last_bind_source"] = source
    if evidence_digest:
        identity["evidence_digest"] = evidence_digest
    if observed_at is not None:
        identity["observed_at"] = observed_at
    meta = dict(meta)
    meta["run_identity"] = identity
    conn.execute(
        "UPDATE task_runs SET metadata = ? WHERE id = ? AND task_id = ?",
        (json.dumps(meta, ensure_ascii=False), rid, task_id),
    )
    return identity


def _ledger_quota_pool_for_resource(resource_id: str) -> Optional[str]:
    """Resolve one exact resource id to its unique quota pool in the ledger."""
    try:
        ledger = json.loads(_ledger_path().read_text(encoding="utf-8"))
    except Exception:
        return None
    pools = ledger.get("pools") if isinstance(ledger, dict) else None
    if not isinstance(pools, list):
        return None
    matches = [
        pool for pool in pools
        if isinstance(pool, dict) and resource_id in _b05_pool_resource_ids(pool)
    ]
    if len(matches) != 1:
        return None
    pool_id = matches[0].get("id")
    return str(pool_id) if pool_id else None


def bind_run_resource(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    run_id: Optional[int] = None,
    resource_id: str,
    quota_pool_id: Optional[str] = None,
    provider: Optional[str] = None,
    model: Optional[str] = None,
    profile: Optional[str] = None,
    session_id: Optional[str] = None,
    endpoint: Optional[str] = None,
    sku: Optional[str] = None,
    channel: Optional[str] = None,
    billing_policy: Optional[str] = None,
    identity_source: str = "OWNER_NATIVE_BIND_RESOURCE",
    evidence_digest: Optional[str] = None,
    receipt_digest: Optional[str] = None,
    extra_actual: Optional[dict] = None,
    observed_at: Optional[int] = None,
) -> dict:
    """Bind the resource identity that actually served one exact Run.

    Native ``hermes kanban bind-resource`` write path. It targets exactly one
    ``task_id`` + ``run_id`` pair (resolved once, never "whatever is latest"
    afterwards), merges into ``task_runs.metadata.run_identity.actual`` through
    :func:`bind_run_identity`, and appends an auditable ``resource_bound``
    event. Missing run-identity metadata is seeded from the task row first, so
    an older Run can still be repaired; a bind can never move to another Run.

    ``quota_pool_id`` is resolved from the Owner resource ledger when omitted,
    and a caller-supplied value must agree with the ledger. Secrets never pass
    through this API.
    """
    if not isinstance(task_id, str) or not task_id.strip():
        raise ValueError("bind-resource requires a task id")
    exact_resource = resource_id.strip() if isinstance(resource_id, str) else ""
    if not exact_resource:
        raise ValueError("bind-resource requires a resource id")
    task = get_task(conn, task_id)
    if task is None:
        raise ValueError(f"no such task: {task_id}")
    if run_id is None:
        run_id = task.current_run_id
        if run_id is None:
            row = conn.execute(
                "SELECT id FROM task_runs WHERE task_id = ? "
                "ORDER BY started_at DESC, id DESC LIMIT 1",
                (task_id,),
            ).fetchone()
            run_id = int(row["id"]) if row else None
    if run_id is None:
        raise ValueError(f"task {task_id} has no run to bind")
    if isinstance(run_id, bool):
        raise ValueError("run id must be an integer")
    try:
        rid = int(run_id)
    except (TypeError, ValueError) as exc:
        raise ValueError("run id must be an integer") from exc
    run = get_run(conn, rid)
    if run is None or run.task_id != task_id:
        raise ValueError(f"run {rid} does not belong to task {task_id}")
    run_profile = (run.profile or task.assignee or "").strip() or None
    if profile is not None:
        wanted_profile = str(profile).strip()
        if run_profile and wanted_profile != run_profile:
            raise ValueError(
                f"profile {wanted_profile!r} does not match run {rid} "
                f"profile {run_profile!r}"
            )
        profile = wanted_profile
    else:
        profile = run_profile
    ledger_pool = _ledger_quota_pool_for_resource(exact_resource)
    if quota_pool_id is None:
        quota_pool_id = ledger_pool
    else:
        quota_pool_id = str(quota_pool_id).strip()
        if ledger_pool and quota_pool_id != ledger_pool:
            raise ValueError(
                f"quota pool {quota_pool_id!r} conflicts with ledger mapping "
                f"{ledger_pool!r} for {exact_resource}"
            )
    if not quota_pool_id:
        raise ValueError(
            f"quota pool unknown for resource {exact_resource!r}; "
            "pass --quota-pool"
        )
    actual: dict[str, Any] = dict(extra_actual or {})
    actual["resource"] = exact_resource
    actual["resourceId"] = exact_resource
    actual["quotaPoolId"] = quota_pool_id
    if provider:
        actual["provider"] = provider
    if model:
        actual["model"] = model
        actual.setdefault("observed_model", model)
    if sku or model:
        actual["sku"] = sku or model
    if profile:
        actual["profile"] = profile
    if session_id:
        actual["session_id"] = session_id
    if endpoint:
        actual["endpoint"] = endpoint
    if channel or provider:
        actual["channel"] = channel or provider
    if billing_policy:
        actual["billingPolicy"] = billing_policy
    if identity_source:
        actual["identitySource"] = identity_source
    if evidence_digest:
        actual["evidenceDigest"] = evidence_digest
    if receipt_digest:
        actual["receiptDigest"] = receipt_digest

    row = conn.execute(
        "SELECT metadata FROM task_runs WHERE id = ? AND task_id = ?",
        (rid, task_id),
    ).fetchone()
    if row is None:
        raise ValueError(f"run {rid} does not belong to task {task_id}")
    try:
        meta = json.loads(row["metadata"]) if row["metadata"] else {}
    except Exception as exc:
        raise ValueError(f"run {rid} metadata is not valid JSON") from exc
    if not isinstance(meta, dict):
        raise ValueError(f"run {rid} metadata is not a JSON object")
    identity = meta.get("run_identity")
    if not isinstance(identity, dict):
        # Older Run predating claim-time identity seeding: repair in place,
        # scoped to this exact row and never moved to a newer Run.
        identity = {
            "worker": profile,
            "profile": profile,
            "run_id": rid,
            "task_id": task_id,
            "selected": {
                "model": task.model_override,
                "session_id": task.session_id,
            },
            "actual": {
                "session_id": "UNKNOWN",
                "model": "UNKNOWN",
                "provider": "UNKNOWN",
                "channel": "UNKNOWN",
                "resource": "UNKNOWN",
            },
        }
        meta = dict(meta)
        meta["run_identity"] = identity
        conn.execute(
            "UPDATE task_runs SET metadata = ? WHERE id = ? AND task_id = ?",
            (json.dumps(meta, ensure_ascii=False), rid, task_id),
        )
    elif identity.get("task_id") not in (None, task_id) or identity.get(
        "run_id"
    ) not in (None, rid):
        raise ValueError(f"run {rid} identity record belongs to another task/run")
    now = int(time.time()) if observed_at is None else int(observed_at)
    bound = bind_run_identity(
        conn,
        task_id,
        run_id=rid,
        actual=actual,
        source=identity_source,
        evidence_digest=evidence_digest,
        observed_at=now,
    )
    if bound is None:
        raise ValueError(f"could not bind run {rid} of task {task_id}")
    payload: dict[str, Any] = {
        "run_id": rid,
        "resourceId": exact_resource,
        "quotaPoolId": quota_pool_id,
        "source": identity_source,
    }
    for key, value in (
        ("provider", provider),
        ("model", model),
        ("profile", profile),
        ("billingPolicy", billing_policy),
    ):
        if value:
            payload[key] = value
    _append_event(conn, task_id, "resource_bound", payload, run_id=rid)
    return bound


# Model-attestation vocabulary (AROVA #590 live projection v2). Only an
# attested identity may be presented as the actual model; an ACP/client
# session export names a client-requested model, not a provider-signed one.
MODEL_ATTESTATION_UNATTESTED = "UNATTESTED"
MODEL_ATTESTATION_SESSION_EXPORT = "SESSION_EXPORT"


def _b05_profile_state_db_path(profile: str):
    """Resolve the profile's ONE state.db; 0 or 2+ candidates is UNKNOWN.

    A read never guesses between two candidate files: an ambiguous profile
    export would attribute one profile's session to another.
    """
    if not isinstance(profile, str) or not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9._-]{0,79}", profile
    ):
        return None
    home = os.environ.get("HERMES_HOME") or str(Path.home() / ".hermes")
    root = Path(home)
    candidates = [root / "profiles" / profile / "state.db"]
    if root.name == profile:
        candidates.insert(0, root / "state.db")
    existing = []
    seen = set()
    for candidate in candidates:
        try:
            real = candidate.resolve()
        except OSError:
            continue
        if real in seen or not candidate.is_file():
            continue
        seen.add(real)
        existing.append(candidate)
    return existing[0] if len(existing) == 1 else None


def _b05_unique_ledger_pool_for_profile(profile: str) -> Optional[dict]:
    """Exactly ONE owner-ledger pool lists this profile, else None.

    This is the only accepted source of a native resource id. A similar pool
    name, a SKU candidate or a provider label is never an identity
    substitute; two matching pools are ambiguous and stay UNKNOWN.
    """
    try:
        ledger = json.loads(_ledger_path().read_text(encoding="utf-8"))
    except Exception:
        return None
    pools = ledger.get("pools") if isinstance(ledger, dict) else None
    if not isinstance(pools, list):
        return None
    matches = []
    ids = set()
    for pool in pools:
        if not isinstance(pool, dict):
            continue
        profiles = pool.get("profiles")
        if not isinstance(profiles, list) or profile not in profiles:
            continue
        pool_id = pool.get("id")
        if not isinstance(pool_id, str) or not pool_id.strip() or pool_id in ids:
            return None
        ids.add(pool_id)
        matches.append(pool)
    return matches[0] if len(matches) == 1 else None


def _b05_native_resource_id(profile: str, *, attested_sku: Optional[str] = None):
    """(resourceId, pool): UNKNOWN unless pool/profile (and SKU) are exact.

    The board's resource row id is ``native:<pool id>:<sku>``. The pool id is
    exact from the ledger; the SKU is usable when that ONE pool lists exactly
    one, OR when a trusted (non-ACP, attested) session export names exactly
    one of the pool's declared SKUs. An UNATTESTED ACP client model is never
    permitted to select a SKU — that would infer identity from a candidate.
    """
    pool = _b05_unique_ledger_pool_for_profile(profile)
    if pool is None:
        return "UNKNOWN", None
    pool_id = str(pool.get("id")).strip()
    skus = {
        sku.strip()
        for sku in (pool.get("skus") or [])
        if isinstance(sku, str) and sku.strip()
    }
    if len(skus) == 1:
        return f"native:{pool_id}:{next(iter(skus))}", pool
    exact_sku = _js_trim(attested_sku) if attested_sku else ""
    if exact_sku and exact_sku in skus:
        return f"native:{pool_id}:{exact_sku}", pool
    return "UNKNOWN", pool


def _b05_read_session_export(profile: str, session_id: str):
    """Read ONLY the whitelist columns of ONE session row.

    No transcript, no message content, no credential and no other session
    column is selected. The profile must resolve to exactly one state.db.
    """
    if not isinstance(session_id, str) or not re.fullmatch(
        r"[A-Za-z0-9_-]{8,100}", session_id
    ):
        return None
    state_db = _b05_profile_state_db_path(profile)
    if state_db is None:
        return None
    try:
        pconn = sqlite3.connect(
            f"file:{state_db}?mode=ro", uri=True, timeout=5
        )
        pconn.row_factory = sqlite3.Row
        try:
            columns = {
                row["name"]
                for row in pconn.execute("PRAGMA table_info(sessions)")
            }
            wanted = [
                name for name in
                ("id", "model", "billing_provider", "billing_base_url")
                if name in columns
            ]
            if "id" not in wanted:
                return None
            rows = pconn.execute(
                f"SELECT {', '.join(wanted)} FROM sessions WHERE id = ?",
                (session_id,),
            ).fetchall()
        finally:
            pconn.close()
    except Exception:
        return None
    if len(rows) != 1:
        return None
    row = rows[0]
    model = str(row["model"] or "").strip()
    provider = str(row["billing_provider"] or "").strip()
    base_url = str(row["billing_base_url"] or "").strip()
    if not model or not provider or not base_url:
        return None
    return {
        "session_id": session_id,
        "model": model[:160],
        "provider": provider[:80],
        "base_url": base_url[:240],
    }


def _b05_is_acp_client(provider: str, base_url: str) -> bool:
    """ACP/OpenCode client records are not provider-signed identity."""
    provider_norm = (provider or "").lower()
    return (
        provider_norm.split(":")[0] in {"opencode", "opencode-acp"}
        or (base_url or "").lower().startswith(("acp://", "opencode://"))
    )


def _b05_observed_identity(profile: str, session_id: str) -> Optional[dict]:
    """Observed model/attestation layering from ONE whitelisted session row.

    ``observedModel`` is what the client session requested; it is display
    evidence only. ``modelAttestation`` is UNATTESTED for ACP/client rows
    (provider model stays UNKNOWN) and SESSION_EXPORT for a trusted profile
    session row. ``resourceId`` comes solely from the unique exact native
    pool/profile mapping and is UNKNOWN when that mapping is missing or
    ambiguous.
    """
    session = _b05_read_session_export(profile, session_id)
    if session is None:
        return None
    provider = session["provider"]
    base_url = session["base_url"]
    model = session["model"]
    acp = _b05_is_acp_client(provider, base_url)
    attestation = (
        MODEL_ATTESTATION_UNATTESTED if acp
        else MODEL_ATTESTATION_SESSION_EXPORT
    )
    # Only a trusted profile session export (attestation SESSION_EXPORT) may
    # narrow a multi-SKU pool to one exact SKU. ACP client rows stay UNKNOWN.
    resource_id, pool = _b05_native_resource_id(
        profile, attested_sku=None if acp else model,
    )
    actual = {
        "session_id": session_id,
        "observedModel": model,
        "modelAttestation": attestation,
        # Existing consumers read ``attestation``; keep one vocabulary.
        "attestation": attestation,
        "provider": "UNKNOWN" if acp else provider,
        "endpoint": base_url,
        # Raw client labels stay visible as observed-only facts; they are
        # never promoted into provider/model identity.
        "observedProvider": provider,
        "model": "UNKNOWN" if acp else model,
        "sku": "UNKNOWN" if acp else model,
        "channel": (
            str(pool.get("provider"))
            if isinstance(pool, dict) and pool.get("provider")
            else "UNKNOWN"
        ),
        "resource": resource_id,
        "resourceId": resource_id,
        "quotaPoolId": (
            str(pool.get("id"))
            if isinstance(pool, dict) and pool.get("id")
            else "UNKNOWN"
        ),
        "profile": profile,
        "identitySource": (
            "OPENCODE_ACP_SESSION_EXPORT" if acp
            else "HERMES_PROFILE_SESSION_EXPORT"
        ),
        "vendorSigned": False,
    }
    payload = {
        "session_id": session_id,
        "profile": profile,
        "model": model,
        "billing_provider": provider,
        "billing_base_url": base_url,
        "modelAttestation": attestation,
        "resourceId": resource_id,
    }
    digest = hashlib.sha256(
        json.dumps(
            payload, sort_keys=True, separators=(",", ":"), default=str
        ).encode("utf-8")
    ).hexdigest()
    actual["evidenceDigest"] = digest
    actual["observedAt"] = int(time.time())
    return actual


def bind_active_run_identity(
    conn: sqlite3.Connection,
    task_id: str,
    *,
    run_id: Optional[int] = None,
    session_id: Optional[str] = None,
    provenance: Optional[str] = None,
) -> Optional[dict]:
    """Bind observed identity onto a RUNNING run from trusted worker env.

    The only accepted provenance is the dispatcher-injected worker
    environment marker (``HERMES_KANBAN_TASK`` / ``HERMES_KANBAN_RUN_ID`` /
    ``HERMES_SESSION_ID`` read by the caller from its own env). A caller
    supplied session id without that marker is never trusted.
    """
    if provenance != "HERMES_KANBAN_TOOL_ENV":
        return None
    if not isinstance(task_id, str) or not task_id.strip():
        return None
    if run_id is None or isinstance(run_id, bool):
        return None
    try:
        rid = int(run_id)
    except (TypeError, ValueError):
        return None
    if rid <= 0:
        return None
    task = conn.execute(
        "SELECT assignee FROM tasks WHERE id = ?", (task_id,),
    ).fetchone()
    run = conn.execute(
        "SELECT status, profile FROM task_runs WHERE id = ? AND task_id = ?",
        (rid, task_id),
    ).fetchone()
    if not task or not run or str(run["status"] or "").lower() != "running":
        return None
    profile = str(task["assignee"] or run["profile"] or "").strip()
    actual = _b05_observed_identity(profile, session_id)
    if actual is None:
        return None
    return bind_run_identity(
        conn,
        task_id,
        run_id=rid,
        actual=actual,
        source=actual["identitySource"],
        evidence_digest=actual["evidenceDigest"],
        observed_at=actual["observedAt"],
    )


def _bind_run_identity_from_worker_evidence(
    conn: sqlite3.Connection,
    task_id: str,
    run_id: int,
    metadata: Optional[dict],
) -> Optional[dict]:
    """Bind observed identity from trusted worker completion evidence.

    Trust boundary: ``worker_session_id`` + ``worker_identity_provenance``
    are stamped by ``tools.kanban_tools._stamp_worker_session_metadata``
    from the worker's own dispatcher-injected env; callers cannot forge the
    session id through tool arguments. The bind reads only the whitelisted
    session fields (see :func:`_b05_read_session_export`).
    """
    if not isinstance(metadata, dict):
        return None
    session_id = metadata.get("worker_session_id")
    if not isinstance(session_id, str) or not re.fullmatch(
        r"[A-Za-z0-9_-]{8,100}", session_id
    ):
        return None
    if metadata.get("worker_identity_provenance") != "HERMES_KANBAN_TOOL_ENV":
        return None
    raw_stamp_run = metadata.get("worker_run_id")
    if raw_stamp_run is not None:
        try:
            if int(raw_stamp_run) != int(run_id):
                return None
        except (TypeError, ValueError):
            return None
    return bind_active_run_identity(
        conn,
        task_id,
        run_id=run_id,
        session_id=session_id,
        provenance="HERMES_KANBAN_TOOL_ENV",
    )




def latest_run(conn: sqlite3.Connection, task_id: str) -> Optional[Run]:
    """Return the most recent run regardless of outcome (active or closed)."""
    row = conn.execute(
        "SELECT * FROM task_runs WHERE task_id = ? "
        "ORDER BY started_at DESC, id DESC LIMIT 1",
        (task_id,),
    ).fetchone()
    return Run.from_row(row) if row else None


def latest_summary(conn: sqlite3.Connection, task_id: str) -> Optional[str]:
    """Return the latest non-null ``task_runs.summary`` for ``task_id``.

    The worker writes its handoff to ``task_runs.summary``
    via ``complete_task(summary=...)``; ``tasks.result`` is left empty
    unless the caller passes ``result=`` explicitly. Dashboards and CLI
    "show" views need this value to surface what a worker actually did
    — without it, ``tasks.result`` is NULL and the task looks like a
    no-op even when the run completed.

    Picks the most recent run by ``ended_at`` (falling back to ``id``
    for ties or unfinished rows). Returns None if no run has a summary.
    """
    row = conn.execute(
        "SELECT summary FROM task_runs "
        "WHERE task_id = ? AND summary IS NOT NULL AND summary != '' "
        "ORDER BY COALESCE(ended_at, started_at) DESC, id DESC LIMIT 1",
        (task_id,),
    ).fetchone()
    return row["summary"] if row else None


def latest_summaries(
    conn: sqlite3.Connection, task_ids: Iterable[str]
) -> dict[str, str]:
    """Batch-fetch latest non-null summaries for a list of task ids.

    Used by the dashboard board endpoint to attach ``latest_summary`` to
    every card in a single SQL query, avoiding the N+1 pattern of
    calling :func:`latest_summary` per task. Returns a dict mapping
    ``task_id`` → summary string, omitting tasks with no summary.

    Approach: a window function picks the newest non-null-summary row
    per ``task_id``; works against SQLite ≥ 3.25 (default on every
    supported platform).
    """
    ids = list(task_ids)
    if not ids:
        return {}
    placeholders = ",".join("?" for _ in ids)
    rows = conn.execute(
        f"""
        SELECT task_id, summary FROM (
            SELECT task_id, summary,
                   ROW_NUMBER() OVER (
                       PARTITION BY task_id
                       ORDER BY COALESCE(ended_at, started_at) DESC, id DESC
                   ) AS rn
              FROM task_runs
             WHERE task_id IN ({placeholders})
               AND summary IS NOT NULL AND summary != ''
        ) WHERE rn = 1
        """,
        ids,
    ).fetchall()
    return {r["task_id"]: r["summary"] for r in rows}
