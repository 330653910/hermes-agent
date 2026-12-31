"""In-flight structured material-receipt regression tests (B0.5-F3).

Production gap this fixes: ``complete_task`` only emits ``material_section``
when a run terminates, so a worker that keeps working (or gets
interrupted/crashed) leaves ``materialProgress`` UNKNOWN forever. This
suite pins the new in-flight producer in ``kanban_db.py``:

* same-run receipts are authoritative and survive worker exit;
* recording is idempotent per (task, run);
* a newer run's receipt is canonical — it replaces, never appends;
* stale runs / wrong runs / other tasks cannot write the body;
* empty and comment-only (no implemented) receipts are no-ops;
* sensitive fields are rejected and masked; unknown keys are rejected;
* duplicate and rejected receipts are recorded as events (no body write);
* the existing terminal-state producer still emits its one-line receipt.

Stdlib unittest (no pytest required); pytest collects TestCase files too.
"""
from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from hermes_cli import kanban_db as kb


class MaterialReceiptTestCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix="t_ac38c082_")
        home = Path(self._tmp.name) / ".hermes"
        home.mkdir(exist_ok=True)
        kanban_dir = home / "kanban"
        kanban_dir.mkdir(exist_ok=True)
        worktrees = home / "worktrees"
        worktrees.mkdir(exist_ok=True)
        self.addCleanup(self._tmp.cleanup)
        # HERMES_KANBAN_DB is the highest-priority path override.  Without it a
        # test that only changes HERMES_HOME/HERMES_KANBAN_BOARD can still hit
        # the production DB inherited from the dispatcher.
        self._env = {
            "HERMES_HOME": str(home),
            "HERMES_KANBAN_BOARD": "test",
            "HERMES_KANBAN_DB": str(kanban_dir / "kanban.db"),
            "HERMES_KANBAN_WORKSPACES_ROOT": str(worktrees),
        }
        self._saved = {key: os.environ.get(key) for key in self._env}
        os.environ.update(self._env)
        self.addCleanup(self._restore_env)
        self._home_patcher = mock.patch.object(
            Path, "home", return_value=Path(self._tmp.name)
        )
        self._home_patcher.start()
        self.addCleanup(self._home_patcher.stop)
        # Fail before init/connect if any inherited production DB pin survived.
        resolved = Path(kb.kanban_db_path()).resolve()
        self.assertEqual(resolved, Path(self._env["HERMES_KANBAN_DB"]).resolve())
        self.assertTrue(str(resolved).startswith(str(Path(self._tmp.name).resolve())))
        kb._INITIALIZED_PATHS.clear()
        kb.init_db()

    def _restore_env(self):
        for key, saved in self._saved.items():
            if saved is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = saved

    def test_fixture_uses_isolated_kanban_db(self):
        """The suite must never inherit the dispatcher's production DB pin."""
        resolved = Path(kb.kanban_db_path()).resolve()
        self.assertEqual(resolved, Path(self._env["HERMES_KANBAN_DB"]).resolve())
        self.assertTrue(str(resolved).startswith(str(Path(self._tmp.name).resolve())))
        self.assertNotEqual(resolved, Path("~/.hermes/kanban.db").expanduser().resolve())

    def _create(self, conn, title="native-order", assignee="siliconflow-xing"):
        return kb.create_task(conn, title=title, assignee=assignee)

    def _claim(self, conn, tid):
        kb.claim_task(conn, tid)
        return kb._current_run_id(conn, tid)

    @staticmethod
    def _body(conn, tid):
        row = conn.execute(
            "SELECT body FROM tasks WHERE id = ?", (tid,)
        ).fetchone()
        # tasks.body is NULL until something writes it on the current
        # baseline, so normalise before matching receipt lines.
        return (row["body"] or "") if row else ""

    @staticmethod
    def _material_lines(body):
        return [
            line.strip()
            for line in body.splitlines()
            if line.strip().lower().startswith("material_section ")
        ]

    @staticmethod
    def _last_event(conn, tid, kind):
        row = conn.execute(
            "SELECT payload, created_at FROM task_events "
            "WHERE task_id = ? AND kind = ? ORDER BY id DESC LIMIT 1",
            (tid, kind),
        ).fetchone()
        if row is None or not row["payload"]:
            return None
        try:
            return json.loads(row["payload"])
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _completed_material_section(conn, tid):
        payload = MaterialReceiptTestCase._last_event(conn, tid, "completed")
        if payload is None:
            return None
        return payload.get("material_section")

    GOOD = {
        "implemented": "structured in-flight receipt producer",
        "artifact_refs": "patches/production-g-native-inflight-material-receipt-v1.patch",
        "version": "7a3f9c21",
        "tests_run": "12/12",
        "remaining_gap": "deployment + live readback pending",
        "next_action": "deploy patch and verify outcome tree readback",
        "dependencies": "order_pool projection contract",
    }

    ALL_KEYS = (
        "implemented", "artifact_refs", "version", "tests_run",
        "remaining_gap", "next_action", "dependencies", "blockers",
    )

    def test_same_run_receipt_is_authoritative_and_survives_exit(self):
        with kb.connect() as conn:
            tid = self._create(conn)
            run_id = self._claim(conn, tid)

            ok = kb.record_material_progress(
                conn, tid, run_id=run_id, materials=self.GOOD
            )
            self.assertTrue(ok)
            lines = self._material_lines(self._body(conn, tid))
            self.assertEqual(len(lines), 1)
            for key in self.ALL_KEYS:
                self.assertIn(f"{key}=", lines[0])

            # The receipt survives "worker exit" without a terminal state:
            # it stays in the body and in the run-scoped event record.
            kb._end_run(
                conn, tid, outcome="crashed", status="crashed",
                summary="interrupted before terminal contract",
                metadata={"outcome": "inflight_artifact"},
            )
            self.assertEqual(self._material_lines(self._body(conn, tid)), lines)
            receipt = self._last_event(conn, tid, "material_progress")
            self.assertIsNotNone(receipt)
            self.assertEqual(receipt.get("run_id"), run_id)
            self.assertEqual(receipt.get("material_section"), lines[0])

    def test_same_run_recording_is_idempotent(self):
        with kb.connect() as conn:
            tid = self._create(conn)
            run_id = self._claim(conn, tid)

            self.assertTrue(
                kb.record_material_progress(
                    conn, tid, run_id=run_id, materials=self.GOOD
                )
            )
            second = kb.record_material_progress(
                conn, tid, run_id=run_id, materials=self.GOOD
            )
            self.assertTrue(second)  # same receipt is not a conflict
            self.assertEqual(len(self._material_lines(self._body(conn, tid))), 1)

    def test_newer_run_receipt_is_canonical_not_appended(self):
        with kb.connect() as conn:
            tid = self._create(conn)
            run_a = self._claim(conn, tid)
            self.assertTrue(
                kb.record_material_progress(
                    conn, tid, run_id=run_a, materials=self.GOOD
                )
            )
            first = self._material_lines(self._body(conn, tid))[0]

            # A newer run (after the old run was reclaimed and a retry was
            # claimed) supersedes the older receipt.
            self.assertTrue(kb.reclaim_task(conn, tid, reason="retry"))
            run_b = self._claim(conn, tid)
            self.assertNotEqual(run_b, run_a)
            newer = dict(self.GOOD, implemented="second run receipt")
            self.assertTrue(
                kb.record_material_progress(
                    conn, tid, run_id=run_b, materials=newer
                )
            )
            lines = self._material_lines(self._body(conn, tid))
            self.assertEqual(len(lines), 1, "only the newest run's receipt is canonical")
            self.assertIn("second run receipt", lines[0])
            self.assertNotIn("structured in-flight receipt producer", lines[0])
            self.assertNotEqual(first, lines[0])

    def test_stale_run_cannot_write_body(self):
        with kb.connect() as conn:
            tid = self._create(conn)
            run_a = self._claim(conn, tid)
            self.assertTrue(
                kb.record_material_progress(
                    conn, tid, run_id=run_a, materials=self.GOOD
                )
            )
            baseline = self._body(conn, tid)

            kb._end_run(
                conn, tid, outcome="crashed", status="crashed",
                summary="run a ended", metadata=None,
            )
            ok = kb.record_material_progress(
                conn, tid, run_id=run_a,
                materials=dict(self.GOOD, implemented="ghost"),
            )
            self.assertFalse(ok)
            self.assertEqual(self._body(conn, tid), baseline)

    def test_wrong_run_and_cross_task_are_isolated(self):
        with kb.connect() as conn:
            a = self._create(conn, title="task-a")
            b = self._create(conn, title="task-b")
            run_b = self._claim(conn, b)

            # Writing for task b while task a is the target must fail.
            ok = kb.record_material_progress(
                conn, a, run_id=run_b, materials=self.GOOD
            )
            self.assertFalse(ok)
            self.assertEqual(self._material_lines(self._body(conn, a)), [])

            # Claim task a for real; task b's body must stay untouched.
            self._claim(conn, a)
            self.assertTrue(
                kb.record_material_progress(
                    conn, a,
                    run_id=kb._current_run_id(conn, a),
                    materials=self.GOOD,
                )
            )
            self.assertEqual(self._material_lines(self._body(conn, b)), [])

    def test_empty_receipt_and_comment_only_are_noop(self):
        with kb.connect() as conn:
            tid = self._create(conn)
            run_id = self._claim(conn, tid)
            baseline = self._body(conn, tid)

            # Empty material dict: nothing recorded, no body write.
            self.assertFalse(
                kb.record_material_progress(
                    conn, tid, run_id=run_id, materials={}
                )
            )
            self.assertFalse(
                kb.record_material_progress(conn, tid, run_id=run_id)
            )
            self.assertEqual(self._body(conn, tid), baseline)

            # "No progress yet" note without implemented: no receipt.
            self.assertFalse(
                kb.record_material_progress(
                    conn, tid, run_id=run_id,
                    materials={"note": "no progress yet", "implemented": ""},
                )
            )
            self.assertEqual(self._body(conn, tid), baseline)

    def test_sensitive_values_are_rejected_and_never_persisted(self):
        with kb.connect() as conn:
            tid = self._create(conn)
            run_id = self._claim(conn, tid)
            baseline = self._body(conn, tid)

            materials = dict(
                self.GOOD,
                implemented="producer with token ghp_" + "a" * 36
                + " and AKIA12...CDEF",
            )
            ok = kb.record_material_progress(
                conn, tid, run_id=run_id, materials=materials
            )
            self.assertFalse(ok)
            self.assertEqual(self._body(conn, tid), baseline)

            event = self._last_event(conn, tid, "record_material_receipt_rejected")
            serialized = json.dumps(event or {})
            self.assertNotIn("ghp_" + "a" * 36, serialized)
            self.assertNotIn("AKIA12...CDEF", serialized)

            # A value containing the separator is rejected outright (a
            # separator inside a value would let one token forge extra keys).
            self.assertFalse(
                kb.record_material_progress(
                    conn, tid, run_id=run_id,
                    materials={"implemented": "clean", "artifact_refs": "a|b"},
                )
            )
            self.assertEqual(self._material_lines(self._body(conn, tid)), [])

            # Unknown keys are rejected, not silently projected.
            self.assertFalse(
                kb.record_material_progress(
                    conn, tid, run_id=run_id,
                    materials={"implemented": "clean", "no_such_key": "x"},
                )
            )
            self.assertEqual(self._material_lines(self._body(conn, tid)), [])

    def test_empty_required_fields_are_rejected(self):
        with kb.connect() as conn:
            tid = self._create(conn)
            run_id = self._claim(conn, tid)

            self.assertFalse(
                kb.record_material_progress(
                    conn, tid, run_id=run_id,
                    materials={"implemented": "x", "artifact_refs": ""},
                )
            )
            self.assertEqual(self._material_lines(self._body(conn, tid)), [])

            self.assertFalse(
                kb.record_material_progress(
                    conn, tid, run_id=run_id,
                    materials={"implemented": "x", "blockers": "none"},
                )
            )
            self.assertEqual(self._material_lines(self._body(conn, tid)), [])

    def test_duplicate_rejections_are_recorded_as_events(self):
        with kb.connect() as conn:
            tid = self._create(conn)
            run_id = self._claim(conn, tid)

            # First recording wins; a different receipt for the same run is
            # rejected as duplicate — no body change, event recorded.
            self.assertTrue(
                kb.record_material_progress(
                    conn, tid, run_id=run_id, materials=self.GOOD
                )
            )
            baseline = self._body(conn, tid)
            ok = kb.record_material_progress(
                conn, tid, run_id=run_id,
                materials=dict(self.GOOD, implemented="different claim"),
            )
            self.assertFalse(ok)
            self.assertEqual(self._body(conn, tid), baseline)
            event = self._last_event(conn, tid, "record_material_receipt_rejected")
            self.assertIsNotNone(event)
            self.assertEqual(event.get("reason"), "duplicate")

            # No run at all (task still ready, never claimed): no writes.
            other = self._create(conn, title="never-claimed")
            self.assertFalse(
                kb.record_material_progress(
                    conn, other, run_id=None, materials=self.GOOD
                )
            )

    def test_terminal_producer_still_emits_one_line_receipt(self):
        """Regression: complete_task material_section line is unchanged."""
        with kb.connect() as conn:
            tid = self._create(conn)
            self._claim(conn, tid)

            kb.complete_task(
                conn, tid,
                result="done",
                summary="terminal completion",
                metadata={
                    "implemented": "terminal receipt",
                    "artifact_refs": ["patches/a.patch"],
                    "version": "c0ffee",
                    "tests_run": "3/3",
                    "remaining_gap": "none",
                    "next_action": "review",
                },
            )
            lines = self._material_lines(self._body(conn, tid))
            self.assertEqual(len(lines), 1)
            self.assertIn("implemented=terminal receipt", lines[0])
            self.assertIn("version=c0ffee", lines[0])
            self.assertIsNotNone(self._completed_material_section(conn, tid))


if __name__ == "__main__":
    unittest.main(verbosity=2)
