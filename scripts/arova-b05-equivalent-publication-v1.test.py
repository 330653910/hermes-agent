"""Deterministic positive/negative tests for equivalent MAIN publication acceptance."""
import hashlib
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from hermes_cli import kanban_delivery as gate


PATCH_TEMPLATE = """# base: tools/kanban_tools.py SHA256 {base_sha}
# post: tools/kanban_tools.py SHA256 {post_sha}
--- a/tools/kanban_tools.py
+++ b/tools/kanban_tools.py
@@ -1,2 +1,2 @@
-old
+new
"""


def sha256(text):
    return hashlib.sha256(text.encode()).hexdigest()


class EquivalentPublication(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "repo"
        self.root.mkdir()
        self.trusted = Path(tmp.name) / "trusted"
        self.trusted.mkdir()
        self.git("init", "-q")
        self.git("config", "user.name", "Fixture")
        self.git("config", "user.email", "test@example.invalid")
        self.git("config", "core.hooksPath", "/dev/null")
        self.base_file = "patches/compact.patch"
        self.post_content = "new"
        self.base_content = "old"
        self.post_sha = sha256(self.post_content)
        self.base_sha = sha256(self.base_content)
        (self.trusted / "tools").mkdir()
        (self.trusted / "tests" / "tools").mkdir(parents=True)
        (self.trusted / "tools" / "kanban_tools.py").write_text(self.post_content)
        (self.trusted / "tests" / "tools" / "test_kanban_tools.py").write_text("# fixture\n")
        self.patch_text = PATCH_TEMPLATE.format(base_sha=self.base_sha, post_sha=self.post_sha)
        self.git("commit", "-qm", "base", "--allow-empty")
        self.base = self.git("rev-parse", "HEAD")
        (self.root / "patches").mkdir(exist_ok=True)
        (self.root / self.base_file).write_text(self.patch_text)
        self.git("add", self.base_file)
        self.git("commit", "-qm", "delivered")
        self.head = self.git("rev-parse", "HEAD")
        self.order_id = "evolve-sys-compact-show-publish-" + self.base
        head_message = (
            "delivered compact show [B05 t_bddd4a6b]\n\n"
            "Native order: t_bddd4a6b\n"
            "Order id: " + self.order_id + "\n"
            "B05-Task: t_bddd4a6b\n"
        )
        message = (
            "feat: compact show [B05 t_bddd4a6b]\n\n"
            "Native order: t_bddd4a6b\n"
            "Order id: " + self.order_id + "\n"
            "B05-Task: t_bddd4a6b\n"
        )
        self.git("commit", "-q", "--amend", "-m", head_message)
        self.head = self.git("rev-parse", "HEAD")
        (self.trusted / "tools" / "kanban_tools.py").write_text(self.post_content)
        self.git("checkout", "-q", "--detach", self.base)
        (self.root / "patches").mkdir(exist_ok=True)
        (self.root / self.base_file).write_text(self.patch_text)
        self.git("add", self.base_file)
        self.git("commit", "-qm", message)
        self.equivalent = self.git("rev-parse", "HEAD")
        self.git("update-ref", "refs/remotes/origin/main", self.equivalent)
        self.git("checkout", "-q", "--detach", self.head)
        self.body = (
            "PASS: 合同纠偏（原生PASS-only等效验证器修订，继承Owner #568/8176704402，不降验收）："
            "main 无等效提交；已发布 main " + self.equivalent[:8] +
            "；适用回归 python3 -m pytest -q tests/tools/test_kanban_tools.py；"
            "实测 90 passed 且 5 项历史基线失败不变。\n"
            "allowed_paths=" + self.base_file + "\n"
            "authorization_ref=#568/7309189798\n"
            "publish=MAIN\n"
            "base_sha=" + self.base + "\n"
            "task_key=evolve-sys-compact-show-publish-v1-20261228\n"
        )
        self.post_output = (
            "FAILED tests/tools/test_kanban_tools.py::test_a\n"
            "FAILED tests/tools/test_kanban_tools.py::test_b\n"
            "FAILED tests/tools/test_kanban_tools.py::test_c\n"
            "FAILED tests/tools/test_kanban_tools.py::test_d\n"
            "FAILED tests/tools/test_kanban_tools.py::test_e\n"
            "5 failed, 90 passed\n"
        )
        self.base_output = (
            "FAILED tests/tools/test_kanban_tools.py::test_a\n"
            "FAILED tests/tools/test_kanban_tools.py::test_b\n"
            "FAILED tests/tools/test_kanban_tools.py::test_c\n"
            "FAILED tests/tools/test_kanban_tools.py::test_d\n"
            "FAILED tests/tools/test_kanban_tools.py::test_e\n"
            "FAILED tests/tools/test_kanban_tools.py::test_f\n"
            "FAILED tests/tools/test_kanban_tools.py::test_g\n"
            "7 failed, 88 passed\n"
        )

    def git(self, *args):
        return subprocess.check_output(
            ["git", "-C", str(self.root), *args], text=True
        ).strip()

    def evaluate(self, body=None, published_sha=None, post_output=None):
        with patch.object(gate, "_trusted_source_roots", return_value=[self.trusted]), \
             patch.object(gate.Path, "home", return_value=self.root), \
             patch.object(gate, "run_declared_tests", side_effect=[
                 (False, "tests_failed", post_output or self.post_output),
                 (False, "tests_failed", self.base_output),
             ]), \
             patch.object(gate, "_equivalent_baseline_failures", return_value=(
                 {"tests/tools/test_kanban_tools.py::test_a",
                  "tests/tools/test_kanban_tools.py::test_b",
                  "tests/tools/test_kanban_tools.py::test_c",
                  "tests/tools/test_kanban_tools.py::test_d",
                  "tests/tools/test_kanban_tools.py::test_e",
                  "tests/tools/test_kanban_tools.py::test_f",
                  "tests/tools/test_kanban_tools.py::test_g"}, "")):
            return gate.evaluate_completion(
                body or self.body, str(self.root), task_id="t_bddd4a6b",
                run_id=1, order_id=None,
            ) if published_sha is None else gate._equivalent_publication(
                self.root, body or self.body, "t_bddd4a6b", 60, published_sha=published_sha
            )

    def test_positive_unpublished_equivalent_main(self):
        result = self.evaluate()
        self.assertEqual(result["gate"], "passed")
        self.assertEqual(result["tested_main_commit"], self.equivalent)
        self.assertEqual(result["publish"]["sha"], self.equivalent)
        self.assertTrue(result["publish"]["equivalent_publication"])
        self.assertEqual(result["equivalent_verifier"]["observed_passed"], 90)
        self.assertEqual(result["equivalent_verifier"]["published_commit"], self.equivalent)

    def test_positive_adopted_published_head(self):
        self.git("checkout", "-q", "--detach", self.equivalent)
        self.git("merge", "-q", "--no-ff", "-m", "adopt verified publish commit", self.head)
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")
        self.git("checkout", "-q", "--detach", self.head)
        result = self.evaluate(published_sha=self.head)
        self.assertEqual(result["tested_main_commit"], self.head)
        self.assertEqual(result["equivalent_verifier"]["equivalent_main_commit"], self.equivalent)

    def test_reject_content_mismatch(self):
        (self.trusted / "tools" / "kanban_tools.py").write_text("tampered")
        with self.assertRaises(gate.DeliveryEvidenceError) as err:
            self.evaluate()
        self.assertEqual(err.exception.code, "equivalent_publication_rejected")

    def test_reject_authorization_mismatch(self):
        body = self.body.replace("authorization_ref=#568/7309189798", "authorization_ref=#568/9999999999")
        with self.assertRaises(gate.DeliveryEvidenceError) as err:
            self.evaluate(body)
        self.assertEqual(err.exception.code, "equivalent_publication_rejected")
        body = self.body.replace("等效验证器修订", "常规修订")
        with self.assertRaises(gate.DeliveryEvidenceError):
            self.evaluate(body)

    def test_reject_missing_test_proof(self):
        with patch.object(gate, "_trusted_source_roots", return_value=[self.trusted]), \
             patch.object(gate.Path, "home", return_value=self.root), \
             patch.object(gate, "run_declared_tests", return_value=(False, "tests_failed", "8 failed, 87 passed")):
            with self.assertRaises(gate.DeliveryEvidenceError) as err:
                self.evaluate(post_output="8 failed, 87 passed")
        self.assertEqual(err.exception.code, "equivalent_publication_rejected")

    def test_reject_forged_lineage(self):
        # Divergent delivery bytes on a second task-bound commit on main.
        self.git("checkout", "-q", "--detach", self.equivalent)
        (self.root / "patches").mkdir(exist_ok=True)
        (self.root / self.base_file).write_text("tampered patch")
        self.git("add", self.base_file)
        self.git("commit", "-qm", "forged\n\nNative order: t_bddd4a6b\nOrder id: " + self.order_id + "\nB05-Task: t_bddd4a6b\n")
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")
        self.git("checkout", "-q", "--detach", self.head)
        with self.assertRaises(gate.DeliveryEvidenceError) as err:
            self.evaluate()
        self.assertEqual(err.exception.code, "equivalent_publication_rejected")

    def test_reject_stale_evidence(self):
        self.git("update-ref", "refs/remotes/origin/main", self.base)
        with self.assertRaises(gate.DeliveryEvidenceError) as err:
            self.evaluate()
        self.assertEqual(err.exception.code, "equivalent_publication_rejected")

    def test_missing_verifier_fails_closed(self):
        with self.assertRaises(gate.DeliveryEvidenceError) as err:
            self.evaluate(self.body.replace("等效验证器修订", "普通修订"))
        self.assertEqual(err.exception.code, "equivalent_publication_rejected")

    def test_no_declaration_keeps_normal_gate(self):
        body = self.body.replace("已发布 main " + self.equivalent[:8], "未见等效主干提交")
        with self.assertRaises(gate.DeliveryEvidenceError) as err:
            self.evaluate(body)
        self.assertEqual(err.exception.code, "not_published")


if __name__ == "__main__":
    unittest.main()
