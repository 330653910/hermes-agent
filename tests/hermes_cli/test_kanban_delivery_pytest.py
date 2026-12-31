"""Explicit ``python3 -m pytest`` verifier support in the delivery gate.

Bare ``pytest`` stays unsupported: only the module entry point with a
concrete, safe test-file list is a declaration that can be executed.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from hermes_cli import kanban_delivery as delivery


# --- parsing ---------------------------------------------------------------


def test_pytest_module_command_is_parsed():
    body = (
        "PASS: 7. explicit verifier: python3 -m pytest -q "
        "tests/hermes_cli/test_a.py tests/hermes_cli/test_b.py\n"
        "allowed_paths=tests/hermes_cli/test_a.py,tests/hermes_cli/test_b.py\n"
    )
    assert delivery.declared_test_argv(body) == [
        "python3", "-m", "pytest", "-q",
        "tests/hermes_cli/test_a.py", "tests/hermes_cli/test_b.py",
    ]
    assert delivery.parse_declared_tests(body)["error"] is None


def test_pytest_flags_are_deduplicated():
    body = (
        "PASS: python3 -m pytest -q -q tests/test_a.py\n"
        "allowed_paths=tests/test_a.py\n"
    )
    assert delivery.declared_test_argv(body) == [
        "python3", "-m", "pytest", "-q", "tests/test_a.py"
    ]


def test_bare_pytest_is_still_unsupported():
    body = "PASS: pytest tests/test_a.py\nallowed_paths=tests/test_a.py\n"
    parsed = delivery.parse_declared_tests(body)
    assert parsed["error"] == "unsupported_verifier"
    assert parsed["commands"] == []


def test_pytest_without_files_is_rejected():
    body = "PASS: python3 -m pytest -q\nallowed_paths=tests/test_a.py\n"
    parsed = delivery.parse_declared_tests(body)
    assert parsed["error"] == "missing_test_files"
    assert parsed["commands"] == []


def test_prose_pytest_mention_is_not_a_declared_command():
    # A contract that explains the fallback chain in prose must not be read
    # as a bare pytest declaration. With no real verifier it still blocks,
    # but with the honest missing_test_verifier code.
    body = (
        "PASS: 执行器按 unittest discovery→pytest→bare Python 回退；测试是必需的\n"
        "allowed_paths=tests/test_a.py\n"
    )
    parsed = delivery.parse_declared_tests(body)
    assert parsed["error"] == "missing_test_verifier"
    assert parsed["commands"] == []


def test_backticked_pytest_example_without_target_is_prose():
    body = (
        "PASS: 不要声明 `python3 -m pytest`（解析器拒绝）；改用显式文件形式\n"
        "allowed_paths=tests/test_a.py\n"
    )
    parsed = delivery.parse_declared_tests(body)
    assert parsed["error"] == "missing_test_verifier"
    assert parsed["commands"] == []


def test_prose_pytest_mention_does_not_poison_real_declaration():
    body = (
        "PASS: 回退顺序 unittest discovery→pytest→bare Python；"
        "用 python3 tests/test_a.py 验证\n"
        "allowed_paths=tests/test_a.py\n"
    )
    parsed = delivery.parse_declared_tests(body)
    assert parsed["error"] is None
    assert parsed["commands"] == [["python3", "tests/test_a.py"]]


def test_pytest_unknown_flag_is_rejected():
    body = (
        "PASS: python3 -m pytest --maxfail=1 tests/test_a.py\n"
        "allowed_paths=tests/test_a.py\n"
    )
    parsed = delivery.parse_declared_tests(body)
    assert parsed["error"] == "invalid_test_arguments"
    assert parsed["commands"] == []


def test_pytest_non_test_target_is_rejected():
    body = (
        "PASS: python3 -m pytest scripts/helper.py\n"
        "allowed_paths=scripts/helper.py\n"
    )
    parsed = delivery.parse_declared_tests(body)
    assert parsed["error"] == "invalid_test_arguments"
    assert parsed["commands"] == []


# --- real execution --------------------------------------------------------


def _pytest_workspace(tmp_path: Path, files: dict[str, str]) -> Path:
    root = tmp_path / "ws"
    root.mkdir()
    for relative, source in files.items():
        target = root / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(source, encoding="utf-8")
    return root


def test_pytest_runs_real_passing_tests(tmp_path):
    ws = _pytest_workspace(tmp_path, {
        "tests/test_ok.py": "def test_ok():\n    assert 1 + 1 == 2\n",
    })
    ok, code, _ = delivery.run_declared_tests(
        ws, ["python3", "-m", "pytest", "-q", "tests/test_ok.py"], timeout_seconds=120
    )
    assert ok and code == "passed"


def test_pytest_real_failure_is_a_verdict(tmp_path):
    ws = _pytest_workspace(tmp_path, {
        "tests/test_bad.py": "def test_bad():\n    assert 1 + 1 == 3\n",
    })
    ok, code, _ = delivery.run_declared_tests(
        ws, ["python3", "-m", "pytest", "-q", "tests/test_bad.py"], timeout_seconds=120
    )
    assert not ok and code == "tests_failed"


def test_pytest_missing_target_is_not_executable(tmp_path):
    ws = _pytest_workspace(tmp_path, {
        "tests/test_ok.py": "def test_ok():\n    assert True\n",
    })
    ok, code, _ = delivery.run_declared_tests(
        ws, ["python3", "-m", "pytest", "-q", "tests/nope.py"], timeout_seconds=120
    )
    assert not ok and code == "tests_not_executable"


def test_pytest_traversal_is_not_executable(tmp_path):
    ws = _pytest_workspace(tmp_path, {
        "tests/test_ok.py": "def test_ok():\n    assert True\n",
    })
    ok, code, _ = delivery.run_declared_tests(
        ws, ["python3", "-m", "pytest", "-q", "../outside.py"], timeout_seconds=120
    )
    assert not ok and code == "tests_not_executable"


def test_completion_gate_accepts_pytest_contract(tmp_path):
    ws = _pytest_workspace(tmp_path, {
        "tests/test_ok.py": "def test_ok():\n    assert 1 + 1 == 2\n",
    })
    body = (
        "PASS: python3 -m pytest -q tests/test_ok.py\n"
        "allowed_paths=tests/test_ok.py\n"
    )
    result = delivery.evaluate_completion(body, str(ws))
    assert result["gate"] == "passed"
    assert result["command"] == ["python3", "-m", "pytest", "-q", "tests/test_ok.py"]


def test_pytest_hyphenated_filename_runs_with_importlib(tmp_path):
    # pytest's default "prepend" import mode cannot import a module whose
    # basename contains a hyphen: the declared command dies at collection
    # with ModuleNotFoundError regardless of test content. The gate must
    # inject --import-mode=importlib so hyphenated script-path declarations
    # stay executable instead of being a permanent false FAIL.
    ws = _pytest_workspace(tmp_path, {
        "scripts/arova-b05-acp-prose-xml-format-gate-v0.test.py":
            "def test_ok():\n    assert 1 + 1 == 2\n",
    })
    ok, code, _ = delivery.run_declared_tests(
        ws,
        ["python3", "-m", "pytest", "-q",
         "scripts/arova-b05-acp-prose-xml-format-gate-v0.test.py"],
        timeout_seconds=120,
    )
    assert ok and code == "passed"


def test_pytest_declared_importlib_flag_is_not_duplicated(tmp_path):
    ws = _pytest_workspace(tmp_path, {
        "scripts/hyphen-name.test.py": "def test_ok():\n    assert True\n",
    })
    ok, code, _ = delivery.run_declared_tests(
        ws,
        ["python3", "-m", "pytest", "--import-mode=importlib", "-q",
         "scripts/hyphen-name.test.py"],
        timeout_seconds=120,
    )
    assert ok and code == "passed"


def test_pytest_real_failure_still_fails_with_importlib(tmp_path):
    # The injection must not turn a genuinely failing test into a pass.
    ws = _pytest_workspace(tmp_path, {
        "scripts/hyphen-name.test.py": "def test_bad():\n    assert 1 + 1 == 3\n",
    })
    ok, code, _ = delivery.run_declared_tests(
        ws,
        ["python3", "-m", "pytest", "-q", "scripts/hyphen-name.test.py"],
        timeout_seconds=120,
    )
    assert not ok and code == "tests_failed"


def test_unittest_module_mode_stays_verbatim(tmp_path):
    # unittest declarations keep their module-mode execution untouched:
    # no --import-mode flag is injected for python3 -m unittest.
    ws = _pytest_workspace(tmp_path, {
        "tests/test_ok.py": (
            "import unittest\n\n"
            "class TestOk(unittest.TestCase):\n"
            "    def test_ok(self):\n"
            "        self.assertTrue(True)\n"
        ),
    })
    body = (
        "PASS: python3 -m unittest tests.test_ok\n"
        "allowed_paths=tests/test_ok.py\n"
    )
    result = delivery.evaluate_completion(body, str(ws))
    assert result["gate"] == "passed"
