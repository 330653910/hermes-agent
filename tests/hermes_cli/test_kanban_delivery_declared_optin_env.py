"""Bounded opt-in test environment declaration for the native delivery gate."""

from hermes_cli import kanban_delivery as delivery


def _body(pass_text: str, paths: str = "docs/operations/x.md") -> str:
    return f"PASS: {pass_text}\nallowed_paths={paths}\n"


def test_allowlisted_opt_in_env_is_parsed_only_for_node_test():
    body = _body(
        "AROVA_REAL_SANDBOX_PROBE=1 node --test scripts/a.test.mjs",
        "scripts/a.test.mjs",
    )
    parsed = delivery.parse_declared_tests(body)
    assert parsed["error"] is None
    assert parsed["commands"] == [["node", "--experimental-strip-types", "--test", "scripts/a.test.mjs"]]
    assert parsed["env"] == {"AROVA_REAL_SANDBOX_PROBE": "1"}


def test_disallowed_opt_in_env_value_fails_closed():
    body = _body(
        "AROVA_REAL_SANDBOX_PROBE=true node --test scripts/a.test.mjs",
        "scripts/a.test.mjs",
    )
    parsed = delivery.parse_declared_tests(body)
    assert parsed["error"] == "invalid_test_arguments"


def test_unlisted_arova_env_assignment_fails_closed():
    body = _body(
        "AROVA_UNSAFE_FLAG=1 node --test scripts/a.test.mjs",
        "scripts/a.test.mjs",
    )
    parsed = delivery.parse_declared_tests(body)
    assert parsed["error"] == "invalid_test_arguments"


def test_opt_in_env_rejected_for_non_node_verifier():
    body = _body(
        "AROVA_REAL_SANDBOX_PROBE=1 python3 scripts/a.test.py",
        "scripts/a.test.py",
    )
    parsed = delivery.parse_declared_tests(body)
    assert parsed["error"] == "invalid_test_arguments"


def test_run_declared_tests_rejects_unlisted_env_override(tmp_path):
    (tmp_path / "scripts").mkdir()
    (tmp_path / "scripts" / "a.test.mjs").write_text("")
    ok, code, _ = delivery.run_declared_tests(
        tmp_path, ["node", "--test", "scripts/a.test.mjs"],
        env_overrides={"AROVA_OTHER": "1"},
    )
    assert ok is False
    assert code == "invalid_test_arguments"
