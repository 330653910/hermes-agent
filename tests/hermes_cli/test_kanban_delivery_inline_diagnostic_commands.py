from hermes_cli.kanban_delivery import parse_declared_tests


def test_diagnostic_inline_shell_commands_do_not_mask_declared_python_test():
    body = "\n".join((
        "PASS: 必须逐项通过并返回证据：1) 测试命令 `python3 scripts/arova-499-temp-channel-refresh-launchagent-v1.test.py` exit 0；",
        "2) `plutil -lint ~/Library/LaunchAgents/com.arova.temp-channel-snapshot-refresh.plist` exit 0；",
        "3) `launchctl print gui/$(id -u)/com.arova.temp-channel-snapshot-refresh` 显示已加载且StartInterval=300；",
        "4) 至少两次由launchd自然触发的生产者Run，记录时间/退出码；",
        "5) sourceObservedAt严格等于#465最新可信事件时间；6) GET /order-pool真实读回；7) 无新可信事件时保持STALE。",
        "allowed_paths=scripts/arova-499-temp-channel-refresh-launchagent-v1.test.py",
    ))

    result = parse_declared_tests(body)

    assert result["error"] is None
    assert result["commands"] == [[
        "python3", "scripts/arova-499-temp-channel-refresh-launchagent-v1.test.py"
    ]]


def test_shell_metacharacters_inside_inline_test_command_still_fail_closed():
    body = "PASS: `python3 tests/test_ok.py; rm -rf /tmp/x`\nallowed_paths=tests/test_ok.py"

    result = parse_declared_tests(body)

    assert result["error"] == "unsafe_command"
    assert result["commands"] == []


def test_unsupported_inline_test_runner_still_fails_closed():
    body = "PASS: `pytest tests/test_ok.py`\nallowed_paths=tests/test_ok.py"

    result = parse_declared_tests(body)

    assert result["error"] == "unsupported_verifier"


def test_diagnostic_shell_snippet_alone_is_not_a_test_verifier():
    body = "PASS: inspect `launchctl print gui/$(id -u)/service`\nallowed_paths=tests/test_ok.py"

    result = parse_declared_tests(body)

    assert result["error"] == "missing_test_verifier"



def test_inline_shell_argument_inside_declared_vitest_command_is_rejected():
    body = "PASS: vitest run `touch /tmp/pwned` scripts/a.test.ts\nallowed_paths=scripts/a.test.ts"

    result = parse_declared_tests(body)

    assert result["error"] in ("unsafe_command", "invalid_test_arguments")
    assert result["commands"] == []
