"""Chinese ``测试`` mentions in PASS are intent only when not negated.

Regression for the delivery-gate subtraction bug (native order t_39c11416,
Run 1923): the gate read the bare word ``测试`` anywhere in PASS as a test
requirement, so ``不创建测试订单`` forced ``missing_test_verifier`` on a
documentation-only card that declares no verifier and can never declare one.
The card was already delivered; the gate blocked it forever.

Three groups are pinned here and must all keep passing:

1. Chinese negation  -> no forced verifier (the false positive is gone).
2. Test intent       -> ``missing_test_verifier`` (nothing weakened).
3. Real requirement  -> the declared verifier still runs and still decides.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from hermes_cli import kanban_delivery as delivery


DOC_BODY = "allowed_paths=docs/operations/report.md\n"


# --- 1. Chinese negation: no forced verifier ------------------------------


@pytest.mark.parametrize("pass_text", [
    # the exact t_39c11416 Run 1923 false positive
    "6) 不创建测试订单、不新增付费、不调用模型API。",
    "本单无需测试，仅更新文档。",
    "无需其他测试。",
    "无需任何测试。",
    "不涉及测试。",
    "无测试要求。",
    "没有测试要求。",
    "不含测试文件。",
    "本改动不包含测试。",
    "禁止测试。",
    "严禁新增测试。",
    "与测试无关的文档修订。",
    "不需要任何测试。",
    "未测试。",
    "非测试类改动。",
    "不新增测试用例。",
    "不强制测试。",
    "测试无关。",
    "不新建测试订单。",
    "不生成测试订单。",
    "不添加测试用例。",
    "无需回归测试。",
    "不涉及任何测试。",
    "不运行测试，仅发布文档。",
    "不执行测试也不创建测试订单。",
    "无测试用例。",
    "测试不涉及源码改动。",
    "不允许测试订单创建。",
])
def test_chinese_negation_declares_no_test_intent(pass_text):
    body = f"PASS: {pass_text}\n{DOC_BODY}"
    parsed = delivery.parse_declared_tests(body)
    assert parsed["error"] is None, parsed
    assert parsed["commands"] == []
    assert delivery.declared_test_argv(body) is None
    # the whole completion gate stays open for a documentation-only contract
    assert delivery.evaluate_completion(body, None)["gate"] == "no_declared_test"


def test_real_order_t_39c11416_pass_is_no_longer_misjudged():
    body = (
        "PASS: 5) 交付完整报告docs/operations/pending-native-order-outcome-attribution-v1.md，"
        "git diff --check=0并发布MAIN。6) 不创建测试订单、不新增付费、"
        "不调用模型API、不重复处理已链接订单。\n"
        "allowed_paths=docs/operations/pending-native-order-outcome-attribution-v1.md\n"
        "publish=MAIN\n"
    )
    parsed = delivery.parse_declared_tests(body)
    assert parsed["error"] is None, parsed
    assert parsed["commands"] == []


def test_negation_in_one_clause_does_not_hide_a_real_requirement():
    body = (
        "PASS: 本单无需测试说明，但回归测试必须通过。\n"
        f"{DOC_BODY}"
    )
    parsed = delivery.parse_declared_tests(body)
    assert parsed["error"] == "missing_test_verifier", parsed
    assert parsed["commands"] == []


def test_negation_cannot_hide_test_allowed_paths():
    # allowed_paths is the second, independent test requirement.
    body = "PASS: 不创建测试订单。\nallowed_paths=tests/test_a.py\n"
    parsed = delivery.parse_declared_tests(body)
    assert parsed["error"] == "missing_test_verifier", parsed
    assert parsed["commands"] == []


# --- 2. Test intent: still forced -----------------------------------------


@pytest.mark.parametrize("pass_text", [
    "回归测试必须通过。",
    "测试结果记录在案。",
    "不得跳过测试。",
    "不得省略测试。",
    "测试覆盖率达到阈值。",
    "运行测试并返回证据。",
    "执行测试，0失败0跳过。",
    "单元测试全部通过。",
    "0/0负向测试，调用数0。",
    "测试",  # bare mention stays fail-closed
])
def test_chinese_test_intent_still_requires_a_verifier(pass_text):
    body = f"PASS: {pass_text}\n{DOC_BODY}"
    parsed = delivery.parse_declared_tests(body)
    assert parsed["error"] == "missing_test_verifier", parsed
    assert parsed["commands"] == []
    with pytest.raises(delivery.DeliveryEvidenceError) as err:
        delivery.evaluate_completion(body, None)
    assert err.value.code == "missing_test_verifier"


@pytest.mark.parametrize("pass_text", [
    "PASS: tests pass\n",
    "PASS: vitest is the project runner; tests are required\n",
])
def test_english_test_intent_is_unchanged(pass_text):
    body = f"{pass_text}allowed_paths=scripts/a.test.mjs\n"
    parsed = delivery.parse_declared_tests(body)
    assert parsed["error"] == "missing_test_verifier", parsed
    assert parsed["commands"] == []


# --- 3. Real test requirement: still enforced -----------------------------


def test_declared_verifier_with_negated_prose_still_runs(tmp_path: Path):
    root = tmp_path / "ws"
    (root / "tests").mkdir(parents=True)
    (root / "tests" / "test_ok.py").write_text(
        "def test_ok():\n    assert 1 + 1 == 2\n", encoding="utf-8"
    )
    body = (
        "PASS: 不创建测试订单；执行 python3 tests/test_ok.py\n"
        "allowed_paths=tests/test_ok.py\n"
    )
    parsed = delivery.parse_declared_tests(body)
    assert parsed["error"] is None, parsed
    assert parsed["commands"] == [["python3", "tests/test_ok.py"]]

    result = delivery.evaluate_completion(body, str(root))
    assert result["gate"] == "passed"
    assert result["command"] == ["python3", "tests/test_ok.py"]


def test_real_failing_requirement_is_still_a_verdict(tmp_path: Path):
    root = tmp_path / "ws"
    (root / "tests").mkdir(parents=True)
    (root / "tests" / "test_bad.py").write_text(
        "def test_bad():\n    assert 1 + 1 == 3\n", encoding="utf-8"
    )
    body = (
        "PASS: 无需其他测试，执行 python3 tests/test_bad.py\n"
        "allowed_paths=tests/test_bad.py\n"
    )
    with pytest.raises(delivery.DeliveryEvidenceError) as err:
        delivery.evaluate_completion(body, str(root))
    assert err.value.code == "tests_failed"


def test_explicit_node_verifier_contract_is_unchanged():
    body = (
        "PASS: 沿现有PR #2126分支安全同步；执行 "
        "node --test scripts/arova-b05-formal-dispatcher-v0.test.mjs，0失败0跳过；"
        "不得合并、部署、创建第二PR。\n"
        "allowed_paths=scripts/arova-b05-formal-dispatcher-v0.test.mjs\n"
        "publish=MAIN\n"
    )
    parsed = delivery.parse_declared_tests(body)
    assert parsed["error"] is None, parsed
    assert parsed["commands"] and parsed["commands"][0][:3] == [
        "node", "--experimental-strip-types", "--test",
    ]
