"""Publish-gate / BOUNDARY conflict guard and CAS-guarded PASS amendment.

Regression for native order t_067cbf9e (Runs 2128-2172): the intake contract
footer declared ``publish=MAIN`` while PASS/BOUNDARY explicitly forbade
merging or deploying. The completion gate therefore demanded a boundary
violation to satisfy MAIN containment. The gate now fails closed with
``publish_contract_conflict``; an explicit ``publish=PR`` declaration written
into PASS through the CAS-guarded native contract amendment resolves the
conflict to branch delivery without weakening the publish check.
"""

from __future__ import annotations

import pytest

from hermes_cli import kanban_delivery as delivery


CONFLICTING_BODY = (
    "PASS: 沿现有PR #2126分支安全同步；执行 node --test scripts/a.test.mjs，"
    "0失败0跳过；git diff --check=0；PR #2126 Actions validate全绿。"
    "不得合并、部署、创建第二PR或修改PR #2124。\n"
    "BOUNDARY: 禁止修改生产源码、Gateway、Worker运行逻辑、资源池、Profile、"
    "Provider、凭据、Keychain、SQLite或生产配置；禁止恢复旧dispatcher、"
    "创建第二PR、合并或部署。\n"
    "allowed_paths=scripts/arova-b05-formal-dispatcher-v0.test.mjs\n"
    "publish=MAIN\n"
)


# --- gate conflict detection -----------------------------------------------


def test_real_t_067cbf9e_body_is_detected_as_publish_conflict():
    assert delivery.publish_requirement(CONFLICTING_BODY) == "MAIN"
    assert delivery.publish_contract_conflict(CONFLICTING_BODY) is True
    with pytest.raises(delivery.DeliveryEvidenceError) as err:
        delivery.evaluate_completion(CONFLICTING_BODY, None)
    assert err.value.code == "publish_contract_conflict"


def test_cas_amended_pass_publish_pr_resolves_conflict_without_weakening_gate():
    amended_pass = (
        "PASS: 沿现有PR #2126分支安全同步；执行 node --test scripts/a.test.mjs，"
        "0失败0跳过；git diff --check=0；PR #2126 Actions validate全绿。"
        "不得合并、部署、创建第二PR或修改PR #2124；"
        "合同发布边界修订：publish=PR（分支交付，不合并、不部署）。\n"
    )
    body = CONFLICTING_BODY.replace(CONFLICTING_BODY.splitlines()[0], amended_pass.strip())
    assert delivery.publish_requirement(body) == "PR"
    assert delivery.publish_contract_conflict(body) is False
    parsed = delivery.parse_declared_tests(body)
    assert parsed["error"] is None
    assert parsed["commands"] == [
        ["node", "--experimental-strip-types", "--test", "scripts/a.test.mjs"]
    ]
    # Branch delivery still requires an actually pushed commit.
    assert delivery.check_publish(None, "PR")["status"] == "skipped_no_workspace"


def test_publish_main_without_no_merge_no_deploy_is_not_a_conflict():
    body = (
        "PASS: 交付完整报告docs/operations/report.md，git diff --check=0并发布MAIN。"
        "6) 不创建测试订单、不新增付费、不调用模型API。\n"
        "allowed_paths=docs/operations/report.md\n"
        "publish=MAIN\n"
    )
    assert delivery.publish_requirement(body) == "MAIN"
    assert delivery.publish_contract_conflict(body) is False
    assert delivery.parse_declared_tests(body)["error"] is None


def test_readonly_review_with_no_pr_merge_is_not_a_conflict():
    body = (
        "BOUNDARY: 只读独立源码审查与测试证据核验；不修改源码、不改配置、"
        "不重启或部署、不合并 PR、不触碰凭据/客户数据。\n"
        "publish=MAIN\n"
    )
    assert delivery.publish_contract_conflict(body) is False


@pytest.mark.parametrize("pass_text", [
    "PASS: 不得合并、部署、创建第二PR。\n",
    "PASS: 禁止合并或部署。\n",
    "PASS: 严禁合并及部署。\n",
    "PASS: Must not merge or deploy.\n",
])
def test_conflict_patterns_fail_closed(pass_text):
    body = f"{pass_text}publish=MAIN\n"
    assert delivery.publish_contract_conflict(body) is True


def test_pass_declared_main_cannot_override_the_conflict():
    body = (
        "PASS: 不得合并、部署；合同发布边界 publish=MAIN。\n"
        "publish=MAIN\n"
    )
    assert delivery.publish_contract_conflict(body) is True
    with pytest.raises(delivery.DeliveryEvidenceError) as err:
        delivery.evaluate_completion(body, None)
    assert err.value.code == "publish_contract_conflict"


def test_effective_contract_resolves_one_publish_value():
    """Footer and PASS must not leave two competing effective publish readings."""
    assert delivery.effective_contract(CONFLICTING_BODY)["publish"] == "MAIN"
    amended_pass = (
        "PASS: 不得合并、部署；合同发布边界修订：publish=PR（分支交付，不合并、不部署）。\n"
        "publish=MAIN\n"
    )
    assert delivery.effective_contract(amended_pass)["publish"] == "PR"
    assert delivery.publish_requirement(amended_pass) == "PR"
    assert delivery.effective_contract("BOUNDARY: 只读\n").get("publish") in (None, "")


def test_pr_without_amendment_needs_pushed_branch(tmp_path):
    body = (
        "PASS: 不得合并、部署；执行 node --test scripts/a.test.mjs\n"
        "allowed_paths=scripts/a.test.mjs\n"
        "publish=PR\n"
    )
    ws = tmp_path / "ws"
    ws.mkdir()
    assert delivery.check_publish(str(ws), delivery.publish_requirement(body))["status"] == (
        "skipped_not_a_repo"
    )
