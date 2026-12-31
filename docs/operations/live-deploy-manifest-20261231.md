# Live 部署清单 2026-12-31（B0.5 版本化部署第一步：记账）

- **快照提交**：本提交（local-only，永不 push —— 本仓 origin 为外部上游，禁止接收施工内容）
- **基线 HEAD**：632094deac（B0.5 runtime infra snapshot 20261231）
- **背景**：Owner 2026-12-31 审计 P1-4「运行库与版本化部署差异」纠偏；7 个运行时修复文件此前只存在于工作区、无版本记录，存在被误 reset 丢失的风险。
- **语法核验**：7 文件 `py_compile` 全 OK。
- **测试核验**：`tests/hermes_cli/test_elastic_concurrency_controller.py` + `tests/gateway/test_kanban_watchers_mixin.py` = 50/50 passed。

## 收编文件（7 个，+1110/−44）

| 文件 | 性质 |
|---|---|
| `gateway/kanban_watchers.py` | 派工容量/池资格判定运行时修复（+435，含弹性并发接线） |
| `hermes_cli/kanban_db.py` | 解阻/claim 前置门等 DB 层运行时修复（+175） |
| `hermes_cli/elastic_concurrency.py` | 弹性并发控制器（+60） |
| `tests/hermes_cli/test_elastic_concurrency_controller.py` | 上述控制器回归（+337） |
| `hermes_cli/resource_eligibility.py` | 资源资格判定（+54） |
| `tests/hermes_cli/test_kanban_resource_watch_persist.py` | 资源台账持久化回归（+16） |
| `agent/copilot_acp_client.py` | ACP 客户端运行时修复（+77） |

## 归档说明

57 个未跟踪的 `*.bak-*` / `*.before-*` / `*.pre-*` 手工备份文件已归拢至 `backups/`（未删除，保留全部历史）；`COMPANY-RULES.md`、`.install_method`、日志文件保持原位。

## 后续动作（需 Owner 窗口）

1. 等在飞 Run 清零后重启网关，使本提交内容真正加载进 dispatcher 长驻进程。
2. 顺手 `hermes gateway start` 修正 launchd 服务（当前为手工进程，服务定义 stale）。
3. 版本指纹+启动核验+一键回滚机制可另行登记合同派单施工。
