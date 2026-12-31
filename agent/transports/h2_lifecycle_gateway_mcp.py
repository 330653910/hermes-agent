
"""H2-only explicit MCP signatures for the existing Hermes native Kanban."""
import json
import sys
sys.path.insert(0, "/Users/lulu/.hermes/hermes-agent")
import os
from mcp.server.fastmcp import FastMCP
from model_tools import handle_function_call

os.environ.setdefault("HERMES_QUIET", "1")
os.environ.setdefault("HERMES_REDACT_SECRETS", "true")
server = FastMCP("hermes-tools")

def _call(name: str, payload: dict) -> str:
    task = os.environ.get("HERMES_KANBAN_TASK")
    run = os.environ.get("HERMES_KANBAN_RUN_ID")
    board = os.environ.get("HERMES_KANBAN_DB")
    if not task or not run or not board or payload.get("task_id") != task:
        return json.dumps({"error": "H2_CALLBACK_TASK_SCOPE_INVALID"})
    # Use the original authenticated upstream Kanban handler, not a
    # substitute state machine or a direct DB mutation.
    return handle_function_call(name, payload)

@server.tool(name="kanban_complete")
def kanban_complete(task_id: str, summary: str, result: str) -> str:
    return _call("kanban_complete", {
        "task_id": task_id, "summary": summary, "result": result
    })

@server.tool(name="kanban_block")
def kanban_block(task_id: str, reason: str) -> str:
    return _call("kanban_block", {"task_id": task_id, "reason": reason})

@server.tool(name="kanban_heartbeat")
def kanban_heartbeat(task_id: str, note: str = "") -> str:
    return _call("kanban_heartbeat", {"task_id": task_id, "note": note})

@server.tool(name="kanban_show")
def kanban_show(task_id: str) -> str:
    return _call("kanban_show", {"task_id": task_id})

if __name__ == "__main__":
    server.run()
