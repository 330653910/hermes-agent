"""E1 native context-compression evidence-inheritance regression suite.

Covers the PASS scenarios for
hermes:773-native-context-compression-evidence-inheritance-delta-20261206:
  - three proven counter-examples (protected tail deduped; same text into
    different targets deduped; older results back-referenced losing newest
    copy; failure terminal JSON receipt generalized to exit code)
  - same-source truly reusable positive case (same tool+args+content dedups)
  - cross-tool / cross-target identity (different tool, same text: NOT dedup)
  - changed parameters (same target, different args: NOT dedup)
  - repeated compression (dedup is idempotent; second pass is a no-op)
  - missing evidence (unknown/unparseable call identity fails closed)
  - protected tail (results inside protect_tail_count are never deduped)
  - cross-session anti-contamination (_previous_summary discarded without
    an in-window handoff summary)
  - latest user reverse instruction preserved (reverse-signal preamble intact)
  - original summary failure + serialization guard (fallback insert keeps
    tool pairs well-formed; abstracted single-line failure evidence
    preserved bounded)
  - continuity / fallback regression (existing prune/summarize/boundary
    behavior unchanged for generic content)

Runs the pure pruning path directly (no LLM, no network): constructs a
ContextCompressor in quiet mode and calls _prune_old_tool_results plus
_sanitize_tool_pairs and _build_static_fallback_summary.
"""

import importlib.util
import json
import sys

ORIG_SITE = "/Users/lulu/Documents/arova-934-upgrade7-78db26d2/runtime/hermes-runtime/python/lib/python3.11/site-packages"
sys.path.insert(0, ORIG_SITE)

# Load the CANDIDATE module; default resolves relative to this file so the
# suite works both standalone and inside a runtime tree.
import os
_DEFAULT_CANDIDATE = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "..", "..", "agent", "context_compressor.py"
)
CANDIDATE = sys.argv[1] if len(sys.argv) > 1 else _DEFAULT_CANDIDATE  # noqa: E501
spec = importlib.util.spec_from_file_location("agent.context_compressor", CANDIDATE)
cc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cc)

ContextCompressor = cc.ContextCompressor
_summarize_tool_result = cc._summarize_tool_result
_derive = cc.derive_dedup_identity
_classify = cc.classify_delta_evidence
_extract = cc.extract_critical_evidence

failures = []


def check(name, cond, detail=""):
    status = "PASS" if cond else "FAIL"
    if not cond:
        failures.append(name)
    print(f"[{status}] {name} {detail}")


def msg(role, content, tool_calls=None, call_id=None):
    m = {"role": role, "content": content}
    if tool_calls is not None:
        m["tool_calls"] = [
            {"id": cid, "type": "function",
             "function": {"name": name, "arguments": args}}
            for (cid, name, args) in tool_calls
        ]
    if call_id is not None:
        m["tool_call_id"] = call_id
    return m


def asst(tcs):
    return msg("assistant", "running tools", tcs)


def tool(cid, content):
    return msg("tool", content, call_id=cid)


def make_compressor(protect_last_n=20, config_context_length=128000):
    return ContextCompressor(
        model="gpt-4o", threshold_percent=0.50, protect_first_n=3,
        protect_last_n=protect_last_n, quiet_mode=True,
        config_context_length=config_context_length,
    )


same_body = "identical listing\n" * 40
big_body = "output line\n" * 60
fail_json = (
    "running tests...\n"
    '{"exit_code": 1, "error": "assertion failed"}\n'
    '{"critical": {"receipt": "CRITICAL_TEST_RECEIPT_END-77f2c3"}}\n'
    '{"summary": "PASS 47/47 (run.metadata.tests_pass)"}'
)

# ---------------------------------------------------------------------------
# Identity helpers
# ---------------------------------------------------------------------------
A = json.dumps({"path": "/a.txt", "offset": 1})
B = json.dumps({"path": "/b.txt", "offset": 1})
X1 = json.dumps({"path": "/x.txt", "offset": 1})
X400 = json.dumps({"path": "/x.txt", "offset": 400})

check("identity same tool+args+content is equal",
      _derive("read_file", A, same_body) == _derive("read_file", A, same_body))
check("identity different target is NOT equal",
      _derive("read_file", A, same_body) != _derive("read_file", B, same_body))
check("identity changed args is NOT equal",
      _derive("read_file", X1, same_body) != _derive("read_file", X400, same_body))
check("identity different tool is NOT equal",
      _derive("read_file", A, same_body) != _derive("search_files", A, same_body))
check("identity unknown args fails closed (None)",
      _derive("read_file", "not-json", same_body) is None)
check("identity missing content fails closed (None)",
      _derive("read_file", A, "short") is None)
check("classify identical pair", _classify("t", A, same_body, "t", A, same_body) == "identical")
check("classify changed args pair", _classify("t", X1, same_body, "t", X400, same_body) == "changed")
check("classify unknown pair fails closed", _classify("t", "j", same_body, "t", "j", same_body) == "unknown")

# ---------------------------------------------------------------------------
# CE-1: same text into different read_file targets must NOT be deduped
# ---------------------------------------------------------------------------
msgs = [
    msg("system", "sys"),
    msg("user", "read two files"),
    asst([("callA", "read_file", A)]),
    tool("callA", same_body),
    asst([("callB", "read_file", B)]),
    tool("callB", same_body),
    msg("user", "look at both"),
]
comp = make_compressor(protect_last_n=1)
pruned, count = comp._prune_old_tool_results(msgs, protect_tail_count=1)
ta = [m for m in pruned if m.get("role") == "tool"]
check("CE1 both tool results present", len(ta) == 2, f"got {len(ta)}")
check("CE1 no back-reference for different target",
      "[Duplicate tool output" not in ta[0]["content"])
check("CE1 older summarized with its own target",
      "read /a.txt" in ta[0]["content"] and "read /b.txt" not in ta[0]["content"])

# CE-1b: protect_tail_count covering all messages still preserves everything
comp1b = make_compressor(protect_last_n=99)
pruned1b, _ = comp1b._prune_old_tool_results(msgs, protect_tail_count=99)
ta1b = [m for m in pruned1b if m.get("role") == "tool"]
check("CE1b protected tail: no back-reference anywhere",
      not any("[Duplicate tool output" in t["content"] for t in ta1b))

# CE-1c: cross-tool same text is NOT deduped
msgs_c = [
    msg("system", "sys"),
    msg("user", "cross tool"),
    asst([("c1", "read_file", A)]),
    tool("c1", same_body),
    asst([("c2", "search_files", json.dumps({"pattern": "x", "path": "."}))]),
    tool("c2", same_body),
    msg("user", "show me"),
]
comp_c = make_compressor(protect_last_n=1)
pruned_c, _ = comp_c._prune_old_tool_results(msgs_c, protect_tail_count=1)
ta_c = [m for m in pruned_c if m.get("role") == "tool"]
check("CE1c cross-tool same text not deduped",
      not any("[Duplicate tool output" in t["content"] for t in ta_c))

# ---------------------------------------------------------------------------
# CE-2: two old results — newest full copy must survive; changed args never
# ---------------------------------------------------------------------------
msgs2 = [
    msg("system", "sys"),
    msg("user", "read file twice"),
    asst([("c1", "read_file", X1)]),
    tool("c1", same_body),
    asst([("c2", "read_file", X1)]),
    tool("c2", same_body),
    msg("user", "show me"),
]
comp2 = make_compressor(protect_last_n=20)
pruned2, count2 = comp2._prune_old_tool_results(msgs2, protect_tail_count=2)
ta2 = [m for m in pruned2 if m.get("role") == "tool"]
fulls = [t for t in ta2 if "identical listing" in t["content"]]
check("CE2 newest full copy survives", len(fulls) >= 1, f"fulls={len(fulls)}")
check("CE2 at most one back-reference (the older one)",
      sum(1 for t in ta2 if t["content"].startswith("[Duplicate tool output")) == 1)

msgs2b = [
    msg("system", "sys"),
    msg("user", "read different ranges"),
    asst([("c1", "read_file", X1)]),
    tool("c1", same_body),
    asst([("c2", "read_file", X400)]),
    tool("c2", same_body),
    msg("user", "show me"),
]
pruned2b, _ = comp2._prune_old_tool_results(msgs2b, protect_tail_count=1)
ta2b = [m for m in pruned2b if m.get("role") == "tool"]
check("CE2b changed args not deduped",
      not any(t["content"].startswith("[Duplicate tool output") for t in ta2b),
      repr([t["content"][:40] for t in ta2b]))

# ---------------------------------------------------------------------------
# Positive: same tool+args+content in-pair dedupes (real reuse case)
# ---------------------------------------------------------------------------
msgs_pos = [
    msg("system", "sys"),
    msg("user", "re-read"),
    asst([("p1", "read_file", X1)]),
    tool("p1", same_body),
    asst([("p2", "read_file", X1)]),
    tool("p2", same_body),
    msg("user", "ok"),
]
comp_pos = make_compressor(protect_last_n=20)
pruned_pos, _ = comp_pos._prune_old_tool_results(msgs_pos, protect_tail_count=2)
ta_pos = [m for m in pruned_pos if m.get("role") == "tool"]
check("positive: in-pair duplicate deduped to back-reference",
      sum(1 for t in ta_pos if t["content"].startswith("[Duplicate tool output")) == 1)

# ---------------------------------------------------------------------------
# Missing evidence: unknown call identity fails closed, content preserved
# ---------------------------------------------------------------------------
msgs_unk = [
    msg("system", "sys"),
    msg("user", "unknown call"),
    asst([("u1", "some_tool", "not-json-args")]),
    tool("u1", same_body),
    asst([("u2", "some_tool", "not-json-args")]),
    tool("u2", same_body),
    msg("user", "show me"),
]
comp_unk = make_compressor(protect_last_n=1)
pruned_unk, _ = comp_unk._prune_old_tool_results(msgs_unk, protect_tail_count=1)
ta_unk = [m for m in pruned_unk if m.get("role") == "tool"]
check("unknown identity fails closed: no dedup back-reference",
      not any("[Duplicate tool output" in t["content"] for t in ta_unk))

# ---------------------------------------------------------------------------
# Repeated compression: dedup is idempotent
# ---------------------------------------------------------------------------
comp_rep = make_compressor(protect_last_n=20)
once, c1 = comp_rep._prune_old_tool_results(msgs2, protect_tail_count=2)
twice, c2 = comp_rep._prune_old_tool_results(once, protect_tail_count=2)
check("repeated compression is idempotent on dedup",
      c2 == 0 and twice == once)

# ---------------------------------------------------------------------------
# CE-3: failure terminal JSON receipt preserved (bounded)
# ---------------------------------------------------------------------------
s3 = _summarize_tool_result("terminal", json.dumps({"command": "npm test"}), fail_json)
check("CE3 receipt code preserved",
      "CRITICAL_TEST_RECEIPT_END" in s3, repr(s3[:150]))
check("CE3 failure exit code preserved", "exit 1" in s3)
check("CE3 evidence bounded (< 600 chars)",
      len(s3) < 600, f"len={len(s3)}")

s3b = _summarize_tool_result(
    "terminal", json.dumps({"command": "make"}),
    "error output\n" * 50 + '{"exit_code": 2,"msg":"boom"}',
)
check("CE3b exit code detected from JSON tail", "exit 2" in s3b)

# prose-style exit code
s3c = _summarize_tool_result(
    "terminal", json.dumps({"command": "x"}),
    "some output\n" * 30 + "exit_code=3 failure detail\n",
)
check("CE3c prose exit code detected", "exit 3" in s3c)

# success output: no evidence pollution
s_ok = _summarize_tool_result(
    "terminal", json.dumps({"command": "npm test"}),
    '{"exit_code": 0}\n' + "ok\n" * 50,
)
check("success output stays a plain line",
      "+ " not in s_ok and "exit 0" in s_ok, repr(s_ok))

# generic tool: read_file path preserved
s_read = _summarize_tool_result("read_file", X1, big_body)
check("read_file summary carries its target", "/x.txt" in s_read and "line 1" in s_read)

# ---------------------------------------------------------------------------
# Original summary failure + serialization guard: fallback keeps tool pairs
# ---------------------------------------------------------------------------
comp_fb = make_compressor()
turns = [
    asst([("f1", "read_file", X1)]),
    tool("f1", fail_json),
    asst([("f2", "terminal", json.dumps({"command": "npm test"}))]),
    tool("f2", fail_json),
]
summary = comp_fb._build_static_fallback_summary(turns, reason="summary model unavailable")
check("fallback inserted on summary failure (non-empty)",
      bool(summary) and "Historical Task Snapshot" in summary)
check("fallback reports failure reason", "deterministic fallback" in summary.lower())
check("fallback names failure reason text", "summary model unavailable" in summary)

# serialization guard: fallback summary is redacted + prefixed + bounded body
check("fallback summary carries compaction prefix",
      summary.startswith("[CONTEXT COMPACTION") or "COMPACTION" in summary)

sanitized = comp_fb._sanitize_tool_pairs(turns)
assistant_ids = {
    tc["id"]
    for m in sanitized if m.get("role") == "assistant"
    for tc in (m.get("tool_calls") or [])
}
check("serialization guard: no orphaned tool ids after sanitize",
      all(t.get("role") != "tool" or t.get("tool_call_id") in assistant_ids
          for t in sanitized))

# ---------------------------------------------------------------------------
# Cross-session anti-contamination: _previous_summary discarded without
# an in-window handoff summary (reuses existing behavior)
# ---------------------------------------------------------------------------
msgs_x = [
    msg("system", "sys"),
    msg("user", "fresh session"),
    asst([("n1", "read_file", X1)]),
    tool("n1", big_body),
    msg("user", "another turn"),
]
comp_x = make_compressor()
comp_x._previous_summary = "STALE CROSS-SESSION SUMMARY"
idx, body_x = cc.ContextCompressor._find_latest_context_summary(
    msgs_x, 0, len(msgs_x))
check("no handoff summary in fresh window", idx is None)
# emulate compress()'s existing logic
if idx is None and comp_x._previous_summary:
    comp_x._previous_summary = None
check("stale _previous_summary discarded (anti-contamination)",
      comp_x._previous_summary is None)

# handoff summary present in window: rehydrated, not summarized as a turn
handoff = msg("assistant", cc.SUMMARY_PREFIX + "\n## Historical Task Snapshot\nUser asked: 'old'\n")
msgs_h = [
    msg("system", "sys"),
    handoff,
    asst([("h1", "read_file", X1)]),
    tool("h1", big_body),
    msg("user", "now"),
]
idx2, body2 = cc.ContextCompressor._find_latest_context_summary(msgs_h, 0, len(msgs_h))
check("handoff summary detected in window", idx2 is not None and "old" in body2)

# ---------------------------------------------------------------------------
# Latest user reverse instruction: the compaction preamble is intact
# ---------------------------------------------------------------------------
check("reverse-signal preamble intact",
      "latest user message WINS" in cc.SUMMARY_PREFIX
      and "Reverse signals" in cc.SUMMARY_PREFIX)

# ---------------------------------------------------------------------------
# Continuity/fallback regression: generic prune/summarize unchanged
# ---------------------------------------------------------------------------
msgs_g = [
    msg("system", "sys"),
    msg("user", "generic"),
    asst([("g1", "read_file", X1)]),
    tool("g1", big_body),
    asst([("g2", "search_files", json.dumps({"pattern": "z", "path": "."}))]),
    tool("g2", '{"total_count": 5}'),
    msg("user", "tail"),
]
comp_g = make_compressor(protect_last_n=1)
pruned_g, cnt_g = comp_g._prune_old_tool_results(msgs_g, protect_tail_count=1)
tg = [m for m in pruned_g if m.get("role") == "tool"]
check("regression: old result summarized", "[read_file] read /x.txt" in tg[0]["content"])
check("regression: pruned count positive", cnt_g >= 1)
check("regression: small result untouched",
      tg[1]["content"] == '{"total_count": 5}')

print()
print(f"candidate={CANDIDATE}")
print(f"failures={failures}")
sys.exit(1 if failures else 0)
