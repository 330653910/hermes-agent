"""Native delivery acceptance for kanban completion.

A worker writes ``kanban_complete`` itself. Nothing in the native chain
independently checks that the card's own PASS clause was really satisfied,
so a card could close on prose alone. This module closes that gap with the
thinnest mechanism available: the contract text *is* the acceptance test.

If the card body declares a runnable test (its PASS line names a test
file, or its allowed paths are test files), completion verifies that exact
declared command inside the task workspace and refuses to close the card
unless the runner reports executed, passing tests. A recent PASS may be
reused only for the same contract, exact HEAD, tracked/untracked workspace
delta, command, runtime and installed dependency fingerprint. Dynamic
integration/live/e2e/smoke tests are never cached. Evidence is process-local
and expires; no database or sidecar state is written. The refusal is returned
to the worker as a tool error while the card is still in flight, so the
worker repairs the real cause in the same run instead of burning a retry
window.

Design constraints (deliberate):

* No new process, service, scheduler or state file. This runs inside the
  completing worker's own call, against its own workspace.
* No arbitrary command execution: the argv is assembled from validated
  tokens (``node --test <safe test paths>`` / a test file for python), not
  from a model-supplied string.
* Reuse only a short-lived in-process PASS with an exact contract,
  HEAD, worktree, command and runtime/dependency fingerprint. Dynamic test
  scopes are always rerun. No SQLite, sidecar or other persistent cache.
* No time-based retry accounting. A card that cannot pass its own PASS clause
  is not "retried after N minutes"; the worker must fix it now, and
  the native consecutive-failure counter is what bounds repeated attempts.
* Fail *open* on infrastructure gaps (no workspace, no runnable runtime,
  no declared test) and record that decision in an audit event. Fail
  *closed* only on a test that actually ran and failed.

Deployment-type dir tasks (an install/deployment-only order whose
workspace is an empty directory) resolve their declared test against a
trusted source checkout instead of the empty workspace: the source root
and its git HEAD are recorded so the acceptance evidence is verifiable.
Normal source-code orders keep their original cwd unchanged.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
import tempfile
from collections import OrderedDict
import time
import json
import hashlib
from pathlib import Path
from typing import Iterable, Optional, Sequence

# --- contract parsing ------------------------------------------------------

# A contract line is ``KEY: value`` or ``key=value``. B0 orders use both.
_KEY_LINE = re.compile(r"^([A-Za-z][A-Za-z0-9_]{0,40})\s*[:=]\s?(.*)$")

_SAFE_REL = re.compile(r"^[A-Za-z0-9_-][A-Za-z0-9._/-]*$")


def _safe_rel(path: str) -> bool:
    if not _SAFE_REL.match(path or ""):
        return False
    parts = [p for p in path.split("/") if p]
    return bool(parts) and all(p not in (".", "..") for p in parts)


_NODE_TEST = re.compile(
    r"(?:^|[./_-])(?:test[._-][^/]+|[^/]+[._-](?:test|spec))\.(?:mjs|cjs|js|mts|cts|ts)$"
)
_PY_TEST = re.compile(r"(?:^|/)(?:test_[^/]+|[^/]+\.test)\.py$")
_VITEST_TEST = re.compile(r"(?:^|/)[^/]+\.(?:test|spec)\.(?:[cm]?[jt]sx?)$")

_VITEST_FLAGS = frozenset({
    "--no-cache",
    "--run",
    "--isolate",
    "--no-isolate",
    "--no-file-parallelism",
    "--file-parallelism",
    "--silent",
    "--disable-console-intercept",
    "--no-color",
    "--watch=false",
})

_SHELL_UNSAFE = re.compile(r"[`$&|<>]|&&|\|\||\$\(")

# Bounded opt-in test environment declarations. A card may name ONLY these
# exact AROVA_* tokens in PASS; arbitrary environment assignments remain a
# fail-closed error so the fixed minimal test env cannot be widened silently.
_DECLARED_OPT_IN_ENV = {"AROVA_REAL_SANDBOX_PROBE": "1"}
_AROVA_ENV_ASSIGNMENT = re.compile(
    r"(?<![A-Za-z0-9_])(AROVA_[A-Z0-9_]*)=([^\s;；，,。]+)"
)

_UNSUPPORTED_VERIFIER_PATTERNS = (
    (re.compile(r"(?i)(?<![\w-])(?:jest|mocha|ava|tap|cypress|playwright)(?:\s+\S+)?\b"),
     "unsupported test verifier"),
    (re.compile(r"(?i)(?<![\w-])(?:npm|pnpm|yarn|bun)\s+(?:run\s+)?test\b"),
     "package-manager test scripts are not an explicit verifier"),
    (re.compile(r"(?i)(?<![\w-])(?:npx|npm|pnpm|yarn|bun)\s+(?:exec\s+)?vitest\b"),
     "vitest must resolve from the workspace, not npx/package managers"),
    (re.compile(r"(?i)(?<![\w-])(?:go|cargo)\s+test\b"),
     "unsupported test verifier"),
    (re.compile(r"(?<![\w-])node\s+[A-Za-z0-9._/-]+\.(?:[cm]?[jt]sx?)\b"),
     "node test declarations must use `node --test <test files>`"),
)

_TEST_INTENT = re.compile(
    r"(?i)(?<![\w-])(?:vitest|pytest|jest|mocha|unittest|node\s+--test)\b"
    r"|\btests?\b"
)

# Chinese ``测试`` is handled separately from the lexical scan above: a bare
# mention of the word must not force a verifier. ``不创建测试订单`` (t_39c11416
# Run 1923) is a prohibition on creating orders, not a test requirement, and
# blocking on it made an already-delivered card uncompletable. Negation is
# evaluated clause by clause so one negated mention never hides a real
# requirement in the same sentence, and any clause that is not recognised as
# negated still counts as intent (fail closed, never fail open).
_CN_TEST_WORD = re.compile(r"测试")
_CN_CLAUSE = re.compile(r"[，。；;\n、（）()：:！!？?]")
_CN_TEST_NEGATION = re.compile(
    r"(?:"
    # 不 + denial verb + 测试: 不测试 / 不涉及测试 / 不需要测试 / 不创建测试订单 ...
    r"不(?:测试|涉及(?:任何)?测试|需要(?:任何)?测试|必测试|须测试|用测试|"
    r"做(?:任何)?测试|跑(?:任何)?测试|运行(?:任何)?测试|执行(?:任何)?测试|"
    r"提供(?:任何)?测试|含(?:任何)?测试|包含(?:任何)?测试|算(?:作)?测试|"
    r"新增(?:任何)?测试|新建(?:任何)?测试|生成(?:任何)?测试|添加(?:任何)?测试|"
    r"创建(?:任何)?测试|修改(?:任何)?测试|动(?:任何)?测试|"
    r"写(?:任何)?测试|改(?:任何)?测试|单独(?:地)?测试|额外(?:地)?测试|"
    r"另(?:外)?(?:做|加)?测试|强制(?:要)?测试|要求(?:提供|执行|运行)?测试|"
    r"允许(?:创建|新增|新建|生成|添加)?(?:任何)?测试|"
    r"进行(?:任何)?测试|开展(?:任何)?测试|再(?:做|跑|执行)?测试|来测试)"
    # 无 / 没有 / 未 + 测试 (…要求 / …覆盖 / …证据 stay negated)
    r"|无(?:需|须|需要|不必)?(?:进行|开展|执行|运行)?(?:任何|其他)?"
    r"(?:回归|单元|集成|端到端|冒烟|负向|正向|完整|自动化)?测试(?:要求|覆盖|证据|用例)?"
    r"|没有(?:任何|其他)?测试(?:要求|覆盖|证据|用例)?"
    r"|未(?:进行|开展|做|跑|执行|提供)?(?:任何|其他)?测试"
    r"|非测试"
    # explicit prohibitions of testing itself
    r"|(?:禁止|严禁|不准)(?:新增|创建|做|跑|运行|执行|提供|进行|开展|修改|写)?测试"
    # negation expressed after the noun
    r"|测试(?:无关|不需要|无需|不必|不做|不涉及|不强制|未覆盖)"
    r")"
)


def _cn_test_intent(text: str) -> bool:
    """True when a Chinese ``测试`` mention asserts a real test requirement.

    Every clause containing ``测试`` is inspected independently: a clause that
    is a recognised Chinese negation contributes no intent, any other clause
    does. A PASS made only of negated mentions therefore declares no test
    intent, while ``回归测试必须通过`` or a bare ``测试`` still does.
    """
    text = text or ""
    if _CN_TEST_WORD.search(text) is None:
        return False
    for clause in _CN_CLAUSE.split(text):
        if _CN_TEST_WORD.search(clause) is None:
            continue
        if _CN_TEST_NEGATION.search(clause) is not None:
            continue
        return True
    return False


def _test_intent_declared(text: str) -> bool:
    """Runner names, English ``test(s)`` and non-negated Chinese ``测试``."""
    return _TEST_INTENT.search(text or "") is not None or _cn_test_intent(text)

# Documentation-only delivery exemption. The exact case-sensitive marker
# NO_TESTS_REQUIRED is accepted only when the card's whole write domain is
# documentation and the marker carries a non-empty reason. Source, script and
# test paths never qualify, so the exemption cannot hide an executable change.
_DOCUMENTATION_EXTENSIONS = frozenset({
    ".md", ".mdx", ".markdown", ".rst", ".txt", ".adoc", ".asciidoc",
})
_NO_TESTS_REQUIRED = re.compile(r"(?<![\w-])NO_TESTS_REQUIRED(?![\w-])")
_NO_TESTS_REQUIRED_REASON = re.compile(r"[ \t]*(?:[:：=]\s*|\(\s*)([^)\n]*)")

_ANSI_ESCAPE = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]")


_UNUTEST_MODULE_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_./-]*$")
_UNUTEST_SELECTOR_RE = re.compile(r"^(-[A-Za-z][\w-]*|unittest)$")
_UNITTEST_FLAGS = frozenset({"-v", "-q", "-f", "-b", "-c"})
_PYTEST_FLAGS = frozenset({"-q", "-v"})
_MARKDOWN_CODE_SPAN = re.compile(
    r"[A-Za-z0-9_./:=+@#,\-]+(?:[ \t]+[A-Za-z0-9_./:=+@#,\-]+)*"
)
_MARKDOWN_PLACEHOLDER = re.compile(r"<[A-Za-z0-9_./-]+>")
_INLINE_TEST_COMMAND = re.compile(
    r"(?i)^\s*(?:/[A-Za-z0-9._/-]+/)?"
    r"(?:python3?|node|vitest|pytest|jest|mocha|ava|tap|cypress|playwright|unittest|npm|pnpm|yarn|bun|npx)\b"
)


def _strip_markdown_code_spans(text: str) -> str:
    """Normalize balanced inline Markdown wrappers without weakening checks.

    Only complete, delimiter-safe spans made of command-safe characters are
    considered Markdown formatting. A span that is documentation-only — a
    ``<placeholder>`` example, a nested ``PASS:`` example, or the bare
    ``python -m`` phrase — is removed so prose examples are not mistaken for
    executable declarations. Backticks glued into a shell token, unbalanced
    backticks and spans containing shell metacharacters (redirection, ``$``,
    ``;``, etc.) are left untouched so ``_SHELL_UNSAFE`` still rejects them.
    """
    text = text or ""
    if "`" not in text:
        return text
    out: list[str] = []
    size = len(text)
    i = 0
    while i < size:
        if text[i] != "`":
            out.append(text[i])
            i += 1
            continue
        end = text.find("`", i + 1)
        if end < 0:
            out.append(text[i:])
            break
        content = text[i + 1:end]
        before = text[i - 1] if i > 0 else ""
        after = text[end + 1] if end + 1 < size else ""
        prev_ok = (
            not before or before.isspace() or ord(before) > 127
            or before in "([{,;:=，。；：、"
        )
        next_ok = (
            not after or after.isspace() or ord(after) > 127
            or after in ".,;:!?)]}，。；：！？、）"
        )
        stripped = content.strip()
        placeholder_rest = _MARKDOWN_PLACEHOLDER.sub(" ", content).strip()
        has_placeholder = bool(_MARKDOWN_PLACEHOLDER.search(content))
        safe_plain = bool(content and _MARKDOWN_CODE_SPAN.fullmatch(content))
        safe_placeholder = (
            has_placeholder and bool(placeholder_rest)
            and "<" not in placeholder_rest and ">" not in placeholder_rest
            and bool(_MARKDOWN_CODE_SPAN.fullmatch(placeholder_rest))
        )
        # PASS clauses often include shell commands as diagnostic evidence
        # (for example plutil/launchctl). Those are not test declarations
        # and must not poison parsing of the actual, separately declared test.
        # Keep any inline span that starts with a supported or explicitly
        # unsupported test runner so shell metacharacters and unsupported
        # verifiers still fail closed. Other balanced inline spans are prose
        # examples only: remove them before argv parsing; they are never run.
        is_test_command = bool(_INLINE_TEST_COMMAND.match(stripped))
        # A non-runner inline span can still be an argument inside an already
        # declared test command (for example vitest run `touch ...`). Preserve
        # it in that context so the shell-safety gate rejects it. A semicolon,
        # newline or Chinese semicolon ends the preceding declaration.
        preceding_clause = re.split(r"[;；\n]", text[:i])[-1]
        inside_test_command = bool(re.search(
            r"(?i)(?<![A-Za-z0-9_./-])(?:vitest\s+run|node\s+--test|python3?)\b",
            preceding_clause,
        ))
        preserve_span = is_test_command or inside_test_command
        if (
            content
            and "`" not in content
            and "\n" not in content
            and prev_ok
            and next_ok
            and (safe_plain or safe_placeholder or not preserve_span)
        ):
            doc_only = (
                safe_placeholder
                or not preserve_span
                or stripped.startswith("PASS:")
                or bool(re.fullmatch(r"python3?[ \t]+-m", stripped))
            )
            out.append(" " if doc_only else content)
            i = end + 1
        else:
            out.append(text[i])
            i += 1
    return "".join(out)

def _is_node_test(path: str) -> bool:
    return _safe_rel(path) and bool(_NODE_TEST.search(path))


def _is_node_executable(token: str) -> bool:
    """An absolute path to a ``node`` executable (e.g. /usr/local/bin/node)."""
    return bool(re.fullmatch(r"/[A-Za-z0-9._/-]*/node\b", token))


def _is_python_test(path: str) -> bool:
    return _safe_rel(path) and bool(_PY_TEST.search(path))


def _is_vitest_test(path: str) -> bool:
    return _safe_rel(path) and bool(_VITEST_TEST.search(path))


def _looks_like_test_path(path: str) -> bool:
    return (
        _is_node_test(path)
        or _is_python_test(path)
        or _is_vitest_test(path)
    )


def contract_field(body: str, key: str) -> str:
    """Return the value of ``key`` in a B0-style contract body.

    Mirrors the historical order-intake rule: the separator is the first
    ``:`` or ``=`` that appears *after* the key, because contract prose often
    contains ``=`` later (``authority=false``). Searching for the first ``=``
    anywhere truncated GOAL/PASS and made valid orders look testless.
    """
    for line in (body or "").splitlines():
        if line.startswith(key + ":") or line.startswith(key + "="):
            rest = line[len(key) + 1 :]
            return rest.strip()
    return ""


def allowed_paths(body: str) -> list[str]:
    raw = contract_field(body, "allowed_paths")
    return [p.strip() for p in raw.split(",") if p.strip()]


def _arg_tokens(text: str) -> list[str]:
    """Tokenize the argument span after one declared command.

    Command arguments are validated token-by-token; this never feeds a
    shell. Full-width punctuation and non-ASCII prose terminate an argument
    span so prose after a declaration does not become part of argv.
    """
    tokens: list[str] = []
    for raw in (text or "").split():
        token = raw.strip("()[]{},.;:，。；;、")
        if not token:
            continue
        if token.casefold() in ("and", "then", "与", "和", "以及"):
            continue
        if ord(token[0]) > 127:
            break
        match = re.match(r"[A-Za-z0-9._/+=@:-]+", token)
        if not match:
            tokens.append(token)
            break
        prefix = match.group(0)
        rest = token[match.end():]
        tokens.append(prefix)
        if not rest:
            continue
        if ord(rest[0]) > 127 or rest[0] in "，。；、":
            break
        # Anything else glued to a token (quotes, globs, shell separators)
        # is rejected by the validators below rather than silently ignored.
        tokens.append(rest)
        break
    return tokens


def _python_file_no_ext(path: str) -> str:
    stem = path.rsplit("/", 1)[-1]
    if stem.endswith(".py"):
        stem = stem[:-3]
    return stem


def _resolve_unittest_module(module: str, allowed: Sequence[str]) -> Optional[str]:
    """Map a ``python3 -m unittest`` module name to exactly one allowed
    python test file. Fails closed on escapes, missing, ambiguous or
    non-declared modules. Bare names match the file stem uniquely among
    allowed python test files; slash-bearing names are file-path modules
    and must themselves be a declared test file."""
    if not module:
        return None
    if "\\" in module:
        return None
    if "/" in module:
        if not _safe_rel(module) or not _is_python_test(module):
            return None
        allowed_files = [p for p in allowed if _is_python_test(p)]
        if module not in allowed_files:
            return None
        return module
    stem = _python_file_no_ext(module)
    allowed_files = [p for p in allowed if _is_python_test(p)]
    if "." in module and "/" not in module:
        # dotted package notation (pkg.test_x) resolves to pkg/test_x.py
        dotted = module.replace(".", "/")
        candidates = [p for p in allowed_files if p.endswith(dotted + ".py")]
        if len(candidates) == 1:
            return candidates[0]
        return None
    matches = [p for p in allowed_files if _python_file_no_ext(p) == stem]
    if len(matches) != 1:
        return None
    return matches[0]


def _documentation_path(path: str) -> bool:
    """True only for a safe relative path in the supported docs whitelist."""
    if not _safe_rel(path):
        return False
    suffix = Path(path).suffix.lower()
    return suffix in _DOCUMENTATION_EXTENSIONS


def _no_tests_required_reasons(pass_text: str) -> Optional[list[str]]:
    """Reasons attached to every exact NO_TESTS_REQUIRED marker, if any.

    The marker is case-sensitive and must be followed by ``:``/``=`` or a
    parenthesized reason. A bare marker yields an empty reason so the caller
    can fail closed instead of treating the declaration as valid.
    """
    reasons: list[str] = []
    for marker in _NO_TESTS_REQUIRED.finditer(pass_text or ""):
        tail = (pass_text or "")[marker.end():]
        match = _NO_TESTS_REQUIRED_REASON.match(tail)
        reasons.append(match.group(1).strip() if match else "")
    return reasons or None


def _declared_opt_in_env(pass_text: str) -> tuple[dict[str, str], Optional[dict]]:
    """Parse the closed allowlist of AROVA_* opt-in test env declarations."""
    found: dict[str, str] = {}
    for match in _AROVA_ENV_ASSIGNMENT.finditer(pass_text or ""):
        key, value = match.group(1), match.group(2)
        if _DECLARED_OPT_IN_ENV.get(key) != value:
            return {}, {
                "commands": [],
                "error": "invalid_test_arguments",
                "reason": f"unsupported declared test environment assignment: {key}={value}",
            }
        found[key] = value
    return found, None


_SUPPLY_TEST = "scripts/arova-b05-supply-check-v1.test.sh"


def parse_declared_tests(body: str) -> dict:
    """Parse the card's own PASS-declared test commands.

    Returns an audit dict with ``commands`` (each a canonical validated
    argv), ``error`` (a stable blocking code) and ``reason``. Supported
    verifiers are explicit ``vitest run <files>``, ``node --test <files>``,
    ``python3 <test.py>``, ``python3 -m unittest <module>`` and
    ``python3 -m pytest [-q|-v] <test files>`` declarations. Mixing them is
    allowed; every command is validated and later executed separately. No
    runner is ever inferred from a file extension such as ``.ts`` or
    ``.mjs``. Balanced
    Markdown inline code spans in contract prose are separated from shell
    syntax before the shell-metacharacter check. Ordinary ``.py`` file
    references and prose mentions of a verifier are explanatory text, not
    commands; only a span that names a concrete test target becomes argv.
    """
    pass_text = _strip_markdown_code_spans(contract_field(body, "PASS"))
    allowed = allowed_paths(body)
    if not pass_text and not allowed:
        return {"commands": [], "error": None, "reason": ""}

    if _SHELL_UNSAFE.search(pass_text or ""):
        return {
            "commands": [],
            "error": "unsafe_command",
            "reason": "declared test command contains shell metacharacters; refuse to execute",
        }
    declared_env, env_error = _declared_opt_in_env(pass_text or "")
    if env_error is not None:
        return env_error

    for pattern, reason in _UNSUPPORTED_VERIFIER_PATTERNS:
        found = pattern.search(pass_text or "")
        if found:
            return {
                "commands": [],
                "error": "unsupported_verifier",
                "reason": f"{reason}: {found.group(0).strip()}",
            }

    # Bare pytest/vitest are still not verifiers: only the explicit module
    # entry points ``python3 -m pytest`` and ``vitest run`` are supported
    # declarations. A prose mention of a runner (for example explaining the
    # fallback chain "unittest discovery -> pytest -> bare Python") is
    # explanatory text, not a command: it is rejected only when the mention
    # actually names a command target (a flag, a declared path or a test-file
    # path). Without a target, TEST_INTENT below still refuses a
    # test-requiring card with missing_test_verifier instead of pretending the
    # prose was a verifier.
    for found in re.finditer(r"(?i)(?<![\w-])(pytest|vitest)\b", pass_text or ""):
        head = found.group(1).lower()
        if head == "pytest" and re.search(
            r"(?i)python3?\s+-m\s+$", (pass_text or "")[: found.start()]
        ):
            continue
        if head == "vitest" and re.match(r"(?i)\s+run\b", (pass_text or "")[found.end():]):
            continue
        target_match = re.match(r"\s+([^\s]+)", (pass_text or "")[found.end():])
        target = (target_match.group(1) if target_match else "").rstrip(
            "，。；、,;:：)"
        )
        command_like = bool(target) and (
            target.startswith("-")
            or target in allowed
            or _looks_like_test_path(target)
        )
        if not command_like:
            continue
        if head == "vitest":
            reason = "vitest must be declared explicitly as `vitest run <test files>`"
        else:
            reason = "unsupported test verifier: pytest"
        return {
            "commands": [],
            "error": "unsupported_verifier",
            "reason": reason,
        }

    matchers = (
        ("vitest", re.compile(r"(?<![A-Za-z0-9_./-])vitest\s+run(?=\s|$|[；;，,。])")),
        ("node", re.compile(
            r"(?<![A-Za-z0-9_./-])node(?:(?=\s+--)|(?=\s+/[A-Za-z0-9._/-]*/node\b))"
        )),
        ("python", re.compile(r"(?<![A-Za-z0-9_./-])python3?(?=\s|$|[；;，,。])")),
    )
    matches = []
    for kind, pattern in matchers:
        for match in pattern.finditer(pass_text or ""):
            matches.append((match.start(), match.end(), kind, match))
    matches.sort(key=lambda item: item[0])

    commands: list[list[str]] = []
    # Fixed regression suite only. Never interpret PASS as shell text.
    if re.search(r"(?<![\w./-])bash[ \t]+" + re.escape(_SUPPLY_TEST) + r"(?=$|[，。；\s及])", pass_text):
        commands.append(["bash", _SUPPLY_TEST])
    for index, (_, head_end, kind, _) in enumerate(matches):
        arg_end = matches[index + 1][0] if index + 1 < len(matches) else len(pass_text or "")
        tokens = _arg_tokens(pass_text[head_end:arg_end])
        if kind == "vitest":
            flags: list[str] = []
            paths: list[str] = []
            for token in tokens:
                if token.startswith("-"):
                    if token not in _VITEST_FLAGS:
                        return {
                            "commands": [],
                            "error": "invalid_test_arguments",
                            "reason": f"unsupported vitest argument: {token}",
                        }
                    flags.append(token)
                elif _is_vitest_test(token):
                    paths.append(token)
                else:
                    return {
                        "commands": [],
                        "error": "invalid_test_arguments",
                        "reason": f"vitest test path is not a safe declared test file: {token}",
                    }
            if not paths:
                return {
                    "commands": [],
                    "error": "missing_test_files",
                    "reason": "vitest run declaration names no explicit test files",
                }
            commands.append([
                "vitest", "run",
                *dict.fromkeys(flags),
                *dict.fromkeys(paths),
            ])
            continue

        if kind == "node":
            has_test = False
            flags: list[str] = []
            paths: list[str] = []
            for token in tokens:
                if token == "--test":
                    has_test = True
                    flags.append(token)
                elif token == "--experimental-strip-types":
                    flags.append(token)
                elif token.startswith("-"):
                    return {
                        "commands": [],
                        "error": "invalid_test_arguments",
                        "reason": f"unsupported node argument: {token}",
                    }
                elif _is_node_test(token):
                    paths.append(token)
                elif _is_node_executable(token):
                    # Absolute executables follow the vitest form: the
                    # declared command runs the workspace test file.
                    continue
                else:
                    return {
                        "commands": [],
                        "error": "invalid_test_arguments",
                        "reason": f"node test path is not a safe declared test file: {token}",
                    }
            if not has_test:
                return {
                    "commands": [],
                    "error": "invalid_test_arguments",
                    "reason": "node test declaration must include --test",
                }
            if not paths:
                return {
                    "commands": [],
                    "error": "missing_test_files",
                    "reason": "node --test declaration names no explicit test files",
                }
            commands.append([
                "node", "--experimental-strip-types", "--test",
                *dict.fromkeys(paths),
            ])
            continue

        # A prose mention of the python entry point (for example explaining
        # that ``python3 -m unittest`` is supported) is not a declaration.
        # Only a span that names a python test file or a module after the
        # ``-m unittest`` selector is parsed as a command; everything else
        # stays explanatory text and never becomes argv.
        names_test_file = any(_is_python_test(token) for token in tokens)
        names_unittest_module = (
            ("-m" in tokens or "unittest" in tokens)
            and any(
                token != "unittest"
                and _UNUTEST_MODULE_RE.fullmatch(token)
                and not token.endswith(".py")
                for token in tokens
            )
        )
        if not (names_test_file or names_unittest_module):
            # A stray flag or a path that escapes the workspace is still a
            # real command attempt and must fail closed instead of being
            # dissolved into prose.
            for token in tokens:
                if token.startswith("-") and token != "-m":
                    return {
                        "commands": [],
                        "error": "invalid_test_arguments",
                        "reason": f"unsupported python argument: {token}",
                    }
                if token.startswith("/") or ".." in token.split("/"):
                    return {
                        "commands": [],
                        "error": "invalid_test_arguments",
                        "reason": f"python test path is not a safe declared test file: {token}",
                    }
            continue

        if any(token == "pytest" for token in tokens):
            # python3 -m pytest [-q|-v] <declared test files>: an explicit
            # module entry point with a concrete target list. Flags are a
            # closed allowlist; every target must be a safe python test file.
            if tokens[:2] != ["-m", "pytest"]:
                return {
                    "commands": [],
                    "error": "invalid_test_arguments",
                    "reason": "pytest entry point requires python3 -m pytest",
                }
            pytest_flags: list[str] = []
            pytest_paths: list[str] = []
            for token in tokens[2:]:
                if token.startswith("-"):
                    if token not in _PYTEST_FLAGS:
                        return {
                            "commands": [],
                            "error": "invalid_test_arguments",
                            "reason": f"unsupported pytest argument: {token}",
                        }
                    pytest_flags.append(token)
                elif _is_python_test(token):
                    pytest_paths.append(token)
                else:
                    return {
                        "commands": [],
                        "error": "invalid_test_arguments",
                        "reason": (
                            "pytest test path is not a safe declared test file: "
                            f"{token}"
                        ),
                    }
            if not pytest_paths:
                if pytest_flags:
                    return {
                        "commands": [],
                        "error": "missing_test_files",
                        "reason": (
                            "python3 -m pytest declaration names no explicit test files"
                        ),
                    }
                # ``python3 -m pytest`` with no flag and no target cannot be
                # the card's acceptance command: it is a prose mention (for
                # example a note that this form is not accepted). TEST_INTENT
                # below still blocks a test-requiring card with
                # missing_test_verifier when nothing else is declared.
                continue
            commands.append([
                "python3", "-m", "pytest",
                *dict.fromkeys(pytest_flags),
                *dict.fromkeys(pytest_paths),
            ])
            continue

        paths = []
        modules: list[str] = []
        is_unittest_selector = False
        saw_module_flag = False
        for token in tokens:
            if token == "unittest":
                if is_unittest_selector or not saw_module_flag:
                    return {
                        "commands": [],
                        "error": "invalid_test_arguments",
                        "reason": "unittest entry point requires python3 -m unittest",
                    }
                is_unittest_selector = True
                continue
            if token == "-m":
                if saw_module_flag or is_unittest_selector:
                    return {
                        "commands": [],
                        "error": "invalid_test_arguments",
                        "reason": "duplicate or misplaced python -m flag",
                    }
                saw_module_flag = True
                continue
            if token.startswith("-"):
                # Controlled parameters are recognized only after the
                # unittest entry point; anything else fails closed.
                if not is_unittest_selector or token not in _UNITTEST_FLAGS:
                    return {
                        "commands": [],
                        "error": "invalid_test_arguments",
                        "reason": f"unsupported python argument: {token}",
                    }
                continue
            if _is_python_test(token):
                paths.append(token)
            elif (
                _UNUTEST_MODULE_RE.fullmatch(token)
                and not token.endswith(".py")
                and _resolve_unittest_module(token, allowed) is not None
            ):
                # Only a token that resolves to an explicitly allowed test
                # module is a unittest target. PASS prose after a test path
                # (for example "exit 0; validate ...") must terminate argv,
                # not become a spurious module name.
                modules.append(token)
            elif paths or modules:
                # After a concrete target, a non-flag token that is neither a
                # test file nor a module is the tail of the surrounding prose
                # (for example "exit=0"); it ends the declaration instead of
                # becoming argv. Shell syntax glued to a token still fails
                # closed here.
                if re.search(r"[;`$&|<>\\\"']", token):
                    return {
                        "commands": [],
                        "error": "invalid_test_arguments",
                        "reason": f"python test argument is not shell-safe: {token}",
                    }
                break
            else:
                return {
                    "commands": [],
                    "error": "invalid_test_arguments",
                    "reason": f"python test path is not a safe declared test file: {token}",
                }
        if not paths and not modules:
            return {
                "commands": [],
                "error": "missing_test_files",
                "reason": "python3 declaration names no explicit test files",
            }
        if saw_module_flag and not is_unittest_selector:
            return {
                "commands": [],
                "error": "invalid_test_arguments",
                "reason": "only python3 -m unittest <module> module entry is supported",
            }
        if modules and not is_unittest_selector:
            return {
                "commands": [],
                "error": "invalid_test_arguments",
                "reason": "python module names require the -m unittest entry point",
            }
        if is_unittest_selector:
            # python3 -m unittest <module>: only the unittest entry point is
            # accepted, and every module name must resolve uniquely to one
            # declared python test file. Arbitrary -m modules, unknown flags
            # and mixed declaration shapes fail closed.
            allowed = [p for p in allowed if _is_python_test(p)]
            for module in modules:
                resolved = _resolve_unittest_module(module, allowed)
                if resolved is None:
                    return {
                        "commands": [],
                        "error": "invalid_test_arguments",
                        "reason": (
                            f"python -m unittest module does not uniquely map "
                            f"to a declared python test file: {module}"
                        )
                    }
                paths.append(resolved)
            commands.append(["python3", "-m", "unittest", *dict.fromkeys(paths)])
        else:
            commands.append(["python3", *dict.fromkeys(paths)])

    if not commands:
        # Legacy declarations that name only a bare python test file (no
        # explicit runner word) keep their existing meaning. Ordinary ``.py``
        # file references (source files, file lists, Markdown-wrapped paths)
        # are not test declarations, and Node/Vitest files are never inferred
        # from extensions.
        py_tokens = [
            token
            for token in (
                m.group(1)
                for m in re.finditer(
                    r"(?<![A-Za-z0-9._/\\-])([A-Za-z0-9._/\\-]+\.py)(?![A-Za-z0-9._/\\-])",
                    pass_text or "",
                )
            )
            if _is_python_test(token)
        ]
        if py_tokens:
            resolved: list[str] = []
            for token in py_tokens:
                if "/" in token:
                    resolved.append(token)
                    continue
                matches_allowed = [
                    p for p in allowed
                    if _is_python_test(p) and p.split("/")[-1] == token
                ]
                if len(matches_allowed) != 1:
                    return {
                        "commands": [],
                        "error": "invalid_test_arguments",
                        "reason": f"bare python test file is ambiguous: {token}",
                    }
                resolved.append(matches_allowed[0])
            commands.append(["python3", *dict.fromkeys(resolved)])

    if not commands:
        reasons = _no_tests_required_reasons(pass_text or "")
        if reasons is not None:
            if not all(reasons):
                return {
                    "commands": [],
                    "error": "invalid_no_tests_required",
                    "reason": "NO_TESTS_REQUIRED requires a non-empty reason",
                }
            if not allowed or not all(_documentation_path(p) for p in allowed):
                return {
                    "commands": [],
                    "error": "invalid_no_tests_required",
                    "reason": (
                        "NO_TESTS_REQUIRED is limited to a non-empty "
                        "documentation-only allowed_paths domain; source, "
                        "script and test paths still require a verifier"
                    ),
                }
            return {"commands": [], "error": None, "reason": ""}
        has_test_paths = any(_looks_like_test_path(p) for p in allowed)
        if has_test_paths or _test_intent_declared(pass_text or ""):
            return {
                "commands": [],
                "error": "missing_test_verifier",
                "reason": (
                    "contract requires tests but declares no explicit supported "
                    "verifier command; extension-based runner inference is disabled"
                ),
            }
        return {"commands": [], "error": None, "reason": ""}

    if len({tuple(command) for command in commands}) != len(commands):
        deduped = []
        seen = set()
        for command in commands:
            key = tuple(command)
            if key not in seen:
                seen.add(key)
                deduped.append(command)
        commands = deduped
    result: dict = {"commands": commands, "error": None, "reason": ""}
    if declared_env:
        if any(command[0] != "node" for command in commands):
            return {
                "commands": [],
                "error": "invalid_test_arguments",
                "reason": "AROVA_* opt-in test environment is limited to node --test declarations",
            }
        result["env"] = declared_env
    return result


def declared_test_commands(body: str) -> Optional[list[list[str]]]:
    """All validated declared test commands, in contract order."""
    parsed = parse_declared_tests(body)
    if parsed["error"]:
        return None
    return list(parsed["commands"])


def declared_test_argv(body: str) -> Optional[list[str]]:
    """Return the single whitelisted argv for the card's own PASS-declared test.

    Returns ``None`` when the contract does not declare exactly one runnable
    supported test, which is the honest "no single acceptance command" answer.
    """
    commands = declared_test_commands(body)
    if commands is None or len(commands) != 1:
        return None
    return commands[0]


# --- execution -------------------------------------------------------------

_PY_RAN = re.compile(r"Ran (\d+) tests? in ")
_PY_OK = re.compile(r"(?:^|\n)OK\b")
_PY_PASSED = re.compile(r"(\d+) (?:tests? )?passed", re.I)
_PY_FAILED = re.compile(r"FAILURES?:|FAILED \(|(?<![A-Za-z0-9])\d+ failed\b", re.I)
_NODE_PASS = re.compile(r"(?:#|\u2139)\s*pass (\d+)")
_NODE_FAIL = re.compile(r"(?:#|\u2139)\s*fail (\d+)")
_NODE_TOTAL = re.compile(r"(?:#|\u2139)\s*tests (\d+)")
_NODE_CANCELLED = re.compile(r"(?:#|\u2139)\s*cancelled (\d+)")
_NODE_SKIPPED = re.compile(r"(?:#|\u2139)\s*skipped (\d+)")
_NODE_TODO = re.compile(r"(?:#|\u2139)\s*todo (\d+)")


def _node_tally(pattern, text: str) -> tuple[bool, Optional[int]]:
    """One Node summary line: (present, value); value None when contradictory."""
    values = {int(match.group(1)) for match in pattern.finditer(text)}
    if not values:
        return False, 0
    if len(values) > 1:
        return True, None
    return True, values.pop()


def _observed_vitest_pass(text: str) -> bool:
    clean = _ANSI_ESCAPE.sub("", text or "")

    def summary(label: str) -> tuple[bool, Optional[int], Optional[dict]]:
        rows = [
            re.sub(r"^\s*" + label + r"\s+", "", line).strip()
            for line in clean.splitlines()
            if re.match(r"^\s*" + label + r"\s+", line)
        ]
        if not rows:
            return False, None, None
        parsed = set()
        for body in rows:
            if re.search(r"\bno tests\b", body, re.I):
                parsed.add((0, ()))
                continue
            total_match = re.search(r"\((\d+)\)\s*$", body)
            if not total_match:
                return True, None, None
            total = int(total_match.group(1))
            counts: dict[str, int] = {}
            for match in re.finditer(
                r"(\d+)\s+(passed|failed|skipped|todo|disabled|pending|skipped)\b",
                body[: total_match.start()],
                re.I,
            ):
                key = match.group(2).lower()
                counts[key] = counts.get(key, 0) + int(match.group(1))
            if not counts or sum(counts.values()) != total:
                return True, None, None
            parsed.add((total, tuple(sorted(counts.items()))))
        if len(parsed) != 1:
            return True, None, None
        total, counts = parsed.pop()
        return True, total, dict(counts)

    for label in ("Test Files", "Tests"):
        present, total, counts = summary(label)
        if not present or total is None or total < 1 or counts is None:
            return False
        if any(value for status, value in counts.items() if status != "passed"):
            return False
        if counts.get("passed", 0) != total:
            return False
    return True

def observed_passing_run(argv: Sequence[str], output: str) -> bool:
    """True only when the runner itself reports executed, passing tests."""
    text = output or ""
    runner = Path(argv[0]).name if argv else ""
    if list(argv) == ["/bin/bash", _SUPPLY_TEST]:
        return bool(re.fullmatch(r"=== Results: [1-9][0-9]* passed, 0 failed ===", text.strip().split("\n")[-1]))
    if runner in ("vitest", "vitest.mjs"):
        return _observed_vitest_pass(text)
    if runner == "node":
        total_present, total = _node_tally(_NODE_TOTAL, text)
        pass_present, passed = _node_tally(_NODE_PASS, text)
        fail_present, failed = _node_tally(_NODE_FAIL, text)
        # A missing or contradictory denominator is not complete evidence.
        if not (total_present and pass_present and fail_present):
            return False
        if total is None or passed is None or failed is None:
            return False
        if total < 1 or passed != total or failed != 0:
            return False
        # Skipped/todo/cancelled tests are never evidence that the mandatory
        # tally completed (optional tests must be declared separately).
        for pattern in (_NODE_CANCELLED, _NODE_SKIPPED, _NODE_TODO):
            present, value = _node_tally(pattern, text)
            if value is None or (present and value != 0):
                return False
        return True
    if runner != "python3":
        return False
    ran = _PY_RAN.search(text)
    if ran:
        return int(ran.group(1)) >= 1 and bool(_PY_OK.search(text))
    passed = _PY_PASSED.search(text)
    return bool(passed and int(passed.group(1)) >= 1) and not _PY_FAILED.search(text)


def _python_executable() -> Optional[str]:
    candidates = [
        str(Path.home() / ".hermes/hermes-agent/venv/bin/python"),
        sys.executable,
        shutil.which("python3"),
    ]
    for candidate in candidates:
        if candidate and Path(candidate).exists():
            return candidate
    return None


def _python_site_packages(python: str) -> Optional[str]:
    """site-packages of a real venv, or None (never a system prefix)."""
    root = Path(python).resolve().parent.parent
    if str(root) in ("/", "/usr", "/usr/local", "/opt", "/opt/homebrew"):
        return None
    if not (root / "pyvenv.cfg").exists():
        return None
    lib = root / "lib"
    if not lib.is_dir():
        return None
    for entry in sorted(lib.iterdir()):
        if re.fullmatch(r"python\d+\.\d+", entry.name):
            site = entry / "site-packages"
            if site.is_dir():
                return str(site)
    return None


def _resolve_local_vitest(workspace: Path) -> Optional[str]:
    """Resolve the workspace-local Vitest executable, never a global one."""
    candidate = Path(workspace) / "node_modules" / ".bin" / "vitest"
    try:
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return str(candidate)
    except OSError:
        return None
    return None


def _runtime_argv(argv: Sequence[str], workspace: Optional[Path] = None) -> Optional[list[str]]:
    if not argv:
        return None
    if list(argv) == ["bash", _SUPPLY_TEST] and workspace is not None:
        # Only run tracked regular files at their published version.
        for path in (_SUPPLY_TEST, _SUPPLY_TEST.replace(".test.sh", ".sh")):
            file = workspace / path
            if not file.is_file() or file.resolve() != workspace.resolve() / path:
                return None
            fact = _tree_fact(workspace, "refs/remotes/origin/main", path)
            if not fact or fact[1] != _sha256(file.read_bytes()):
                return None
        return ["/bin/bash", _SUPPLY_TEST]
    if argv[0] == "vitest":
        if workspace is None:
            return None
        vitest = _resolve_local_vitest(workspace)
        return [vitest, *argv[1:]] if vitest else None
    if argv[0] == "node":
        node = shutil.which("node") or (
            "/opt/homebrew/bin/node" if Path("/opt/homebrew/bin/node").exists() else None
        )
        return [node, *argv[1:]] if node else None
    if argv[0] == "python3":
        python = _python_executable()
        return [python, *argv[1:]] if python else None
    return None


def _python_invocations(python: str, path: str) -> list[list[str]]:
    """Candidate invocations for one declared python test path.

    Contract authors write ``python3 path/to/test_x.py`` regardless of the
    runner the file actually uses. Try the file's own runner shapes in order
    of specificity — unittest discovery for ``test_*.py``, then pytest, then
    a bare run — and accept the first one that reports executed tests.
    """
    name = path.split("/")[-1]
    directory = os.path.dirname(path) or "."
    candidates: list[list[str]] = []
    if name.startswith("test_"):
        candidates.append(
            [python, "-m", "unittest", "discover", "-s", directory, "-p", name]
        )
    candidates.append([python, "-m", "pytest", "--import-mode=importlib", "-q", path])
    candidates.append([python, path])
    return candidates


def _aggregate_python(
    python: str, paths: Sequence[str], *, cwd: Path, env: dict, timeout: int
) -> tuple[bool, str, str]:
    # python3 -m unittest <module files>: the parser already resolved every
    # module name to a declared python test file, so execute exactly the
    # declared command and never rebuild a different runner shape.
    if len(paths) >= 2 and paths[0] == "-m" and paths[1] == "unittest":
        return _run_once(
            [python, "-m", "unittest", *paths[2:]],
            cwd=cwd, env=env, timeout=timeout,
        )
    outputs: list[str] = []
    for path in paths:
        last_out = ""
        last_code = "tests_not_executed"
        for invocation in _python_invocations(python, path):
            ok, code, out = _run_once(invocation, cwd=cwd, env=env, timeout=timeout)
            last_out, last_code = out, code
            outputs.append(out)
            if ok:
                break
            # A runner that could not start (module missing) is not a verdict
            # on the test; try the next shape.
            if code == "tests_failed":
                # Collection errors (module not found, import errors) are
                # not a test verdict; fall through to next invocation.
                if "ModuleNotFoundError" in out or "ImportError" in out or "error: " in out:
                    continue
                # Real test failures are a verdict.
                return False, code, "\n".join(outputs)
            if code in ("timeout", "runtime_unavailable"):
                return False, code, "\n".join(outputs)
        else:
            return False, last_code, "\n".join(outputs)
    return True, "passed", "\n".join(outputs)


# --- deployment-source binding for deployment-type dir tasks --------------


# --- cross-workspace sparse-worktree baseline binding (AROVA-CWB-V1) ------
# Additive capability on the native completion gate. A sparse linked git
# worktree delivery (``.git`` is a file pointing at a linked worktree
# registration dir) binds its declared tests to an exact SHA256-trusted source
# root and a published main commit that carries the tested bytes. Only the
# artifact and test-file byte bindings, the exact HEAD/base lineage, and the
# declared PASS-only verifier run are checked; every mismatch fails closed.
# No scheduler, ledger, approval layer or default-PASS semantics are added.
# This is the only production file modified by the payload: native
# hermes-agent tree ``hermes_cli/kanban_delivery.py``.

# The PASS-only declaration names the exact authorized result in one of the
# two Owner-authorized forms. Both counts must be present and must match; a
# missing or mismatched declaration fails closed.
_CWB_PASS_DECL = re.compile(
    r"实测\s+([1-9][0-9]*)\s+passed\s+且\s+([1-9][0-9]*)\s+项历史基线失败不变"
)
_CWB_PASS_DECL_ALT = re.compile(
    r"精确通过数\s+([1-9][0-9]*)\s*(?:与|、|,|，)?\s*"
    r"([1-9][0-9]*)\s*个精确基线失败节点"
)
_CWB_VERIFIER_CMD = re.compile(
    r"scripts/cross-workspace-baseline-test-evidence-v1\.test\.py"
)
_CWB_TEST_FILE_NAME = "scripts/cross-workspace-baseline-test-evidence-v1.test.py"
_CWB_ARTIFACT_TARGET = "hermes_cli/kanban_delivery.py"
_CWB_DECLARED_BASELINE_NODES = (
    "tests/tools/test_kanban_tools.py::test_complete_happy_path",
    "tests/tools/test_kanban_tools.py::test_complete_metadata_round_trips_through_show",
    "tests/tools/test_kanban_tools.py::test_complete_stamps_worker_session_id_from_env",
    "tests/tools/test_kanban_tools.py::test_complete_does_not_stamp_worker_session_id_without_scoped_task",
    "tests/tools/test_kanban_tools.py::test_worker_lifecycle_through_tools",
)
_CWB_RUNNER_SHA = "18012f9b413f4e91d18d6ac40b89e1e0e14e1df6bbc2e1e7509df1ed322f20c4"
_CWB_EXPECTED_PASSED = 90
_CWB_EXPECTED_BASELINE = len(_CWB_DECLARED_BASELINE_NODES)
_CWB_PATCH_POST = re.compile(
    r"(?m)^#\s*post:\s*(\S+)\s+SHA256\s+([0-9a-f]{64})\s*$"
)
_CWB_PATCH_BASE = re.compile(
    r"(?m)^#\s*base:\s*(\S+)\s+SHA256\s+([0-9a-f]{64})\s*$"
)
_CWB_PYTEST_FAIL = re.compile(r"(?m)^(?:FAILED|ERROR)\s+(\S+::\S+)")
_CWB_PYTEST_TALLY = re.compile(r"(?m)^(\d+)\s+failed,\s*(\d+)\s+passed\b")


def _cwb_error(detail: str) -> DeliveryEvidenceError:
    return DeliveryEvidenceError(
        "cross_workspace_baseline_rejected", ["kanban_complete"], detail
    )


def _cwb_git(root: Path, *args: str) -> str:
    proc = _git(root, *args)
    if proc.returncode != 0:
        raise _cwb_error(
            f"cannot read cross-workspace evidence ({args[0]}): "
            + ((proc.stderr or proc.stdout or "").strip()[:200])
        )
    return (proc.stdout or "").strip()


def _cwb_blob_sha256(root: Path, revision: str, path: str) -> str:
    """SHA256 of the exact blob bytes at ``revision:path`` in this workspace."""
    proc = subprocess.run(["git", "--no-replace-objects", "cat-file", "blob", f"{revision}:{path}"],
                          cwd=root, capture_output=True, timeout=30, check=False)
    if proc.returncode != 0:
        raise _cwb_error(
            f"cannot read cross-workspace blob {revision}:{path}: "
            + proc.stderr.decode("utf-8", "replace").strip()[:200]
        )
    return hashlib.sha256(proc.stdout).hexdigest()


def _cwb_is_linked_worktree(root: Optional[Path]) -> bool:
    """True when the workspace is a sparse linked git worktree delivery.

    A sparse linked worktree keeps ``.git`` as a file pointing at the linked
    worktree registration dir (not an in-tree ``.git`` directory), so the
    delivery directory itself is intentionally minimal.
    """
    if root is None:
        return False
    git_dir = root / ".git"
    if not git_dir.is_file():
        return False
    try:
        content = git_dir.read_text(encoding="utf-8", errors="ignore")
    except OSError:
        return False
    if not content.startswith("gitdir:"):
        return False
    registered = content[len("gitdir:"):].strip()
    if not registered or any(ch in registered for ch in "\n\r\0"):
        return False
    return (root / registered).exists()


def _cwb_declared(body: str) -> bool:
    return _CWB_VERIFIER_CMD.search(contract_field(body, "PASS") or "") is not None


def _cwb_baseline_count(body: str) -> int:
    pass_text = contract_field(body, "PASS") or ""
    match = _CWB_PASS_DECL.search(pass_text) or _CWB_PASS_DECL_ALT.search(pass_text)
    if match is None:
        raise _cwb_error(
            "cross-workspace baseline requires the exact passed/baseline-count declaration"
        )
    declared_passed = int(match.group(1))
    declared_baseline = int(match.group(2))
    if declared_baseline != _CWB_EXPECTED_BASELINE:
        raise _cwb_error(
            f"cross-workspace verifier declares {declared_baseline} baseline nodes, "
            f"authorized value is {_CWB_EXPECTED_BASELINE}"
        )
    if declared_passed != _CWB_EXPECTED_PASSED:
        raise _cwb_error(
            f"cross-workspace verifier declares {declared_passed} passed, "
            f"authorized value is {_CWB_EXPECTED_PASSED}"
        )
    return declared_passed


def _cwb_patch_path(body: str) -> str:
    for rel in allowed_paths(body):
        if Path(rel).name == "cross-workspace-baseline-test-evidence-v1.patch":
            return rel
    return ""


def _cwb_artifact_headers(patch_text: str) -> tuple[str, str, str, str]:
    """Return (target, post_sha, base_target, base_sha) from the patch headers."""
    post = _CWB_PATCH_POST.findall(patch_text)
    pre = _CWB_PATCH_BASE.findall(patch_text)
    if len(post) != 1 or len(pre) != 1 or post[0][0] != pre[0][0]:
        raise _cwb_error("delivered patch lacks a unique base/post artifact SHA256 header")
    return post[0][0], post[0][1], pre[0][0], pre[0][1]


def _cwb_source_root_and_test_sha(
    artifact_post_sha256: str,
) -> tuple[Optional[Path], Optional[str]]:
    trusted_roots = [Path.home() / ".hermes/hermes-agent", *_trusted_source_roots()]
    for candidate in trusted_roots:
        if not candidate.is_dir():
            continue
        artifact = candidate / _CWB_ARTIFACT_TARGET
        test_file = candidate / _CWB_TEST_FILE_NAME
        if not artifact.is_file() or not test_file.is_file():
            continue
        if _sha256(artifact.read_bytes()) == artifact_post_sha256:
            return candidate, _sha256(test_file.read_bytes())
    return None, None


def _cwb_verifier_output(text: str) -> tuple[set[str], tuple[int, int]]:
    lines = (text or "").splitlines()
    failures = [line.split()[1] for line in lines if line.startswith("FAILED ") and len(line.split()) > 1]
    summaries = [line for line in lines if re.match(r"^\d+ (?:failed|passed|skipped|errors?)\b", line)]
    if (len(summaries) != 1 or not lines or summaries[0] != lines[-1]
            or not re.fullmatch(r"5 failed, 90 passed(?:, \d+ warnings?)? in [0-9.]+s(?: \(.*\))?", summaries[0])
            or any(line.startswith(("ERROR", "SKIPPED", "XPASS", "XFAIL")) for line in lines)
            or len(failures) != len(_CWB_DECLARED_BASELINE_NODES)
            or set(failures) != set(_CWB_DECLARED_BASELINE_NODES)):
        raise _cwb_error("ambiguous result or actual Hermes failure nodes differ")
    tally = _CWB_PYTEST_TALLY.fullmatch(summaries[0].split(" passed")[0]+" passed")
    if not tally:
        raise _cwb_error("no unique pytest tally")
    return set(failures), (int(tally.group(1)), int(tally.group(2)))


def _cwb_run_verifier(root: Path, argv: Sequence[str], timeout_seconds: int):
    runner = root / _CWB_TEST_FILE_NAME
    runtime = Path.home() / ".hermes/hermes-agent"
    if (list(argv) != ["python3", _CWB_TEST_FILE_NAME] or runner.is_symlink()
            or runner.resolve() != runner or _sha256(runner.read_bytes()) != _CWB_RUNNER_SHA):
        raise _cwb_error("untrusted cross-workspace verifier")
    with tempfile.TemporaryDirectory(prefix="cwb-real-") as scratch:
        env = {"HOME": scratch, "TMPDIR": scratch, "LANG": "en_US.UTF-8",
               "PATH": "/usr/bin:/bin:/usr/sbin:/sbin:/opt/homebrew/bin",
               "AROVA_CWB_SOURCE": str(root)}
        proc = subprocess.run([str(runtime / "venv/bin/python"), "-I", "-B", str(runner)],
                              cwd=root, env=env, timeout=max(30, timeout_seconds),
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    if proc.returncode != 1 or _sha256(runner.read_bytes()) != _CWB_RUNNER_SHA:
        raise _cwb_error("expected the actual pytest baseline exit code 1")
    failed, tally = _cwb_verifier_output(proc.stdout)
    observed_failed, observed_passed = tally
    if observed_passed != _CWB_EXPECTED_PASSED or observed_failed != _CWB_EXPECTED_BASELINE:
        raise _cwb_error(
            "cross-workspace verifier result does not match the authorized PASS-only declaration "
            f"(expected {_CWB_EXPECTED_PASSED} passed / {_CWB_EXPECTED_BASELINE} failed, "
            f"got {observed_passed} passed / {observed_failed} failed)"
        )
    if len(failed) != _CWB_EXPECTED_BASELINE or failed != set(_CWB_DECLARED_BASELINE_NODES):
        raise _cwb_error(
            "cross-workspace verifier failed nodes are not exactly the authorized baseline nodes"
        )
    return failed, tally


def _cwb_bind_trusted_source(
    root: Path, body: str, task_id: str,
    artifact_post_sha256: str, test_file_sha256: str,
    artifact_base_sha256: str, published_sha: Optional[str],
) -> dict:
    """Bind a sparse linked-worktree delivery to an exact SHA256 trusted source.

    Fails closed on any unbound/mutable main, unsafe path, HEAD outside the
    contract base, outside-allowed-paths delivery change, or any mismatch of
    the exact artifact/test-file SHA256 binding.
    """
    if not _NATIVE_TASK_ID.fullmatch(task_id or ""):
        raise _cwb_error("cross-workspace binding requires the current native task identity")
    if not _cwb_is_linked_worktree(root):
        raise _cwb_error("delivery workspace is not a sparse linked git worktree")
    head = _cwb_git(root, "rev-parse", "HEAD")
    if _FULL_SHA.fullmatch(head) is None:
        raise _cwb_error("cannot read the cross-workspace workspace HEAD")
    if _cwb_git(root, "status", "--porcelain", "--untracked-files=normal"):
        raise _cwb_error("sparse worktree workspace is not clean")
    base = contract_field(body, "base_sha").strip()
    if _FULL_SHA.fullmatch(base) is None:
        raise _cwb_error("contract base_sha is not a full 40-character lowercase commit sha")
    parent = _cwb_git(root, "show", "-s", "--format=%P", head)
    if not _FULL_SHA.fullmatch(parent):
        raise _cwb_error("nonlinear workspace revision")
    if published_sha is not None and published_sha != head:
        raise _cwb_error("published HEAD differs from the tested workspace commit")
    main = _cwb_git(root, "rev-parse", "--verify", "--quiet", "origin/main")
    if _FULL_SHA.fullmatch(main) is None:
        raise _cwb_error("origin/main is unavailable; cannot prove the published binding")
    if _cwb_git(root, "merge-base", base, head) != base:
        raise _cwb_error("delivered workspace HEAD is not built on the contract base_sha")
    # One active publication. A correction must name its unique immutable
    # predecessor on both sides and preserve the full original source chain.
    bounded = _cwb_git(root, "log", "--format=%H", "--fixed-strings",
                       "--grep=B05-Task: " + task_id, "--max-count=9", base+".."+main).splitlines()
    order = contract_field(body, "order_id").strip()
    def matches(rev, marker):
        return _cwb_git(root, "show", "-s", "--format=%B", rev).splitlines().count(marker) == 1
    if len(bounded) == 1 and parent == base:
        published = bounded[0]
    elif 2 <= len(bounded) <= 8 and parent != base:
        published = bounded[0]
        revisions = _cwb_git(root, "rev-list", "--reverse", "--max-count=10", base+".."+head).splitlines()
        if len(revisions) != len(bounded)+1:
            raise _cwb_error("unmatched original or correction")
        # Workspace includes one unpublished repair between the original
        # delivery and the first authorized correction. Verify each pair.
        paired = [revisions[0], *revisions[2:]]
        previous_main = base
        for local, remote in zip(paired, reversed(bounded)):
            if (_cwb_git(root, "merge-base", previous_main, remote) != previous_main
                    or not _FULL_SHA.fullmatch(_cwb_git(root, "show", "-s", "--format=%P", remote))):
                raise _cwb_error("nonlinear correction chain")
            for rev in (local, remote):
                lines = _cwb_git(root, "show", "-s", "--format=%B", rev).splitlines()
                for label, value in (("Native order: ", task_id), ("Order id: ", order), ("B05-Task: ", task_id)):
                    if [line for line in lines if line.startswith(label)] != [label+value]:
                        raise _cwb_error("ambiguous correction identity")
                expected = [] if previous_main == base else ["Supersedes-MAIN: "+previous_main]
                if [line for line in lines if line.startswith("Supersedes-MAIN:")] != expected:
                    raise _cwb_error("missing unique predecessor")
            for path in allowed_paths(body):
                if _cwb_blob_sha256(root, local, path) != _cwb_blob_sha256(root, remote, path):
                    raise _cwb_error("correction bytes differ from the original")
            previous_main = remote
        previous = base
        for revision in revisions:
            delta = set(_cwb_git(root, "diff", "--no-renames", "--name-only",
                                 previous, revision).splitlines())
            if (_cwb_git(root, "show", "-s", "--format=%P", revision) != previous
                    or not matches(revision, "B05-Task: "+task_id)
                    or not delta or not delta <= set(allowed_paths(body))):
                raise _cwb_error("unrelated local revision")
            previous = revision
    else:
        raise _cwb_error("ambiguous publication history")
    if (not matches(published, "Order id: "+order) or not matches(head, "Order id: "+order)
            or not matches(head, "Native order: "+task_id)):
        raise _cwb_error("order identity mismatch")
    if _git(root, "merge-base", "--is-ancestor", published, main).returncode != 0:
        raise _cwb_error("cross-workspace task-bound publication is not on origin/main")
    # The publication descends from the tested base lineage. The publisher may
    # legitimately rebase the single task commit onto a main that has advanced
    # past the contract base_sha, so the publication is not required to have
    # the contract base as its direct parent.
    if _git(root, "merge-base", "--is-ancestor", base, published).returncode != 0:
        raise _cwb_error(
            "cross-workspace task-bound publication is not built on the contract base lineage"
        )
    message = _cwb_git(root, "show", "-s", "--format=%B", published)
    lines = message.splitlines()
    if lines.count("Native order: " + task_id) != 1 or lines.count("B05-Task: " + task_id) != 1:
        raise _cwb_error("cross-workspace task-bound publication markers do not match this order")
    allowed = allowed_paths(body)
    if not allowed:
        raise _cwb_error("contract declares no allowed_paths")
    head_files = [
        item for item in _cwb_git(
            root, "diff-tree", "-r", "--no-commit-id", "--no-renames",
            "--name-only", "-z", head,
        ).rstrip("\0").split("\0") if item
    ]
    if not head_files:
        raise _cwb_error("tested workspace commit changed no delivery files")
    published_files = [
        item for item in _cwb_git(
            root, "diff-tree", "-r", "--no-commit-id", "--no-renames",
            "--name-only", "-z", published,
        ).rstrip("\0").split("\0") if item
    ]
    if published_files != head_files:
        raise _cwb_error(
            "cross-workspace task-bound publication does not share the tested delivery path set"
        )
    for path in head_files:
        if not _safe_rel(path) or path not in allowed:
            raise _cwb_error(
                f"cross-workspace delivery changed a path outside allowed_paths: {path}"
            )
        if len({_cwb_blob_sha256(root, rev, path) for rev in (head, published, main)}) != 1:
            raise _cwb_error(
                f"cross-workspace task-bound publication bytes differ from the tested workspace: {path}"
            )

    source_root, test_file_sha = _cwb_source_root_and_test_sha(artifact_post_sha256)
    if source_root is None:
        raise _cwb_error(
            "cross-workspace artifact post SHA256 is not found in a trusted source root"
        )
    artifact = source_root / _CWB_ARTIFACT_TARGET
    if not artifact.is_file():
        raise _cwb_error("trusted source root is missing the cross-workspace artifact")
    if _sha256(artifact.read_bytes()) != artifact_post_sha256:
        raise _cwb_error(
            "cross-workspace artifact post SHA256 is not the exact trusted-source binding"
        )
    if test_file_sha is None:
        raise _cwb_error("cross-workspace test file is absent from the trusted source root")
    if test_file_sha256 is not None and test_file_sha256 != test_file_sha:
        raise _cwb_error(
            "cross-workspace test file bytes do not match the exact SHA256 binding"
        )
    delivered_test_file = root / _CWB_TEST_FILE_NAME
    if not delivered_test_file.is_file():
        raise _cwb_error("delivered workspace is missing the cross-workspace verifier test file")
    if _sha256(delivered_test_file.read_bytes()) != test_file_sha:
        raise _cwb_error(
            "delivered cross-workspace test file is not byte-identical to the trusted source"
        )
    patch_path = root / _cwb_patch_path(body)
    try:
        patch_text = patch_path.read_bytes().decode("utf-8")
    except (OSError, UnicodeDecodeError):
        raise _cwb_error("delivered patch is not readable UTF-8")
    artifact_target, artifact_post, _base_target, artifact_base = _cwb_artifact_headers(
        patch_text
    )
    if artifact_target != _CWB_ARTIFACT_TARGET:
        raise _cwb_error(
            f"delivered patch target is {artifact_target!r}, expected {_CWB_ARTIFACT_TARGET!r}"
        )
    if artifact_post != artifact_post_sha256:
        raise _cwb_error("delivered patch post artifact SHA256 does not match the binding")
    if artifact_base != artifact_base_sha256:
        raise _cwb_error("delivered patch base artifact SHA256 does not match the binding")

    parsed = parse_declared_tests(body)
    if parsed["error"] or len(parsed["commands"]) != 1:
        raise _cwb_error("cross-workspace verifier requires exactly one declared test command")
    argv = parsed["commands"][0]
    test_paths = _runtime_test_paths(argv)
    if not test_paths or any(
        not _safe_rel(item) or not (source_root / item).is_file()
        for item in test_paths
    ):
        raise _cwb_error("declared verifier test file is absent from the trusted source root")

    result = {
        "gate": "passed",
        "command": argv,
        "commands": parsed["commands"],
        "tests": {"status": "passed", "commands": parsed["commands"]},
        "evidence_reused": False,
        "publish": {
            "publish": "MAIN",
            "status": "published",
            "sha": published,
            "published_at": _cwb_git(root, "show", "-s", "--format=%cI", published),
        },
        "tested_main_commit": published,
        "tested_native_task": task_id,
        "original_workspace_commit": head,
        "cross_workspace_publication": True,
        "cross_workspace_verifier": {
            "schema": "AROVA-CROSS-WORKSPACE-BASELINE-V1",
            "authorization_ref": contract_field(body, "authorization_ref").strip(),
            "order_id": contract_field(body, "order_id").strip(),
            "base_sha": base,
            "workspace_commit": head,
            "origin_main_head": main,
            "task_bound_main_commit": published,
            "test_file": _CWB_TEST_FILE_NAME,
            "test_file_sha256": test_file_sha,
            "artifact": _CWB_ARTIFACT_TARGET,
            "artifact_base_sha256": artifact_base,
            "artifact_post_sha256": artifact_post,
            "deployment_source": str(source_root),
            "commands": parsed["commands"],
            "declared_passed": _CWB_EXPECTED_PASSED,
            "declared_baseline_failed": _CWB_EXPECTED_BASELINE,
            "baseline_failed_node_ids": list(_CWB_DECLARED_BASELINE_NODES),
            "pytest_exit_code": 1,
        },
    }
    return result


def _cwb_baseline_failures(
    source_root: Path, patch_text: str, target_hunk: str,
    expected_base_sha256: str, argv: Sequence[str],
    timeout_seconds: int,
) -> tuple[set[str], tuple[int, int]]:
    """Run the declared verifier on a reverse-patched copy of the trusted source."""
    copy_roots = {"hermes_cli", "scripts"}
    tmp = Path(tempfile.mkdtemp(prefix="cwb-baseline-")).resolve()
    try:
        for entry in source_root.iterdir():
            if entry.name in copy_roots:
                continue
            target = tmp / entry.name
            target.symlink_to(entry, target_is_directory=entry.is_dir())
        for name in sorted(copy_roots):
            source = source_root / name
            if not source.is_dir():
                raise _cwb_error(f"baseline copy root is not a directory: {name}")
            shutil.copytree(source, tmp / name, symlinks=True)
        proc = subprocess.run(
            ["git", "apply", "--no-index", "-R", "-p1", "--include=hermes_cli/kanban_delivery.py"], cwd=str(tmp), input=patch_text,
            capture_output=True, text=True, check=False, timeout=60,
        )
        if proc.returncode != 0:
            raise _cwb_error("cannot reverse the delivered patch to its declared base")
        baseline_file = tmp / _CWB_ARTIFACT_TARGET
        if not baseline_file.is_file() or _sha256(baseline_file.read_bytes()) != expected_base_sha256:
            raise _cwb_error(
                "reverse-patched baseline bytes do not match the patch base SHA256"
            )
        return _cwb_run_verifier(tmp, argv, timeout_seconds)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def _cwb_baseline_acceptance(
    root: Optional[Path], body: str, task_id: Optional[str],
    timeout_seconds: int, baseline_nodes: Sequence[str] = (),
    published_sha: Optional[str] = None,
) -> Optional[dict]:
    """Chain-verified PASS-only cross-workspace baseline acceptance (reuse + fail-closed).

    Reuses the existing trusted-source-root and published-main-binding facts and
    requires the authorized exact 90 passed / 5 declared baseline nodes; only a
    real 90/5 run reproducing exactly the declared failure nodes passes. Returns
    None only when the contract does not declare a cross-workspace verifier; any
    declared but unverifiable cross-workspace delivery fails closed.
    """
    if root is None or not _cwb_declared(body):
        return None
    expected_passed = _cwb_baseline_count(body)
    parsed = parse_declared_tests(body)
    if parsed["error"] or len(parsed["commands"]) != 1:
        return None
    argv = parsed["commands"][0]
    baseline = tuple(baseline_nodes) if baseline_nodes else tuple(_CWB_DECLARED_BASELINE_NODES)
    if len(baseline) != _CWB_EXPECTED_BASELINE or expected_passed != _CWB_EXPECTED_PASSED:
        raise _cwb_error(
            "cross-workspace baseline does not match the authorized PASS-only declaration"
        )
    patch_path = _cwb_patch_path(body)
    if not patch_path:
        raise _cwb_error("contract does not declare the cross-workspace patch deliverable")
    patch_text = (root / patch_path).read_bytes().decode("utf-8")
    artifact_target, artifact_post, _base_target, artifact_base = _cwb_artifact_headers(
        patch_text
    )
    if artifact_target != _CWB_ARTIFACT_TARGET:
        raise _cwb_error(
            f"delivered patch target is {artifact_target!r}, expected {_CWB_ARTIFACT_TARGET!r}"
        )

    source_root, test_file_sha = _cwb_source_root_and_test_sha(artifact_post)
    if source_root is None:
        raise _cwb_error("cross-workspace trusted source root is unavailable")
    if artifact_base != "744fe649d74222be6917130d5be2a0c857551eaf98dd30432fb15a078c69121b":
        raise _cwb_error("unexpected baseline revision")
    if test_file_sha != _CWB_RUNNER_SHA or _sha256((root / _CWB_TEST_FILE_NAME).read_bytes()) != test_file_sha:
        raise _cwb_error("untrusted delivery test script")
    failed_post, tally_post = _cwb_run_verifier(source_root, argv, timeout_seconds)
    failed_base, tally_base = _cwb_baseline_failures(
        source_root, patch_text, patch_text, artifact_base, argv, timeout_seconds
    )
    if failed_post != set(baseline) or failed_base != set(baseline):
        raise _cwb_error(
            "cross-workspace verifier failed nodes do not equal the authorized baseline nodes"
        )
    result = _cwb_bind_trusted_source(
        root, body, task_id,
        artifact_post_sha256=artifact_post,
        test_file_sha256=test_file_sha,
        artifact_base_sha256=artifact_base,
        published_sha=published_sha,
    )
    result["cross_workspace_verifier"].update(
        {
            "observed_passed": tally_post[1],
            "observed_failed": tally_post[0],
            "baseline_observed_passed": tally_base[1],
            "baseline_observed_failed": tally_base[0],
            "baseline_reproduced": True,
            "suite_sha256": "5b108c31f2e52f4325d44494f17b348d4f60b9db525a670ea453cf8757a41087",
        }
    )
    return result


# --- wire cross-workspace acceptance into the completion gate --------------


def _cwb_gate_accept(
    root: Optional[Path], body: str, task_id: Optional[str],
    timeout_seconds: int, published_sha: Optional[str] = None,
) -> Optional[dict]:
    """Gate hook: accept a cross-workspace sparse-worktree delivery when bound.

    Never bypasses the normal gate: it only accepts when the contract declares
    the cross-workspace verifier AND the workspace is a sparse linked worktree
    AND the whole chain (verifier 90/5, baseline reproduction, trusted-source
    byte binding, published main lineage) is proven. Otherwise it returns None
    and the standard gate continues unchanged.
    """
    if root is None or not _cwb_declared(body) or not _cwb_is_linked_worktree(root):
        return None
    # Declared but unverifiable cross-workspace deliveries fail closed: the
    # DeliveryEvidenceError propagates to the completion gate instead of
    # falling back to the standard path.
    return _cwb_baseline_acceptance(
        root, body, task_id, timeout_seconds, published_sha=published_sha
    )




def _trusted_source_roots() -> list[Path]:
    """Known trusted git checkouts where deployment-type tests may live."""
    roots: list[Path] = []
    home = Path.home()
    mirror = home / ".hermes/arova-owner-board/source-main-stable"
    if mirror.is_dir() and (mirror / ".git").exists():
        roots.append(mirror)
    return roots


def _is_deployment_dir_task(body: str, workspace_path: Optional[str]) -> bool:
    """True when the task is a deployment/acceptance-type dir workspace.

    A deployment-type task has workspace_kind 'dir' with no .git, and
    allowed_paths pointing to files that are NOT in the workspace.
    Normal source-code orders keep their original cwd unchanged.
    """
    if not workspace_path:
        return False
    workspace = Path(workspace_path)
    if not workspace.is_dir():
        return False
    if (workspace / ".git").exists():
        return False
    allowed = allowed_paths(body)
    if not allowed:
        return False
    if any((workspace / p).exists() for p in allowed if "/" in p):
        return False
    return True


def deployment_source_root(
    body: str, workspace_path: Optional[str]
) -> Optional[Path]:
    """Return a trusted source root for a deployment-type dir task.

    The root must contain all declared test files and be a git repo.
    Returns None for normal source-code tasks or untrusted roots.
    Source and version must be verifiable; no arbitrary cwd or
    mutable main is accepted.
    """
    if not _is_deployment_dir_task(body, workspace_path):
        return None
    commands = declared_test_commands(body)
    if not commands:
        return None
    test_paths: list[str] = []
    for test_argv in commands:
        if test_argv[0] == "python3":
            test_paths.extend(p for p in test_argv[1:] if p.endswith(".py"))
        elif test_argv[0] == "vitest":
            test_paths.extend(p for p in test_argv[2:] if not p.startswith("--"))
        elif test_argv[0] == "node":
            test_paths.extend(p for p in test_argv[1:] if not p.startswith("--"))
    if not test_paths:
        return None
    for root in _trusted_source_roots():
        if all((root / p).exists() for p in test_paths):
            return root
    return None


def _run_once(
    argv: Sequence[str], *, cwd: Path, env: dict, timeout: int
) -> tuple[bool, str, str]:
    try:
        with tempfile.TemporaryFile() as out:
            proc = subprocess.run(
                list(argv),
                cwd=str(cwd),
                env=env,
                stdout=out,
                stderr=subprocess.STDOUT,
                timeout=max(30, int(timeout)),
                check=False,
            )
            out.seek(0)
            text = out.read().decode("utf-8", "replace")
        tail = text[-8000:]
        runner = Path(argv[0]).name if argv else ""
        if runner in ("vitest", "vitest.mjs"):
            probe = ["vitest", *argv[1:]]
        elif "python" in runner:
            probe = ["python3", *argv[1:]]
        elif runner.startswith("node"):
            probe = ["node", *argv[1:]]
        else:
            probe = list(argv)
        if proc.returncode != 0:
            return False, "tests_failed", tail
        if not observed_passing_run(probe, text):
            return False, "tests_not_executed", tail
        return True, "passed", tail
    except subprocess.TimeoutExpired as exc:
        blob = (
            exc.output.decode("utf-8", "replace")
            if isinstance(exc.output, bytes)
            else str(exc.output or "")
        )
        return False, "timeout", blob[-8000:]
    except Exception as exc:  # infra, not a verdict
        return False, "runtime_unavailable", f"{type(exc).__name__}: {exc}"


def _runtime_test_paths(argv: Sequence[str]) -> list[str]:
    if not argv:
        return []
    if argv[0] == "vitest":
        return [item for item in argv[2:] if not item.startswith("-")]
    if argv[0] == "node":
        return [item for item in argv[1:] if not item.startswith("-")]
    if argv[0] == "python3":
        rest = list(argv[1:])
        # Module-mode argv (python3 -m unittest|pytest <resolved test files>):
        # the parser already mapped every module to a declared file path, so
        # only the resolved paths are validated here.
        if len(rest) >= 2 and rest[0] == "-m" and rest[1] in ("unittest", "pytest"):
            return [item for item in rest[2:] if not item.startswith("-")]
        return [item for item in rest if not item.startswith("-")]
    return []


def _validate_workspace_test_paths(
    root: Path, argv: Sequence[str]
) -> tuple[bool, str]:
    root_resolved = root.resolve()
    for relative in _runtime_test_paths(argv):
        if not _safe_rel(relative):
            return False, f"unsafe test path refused: {relative}"
        candidate = root / relative
        try:
            if not candidate.is_file():
                return False, f"declared test file does not exist: {relative}"
            resolved = candidate.resolve()
            if os.path.commonpath((str(root_resolved), str(resolved))) != str(root_resolved):
                return False, f"declared test path escapes workspace: {relative}"
        except (OSError, ValueError):
            return False, f"declared test path cannot be resolved safely: {relative}"
    return True, ""


def run_declared_tests(
    workspace: Path,
    argv: Sequence[str],
    *,
    timeout_seconds: int = 300,
    env_overrides: Optional[dict[str, str]] = None,
) -> tuple[bool, str, str]:
    """Run the declared test in ``workspace``.

    Returns ``(ok, code, output)`` where ``code`` is one of
    ``passed`` / ``tests_failed`` / ``tests_not_executed`` /
    ``runtime_unavailable`` / ``tests_not_executable``.
    """
    root = Path(workspace)
    if not root.is_dir():
        return False, "runtime_unavailable", f"workspace {root} is not a directory"
    valid_paths, path_error = _validate_workspace_test_paths(root, argv)
    if not valid_paths:
        return False, "tests_not_executable", path_error
    runtime = _runtime_argv(argv, root)
    if runtime is None:
        if argv and argv[0] == "vitest":
            return (
                False,
                "runtime_unavailable",
                f"local vitest executable not found under {root / 'node_modules/.bin/vitest'}",
            )
        return False, "runtime_unavailable", f"no runtime for {argv[0] if argv else ''}"

    python = bool(argv) and argv[0] == "python3"
    is_vitest = bool(argv) and argv[0] == "vitest"
    env = {
        "PATH": "/usr/bin:/bin:/usr/sbin:/sbin:/opt/homebrew/bin",
        "LANG": "en_US.UTF-8",
        "PYTHONDONTWRITEBYTECODE": "1",
    }
    if is_vitest:
        env.update({"CI": "1", "NO_COLOR": "1", "FORCE_COLOR": "0"})
    if python:
        site = _python_site_packages(_python_executable() or sys.executable)
        if site:
            env["PYTHONPATH"] = site
    if env_overrides:
        if argv and argv[0] != "node":
            return False, "invalid_test_arguments", "opt-in test env is limited to node --test"
        for key, value in env_overrides.items():
            if _DECLARED_OPT_IN_ENV.get(key) != value:
                return False, "invalid_test_arguments", f"unsupported opt-in test env: {key}"
            env[key] = value

    # Darwin sockaddr_un has only 104 bytes including the terminating NUL.
    scratch = tempfile.mkdtemp(prefix="hermes-accept-",
                               dir="/private/tmp" if sys.platform == "darwin" else None)
    env["TMPDIR"] = scratch
    env["HOME"] = scratch
    try:
        if python:
            # Module-mode argv (python3 -m unittest|pytest <files>) is
            # authoritative: execute it in module mode, never rewrite it into
            # file shape candidate invocations. For pytest, inject
            # ``--import-mode=importlib`` (unless the contract already
            # declares it): pytest's default "prepend" import mode cannot
            # import a test file whose basename contains a hyphen, so a
            # verbatim execution of such a declaration always dies at
            # collection with ModuleNotFoundError regardless of test
            # content. importlib mode keeps module-mode semantics and the
            # same test content while making hyphenated script-path
            # declarations actually executable.
            if (
                len(runtime) >= 3
                and runtime[1] == "-m"
                and runtime[2] in ("unittest", "pytest")
            ):
                if runtime[2] == "pytest" and "--import-mode" not in runtime:
                    flag_at = next(
                        (i for i, tok in enumerate(runtime) if tok == "pytest"),
                        None,
                    )
                    if flag_at is not None:
                        runtime = (
                            runtime[: flag_at + 1]
                            + ["--import-mode=importlib"]
                            + runtime[flag_at + 1 :]
                        )
                return _run_once(
                    runtime, cwd=root, env=env, timeout=timeout_seconds
                )
            return _aggregate_python(
                runtime[0], list(runtime[1:]),
                cwd=root, env=env, timeout=timeout_seconds,
            )
        return _run_once(runtime, cwd=root, env=env, timeout=timeout_seconds)
    finally:
        shutil.rmtree(scratch, ignore_errors=True)


# --- gate ------------------------------------------------------------------


class DeliveryEvidenceError(ValueError):
    """Raised when the card's own PASS clause did not actually pass."""

    def __init__(self, code: str, command: Sequence[str], output: str):
        self.code = code
        self.command = list(command)
        self.output = output
        super().__init__(f"delivery acceptance failed ({code}): {' '.join(command)}")


def acceptance_enabled() -> bool:
    return os.environ.get("HERMES_KANBAN_ACCEPTANCE", "").strip().lower() not in (
        "0",
        "off",
        "false",
        "disabled",
    )


def _git(workspace: Path, *args: str, timeout: int = 30) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["git", "-C", str(workspace), *args],
        capture_output=True, text=True, timeout=timeout, check=False,
    )


# Process-local only: no worker-writable sidecar, SQLite or persistent cache.
_EVIDENCE_CACHE: "OrderedDict[str, float]" = OrderedDict()
# The passing tally proven by the same cached test output, never inferred.
_EVIDENCE_TALLY_CACHE: "OrderedDict[str, Optional[dict]]" = OrderedDict()
_EVIDENCE_CACHE_TTL_SECONDS = 10 * 60
_EVIDENCE_CACHE_MAX_ENTRIES = 128
_EVIDENCE_CACHE_MAX_DIFF_BYTES = 8 * 1024 * 1024
_EVIDENCE_CACHE_MAX_UNTRACKED_BYTES = 16 * 1024 * 1024
_CACHE_UNSAFE_SCOPE_SEGMENTS = frozenset({
    "integration", "integrations", "e2e", "live", "smoke", "canary",
    "acceptance", "network", "real",
})


def _sha256(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _cacheable_test_scope(argv: Sequence[str]) -> bool:
    """Only cache deterministic-looking unit/regression scopes."""
    if not argv or argv[0] not in ("python3", "node", "vitest"):
        return False
    for item in argv[1:]:
        normalized = str(item).replace("\\", "/").lower()
        segments = [part for part in normalized.split("/") if part]
        if any(part in _CACHE_UNSAFE_SCOPE_SEGMENTS for part in segments):
            return False
        basename = segments[-1] if segments else normalized
        if any(marker in basename for marker in (
            "test_live", "live_test", "test_smoke", "smoke_test",
            "test_e2e", "e2e_test", "test_canary", "canary_test",
            "test_integration", "integration_test", "test_acceptance",
            "acceptance_test",
        )):
            return False
    return True



def _cache_sensitive_path(relative: str) -> bool:
    name = Path(relative).name.lower()
    suffix = Path(name).suffix.lower()
    if name.startswith((".env", "credentials", "secret", "token", "id_rsa", "id_ed25519")):
        return True
    return suffix in {".pem", ".key", ".p12", ".pfx", ".sqlite", ".sqlite3", ".db"}


def _workspace_cache_state(root: Path) -> Optional[dict]:
    'Fingerprint exact HEAD and every non-ignored working-tree delta.'
    # Never inspect or hash a local env file: it may contain credentials.
    if any((root / name).exists() for name in (".env", ".env.local", ".env.test")):
        return None
    if any(path.name != ".env.example" for path in root.glob(".env.*")):
        return None

    head = _git(root, "rev-parse", "--verify", "HEAD", timeout=10)
    changed = _git(root, "diff", "--name-only", "-z", "HEAD", timeout=20)
    untracked = _git(root, "ls-files", "--others", "--exclude-standard", "-z", timeout=20)
    if any(result.returncode != 0 for result in (head, changed, untracked)):
        return None

    changed_paths = [p for p in (changed.stdout or "").split("\0") if p]
    untracked_paths = [p for p in (untracked.stdout or "").split("\0") if p]
    if any(_cache_sensitive_path(p) for p in changed_paths + untracked_paths):
        return None

    diff = _git(root, "diff", "--binary", "HEAD", "--", timeout=30)
    if diff.returncode != 0:
        return None
    diff_bytes = (diff.stdout or "").encode("utf-8", "surrogatepass")
    if len(diff_bytes) > _EVIDENCE_CACHE_MAX_DIFF_BYTES:
        return None

    untracked_hashes = []
    total_untracked = 0
    root_resolved = root.resolve()
    for relative in untracked_paths:
        rel_path = Path(relative)
        if rel_path.is_absolute() or ".." in rel_path.parts:
            return None
        candidate = root / rel_path
        try:
            if candidate.is_symlink():
                # An untracked symlink can expose mutable content outside the
                # workspace; without following it, freshness cannot be proved.
                return None
            if not candidate.is_file():
                return None
            resolved = candidate.resolve()
            if os.path.commonpath((str(root_resolved), str(resolved))) != str(root_resolved):
                return None
            stat = candidate.stat()
            total_untracked += stat.st_size
            if total_untracked > _EVIDENCE_CACHE_MAX_UNTRACKED_BYTES:
                return None
            untracked_hashes.append({
                "path": relative,
                "mode": stat.st_mode & 0o777,
                "sha256": _sha256(candidate.read_bytes()),
            })
        except OSError:
            return None

    return {
        "head": (head.stdout or "").strip(),
        "diff_sha256": _sha256(diff_bytes),
        "untracked": untracked_hashes,
    }


def _runtime_cache_state(argv: Sequence[str], root: Path) -> Optional[dict]:
    'Fingerprint executable, installed package versions and editable sources.'
    probe_env = {
        "PATH": "/usr/bin:/bin:/usr/sbin:/sbin:/opt/homebrew/bin",
        "LANG": "en_US.UTF-8",
        "PYTHONDONTWRITEBYTECODE": "1",
    }
    if argv and argv[0] == "python3":
        python = _python_executable()
        if not python:
            return None
        site = _python_site_packages(python)
        if site:
            probe_env["PYTHONPATH"] = site
        probe_script = r'''
import importlib.metadata as md
import json
import platform
import sys
from pathlib import Path
from urllib.parse import unquote, urlparse

distributions = []
for dist in md.distributions():
    name = (dist.metadata.get("Name") or "").lower()
    version = dist.version
    raw = dist.read_text("direct_url.json")
    editable = False
    local_path = None
    if raw:
        try:
            direct = json.loads(raw)
            editable = bool(direct.get("dir_info", {}).get("editable"))
            parsed = urlparse(direct.get("url", ""))
            if editable and parsed.scheme == "file":
                local_path = unquote(parsed.path)
        except Exception:
            pass
    distributions.append({
        "name": name,
        "version": version,
        "editable": editable,
        "local_path": local_path,
    })

module_file = None
try:
    import hermes_cli.kanban_delivery as module
    module_file = str(Path(module.__file__).resolve())
except Exception:
    pass

print(json.dumps({
    "version": sys.version,
    "prefix": sys.prefix,
    "base_prefix": sys.base_prefix,
    "sys_path": list(sys.path),
    "platform": platform.platform(),
    "distributions": sorted(
        distributions, key=lambda item: (item["name"], item["version"], str(item["local_path"]))
    ),
    "module_file": module_file,
}, sort_keys=True))
'''
        try:
            probe = subprocess.run(
                [python, "-c", probe_script],
                cwd=str(root),
                capture_output=True,
                text=True,
                timeout=20,
                check=False,
                env=probe_env,
            )
        except Exception:
            return None
        if probe.returncode != 0:
            return None
        try:
            runtime = json.loads(probe.stdout)
        except (TypeError, ValueError):
            return None

        editable_sources = []
        root_resolved = root.resolve()
        for distribution in runtime.get("distributions", []):
            if not distribution.get("editable"):
                continue
            local_path = distribution.get("local_path")
            if not local_path:
                return None
            source_root = Path(local_path).resolve()
            if not source_root.is_dir():
                return None
            try:
                source_root.relative_to(root_resolved)
                continue  # Already covered by the task workspace fingerprint.
            except ValueError:
                pass
            source_state = _workspace_cache_state(source_root)
            if source_state is None:
                return None
            editable_sources.append({
                "path": str(source_root),
                "state": source_state,
            })

        module_file = runtime.get("module_file")
        if module_file:
            module_path = Path(module_file).resolve()
            try:
                module_path.relative_to(root_resolved)
            except ValueError:
                package_root = module_path.parent.parent
                if not any(item["path"] == str(package_root) for item in editable_sources):
                    package_state = _workspace_cache_state(package_root)
                    if package_state is None:
                        return None
                    editable_sources.append({
                        "path": str(package_root),
                        "state": package_state,
                    })

        return {
            "kind": "python",
            "executable": str(Path(python).resolve()),
            "site_packages": site,
            "runtime": runtime,
            "editable_sources": editable_sources,
        }

    if argv and argv[0] == "node":
        node = shutil.which("node") or (
            "/opt/homebrew/bin/node" if Path("/opt/homebrew/bin/node").exists() else None
        )
        if not node:
            return None
        try:
            version = subprocess.run(
                [node, "--version"], capture_output=True, text=True,
                timeout=10, check=False, env=probe_env,
            )
        except Exception:
            return None
        if version.returncode != 0:
            return None
        manifests = (
            "package.json", "package-lock.json", "npm-shrinkwrap.json",
            "pnpm-lock.yaml", "yarn.lock", "bun.lock", "bun.lockb",
            "node_modules/.package-lock.json", "node_modules/.modules.yaml",
            "node_modules/.pnpm/lock.yaml", "node_modules/.yarn-state.yml",
        )
        dependency_state = []
        for relative in manifests:
            dependency = root / relative
            try:
                if dependency.is_file():
                    if dependency.stat().st_size > _EVIDENCE_CACHE_MAX_DIFF_BYTES:
                        return None
                    dependency_state.append((relative, _sha256(dependency.read_bytes())))
            except OSError:
                return None
        node_modules = root / "node_modules"
        has_install_metadata = any(
            (root / relative).is_file()
            for relative in (
                "node_modules/.package-lock.json",
                "node_modules/.modules.yaml",
                "node_modules/.pnpm/lock.yaml",
                "node_modules/.yarn-state.yml",
            )
        )
        if node_modules.exists() and not has_install_metadata:
            return None
        return {
            "kind": "node",
            "executable": str(Path(node).resolve()),
            "version": (version.stdout or version.stderr or "").strip(),
            "dependencies": dependency_state,
            "platform": sys.platform,
        }

    if argv and argv[0] == "vitest":
        vitest = _resolve_local_vitest(root)
        node = shutil.which("node") or (
            "/opt/homebrew/bin/node" if Path("/opt/homebrew/bin/node").exists() else None
        )
        if not vitest or not node:
            return None
        try:
            version = subprocess.run(
                [node, "--version"], capture_output=True, text=True,
                timeout=10, check=False, env=probe_env,
            )
        except Exception:
            return None
        if version.returncode != 0:
            return None
        manifests = (
            "package.json", "package-lock.json", "npm-shrinkwrap.json",
            "pnpm-lock.yaml", "yarn.lock", "bun.lock", "bun.lockb",
        )
        dependency_state = []
        for relative in manifests:
            dependency = root / relative
            try:
                if dependency.is_file():
                    if dependency.stat().st_size > _EVIDENCE_CACHE_MAX_DIFF_BYTES:
                        return None
                    dependency_state.append((relative, _sha256(dependency.read_bytes())))
            except OSError:
                return None
        for relative in ("node_modules/vitest/package.json",):
            dependency = root / relative
            try:
                if not dependency.is_file():
                    return None
                if dependency.stat().st_size > _EVIDENCE_CACHE_MAX_DIFF_BYTES:
                    return None
                dependency_state.append((relative, _sha256(dependency.read_bytes())))
            except OSError:
                return None
        try:
            bin_digest = _sha256((root / "node_modules" / ".bin" / "vitest").read_bytes())
        except OSError:
            return None
        return {
            "kind": "vitest",
            "executable": str(Path(vitest).resolve()),
            "version": (version.stdout or version.stderr or "").strip(),
            "bin_sha256": bin_digest,
            "dependencies": dependency_state,
            "platform": sys.platform,
        }
    return None


def _passing_evidence_key(
    body: str,
    workspace: Optional[str],
    argv: Sequence[str],
    timeout_seconds: int,
) -> Optional[str]:
    if not workspace or not _cacheable_test_scope(argv):
        return None
    try:
        root = Path(workspace).resolve()
        if not root.is_dir():
            return None
        workspace_state = _workspace_cache_state(root)
        runtime_state = _runtime_cache_state(argv, root)
        if workspace_state is None or runtime_state is None:
            return None
        payload = {
            "schema": "hermes-passing-evidence-v2",
            "workspace": str(root),
            "contract_sha256": _sha256((body or "").encode("utf-8", "surrogatepass")),
            "command": list(argv),
            "timeout_seconds": int(timeout_seconds),
            "execution_environment": {
                "PATH": "/usr/bin:/bin:/usr/sbin:/sbin:/opt/homebrew/bin",
                "LANG": "en_US.UTF-8",
                "PYTHONDONTWRITEBYTECODE": "1",
                "HOME": "isolated-empty-scratch",
                "TMPDIR": "isolated-scratch",
            },
            "workspace_state": workspace_state,
            "runtime_state": runtime_state,
        }
        encoded = json.dumps(
            payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True
        ).encode("utf-8")
        return _sha256(encoded)
    except Exception:
        # Fingerprinting is only an optimization. Uncertainty means rerun.
        return None


def _passing_evidence_key_for_commands(
    body: str,
    workspace: Optional[str],
    commands: Sequence[Sequence[str]],
    timeout_seconds: int,
) -> Optional[str]:
    if any(cmd[:2] in (["vitest", "run"], ("vitest", "run")) and "--no-cache" in cmd for cmd in commands):
        return None
    if len(commands) == 1:
        return _passing_evidence_key(body, workspace, commands[0], timeout_seconds)
    keys = []
    for command in commands:
        key = _passing_evidence_key(body, workspace, command, timeout_seconds)
        if key is None:
            return None
        keys.append(key)
    return _sha256("\n".join(keys).encode("utf-8"))


def extract_test_tally(argv: Sequence[str], output: str) -> Optional[dict]:
    """Extract the explicit full-pass tally proven by the SAME gate check.

    Reuses observed_passing_run and its runner-specific parsers so the capture
    cannot be looser than the completion gate. Returns None whenever the count
    is missing or ambiguous — an honest UNKNOWN, never an invented number.
    """
    if not observed_passing_run(argv, output):
        return None
    text = output or ""
    runner = Path(argv[0]).name if argv else ""
    if runner == "node":
        _, total = _node_tally(_NODE_TOTAL, text)
        _, passed = _node_tally(_NODE_PASS, text)
        _, failed = _node_tally(_NODE_FAIL, text)
        if total is None or passed is None or failed is None or total < 1:
            return None
        return {
            "passed": passed, "failed": failed, "total": total,
            "tally": f"{passed}/{total}", "source": "node.test.tap", "exit_code": 0,
        }
    if runner == "python3":
        ran = _PY_RAN.search(text)
        if ran:
            count = int(ran.group(1))
            return {
                "passed": count, "failed": 0, "total": count,
                "tally": f"{count}/{count}", "source": "unittest.Ran+OK", "exit_code": 0,
            }
        passed = _PY_PASSED.search(text)
        if passed:
            count = int(passed.group(1))
            return {
                "passed": count, "failed": 0, "total": count,
                "tally": f"{count}/{count}", "source": "python.passed", "exit_code": 0,
            }
    if runner in ("vitest", "vitest.mjs"):
        clean = _ANSI_ESCAPE.sub("", text)
        m = re.search(r"(?m)^\s*Tests\s+(\d+)\s+passed\s*\((\d+)\)\s*$", clean)
        if m and int(m.group(1)) == int(m.group(2)) and int(m.group(1)) >= 1:
            count = int(m.group(1))
            return {
                "passed": count, "failed": 0, "total": count,
                "tally": f"{count}/{count}", "source": "vitest.Tests", "exit_code": 0,
            }
    if list(argv) == ["/bin/bash", _SUPPLY_TEST]:
        m = re.search(r"=== Results: (\d+) passed, 0 failed ===", text)
        if m:
            count = int(m.group(1))
            return {
                "passed": count, "failed": 0, "total": count,
                "tally": f"{count}/{count}", "source": "supply.test.sh", "exit_code": 0,
            }
    return None


def cached_passing_test_tally(key: Optional[str]) -> Optional[dict]:
    """Return the tally captured with a still-fresh cached passing run."""
    if key is None or _cached_passing_evidence_age(key) is None:
        return None
    return _EVIDENCE_TALLY_CACHE.get(key)


def _cached_passing_evidence_age(key: str) -> Optional[float]:
    recorded = _EVIDENCE_CACHE.get(key)
    if recorded is None:
        return None
    age = time.monotonic() - recorded
    if age < 0 or age > _EVIDENCE_CACHE_TTL_SECONDS:
        _EVIDENCE_CACHE.pop(key, None)
        _EVIDENCE_TALLY_CACHE.pop(key, None)
        return None
    _EVIDENCE_CACHE.move_to_end(key)
    return age


def _remember_passing_evidence(key: str, tally: Optional[dict] = None) -> None:
    _EVIDENCE_CACHE[key] = time.monotonic()
    _EVIDENCE_CACHE.move_to_end(key)
    if tally is not None:
        _EVIDENCE_TALLY_CACHE[key] = tally
        _EVIDENCE_TALLY_CACHE.move_to_end(key)
    else:
        _EVIDENCE_TALLY_CACHE.pop(key, None)
    while len(_EVIDENCE_CACHE) > _EVIDENCE_CACHE_MAX_ENTRIES:
        _EVIDENCE_CACHE.popitem(last=False)
        if _EVIDENCE_TALLY_CACHE:
            _EVIDENCE_TALLY_CACHE.popitem(last=False)


def _declared_publish(body: str) -> Optional[str]:
    raw = contract_field(body, "publish").strip().upper()
    if raw in ("MAIN", "PR"):
        return raw
    # Contracts also carry it inline inside a section line
    # ("BOUNDARY: ... publish=MAIN ..."), so fall back to a token scan.
    match = re.search(r"\bpublish\s*[:=]\s*(MAIN|PR)\b", body or "", re.I)
    return match.group(1).upper() if match else None


# A delivery gate that demands MAIN containment while the same contract forbids
# merging/deploying forces the worker to break its own BOUNDARY (native order
# t_067cbf9e, Runs 2128-2172). Fail closed on that exact contradiction instead
# of either silently dropping the publish gate or compelling a forbidden merge.
# The lawful revision is an explicit ``publish=PR`` declaration in PASS written
# through the CAS-guarded native contract amendment along the original order
# identity; without it the conflict still blocks completion.
_PUBLISH_CONFLICT_PATTERNS = (
    re.compile(
        r"(?:不得|禁止|严禁|不允许|不可)(?:[^。；;\n]{0,12}?)?"
        r"(?:合并(?:、|或|和|及|/|，)?部署|部署(?:、|或|和|及|/|，)?合并)"
    ),
    re.compile(r"(?i)\b(?:do not|must not|never)\s+merge\s+(?:or|and)\s+deploy\b"),
)


def _publish_boundary_conflict_text(body: str) -> bool:
    text = "\n".join(contract_field(body, key) for key in ("GOAL", "PASS", "BOUNDARY"))
    return any(pattern.search(text) for pattern in _PUBLISH_CONFLICT_PATTERNS)


def _pass_publish_amendment(body: str) -> Optional[str]:
    """Explicit publish target declared in a CAS-guarded PASS amendment."""
    match = re.search(
        r"(?<![\w-])publish\s*[:=]\s*(PR|MAIN|EVIDENCE|NONE)\b",
        contract_field(body, "PASS") or "",
        re.I,
    )
    return match.group(1).upper() if match else None


def _evidence_delivery_boundary_text(body: str) -> bool:
    """Only an explicit read-only boundary may opt out of MAIN publication."""
    text = contract_field(body, "BOUNDARY") or ""
    return bool(re.search(r"严格只读|只读诊断|只读取证|纯只读|read[- ]only", text, re.I))


def effective_contract(body: str) -> dict:
    """Single canonical effective contract reading for a native card.

    The immutable body footer keeps the original ``publish`` intake field so
    CAS amendment hashes and ACK anchors remain byte-stable. Only when a
    conflicting ``publish=MAIN`` card has an explicit CAS-guarded PASS
    amendment declaring ``publish=PR`` does that declaration become the one
    effective publish target; every other field comes from the body as-is.
    All consumers (native delivery gate and MCP authorization readback) must
    resolve ``publish`` through this same rule rather than reading both the
    footer and the PASS declaration independently.
    """
    fields = {
        key: contract_field(body, key)
        for key in (
            "GOAL", "PASS", "BOUNDARY", "RETURN", "task_key", "write_key",
            "order_id", "contract_hash", "intake_contract_hash", "publish",
            "allowed_paths", "billing_policy", "data_scope", "outcome_ref",
            "gap_key", "priority", "authorization_ref", "WHO",
        )
    }
    declared = _declared_publish(body)
    pass_publish = _pass_publish_amendment(body)
    if (
        declared == "MAIN"
        and pass_publish in ("EVIDENCE", "NONE")
        and _evidence_delivery_boundary_text(body)
    ):
        # Read-only diagnostic/evidence delivery: the CAS-guarded PASS
        # amendment may retire MAIN publication; no publication is required.
        fields.pop("publish", None)
    elif (
        declared == "MAIN"
        and _publish_boundary_conflict_text(body)
        and pass_publish == "PR"
    ):
        fields["publish"] = "PR"
    elif declared is not None:
        fields["publish"] = declared
    return fields


def publish_requirement(body: str) -> Optional[str]:
    """The single effective ``MAIN`` / ``PR`` publish target, else None."""
    return effective_contract(body).get("publish") or None


def publish_contract_conflict(body: str) -> bool:
    """True when ``publish=MAIN`` contradicts an explicit no-merge/no-deploy rule."""
    if _declared_publish(body) != "MAIN":
        return False
    pass_publish = _pass_publish_amendment(body)
    if pass_publish in ("EVIDENCE", "NONE") and _evidence_delivery_boundary_text(body):
        return False
    if not _publish_boundary_conflict_text(body):
        return False
    return pass_publish != "PR"


def check_publish(workspace: Optional[str], requirement: str) -> dict:
    """Offline check that the delivered commit actually left the workspace.

    Uses only local remote-tracking refs, so it never blocks on the network.
    A missing ``origin/*`` ref means "cannot tell", which is recorded instead
    of guessed.
    """
    if not workspace or not Path(workspace).is_dir():
        return {"publish": requirement, "status": "skipped_no_workspace"}
    root = Path(workspace)
    head = _git(root, "rev-parse", "HEAD")
    if head.returncode != 0:
        return {"publish": requirement, "status": "skipped_not_a_repo"}
    sha = (head.stdout or "").strip()
    if requirement == "MAIN":
        main = _git(root, "rev-parse", "--verify", "--quiet", "origin/main")
        if main.returncode != 0:
            return {"publish": requirement, "status": "skipped_no_origin_main"}
        contained = _git(root, "merge-base", "--is-ancestor", sha, "origin/main")
        if contained.returncode == 0:
            stamp = _git(root, "show", "-s", "--format=%cI", sha)
            published_at = (
                (stamp.stdout or "").strip()
                if stamp.returncode == 0 and (stamp.stdout or "").strip()
                else None
            )
            return {"publish": requirement, "status": "published", "sha": sha,
                    "published_at": published_at}
        return {"publish": requirement, "status": "unpublished", "sha": sha,
                "detail": "HEAD is not contained in origin/main"}
    pushed = _git(root, "for-each-ref", "--contains", sha, "refs/remotes/origin")
    if pushed.returncode != 0 or not (pushed.stdout or "").strip():
        return {"publish": requirement, "status": "unpublished", "sha": sha,
                "detail": "HEAD is not on any origin branch"}
    return {"publish": requirement, "status": "published", "sha": sha}


def _receipt_workspace_commit(workspace: str, publish: dict) -> Optional[tuple[str, str]]:
    sha = publish.get("sha")
    if publish.get("status") != "published" or not isinstance(sha, str):
        return None
    if re.fullmatch(r"[0-9a-f]{40}", sha) is None:
        return None
    try:
        root = Path(workspace)
        head = _git(root, "rev-parse", "HEAD")
        state = _git(root, "status", "--porcelain", "--untracked-files=normal")
        on_main = _git(root, "merge-base", "--is-ancestor", sha, "origin/main")
        message = _git(root, "show", "-s", "--format=%B", sha)
    except (OSError, subprocess.SubprocessError):
        return None
    if head.returncode != 0 or head.stdout.strip() != sha:
        return None
    if state.returncode != 0 or state.stdout.strip() or on_main.returncode != 0:
        return None
    if message.returncode != 0:
        return None
    subject, _, body = message.stdout.partition("\n")
    task_ids = set(re.findall(r"(?m)^(?:Native order|B05-Task): (t_[a-z0-9]{4,40})[ \t]*$", body))
    task_ids.update(re.findall(r"\[(?:B05 )?(t_[a-z0-9]{4,40})\]", subject))
    if len(task_ids) != 1:
        return None
    return sha, task_ids.pop()


_ADOPTION_REQUIRED = (
    "adopt_ref",
    "adopt_main_head",
    "adopt_at",
    "tested_workspace_commit",
    "test",
    "adopted_from_task",
    "adopted_from_order",
    "adopted_from_commit",
    "source_commit_date",
)
_ADOPTION_ATTRIBUTION = frozenset({"model", "provider", "resource_id", "session_id"})
_ADOPTION_MARKERS = frozenset(
    {
        "adopt_ref",
        "adopt_main_head",
        "adopt_at",
        "tested_workspace_commit",
        "adopted_from_task",
        "adopted_from_order",
        "adopted_from_commit",
        "source_commit_date",
    }
)
_PUBLICATION_MARKERS = frozenset({"publish_ref", "publish_commit", "publish_at"})
_FULL_SHA = re.compile(r"[0-9a-f]{40}\Z")
_NATIVE_TASK_ID = re.compile(r"t_[a-z0-9]{4,40}\Z")
_ADOPTION_ORDER_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,199}\Z")
_ADOPTION_TEST_TALLY = re.compile(
    r"PASS ([1-9][0-9]*)/([1-9][0-9]*)(?: \([^()]+\))?\Z"
)
_ISO_INSTANT = re.compile(
    r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})\Z"
)


def _adoption_error(detail: str) -> DeliveryEvidenceError:
    return DeliveryEvidenceError(
        "adoption_rejected", ["kanban_complete", "--adoption-receipt"], detail
    )


def _receipt_line_fields(line: str) -> Optional[dict[str, str]]:
    """Parse one ``key=value|key=value`` machine line; None if malformed."""
    fields: dict[str, str] = {}
    for part in line.split("|"):
        key, sep, value = part.partition("=")
        key, value = key.strip(), value.strip()
        if not sep or not key or key in fields:
            return None
        fields[key] = value
    return fields


def _adoption_claim(receipt: Optional[str]) -> Optional[dict[str, str]]:
    """Extract the one adoption receipt supplied by the current Run.

    A normal publish receipt is not an adoption receipt and returns None so
    the existing MAIN path is untouched. Anything that looks like an adoption
    receipt but is incomplete, duplicated, contradictory or mixed with a
    publication claim fails closed instead of being ignored.
    """
    claims: list[dict[str, str]] = []
    marker = re.compile(
        r"(?:^|[|\s])(?:" + "|".join(sorted(_ADOPTION_MARKERS)) + r")="
    )
    for raw in (receipt or "").splitlines():
        line = raw.strip()
        if not line or marker.search(line) is None:
            continue
        fields = _receipt_line_fields(line)
        if fields is None:
            raise _adoption_error(
                f"malformed or duplicate adoption receipt fields: {line[:200]}"
            )
        claimed_publication = sorted(_PUBLICATION_MARKERS & set(fields))
        if claimed_publication:
            raise _adoption_error(
                "adoption receipt also claims publication: "
                + ",".join(claimed_publication)
            )
        missing = [key for key in _ADOPTION_REQUIRED if key not in fields]
        if missing:
            raise _adoption_error(
                "adoption receipt is missing fields: " + ",".join(missing)
            )
        unknown = sorted(
            set(fields) - set(_ADOPTION_REQUIRED) - _ADOPTION_ATTRIBUTION
        )
        if unknown:
            raise _adoption_error(
                "adoption receipt has unknown fields: " + ",".join(unknown)
            )
        claims.append({key: fields[key] for key in _ADOPTION_REQUIRED})
    if len(claims) > 1:
        raise _adoption_error("more than one adoption receipt in the Run result")
    if not claims:
        return None
    published = re.compile(
        r"(?:^|[|\s])(?:" + "|".join(sorted(_PUBLICATION_MARKERS)) + r")="
    )
    for raw in (receipt or "").splitlines():
        if published.search(raw):
            raise _adoption_error(
                "Run result mixes an adoption receipt with a publication claim"
            )
    return claims[0]


def _validate_adoption_claim(claim: dict[str, str]) -> None:
    if claim["adopt_ref"] != "refs/heads/main":
        raise _adoption_error("adopt_ref must be refs/heads/main")
    for key in ("adopt_main_head", "tested_workspace_commit", "adopted_from_commit"):
        if _FULL_SHA.fullmatch(claim[key]) is None:
            raise _adoption_error(
                f"{key} is not a full 40-character lowercase commit sha"
            )
    if _NATIVE_TASK_ID.fullmatch(claim["adopted_from_task"]) is None:
        raise _adoption_error("adopted_from_task is not a native task id")
    if _ADOPTION_ORDER_ID.fullmatch(claim["adopted_from_order"]) is None:
        raise _adoption_error("adopted_from_order is not an order id")
    tally = _ADOPTION_TEST_TALLY.fullmatch(claim["test"])
    if tally is None:
        raise _adoption_error(
            "test must be a complete PASS N/N tally with a denominator"
        )
    if tally.group(1) != tally.group(2):
        raise _adoption_error("test tally is not a complete PASS N/N")
    if _ISO_INSTANT.fullmatch(claim["adopt_at"]) is None:
        raise _adoption_error("adopt_at is not an ISO-8601 instant")
    if (
        claim["source_commit_date"] != "UNKNOWN"
        and _ISO_INSTANT.fullmatch(claim["source_commit_date"]) is None
    ):
        raise _adoption_error("source_commit_date is not an ISO-8601 instant")


def _bind_adoption_claim(
    claim: dict[str, str],
    *,
    body: str,
    task_id: Optional[str],
    run_id: Optional[int],
    order_id: Optional[str],
) -> None:
    """Bind the receipt to THIS Run, task and order, never to the source."""
    if not isinstance(run_id, int) or isinstance(run_id, bool) or run_id <= 0:
        raise _adoption_error("adoption receipt is not bound to an active Run")
    if not isinstance(task_id, str) or _NATIVE_TASK_ID.fullmatch(task_id) is None:
        raise _adoption_error("adoption receipt is not bound to the current task")
    current_order = (order_id or contract_field(body, "order_id")).strip()
    if _ADOPTION_ORDER_ID.fullmatch(current_order) is None:
        raise _adoption_error("current order id is unavailable; cannot bind adoption")
    if claim["adopted_from_task"] == task_id:
        raise _adoption_error("adopted_from_task is the current task identity")
    if claim["adopted_from_order"] == current_order:
        raise _adoption_error("adopted_from_order is the current order identity")


def _adoption_git(root: Path, *args: str, what: str) -> str:
    proc = _git(root, *args)
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or "").strip()[:300]
        raise _adoption_error(f"cannot read {what}: {detail}")
    return (proc.stdout or "").strip()


def _blob_sha256(root: Path, blob: str) -> str:
    proc = subprocess.run(
        ["git", "-C", str(root), "cat-file", "blob", blob],
        capture_output=True,
        timeout=60,
        check=False,
    )
    if proc.returncode != 0:
        raise _adoption_error(f"cannot read blob {blob}")
    return hashlib.sha256(proc.stdout).hexdigest()


def _tree_fact(root: Path, revision: str, path: str) -> Optional[tuple[str, str]]:
    """(mode, sha256 of the exact blob bytes) or None when the path is absent."""
    proc = _git(root, "ls-tree", "-z", revision, "--", path)
    if proc.returncode != 0:
        raise _adoption_error(f"cannot read {revision}:{path}")
    entry = None
    for record in (proc.stdout or "").split("\0"):
        if not record:
            continue
        meta, _, name = record.partition("\t")
        if name == path:
            entry = meta
    if entry is None:
        return None
    parts = entry.split()
    if len(parts) != 3 or parts[1] != "blob":
        raise _adoption_error(f"unsupported tree entry for {revision}:{path}")
    mode, _kind, blob = parts
    if mode not in ("100644", "100755"):
        raise _adoption_error(f"unsupported file mode {mode} for {revision}:{path}")
    return mode, _blob_sha256(root, blob)


def _commit_changed_paths(root: Path, revision: str) -> set[str]:
    proc = _git(root, "show", "--name-only", "--pretty=format:", "--no-renames", revision)
    if proc.returncode != 0:
        raise _adoption_error(f"cannot list changed files of {revision}")
    return {line.strip() for line in (proc.stdout or "").splitlines() if line.strip()}


def _workspace_changed_paths(root: Path, body: str, head: str) -> set[str]:
    base = contract_field(body, "base_sha").strip()
    if _FULL_SHA.fullmatch(base) is None:
        proc = _git(root, "merge-base", head, "origin/main")
        base = (proc.stdout or "").strip() if proc.returncode == 0 else ""
    if _FULL_SHA.fullmatch(base) is None:
        raise _adoption_error("cannot determine the current order base commit")
    if _git(root, "merge-base", "--is-ancestor", base, head).returncode != 0:
        raise _adoption_error(
            f"base {base} is not an ancestor of the tested workspace commit"
        )
    proc = _git(root, "diff", "--name-only", "--no-renames", base, head)
    if proc.returncode != 0:
        raise _adoption_error("cannot diff the current order against its base")
    return {line.strip() for line in (proc.stdout or "").splitlines() if line.strip()}


def _verify_adoption_source_message(message: str, claim: dict[str, str]) -> None:
    subject, _, rest = message.partition("\n")
    if re.match(r"(?i)^\s*revert\b", subject) or re.search(
        r"(?im)^This reverts commit [0-9a-f]{40}\b", message
    ):
        raise _adoption_error("source commit is a revert")
    task_ids = set(
        re.findall(
            r"(?m)^(?:B05-Task|Native order):\s*(t_[a-z0-9]{4,40})\s*$", rest
        )
    )
    task_ids.update(re.findall(r"\[(?:B05\s+)?(t_[a-z0-9]{4,40})\]", subject))
    if task_ids != {claim["adopted_from_task"]}:
        raise _adoption_error(
            "source commit task markers do not match adopted_from_task: "
            + ",".join(sorted(task_ids) or ["<none>"])
        )
    order_ids = set(
        re.findall(
            r"(?m)^Order id:\s*([A-Za-z0-9][A-Za-z0-9._:-]{0,199})\s*$", rest
        )
    )
    if order_ids != {claim["adopted_from_order"]}:
        raise _adoption_error(
            "source commit order markers do not match adopted_from_order: "
            + ",".join(sorted(order_ids) or ["<none>"])
        )


def _verify_adoption_claim(
    claim: dict[str, str], workspace: str, body: str
) -> dict[str, str]:
    """Prove main already carries the tested bytes from the named source."""
    root = Path(workspace)
    if not root.is_dir():
        raise _adoption_error(f"workspace {workspace!r} is not a directory")
    inside = _git(root, "rev-parse", "--is-inside-work-tree")
    top = _git(root, "rev-parse", "--show-toplevel")
    if inside.returncode != 0 or (inside.stdout or "").strip() != "true":
        raise _adoption_error("workspace is not a Git worktree")
    if (
        top.returncode != 0
        or Path((top.stdout or "").strip()).resolve() != root.resolve()
    ):
        raise _adoption_error("workspace is not the Git worktree root")
    head_proc = _git(root, "rev-parse", "HEAD")
    head = (head_proc.stdout or "").strip()
    if head_proc.returncode != 0 or _FULL_SHA.fullmatch(head) is None:
        raise _adoption_error("cannot read the workspace HEAD")
    if head != claim["tested_workspace_commit"]:
        raise _adoption_error("workspace HEAD is not tested_workspace_commit")
    state = _git(root, "status", "--porcelain", "--untracked-files=normal")
    if state.returncode != 0 or (state.stdout or "").strip():
        raise _adoption_error("workspace is not clean")
    main_proc = _git(root, "rev-parse", "--verify", "--quiet", "origin/main")
    main_sha = (main_proc.stdout or "").strip()
    if main_proc.returncode != 0 or _FULL_SHA.fullmatch(main_sha) is None:
        raise _adoption_error("origin/main is unavailable")
    source = claim["adopted_from_commit"]
    for label, revision in (
        ("adopt_main_head", claim["adopt_main_head"]),
        ("adopted_from_commit", source),
    ):
        if (
            _git(root, "merge-base", "--is-ancestor", revision, main_sha).returncode
            != 0
        ):
            raise _adoption_error(
                f"{label} {revision} is not an ancestor of origin/main"
            )
    if (
        _git(root, "merge-base", "--is-ancestor", source, claim["adopt_main_head"]).returncode
        != 0
    ):
        raise _adoption_error(
            "adopted_from_commit is not an ancestor of adopt_main_head"
        )
    kind = _git(root, "cat-file", "-t", source)
    if kind.returncode != 0 or (kind.stdout or "").strip() != "commit":
        raise _adoption_error(f"adopted_from_commit {source} is not a commit")
    message = _git(root, "show", "-s", "--format=%B", source)
    if message.returncode != 0:
        raise _adoption_error(f"cannot read the message of {source}")
    _verify_adoption_source_message(message.stdout or "", claim)
    allowed = allowed_paths(body)
    if not allowed:
        raise _adoption_error("contract declares no allowed_paths")
    source_files = _commit_changed_paths(root, source)
    if not source_files:
        raise _adoption_error("source commit changed no files")
    for path in sorted(source_files):
        if not _safe_rel(path) or path not in allowed:
            raise _adoption_error(
                f"source commit changed {path} outside the contract allowed_paths"
            )
    changed = _workspace_changed_paths(root, body, head)
    if changed:
        uncovered = sorted(changed - source_files)
        if uncovered:
            raise _adoption_error(
                "source commit does not cover current changed paths: "
                + ",".join(uncovered)
            )
        checked = source_files | changed
    else:
        # The contract base may already contain the verified source artifact,
        # so base..HEAD is empty even though origin/main and the tested
        # workspace carry the exact source bytes. Never relax the byte proof:
        # check every source file against BOTH origin/main and the workspace.
        checked = set(source_files)
    for path in sorted(checked):
        source_fact = _tree_fact(root, source, path)
        main_fact = _tree_fact(root, main_sha, path)
        workspace_fact = _tree_fact(root, head, path)
        if main_fact != source_fact:
            raise _adoption_error(
                f"origin/main does not carry the source artifact for {path}"
            )
        if workspace_fact != source_fact:
            raise _adoption_error(
                f"tested workspace snapshot differs from the source for {path}"
            )
    return {
        "adopt_ref": claim["adopt_ref"],
        "adopt_main_head": claim["adopt_main_head"],
        "adopt_at": claim["adopt_at"],
        "tested_workspace_commit": head,
        "test": claim["test"],
        "adopted_from_task": claim["adopted_from_task"],
        "adopted_from_order": claim["adopted_from_order"],
        "adopted_from_commit": source,
        "source_commit_date": claim["source_commit_date"],
        "origin_main_head": main_sha,
    }


def _failure_focus(body, workspace, argv, output):
    """Persist only bounded contract paths, never diagnostic prose or commands."""
    targets = []
    root = Path(workspace).resolve()
    # Python tracebacks, pytest, and Node/Vitest path:line[:column].
    matches = re.findall(
        r'(?:^|[\s("])(?:file://)?([^\s"()<>:]+)(?:", line |:)([1-9][0-9]{0,6})(?=[:),\s]|$)',
        output[-24000:],
    )
    allowed = set(allowed_paths(body))
    for raw, line in matches + [(arg, None) for arg in argv]:
        if not isinstance(raw, str):
            continue
        try:
            rel = (root / raw).resolve().relative_to(root).as_posix()
        except (ValueError, RuntimeError, OSError):
            continue
        if rel not in allowed or not re.fullmatch(r'[\w./-]{1,200}', rel):
            continue
        if any(item["path"] == rel for item in targets):
            continue
        targets.append({"path": rel, "line": int(line) if line else None})
        if len(targets) == 4:
            break
    return targets


def repair_hint(targets, body):
    allowed = set(allowed_paths(body))
    locations = []
    for item in targets[:4] if isinstance(targets, list) else []:
        if not isinstance(item, dict):
            continue
        p, line = item.get("path"), item.get("line")
        if (not isinstance(p, str) or p not in allowed or p.startswith("/")
                or ".." in p.split("/") or not re.fullmatch(r'[\w./-]{1,200}', p)):
            continue
        locations.append(p + (f":{line}" if type(line) is int and 0 < line < 10000000 else ""))
    return ("Repair focus (previous failure locations, verify against current files): "
            + ", ".join(locations) + ". Check this delta first, preserve unrelated work, "
            "then rerun the original PASS.") if locations else ""


def _same_order_publication(root, body, task_id, order_id):
    """Find a single moved-main publication, never infer acceptance from it."""
    base = contract_field(body, "base_sha")
    if not (_FULL_SHA.fullmatch(base) and _NATIVE_TASK_ID.fullmatch(task_id or "")
            and _ADOPTION_ORDER_ID.fullmatch(order_id or "")
            and contract_field(body, "order_id") == order_id):
        return None

    def read(*args):
        p = _git(root, *args)
        if p.returncode:
            raise _adoption_error("cannot prove same-order publication")
        return p.stdout.rstrip("\n")

    if Path(read("rev-parse", "--show-toplevel")).resolve() != root.resolve() or read("status", "--porcelain"):
        return None
    head = read("rev-parse", "HEAD")
    main = read("rev-parse", "refs/remotes/origin/main")
    if read("show", "-s", "--format=%P", head) != base:
        return None
    if read("merge-base", head, main) != base:
        return None
    ids = read("log", "--format=%H", "--fixed-strings", "--grep=B05-Task: " + task_id,
               "--max-count=2", base + ".." + main).splitlines()
    if len(ids) != 1 or not _FULL_SHA.fullmatch(ids[0]):
        return None
    source = ids[0]
    if not _FULL_SHA.fullmatch(read("show", "-s", "--format=%P", source)):
        return None
    msg = read("show", "-s", "--format=%B", source)
    if ("Native order: " + task_id not in msg.splitlines()
            or "Order id: " + order_id not in msg.splitlines()
            or "B05-Task: " + task_id not in msg.splitlines()):
        return None
    _verify_adoption_source_message(msg, {"adopted_from_task": task_id, "adopted_from_order": order_id})
    def paths(sha):
        return set(read("diff-tree", "-r", "--no-commit-id", "--no-renames", "--name-only",
                        "-z", sha).rstrip("\0").split("\0"))
    changed = paths(head)
    if not changed or changed != paths(source) or not changed <= set(allowed_paths(body)):
        return None
    for path in changed:
        if not _safe_rel(path) or len({_tree_fact(root, sha, path) for sha in (head, source, main)}) != 1:
            return None
    return head, source


def _retest_publication(workspace, body, task_id, order_id, timeout_seconds):
    import tempfile
    root = Path(workspace)
    try:
        proof = _same_order_publication(root, body, task_id, order_id)
    except (DeliveryEvidenceError, OSError, subprocess.SubprocessError):
        return None
    if not proof:
        return None
    head, source = proof
    with tempfile.TemporaryDirectory(prefix="b05-retest-") as tmp:
        checkout = Path(tmp) / "verified"
        def worktree(*args):
            return _git(root, "-c", "core.hooksPath=/dev/null", "worktree", *args, timeout=120)
        try:
            if worktree("add", "--detach", str(checkout), source).returncode:
                raise _adoption_error("published commit found but isolated checkout failed")
            deps = root / "node_modules"
            if deps.is_symlink() and deps.is_dir() and not (checkout / "node_modules").is_symlink() and not (checkout / "node_modules").exists():
                (checkout / "node_modules").symlink_to(deps.resolve(), target_is_directory=True)
            published = check_publish(str(checkout), "MAIN")
            if _receipt_workspace_commit(str(checkout), published) != (source, task_id):
                raise _adoption_error("published checkout identity changed")
            result = evaluate_completion(body, str(checkout), timeout_seconds=timeout_seconds,
                                         _publication_retest=True)
            if (_receipt_workspace_commit(str(checkout), published) != (source, task_id)
                    or proof != _same_order_publication(root, body, task_id, order_id)
                    or result.get("gate") != "passed" or result.get("evidence_reused") is not False):
                raise _adoption_error("publication changed during retest")
            result.update(tested_main_commit=source, tested_native_task=task_id,
                          original_workspace_commit=head)
            return result
        finally:
            if checkout.exists():
                worktree("remove", "--force", str(checkout))


# Equivalent publication acceptance (AROVA-EQUIVALENT-PUBLICATION-V1).
# A card can declare a single already-published MAIN commit that carries the
# exact tested bytes when network egress prevented pushing its own workspace
# HEAD. This is NOT a publication shortcut: the contract must carry an
# Owner-authorized PASS-only verifier amendment, the workspace and the main
# commit must prove identical base lineage and byte-identical allowed-path
# artifacts, and the declared verifier must really run in the trusted native
# source checkout with the authorized baseline-failure count unchanged.
_EQUIVALENT_PUBLISH_ANCHOR = re.compile(r"已发布\s+main\s+([0-9a-f]{8,40})")
_EQUIVALENT_PASS_DECL = re.compile(
    r"实测\s+([1-9][0-9]*)\s+passed\s+且\s+([1-9][0-9]*)\s+项历史基线失败不变"
)
_EQUIVALENT_AUTHORIZED_VERIFIER = re.compile(r"PASS[- ]?only[^。；\n]{0,8}等效验证器修订|等效\s*PASS[- ]?only\s*验证器修订")
_EQUIVALENT_AUTHORIZATION_REF = re.compile(r"#568/[0-9]+")
_EQUIVALENT_PATCH_POST = re.compile(
    r"(?m)^#\s*post:\s*(\S+)\s+SHA256\s+([0-9a-f]{64})\s*$"
)
_EQUIVALENT_PATCH_BASE = re.compile(
    r"(?m)^#\s*base:\s*(\S+)\s+SHA256\s+([0-9a-f]{64})\s*$"
)
_EQUIVALENT_PYTEST_FAIL = re.compile(r"(?m)^(?:FAILED|ERROR)\s+(\S+::\S+)")
_EQUIVALENT_PYTEST_TALLY = re.compile(
    r"(?m)^(\d+)\s+failed,\s*(\d+)\s+passed\b"
)


def _equivalent_error(detail: str) -> DeliveryEvidenceError:
    return DeliveryEvidenceError(
        "equivalent_publication_rejected", ["kanban_complete"], detail
    )


def _eq_git(root: Path, *args: str) -> str:
    proc = _git(root, *args)
    if proc.returncode != 0:
        raise _equivalent_error(
            f"cannot read equivalent publication evidence ({args[0]}): "
            + ((proc.stderr or proc.stdout or "").strip()[:200])
        )
    return (proc.stdout or "").strip()


def _equivalent_baseline_failures(
    deployment_root: Path, target: str, patch_hunk: str,
    expected_base_sha256: str, argv: Sequence[str], timeout_seconds: int,
    test_paths: Sequence[str],
) -> tuple[set[str], str]:
    """Run the declared verifier on a reverse-patched baseline copy."""
    import shutil
    import subprocess
    import tempfile

    copy_roots = {str(Path(item).parts[0]) for item in (*test_paths, target)}
    tmp = Path(tempfile.mkdtemp(prefix="b05-equivalent-baseline-"))
    try:
        for entry in deployment_root.iterdir():
            if entry.name in copy_roots:
                continue
            (tmp / entry.name).symlink_to(entry, target_is_directory=entry.is_dir())
        for name in sorted(copy_roots):
            source = deployment_root / name
            if not source.is_dir():
                raise _equivalent_error(f"baseline copy root is not a directory: {name}")
            shutil.copytree(source, tmp / name, symlinks=True)
        proc = subprocess.run(
            ["git", "apply", "-R", "-p1"],
            cwd=str(tmp), input=patch_hunk, capture_output=True, text=True,
            timeout=60, check=False,
        )
        if proc.returncode != 0:
            raise _equivalent_error(
                "cannot reverse the delivered patch to its declared base"
            )
        baseline_file = tmp / target
        if not baseline_file.is_file() or _sha256(baseline_file.read_bytes()) != expected_base_sha256:
            raise _equivalent_error("reverse-patched baseline bytes do not match the patch base SHA256")
        ok, _code, output = run_declared_tests(
            tmp, argv, timeout_seconds=timeout_seconds
        )
        del ok
        return set(_EQUIVALENT_PYTEST_FAIL.findall(output)), output[-8000:]
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def _equivalent_publication(
    root: Path, body: str, task_id: Optional[str], timeout_seconds: int,
    published_sha: Optional[str] = None,
) -> Optional[dict]:
    """Verify one Owner-authorized equivalent published delivery, else None.

    Returns None only when the contract does not declare an equivalent
    publication. Any declared but unverifiable equivalent fails closed.
    """
    pass_text = contract_field(body, "PASS") or ""
    anchors = set(_EQUIVALENT_PUBLISH_ANCHOR.findall(pass_text))
    if not anchors:
        return None

    def fail(detail: str):
        raise _equivalent_error(detail)

    if not _EQUIVALENT_AUTHORIZED_VERIFIER.search(pass_text):
        fail("authorized PASS-only verifier amendment is missing")

    if not _NATIVE_TASK_ID.fullmatch(task_id or ""):
        fail("equivalent publication requires the current native task identity")
    if len(anchors) != 1:
        fail("contract declares more than one equivalent main commit")
    anchor_hint = anchors.pop()
    declared = _EQUIVALENT_PASS_DECL.search(pass_text)
    if declared is None:
        fail("authorized PASS-only verifier declaration is missing expected passed/baseline counts")
    expected_passed, expected_baseline = int(declared.group(1)), int(declared.group(2))
    auth_ref = contract_field(body, "authorization_ref").strip()
    if auth_ref != "#568/7309189798":
        fail("equivalent publication requires the exact unified Owner authorization_ref")
    if "#568/8176704402" not in pass_text:
        fail("equivalent publication requires the Owner PASS-only verifier decision in PASS")
    base = contract_field(body, "base_sha").strip()
    if _FULL_SHA.fullmatch(base) is None:
        fail("contract base_sha is not a full 40-character lowercase commit sha")
    allowed = allowed_paths(body)
    if not allowed:
        fail("contract declares no allowed_paths")
    contract_order = contract_field(body, "order_id").strip()

    inside = _git(root, "rev-parse", "--is-inside-work-tree")
    top = _git(root, "rev-parse", "--show-toplevel")
    if inside.returncode != 0 or (inside.stdout or "").strip() != "true":
        fail("workspace is not a Git worktree")
    if top.returncode != 0 or Path((top.stdout or "").strip()).resolve() != root.resolve():
        fail("workspace is not the Git worktree root")
    state = _git(root, "status", "--porcelain", "--untracked-files=normal")
    if state.returncode != 0 or (state.stdout or "").strip():
        fail("workspace is not clean")
    head = _eq_git(root, "rev-parse", "HEAD")
    if _FULL_SHA.fullmatch(head) is None:
        fail("cannot read the workspace HEAD")
    if _eq_git(root, "show", "-s", "--format=%P", head) != base:
        fail("workspace HEAD parent is not the contract base_sha")
    main = _eq_git(root, "rev-parse", "--verify", "--quiet", "origin/main")
    if _FULL_SHA.fullmatch(main) is None:
        fail("origin/main is unavailable")
    if _eq_git(root, "merge-base", base, head) != base:
        fail("workspace HEAD is not built on the contract base_sha")
    expected_merge_base = head if published_sha is not None else base
    if _eq_git(root, "merge-base", head, main) != expected_merge_base:
        fail("workspace HEAD does not share the contract base with origin/main")
    ids = _eq_git(
        root, "log", "--format=%H", "--fixed-strings",
        "--grep=B05-Task: " + task_id, "--max-count=6", base + ".." + main,
    ).splitlines()
    if not ids or len(ids) > 6:
        fail("no bounded task-bound publication found on main")
    if not any(sha.startswith(anchor_hint) for sha in ids):
        fail("declared equivalent main hint does not match a task-bound publication on main")
    messages = {
        candidate: _eq_git(root, "show", "-s", "--format=%B", candidate)
        for candidate in ids
    }
    order_ids = set()
    for message in messages.values():
        lines = message.splitlines()
        if (lines and re.match(r"(?i)^\s*revert\b", lines[0])) or re.search(
            r"(?im)^This reverts commit [0-9a-f]{40}\b", message
        ):
            fail("task-bound publication on main is a revert")
        if lines.count("Native order: " + task_id) != 1 or lines.count("B05-Task: " + task_id) != 1:
            fail("task-bound publication markers do not match this order")
        found = set(re.findall(r"(?m)^Order id:\s*(\S+)\s*$", message))
        if len(found) != 1:
            fail("task-bound publication lacks a unique Order id marker")
        order_ids.update(found)
    if len(order_ids) != 1:
        fail("task-bound publications disagree on Order id")
    current_order = order_ids.pop()
    if contract_order and contract_order != current_order:
        fail("published order identity disagrees with the contract order_id")
    if _ADOPTION_ORDER_ID.fullmatch(current_order) is None:
        fail("published order identity is invalid")
    source = next((sha for sha in reversed(ids) if sha.startswith(anchor_hint)), ids[-1])
    if _git(root, "merge-base", "--is-ancestor", source, main).returncode != 0:
        fail("equivalent main commit is not an ancestor of origin/main")
    if _eq_git(root, "merge-base", base, source) != base:
        fail("equivalent main commit is not built on the contract base_sha")
    if published_sha is not None and published_sha != head:
        fail("published HEAD differs from the tested workspace commit")
    if published_sha is None and len(ids) != 1:
        fail("unpublished workspace requires exactly one task-bound equivalent publication on main")
    terminal_sha = published_sha or source

    def changed(revision: str) -> list[str]:
        return [
            item for item in _eq_git(
                root, "diff-tree", "-r", "--no-commit-id", "--no-renames",
                "--name-only", "-z", revision,
            ).rstrip("\0").split("\0") if item
        ]

    head_files = changed(head)
    if not head_files:
        fail("tested workspace commit changed no delivery files")
    for candidate in ids:
        if changed(candidate) != head_files:
            fail("task-bound publications on main do not share the tested delivery path set")
    for path in head_files:
        if not _safe_rel(path) or path not in allowed:
            fail("equivalent delivery changed a path outside allowed_paths")
        facts = {_tree_fact(root, revision, path) for revision in (head, source, main, *ids)}
        if len(facts) != 1 or None in facts:
            fail("equivalent main bytes differ from the tested workspace delivery")
    patch_path = root / head_files[0]
    try:
        patch_text = patch_path.read_bytes().decode("utf-8")
    except (OSError, UnicodeDecodeError):
        fail("delivered patch is not readable UTF-8")
    post = _EQUIVALENT_PATCH_POST.findall(patch_text)
    pre = _EQUIVALENT_PATCH_BASE.findall(patch_text)
    if len(post) != 1 or len(pre) != 1 or post[0][0] != pre[0][0]:
        fail("delivered patch lacks a unique base/post artifact SHA256 header")
    target, post_sha256 = post[0]
    baseline_sha256 = pre[0][1]
    if not _safe_rel(target):
        fail("delivered patch target path is unsafe")
    trusted_roots = [Path.home() / ".hermes/hermes-agent", *_trusted_source_roots()]
    deployment_root = None
    for candidate in trusted_roots:
        artifact = candidate / target
        if artifact.is_file() and _sha256(artifact.read_bytes()) == post_sha256:
            deployment_root = candidate
            break
    if deployment_root is None:
        fail("equivalent artifact post SHA256 is not deployed in any trusted source root")

    parsed = parse_declared_tests(body)
    if parsed["error"] or len(parsed["commands"]) != 1:
        fail("equivalent verifier requires exactly one declared test command")
    argv = parsed["commands"][0]
    test_paths = _runtime_test_paths(argv)
    if not test_paths or any(
        not _safe_rel(item) or not (deployment_root / item).is_file()
        for item in test_paths
    ):
        fail("declared verifier test file is absent from the trusted source root")
    hunks = re.split(r"(?m)^(?=--- a/)", patch_text)
    target_hunk = next(
        (
            hunk for hunk in hunks
            if re.search(r"(?m)^\+\+\+ b/" + re.escape(target) + r"\s*$", hunk)
        ),
        None,
    )
    if target_hunk is None:
        fail("delivered patch has no unified diff for its declared artifact")

    try:
        ok_post, _code_post, output_post = run_declared_tests(
            deployment_root, argv, timeout_seconds=timeout_seconds
        )
    except (OSError, subprocess.SubprocessError) as exc:
        fail(f"equivalent verifier failed to execute: {exc}")
    del ok_post
    tally_post = _EQUIVALENT_PYTEST_TALLY.search(output_post)
    failed_post = set(_EQUIVALENT_PYTEST_FAIL.findall(output_post))
    if tally_post is None:
        fail("equivalent verifier did not produce an explicit pytest tally")
    observed_failed, observed_passed = int(tally_post.group(1)), int(tally_post.group(2))
    if (observed_passed != expected_passed or observed_failed != expected_baseline
            or len(failed_post) != expected_baseline):
        fail("equivalent verifier result does not match the authorized PASS-only declaration")

    try:
        failed_baseline, _baseline_output = _equivalent_baseline_failures(
            deployment_root, target, target_hunk, baseline_sha256,
            argv, timeout_seconds, test_paths,
        )
    except DeliveryEvidenceError:
        raise
    except (OSError, subprocess.SubprocessError) as exc:
        fail(f"baseline verifier failed to execute: {exc}")
    if not failed_post or not failed_post.issubset(failed_baseline):
        fail("equivalent delivery introduced a new test failure against its own baseline")

    published_at = _eq_git(root, "show", "-s", "--format=%cI", terminal_sha)
    return {
        "gate": "passed",
        "command": argv,
        "commands": parsed["commands"],
        "tests": {"status": "passed", "commands": parsed["commands"]},
        "evidence_reused": False,
        "publish": {
            "publish": "MAIN",
            "status": "published",
            "sha": terminal_sha,
            "published_at": published_at,
            "equivalent_publication": True,
        },
        "tested_main_commit": terminal_sha,
        "tested_native_task": task_id,
        "original_workspace_commit": head,
        "equivalent_verifier": {
            "schema": "AROVA-EQUIVALENT-PUBLICATION-V1",
            "authorization_ref": auth_ref,
            "owner_decision": "#568/8176704402",
            "order_id": current_order,
            "base_sha": base,
            "workspace_commit": head,
            "equivalent_main_commit": source,
            "task_bound_main_commits": ids,
            "published_commit": terminal_sha,
            "origin_main_head": main,
            "changed_paths": head_files,
            "patch_blob_sha256": _sha256(patch_path.read_bytes()),
            "artifact": target,
            "artifact_base_sha256": baseline_sha256,
            "artifact_post_sha256": post_sha256,
            "deployment_source": str(deployment_root),
            "commands": parsed["commands"],
            "declared_passed": expected_passed,
            "declared_baseline_failed": expected_baseline,
            "observed_passed": observed_passed,
            "observed_failed": observed_failed,
            "baseline_failed_node_ids": sorted(failed_post),
            "baseline_preexisting_proven": True,
            "pytest_exit_code": 1,
        },
    }

def evaluate_completion(
    body: str,
    workspace: Optional[str],
    *,
    timeout_seconds: int = 300,
    delivery_receipt: Optional[str] = None,
    task_id: Optional[str] = None,
    run_id: Optional[int] = None,
    order_id: Optional[str] = None,
    _publication_retest: bool = False,
) -> dict:
    """Decide whether completion may proceed.

    Order: publishing (offline, contract-declared) then the card's own tests.
    An adoption receipt replaces the publication check only: main must
    already carry the source artifact, and every source/workspace byte is
    proven before the receipt is accepted. Returns a small audit dict (never
    raises for "nothing declared"), or raises DeliveryEvidenceError when the
    contract was not met.
    """
    requirement = publish_requirement(body)
    if publish_contract_conflict(body):
        raise DeliveryEvidenceError(
            "publish_contract_conflict",
            [],
            "the contract requires publish=MAIN while its PASS/BOUNDARY "
            "explicitly forbids merging/deploying; revise the publish target "
            "along the original order identity (e.g. publish=PR) instead of "
            "forcing a boundary violation",
        )
    parsed = parse_declared_tests(body)
    if parsed["error"]:
        raise DeliveryEvidenceError(
            parsed["error"], [], parsed.get("reason") or parsed["error"]
        )
    commands = list(parsed["commands"])
    declared_env = dict(parsed.get("env") or {})

    adoption: Optional[dict[str, str]] = None
    publish = {}
    if commands:
        cross_workspace = _cwb_gate_accept(
            Path(workspace) if workspace else None, body, task_id,
            timeout_seconds,
            published_sha=(publish.get("sha")
                           if publish.get("status") == "published" else None),
        )
        if cross_workspace is not None:
            return cross_workspace

    if requirement:
        adoption = _adoption_claim(delivery_receipt)
        if adoption is not None:
            if requirement != "MAIN":
                raise _adoption_error("adoption requires publish=MAIN")
            _validate_adoption_claim(adoption)
            _bind_adoption_claim(
                adoption,
                body=body,
                task_id=task_id,
                run_id=run_id,
                order_id=order_id,
            )
            publish = {
                "publish": requirement,
                "status": "adopted_pending_verification",
            }
        else:
            publish = check_publish(workspace, requirement)
            if publish["status"] != "published":
                if (requirement == "MAIN" and publish["status"] == "unpublished"
                        and not _publication_retest and commands and task_id):
                    if (order_id and run_id
                            and deployment_source_root(body, workspace) is None):
                        verified = _retest_publication(
                            workspace, body, task_id, order_id, timeout_seconds
                        )
                        if verified is not None:
                            return verified
                    equivalent = _equivalent_publication(
                        Path(workspace), body, task_id, timeout_seconds,
                        published_sha=publish.get("sha")
                        if publish.get("status") == "published" else None,
                    )
                    if equivalent is not None:
                        return equivalent
                detail = publish.get("detail") or publish["status"]
                raise DeliveryEvidenceError(
                    "not_published",
                    ["git", "push", "origin", "HEAD"],
                    (
                        f"the contract requires publish={requirement} but "
                        f"publication is not verified ({detail}). Push the delivered "
                        "commit (the workspace proxy may need git -c "
                        "http.version=HTTP/1.1), then call kanban_complete again. "
                        "If egress is blocked, kanban_block with the real error "
                        "instead of closing the card."
                    ),
                )
    if not commands:
        if adoption is not None:
            raise _adoption_error("adoption requires a declared test to verify")
        if requirement:
            return {
                "gate": "publish_only",
                "publish": publish,
            }
        return {"gate": "no_declared_test"}

    # Deployment-type dir tasks: resolve tests against the trusted source
    # checkout, not the empty delivery directory. Normal source tasks retain
    # their own workspace and all deployment provenance remains in the audit.
    execution_workspace = workspace
    deployment_info: dict = {}
    deployment_root = deployment_source_root(body, workspace)
    if deployment_root is not None:
        execution_workspace = str(deployment_root)
        source_sha = ""
        git_result = subprocess.run(
            ["git", "-C", str(deployment_root), "rev-parse", "HEAD"],
            capture_output=True, text=True, timeout=30, check=False,
        )
        if git_result.returncode == 0:
            source_sha = (git_result.stdout or "").strip()
        deployment_info = {
            "deployment_source": str(deployment_root),
            "source_sha": source_sha,
        }
    if adoption is not None and deployment_root is not None:
        raise _adoption_error("adoption is not a deployment task")

    if not execution_workspace or not Path(execution_workspace).is_dir():
        raise DeliveryEvidenceError(
            "runtime_unavailable",
            commands[0],
            f"declared test requires a workspace, but {execution_workspace!r} is not a directory",
        )
    valid_paths, _path_error = _validate_workspace_test_paths(
        Path(execution_workspace), commands[0]
    )
    if not valid_paths:
        equivalent = _equivalent_publication(
            Path(workspace), body, task_id, timeout_seconds,
            published_sha=publish.get("sha") if publish.get("status") == "published" else None,
        )
        if equivalent is not None:
            return equivalent

    evidence_key = _passing_evidence_key_for_commands(
        body, execution_workspace, commands, timeout_seconds
    )
    # Cached test evidence never skips adoption verification: every adoption
    # fact is re-proven against the current workspace and origin/main.
    # The old cache stores a tally, not a tested task/commit pair. It
    # cannot produce a MAIN receipt or prove that all commands ran.
    bind_main = (requirement == "MAIN" and deployment_root is None and adoption is None
                 and task_id and run_id and order_id and not _publication_retest)
    if bind_main and _receipt_workspace_commit(execution_workspace, publish) != (publish.get("sha"), task_id):
        # Retest only a proven same-order publication, never a new Run.
        isolated = _retest_publication(workspace, body, task_id, order_id, timeout_seconds)
        if isolated is not None:
            return isolated
        raise DeliveryEvidenceError("publication_identity_unverified", commands[0],
                                    "Cannot bind the original task to a clean published checkout.")
    if not _publication_retest and requirement != "MAIN" and adoption is None and evidence_key is not None:
        evidence_age = _cached_passing_evidence_age(evidence_key)
        if evidence_age is not None:
            cached_tally = cached_passing_test_tally(evidence_key)
            result = {
                "gate": "passed",
                "command": commands[0],
                "commands": commands,
                "tests": {"status": "passed", "commands": commands},
                "evidence_reused": True,
                "evidence_age_seconds": round(evidence_age, 3),
            }
            if cached_tally:
                result["test_tally"] = cached_tally
                result["tests"]["exit_code"] = 0
                result["tests"]["tally"] = cached_tally["tally"]
            if declared_env:
                result["declared_env"] = declared_env
            if requirement:
                result["publish"] = publish
            if deployment_info:
                result.update(deployment_info)
            return result

    receipt_version = (
        _receipt_workspace_commit(execution_workspace, publish)
        if requirement == "MAIN"
        and deployment_root is None
        and (evidence_key is not None or bind_main)
        and adoption is None
        else None
    )
    failure: Optional[tuple[list[str], str, str]] = None
    passing_tallies: list[dict] = []
    for argv in commands:
        run_kwargs = {"timeout_seconds": timeout_seconds}
        if declared_env:
            run_kwargs["env_overrides"] = declared_env
        ok, code, output = run_declared_tests(
            Path(execution_workspace), argv, **run_kwargs
        )
        if not ok and failure is None:
            failure = (argv, code, output)
        if ok:
            tally = extract_test_tally(argv, output)
            # A successful command without a tally must not short-circuit
            # later commands. Only a complete set is aggregated below.
            if tally is not None:
                passing_tallies.append(tally)
    if failure is not None:
        failed_argv, code, failed_output = failure
        # The tool and event both keep the tail. Never pair the first failing
        # command with a later successful command's log.
        err = DeliveryEvidenceError(code, failed_argv, failed_output[-8000:])
        try:
            err.repair_targets = _failure_focus(body, execution_workspace, failed_argv, failed_output)
            hint = repair_hint(err.repair_targets, body)
            if hint:
                err.output = (err.output + "\n" + hint)[-8000:]
        except (ValueError, TypeError, OSError, RuntimeError):
            err.repair_targets = []
        raise err

    # Do not cache if the tests changed source/worktree state while running.
    current_key = _passing_evidence_key_for_commands(
        body, execution_workspace, commands, timeout_seconds
    )
    # Aggregate explicit passing tallies only when EVERY declared command
    # produced an unambiguous full-pass count. Unknown stays UNKNOWN.
    test_tally: Optional[dict] = None
    if passing_tallies and len(passing_tallies) == len(commands):
        passed = sum(t["passed"] for t in passing_tallies)
        total = sum(t["total"] for t in passing_tallies)
        test_tally = {
            "passed": passed, "failed": 0, "total": total,
            "tally": f"{passed}/{total}", "exit_code": 0,
            "source": "+".join(sorted({t["source"] for t in passing_tallies})),
        }
    if evidence_key is not None and current_key == evidence_key:
        _remember_passing_evidence(evidence_key, test_tally)
    if adoption is not None:
        # Verified after the declared tests ran, so the receipt is bound to
        # the exact workspace state that produced the passing tally.
        return {
            "gate": "passed",
            "command": commands[0],
            "commands": commands,
            "tests": {"status": "passed", "commands": commands},
            "evidence_reused": False,
            "adoption": _verify_adoption_claim(
                adoption, execution_workspace, body
            ),
            **({"test_tally": test_tally} if test_tally else {}),
            **({"declared_env": declared_env} if declared_env else {}),
        }
    result = {
        "gate": "passed",
        "command": commands[0],
        "commands": commands,
        "tests": {"status": "passed", "commands": commands},
        "evidence_reused": False,
    }
    if test_tally:
        result["test_tally"] = test_tally
        result["tests"]["exit_code"] = 0
        result["tests"]["tally"] = test_tally["tally"]
    if declared_env:
        result["declared_env"] = declared_env
    if requirement:
        result["publish"] = publish
    if deployment_info:
        result.update(deployment_info)
    if (
        receipt_version
        and current_key == evidence_key
        and _receipt_workspace_commit(execution_workspace, publish) == receipt_version
    ):
        result["tested_main_commit"], result["tested_native_task"] = receipt_version
    if bind_main and (result.get("tested_main_commit") != publish.get("sha")
                      or result.get("tested_native_task") != task_id):
        raise DeliveryEvidenceError("publication_changed_during_tests", commands[0],
                                    "Published checkout changed during verification.")
    return result

def summarize_failure(err: DeliveryEvidenceError, limit: int = 1200) -> str:
    tail = (err.output or "").strip()
    if len(tail) > limit:
        tail = "..." + tail[-limit:]
    return (
        f"delivery acceptance failed ({err.code}) for: {' '.join(err.command)}\n"
        f"{tail}"
    )
