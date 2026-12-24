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
    return {"commands": commands, "error": None, "reason": ""}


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

    scratch = tempfile.mkdtemp(prefix="hermes-accept-")
    env["TMPDIR"] = scratch
    env["HOME"] = scratch
    try:
        if python:
            # Module-mode argv (python3 -m unittest|pytest <files>) is
            # authoritative: execute it verbatim, never rewrite it into file
            # shape candidate invocations.
            if (
                len(runtime) >= 3
                and runtime[1] == "-m"
                and runtime[2] in ("unittest", "pytest")
            ):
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
            "schema": "hermes-passing-evidence-v1",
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
    if len(commands) == 1:
        return _passing_evidence_key(body, workspace, commands[0], timeout_seconds)
    keys = []
    for command in commands:
        key = _passing_evidence_key(body, workspace, command, timeout_seconds)
        if key is None:
            return None
        keys.append(key)
    return _sha256("\n".join(keys).encode("utf-8"))


def _cached_passing_evidence_age(key: str) -> Optional[float]:
    recorded = _EVIDENCE_CACHE.get(key)
    if recorded is None:
        return None
    age = time.monotonic() - recorded
    if age < 0 or age > _EVIDENCE_CACHE_TTL_SECONDS:
        _EVIDENCE_CACHE.pop(key, None)
        return None
    _EVIDENCE_CACHE.move_to_end(key)
    return age


def _remember_passing_evidence(key: str) -> None:
    _EVIDENCE_CACHE[key] = time.monotonic()
    _EVIDENCE_CACHE.move_to_end(key)
    while len(_EVIDENCE_CACHE) > _EVIDENCE_CACHE_MAX_ENTRIES:
        _EVIDENCE_CACHE.popitem(last=False)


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
        r"(?<![\w-])publish\s*[:=]\s*(PR|MAIN)\b",
        contract_field(body, "PASS") or "",
        re.I,
    )
    return match.group(1).upper() if match else None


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
    if (
        declared == "MAIN"
        and _publish_boundary_conflict_text(body)
        and _pass_publish_amendment(body) == "PR"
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
    if not _publish_boundary_conflict_text(body):
        return False
    return _pass_publish_amendment(body) != "PR"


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
            return {"publish": requirement, "status": "published", "sha": sha}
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


def evaluate_completion(
    body: str,
    workspace: Optional[str],
    *,
    timeout_seconds: int = 300,
) -> dict:
    """Decide whether completion may proceed.

    Order: publishing (offline, contract-declared) then the card's own tests.
    Returns a small audit dict (never raises for "nothing declared"), or
    raises DeliveryEvidenceError when the contract was not met.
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

    publish = {}
    if requirement:
        publish = check_publish(workspace, requirement)
        if publish["status"] != "published":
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
        if requirement:
            return {
                "gate": "publish_only",
                "publish": requirement,
                "publish_evidence": publish,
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

    if not execution_workspace or not Path(execution_workspace).is_dir():
        raise DeliveryEvidenceError(
            "runtime_unavailable",
            commands[0],
            f"declared test requires a workspace, but {execution_workspace!r} is not a directory",
        )

    evidence_key = _passing_evidence_key_for_commands(
        body, execution_workspace, commands, timeout_seconds
    )
    if evidence_key is not None:
        evidence_age = _cached_passing_evidence_age(evidence_key)
        if evidence_age is not None:
            result = {
                "gate": "passed",
                "command": commands[0],
                "commands": commands,
                "tests": {"status": "passed", "commands": commands},
                "evidence_reused": True,
                "evidence_age_seconds": round(evidence_age, 3),
            }
            if requirement:
                result["publish"] = publish
            if deployment_info:
                result.update(deployment_info)
            return result

    receipt_version = (
        _receipt_workspace_commit(execution_workspace, publish)
        if requirement == "MAIN" and deployment_root is None and evidence_key is not None
        else None
    )
    transcript: list[str] = []
    failure: Optional[tuple[list[str], str, str]] = None
    for argv in commands:
        ok, code, output = run_declared_tests(
            Path(execution_workspace), argv, timeout_seconds=timeout_seconds
        )
        transcript.append(f"$ {' '.join(argv)}\n{output}")
        if not ok and failure is None:
            failure = (argv, code, output)
    if failure is not None:
        failed_argv, code, _output = failure
        raise DeliveryEvidenceError(code, failed_argv, "\n".join(transcript)[-8000:])

    # Do not cache if the tests changed source/worktree state while running.
    current_key = _passing_evidence_key_for_commands(
        body, execution_workspace, commands, timeout_seconds
    )
    if evidence_key is not None and current_key == evidence_key:
        _remember_passing_evidence(evidence_key)
    result = {
        "gate": "passed",
        "command": commands[0],
        "commands": commands,
        "tests": {"status": "passed", "commands": commands},
        "evidence_reused": False,
    }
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
    return result


def summarize_failure(err: DeliveryEvidenceError, limit: int = 1200) -> str:
    tail = (err.output or "").strip()
    if len(tail) > limit:
        tail = "..." + tail[-limit:]
    return (
        f"delivery acceptance failed ({err.code}) for: {' '.join(err.command)}\n"
        f"{tail}"
    )
