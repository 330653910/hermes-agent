"""Run the actual pinned Hermes test suite, preserving pytest's exit code."""
import hashlib
import os
from pathlib import Path
import sys

SUITE = "tests/tools/test_kanban_tools.py"
DIGEST = "5b108c31f2e52f4325d44494f17b348d4f60b9db525a670ea453cf8757a41087"


def main():
    runtime = Path(sys.prefix).parent.resolve()
    source = Path(os.environ.get("AROVA_CWB_SOURCE", runtime)).resolve()
    test = runtime / SUITE
    if (test.is_symlink() or test.resolve() != test
            or hashlib.sha256(test.read_bytes()).hexdigest() != DIGEST):
        raise SystemExit("unbound Hermes test suite")
    os.chdir(runtime)
    sys.path[:0] = [str(source), str(runtime)]
    import pytest
    from hermes_cli import kanban_delivery
    module = source / "hermes_cli/kanban_delivery.py"
    if module.is_symlink() or Path(kanban_delivery.__file__).resolve() != module:
        raise SystemExit("unbound delivery module")
    before = hashlib.sha256(module.read_bytes()).digest()
    result = pytest.main(["-q", "--tb=no", "-p", "no:cacheprovider", SUITE])
    if hashlib.sha256(test.read_bytes()).hexdigest() != DIGEST:
        raise SystemExit("test suite changed")
    if hashlib.sha256(module.read_bytes()).digest() != before:
        raise SystemExit("delivery module changed during verification")
    return int(result)


if __name__ == "__main__":
    sys.exit(main())
