"""B0.5 contract-amendment anti-oscillation guard (native chain idempotency).

Root cause: event 53595 on t_5ac565c1 reverted PASS to the body SHA already
used by event 53567, producing a duplicate contract_amended event. The guard
reuses the existing contract_amended event history as its idempotency source;
no new ledger, scheduler, approval layer or fee change.
"""

from __future__ import annotations

import hashlib
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

import pytest

from hermes_cli import kanban_db as kb
from test_kanban_contract_amend import AUTH, _amend, _amendment_events, _contract_body, _order, kanban_home


PASS_A = "1. first supported verifier command"
PASS_B = "1. second supported verifier command; explicit PASS-only compatibility"
PASS_C = "1. third supported verifier command; publish evidence delivery"


def test_amend_pass_rejects_oscillation_back_to_prior_body(kanban_home):
    with kb.connect_closing() as conn:
        tid = _order(conn, body=_contract_body(PASS=PASS_A))
        first = _amend(conn, tid, PASS_B)
        first_body = kb.get_task(conn, tid).body
        second = _amend(conn, tid, PASS_C)
        after_body = kb.get_task(conn, tid).body
        events_before = len(_amendment_events(conn, tid))

        with pytest.raises(kb.ContractAmendError, match="oscillation refused"):
            _amend(conn, tid, PASS_B)  # revert to first post-amendment PASS
        assert kb.get_task(conn, tid).body == after_body
        assert len(_amendment_events(conn, tid)) == events_before

        with pytest.raises(kb.ContractAmendError, match="oscillation refused"):
            _amend(conn, tid, PASS_A)  # revert to original card PASS
        assert kb.get_task(conn, tid).body == after_body
        assert len(_amendment_events(conn, tid)) == events_before

        # A genuinely new forward amendment remains allowed.
        third = _amend(conn, tid, "1. fourth supported verifier command; final PASS")
        assert third["post_body_sha256"] != second["post_body_sha256"]
        assert first["post_body_sha256"] == hashlib.sha256(first_body.encode("utf-8")).hexdigest()
        assert len(_amendment_events(conn, tid)) == events_before + 1


def test_old_bug_injection_detects_event_53595_pattern(kanban_home):
    """Pre-fix code accepted a post_body_sha256 already seen in the chain."""
    with kb.connect_closing() as conn:
        tid = _order(conn, body=_contract_body(PASS=PASS_A))
        first = _amend(conn, tid, PASS_B)
        _amend(conn, tid, PASS_C)
        events = _amendment_events(conn, tid)
        seen = {hashlib.sha256(kb.get_task(conn, tid).body.encode("utf-8")).hexdigest()}
        for ev in events:
            seen.add(ev.payload["pre_body_sha256"])
            seen.add(ev.payload["post_body_sha256"])
        oscillated_sha = first["post_body_sha256"]
        assert oscillated_sha in seen, "pre-fix oscillation must be observable"
        with pytest.raises(kb.ContractAmendError, match="oscillation refused"):
            _amend(conn, tid, PASS_B)
