"""make drills: each failure drill gets the facts it expects, and fails without the defence
it tests (WG-21)."""

import re
from collections.abc import Callable
from datetime import timedelta
from pathlib import Path

import pytest

from webhook_gateway.common.envelope import Envelope
from webhook_gateway.common.errors import Disposition
from webhook_gateway.ingest.handler import Ingest
from webhook_gateway.local import drills
from webhook_gateway.local.drills import (
    CRASH,
    DRILLS,
    DUPLICATE_STORM,
    DYNAMODB_THROTTLING,
    OUT_OF_ORDER,
    POISON_MESSAGE,
    SQS_UNAVAILABLE,
    Drill,
    Facts,
    Result,
    render,
    run,
)
from webhook_gateway.processor import handler, idempotency
from webhook_gateway.processor.idempotency import Claim, EventRecords, Outcome
from webhook_gateway.processor.subjects import Subjects

Sabotage = Callable[[pytest.MonkeyPatch], None]


@pytest.mark.parametrize("drill", DRILLS, ids=lambda drill: drill.name)
def test_each_drill_gets_the_facts_it_expects(drill: Drill) -> None:
    result = run(drill)

    assert result.got == drill.expected


# Each takes away one defence. A drill that still passed without it would prove nothing.


def forget_claims(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every copy of an event looks new."""
    monkeypatch.setattr(EventRecords, "claim", lambda self, envelope: Claim.CLAIMED)


def retry_everything(monkeypatch: pytest.MonkeyPatch) -> None:
    """A permanent error goes back to SQS like any other."""
    monkeypatch.setattr(handler, "disposition", lambda error: Disposition.RETRY)


def park_everything(monkeypatch: pytest.MonkeyPatch) -> None:
    """A throttled call is parked in the DLQ, as if a retry couldn't help."""
    monkeypatch.setattr(handler, "disposition", lambda error: Disposition.DEAD_LETTER)


def ignore_failed_sends(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ingest answers 202 whether or not SQS took the message."""
    monkeypatch.setattr(Ingest, "_send", lambda self, message: None)


def lock_for_an_hour(monkeypatch: pytest.MonkeyPatch) -> None:
    """A claim's lock outlasts every receive SQS allows."""
    monkeypatch.setattr(idempotency, "LOCK", timedelta(hours=1))


def let_the_last_write_win(monkeypatch: pytest.MonkeyPatch) -> None:
    """Each event overwrites its subject, newer or not."""
    apply = Subjects.apply

    def overwrite(self: Subjects, envelope: Envelope) -> Outcome:
        key = {"pk": {"S": f"SUBJECT#{envelope.subject_id}"}}
        self.dynamodb.delete_item(TableName=self.table_name, Key=key)  # nothing to be newer than
        return apply(self, envelope)

    monkeypatch.setattr(Subjects, "apply", overwrite)


RELIABILITY = Path(__file__).resolve().parents[2] / "docs" / "reliability.md"

# Each drill's sabotage, and every fact that changes without the defence: exactly these.
SABOTAGES: dict[str, tuple[Sabotage, Facts]] = {
    DUPLICATE_STORM.name: (forget_claims, {"claims": "claimed 50"}),
    POISON_MESSAGE.name: (
        retry_everything,
        {"parked": "retries-exhausted 1", "with the reason": "none", "SQS time first": "900 s"},
    ),
    DYNAMODB_THROTTLING.name: (
        park_everything,
        {"batch item failures": "0", "applied 180 s later": "0", "dead-lettered": "4"},
    ),
    SQS_UNAVAILABLE.name: (
        ignore_failed_sends,
        {
            "answer while it's down": "202",
            "event ID given out": "yes",
            "logged as accepted": "1",
            "claims": "none",  # accepted, then lost
        },
    ),
    CRASH.name: (
        lock_for_an_hour,
        {
            "claims": "claimed 2, duplicate 1",
            "SQS time": "900 s",
            "event records": "COMPLETED 2, PROCESSING 1",
            "dead-lettered": "1",
        },
    ),
    OUT_OF_ORDER.name: (
        let_the_last_write_win,
        {"payment states": "failed 2, paid 2, refunded 2", "outcomes": "applied 18"},
    ),
}


@pytest.mark.parametrize("drill", DRILLS, ids=lambda drill: drill.name)
def test_each_drill_fails_without_the_defence_it_tests(
    monkeypatch: pytest.MonkeyPatch, drill: Drill
) -> None:
    sabotage, changed = SABOTAGES[drill.name]  # every drill needs one
    sabotage(monkeypatch)

    got = run(drill).got

    assert {label: v for label, v in got.items() if drill.expected.get(label) != v} == changed


def test_a_failed_fact_is_shown_beside_what_was_expected() -> None:
    got = DUPLICATE_STORM.expected | {"claims": "claimed 50", "surprise": "1"}

    printed = render([Result(DUPLICATE_STORM, got)]).splitlines()

    assert "FAIL  duplicate storm" in printed
    assert "      claims          claimed 50  (expected claimed 1, duplicate 49)" in printed
    assert "      surprise        1  (expected nothing)" in printed
    assert printed[-1] == "0 of 1 drills passed."


def test_make_drills_exits_1_if_any_drill_fails(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(drills, "DRILLS", (DUPLICATE_STORM, OUT_OF_ORDER))
    let_the_last_write_win(monkeypatch)

    assert drills.main() == 1
    assert capsys.readouterr().out.endswith("\n1 of 2 drills passed.\n")


def recorded() -> str:
    """What docs/reliability.md says make drills prints."""
    section = RELIABILITY.read_text().partition("\n## Failure drills\n")[2]
    block = re.search(r"^```text\n(.*?)^```$", section, re.MULTILINE | re.DOTALL)
    assert block, "reliability.md's Failure drills section needs a ```text block"
    return block.group(1)


def test_make_drills_prints_what_reliability_md_records_and_exits_0(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert drills.main() == 0
    assert capsys.readouterr().out == recorded()
