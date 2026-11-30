"""make demo-local: generated webhooks, faults and an outage, through the whole gateway (WG-20)."""

from collections import Counter
from datetime import timedelta
from itertools import pairwise

import pytest

from webhook_gateway.common.envelope import Provider
from webhook_gateway.local import demo
from webhook_gateway.local.aws import offline
from webhook_gateway.local.demo import Tally, deliveries, faults, main, render, run
from webhook_gateway.replay.dlq import RETRIES_EXHAUSTED

SIGNING = dict.fromkeys(Provider, "test-secret-not-real")


def test_the_providers_take_turns_one_delivery_a_second() -> None:
    sent = list(deliveries(SIGNING, 7, seed=0))

    assert [d.provider for d in sent] == [*Provider, *Provider, Provider.GITHUB]
    gaps = {later.sent_at - earlier.sent_at for earlier, later in pairwise(sent)}
    assert gaps == {timedelta(seconds=1)}


def test_only_dated_signatures_are_ever_stale() -> None:
    stale = {provider: faults(provider).stale_timestamp for provider in Provider}

    assert stale == {Provider.GITHUB: 0.0, Provider.SHOPIFY: 0.0, Provider.STRIPE: 0.05}


def test_every_delivery_is_accounted_for_and_every_accepted_event_settled_once(
    aws: None,
) -> None:
    tally = run(120, seed=1, outage=0.1)

    assert tally.accepted + tally.rejected.total() == 120
    assert set(tally.rejected) <= {"unauthorized", "malformed_json", "schema_invalid"}
    assert tally.balanced()
    assert tally.duplicates > 0  # the generator's duplicates, skipped by the claim
    assert set(tally.dead_lettered) == {RETRIES_EXHAUSTED}  # only the outage's


def test_with_no_outage_nothing_is_dead_lettered_or_retried(aws: None) -> None:
    tally = run(60, seed=1, outage=0.0)

    assert (tally.dead_lettered.total(), tally.retried_for) == (0, timedelta(0))
    assert tally.balanced()


def test_in_a_total_outage_every_accepted_event_is_dead_lettered_after_15_minutes(
    aws: None,
) -> None:
    tally = run(30, seed=1, outage=1.0)

    assert tally.dead_lettered.total() == tally.accepted
    assert tally.outcomes.total() == tally.duplicates == 0
    assert tally.retried_for == timedelta(minutes=15)  # 5 receives, 180 s apart


def test_the_same_seed_gives_the_same_counts() -> None:
    tallies = []
    for _ in range(2):
        with offline():  # each run makes its own stack
            tallies.append(run(60, seed=4, outage=0.1))

    assert tallies[0] == tallies[1]


def test_the_summary_names_every_count_and_says_they_add_up(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert main(["--count", "30", "--seed", "2"]) == 0

    printed = capsys.readouterr().out
    labels = [line.split()[0] for line in printed.splitlines()[2:9]]
    assert labels == [
        "accepted",
        "rejected",
        "applied",
        "stale",
        "unhandled",
        "duplicate",
        "dead-lettered",
    ]
    assert "Every accepted event was applied, skipped or dead-lettered, once." in printed


def test_counts_that_dont_add_up_fail_the_run(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    lost = Tally(
        accepted=3,
        rejected=Counter(),
        failed=1,
        outcomes=Counter(applied=1),
        duplicates=0,
        dead_lettered=Counter(),
        retried_for=timedelta(0),
    )
    monkeypatch.setattr(demo, "run", lambda count, seed, outage: lost)

    assert main(["--count", "4"]) == 1
    assert "3 accepted but 1 settled, and 1 answered with a 5xx" in capsys.readouterr().out


def test_a_5xx_alone_is_enough_to_fail_the_run() -> None:
    tally = Tally(
        accepted=1,
        rejected=Counter(),
        failed=1,
        outcomes=Counter(applied=1),
        duplicates=0,
        dead_lettered=Counter(),
        retried_for=timedelta(0),
    )

    assert not tally.balanced()


def test_a_summary_shows_each_breakdown_by_name() -> None:
    tally = Tally(
        accepted=2,
        rejected=Counter(unauthorized=2, malformed_json=1),
        failed=0,
        outcomes=Counter(applied=1),
        duplicates=0,
        dead_lettered=Counter({RETRIES_EXHAUSTED: 1}),
        retried_for=timedelta(minutes=15),
    )

    lines = render(tally, 5).splitlines()

    assert lines[3].split() == ["rejected", "3", "malformed_json", "1,", "unauthorized", "2"]
    assert lines[-1].endswith("Retries took 15 minutes of SQS time, which the run skipped.")


@pytest.mark.parametrize(
    "args", [["--count", "0"], ["--count", "3001"], ["--outage", "-0.1"], ["--outage", "1.5"]]
)
def test_bad_arguments_exit_with_a_usage_error(args: list[str]) -> None:
    with pytest.raises(SystemExit) as exit_:
        main(args)

    assert exit_.value.code == 2
