# Reliability: retries, backoff, queue tuning and failure drills

Retry settings decide whether a blip heals itself or floods the dead-letter queue (DLQ), so each one here was chosen on purpose. The values live in `template.yaml` and `src/webhook_gateway/common/clients.py`, design note section 9 has them in brief, and the checks listed at the end fail if any of them drifts from this page.

## Where a failure goes

| Failure | What retries it | When it stops |
|---|---|---|
| One AWS call: throttled, a 5xx, or no answer in time | boto3, inside the invocation | after 3 attempts. One that never answers gives up within 4.65 s |
| Ingest still can't queue the event | the provider, after a 503 | on the provider's own schedule (Stripe's lasts up to 3 days) |
| One message in a batch | SQS: the message comes back after the 180 s visibility timeout, and the rest of the batch is deleted | after 5 receives, about 15 minutes: the DLQ |
| The whole batch: the archive can't be written, or the invocation crashes or times out | SQS: every message comes back after 180 s | the same 5 receives |
| A message that can never succeed: not a queue message, or an error marked permanent | nothing | at once: the processor parks it in the DLQ with `error_type` and `error_reason` |
| Two copies of one event at once: the second finds the first's claim | SQS, after 180 s | by then the first has completed the event, so the second is skipped as a duplicate |

The DLQ alarm emails as soon as a message arrives there (design note section 11). From the DLQ, `make dlq-inspect` counts what's there and `make replay` sends chosen messages back. [ADR 0001](adr/0001-replay-tool-over-sqs-redrive.md) explains why that tool, and not SQS's own redrive.

## The settings

| Setting | Value | Why |
|---|---|---|
| Processor timeout | 30 s | a batch is at most 10 messages of key-based writes, plus its archive writes |
| Visibility timeout | 180 s | AWS's advice for a queue Lambda reads: at least six times the function's timeout, plus its batching window. Any shorter and SQS could deliver a message again while an invocation is still working on it. |
| `maxReceiveCount` | 5 | AWS advises at least 5, so a bad minute (a throttled table, a slow deploy) doesn't park healthy messages. More would make a real failure slower to reach the DLQ alarm. |
| Claim lock | 60 s | longer than the 30 s timeout, so a live invocation never loses its claim. Shorter than the 180 s visibility timeout, so a retry finds the failed attempt's lock expired and takes over, rather than spending one of its receives on "busy". |
| Batching window | 0 s | see [Batching window](#batching-window) |
| `MaximumConcurrency`, reserved concurrency | 5 and 5, from one parameter that allows 2 to 5 | see [Concurrency](#concurrency) |
| boto3 | standard mode, 3 attempts, 0.5 s to connect, 1 s to answer | see [boto3](#boto3) |
| DLQ retention | 14 days | time to notice, fix and replay |

## How long a failing message takes to reach the DLQ

About 15 minutes: `maxReceiveCount` × visibility timeout, 5 × 180 s, after it was first received.

| Time | What happens |
|---|---|
| 0:00 | Receive 1. The processor reports the message as failed, and SQS keeps it hidden for 180 s |
| 3:00 | Receive 2 fails |
| 6:00 | Receive 3 fails |
| 9:00 | Receive 4 fails |
| 12:00 | Receive 5 fails |
| 15:00 | Its 5 receives are used up, so SQS moves it to the DLQ instead of delivering it again |

Lambda deletes the messages that succeeded and leaves the failed ones hidden until their visibility timeout ends, so the wait between receives is the whole visibility timeout, however quickly the invocation failed. Raising either number makes the DLQ alarm slower to hear of a real failure. Lowering either risks parking messages that only needed another minute.

## Concurrency

The SQS event source starts with five concurrent invocations and can add up to 300 a minute, up to 1,250. Reserved concurrency alone wouldn't stop it. The event source would keep invoking past the reservation, Lambda would throttle the extra invocations, and each throttled batch would return to the queue having used a receive. Under load, healthy messages could reach the DLQ that way.

So the cap is on the event source itself: `MaximumConcurrency` 5 stops it running more than five invocations at once. Reserved concurrency stays at least as high, as AWS advises (at least the total `MaximumConcurrency` of every SQS event source on the function), so those five are never throttled. Both come from one parameter, `ProcessorConcurrency`, so they can't drift apart. Its `MaxValue` of 5 makes CloudFormation refuse a deploy that passes more, and its `MinValue` of 2 is the least the event source accepts.

## Batching window

At 0 s the event source invokes as soon as it has messages. At low traffic most batches hold one message, which means one invocation and one archive PUT per event. A 1–2 s window collects fuller batches at the cost of up to that much latency, and the load test measures the trade-off. A window also has to be added to the visibility timeout: 6 × 30 s + 2 s is 182 s. The `queue-outlasts-readers` guardrail fails until it is.

## boto3

Every client comes from `common/clients.py`, with one `Config`:

- **Standard retry mode.** It retries throttling, 5xx responses and timeouts, with exponential backoff and jitter. A retry quota stops it retrying while most calls are failing.
- **3 attempts in all** (`total_max_attempts`; `max_attempts` would count only the retries).
- **0.5 s to connect and 1 s to answer.** AWS answers in-region in milliseconds, so an attempt that takes longer has stalled. botocore's defaults, 60 s each, would outlast both functions.  The replay tool's client reads for 2 s: each of its long polls waits up to 1 s for a message, and AWS says the read timeout must outlast that.

A call that never answers therefore gives up after 3 × 1.5 s, plus at most 0.15 s of backoff: 4.65 s, inside ingest's 5 s timeout. Ingest then answers 503 and the provider retries later. In the processor, the message goes back to SQS.

No function sleeps. boto3 waits between attempts, and the visibility timeout between receives. A sleep loop on top of them would spend Lambda time and multiply the attempts boto3 already makes. Only the replay tool, which runs on a laptop, waits on purpose: `--rate` paces its sends.

## Failure drills

Each drill makes one thing go wrong in the whole gateway, running on moto, and checks what happens next. `make drills` runs all six in a few seconds with no AWS account, and CI runs them on every push. Each script is a function in [`src/webhook_gateway/local/drills.py`](../src/webhook_gateway/local/drills.py), named in brackets below.

| Drill | What goes wrong | Expected |
|---|---|---|
| Duplicate storm (`duplicate_storm`) | The same delivery arrives 50 times at once | All 50 are answered 202, as each was queued. The first copy claims the event and the other 49 find it completed, so it's applied once: one event record, one payment state |
| Poison message (`poison_message`) | A deploy has a bug: applying a refund raises an error marked permanent | The refund is parked in the DLQ at once, with its `error_type` and `error_reason`, and the payment beside it is applied. An hour later the fix is deployed and the replay tool sends the refund back. The claim the bug left has long expired, so the refund takes it over and is applied, once |
| DynamoDB throttling (`dynamodb_throttling`) | DynamoDB throttles the first 4 claims in a batch of 10 | The 4 go back to SQS as batch item failures, and the other 6 are applied and deleted. SQS delivers the 4 again 180 s later, and they're applied. Nothing reaches the DLQ |
| SQS unavailable at ingest (`sqs_unavailable`) | Ingest can't reach SQS for 2 minutes | 503 `try_again`, with no event ID and no `accepted` log line: the gateway never claims an event it couldn't queue. The provider's retry, 5 minutes later, is accepted and applied |
| Crash between claim and complete (`crash_between_claim_and_complete`) | An invocation is killed, as a timeout would kill it, after it claimed and applied an event but before it completed it | Lambda gets no response, so SQS delivers the whole batch again 180 s later. The event completed before the crash is skipped as a duplicate, and the crashed one's 60 s lock has expired, so the next attempt takes it over. Applying again is harmless: every payment ends `paid` |
| Out-of-order delivery (`out_of_order_delivery`) | Six payments each fail, succeed and are refunded, a minute apart, and each gets those three events in a different order: all six orders | Every payment ends `refunded`, its newest event's state. Each event that arrives after a newer one is recorded `stale`: 7 of the 18 |

A drill passes only if every fact it reports is the one it expects. Each also has a test that takes away the defence it checks, such as the claim or the lock's expiry, and makes sure the drill then fails.

Failures are injected with botocore event hooks on the gateway's own clients. Each hook raises the error boto3 raises once its 3 attempts are used up, so a drill doesn't sit through boto3's backoff. botocore's Stubber can't do this: it must answer every call its client makes, so nothing would reach moto.

### Recorded results

What `make drills` prints. A test runs the drills and fails if this block differs from their output by a single character.

```text
Failure drills, each in a new gateway on moto with one thing going wrong:

pass  duplicate storm
      answered 202            50
      claims                  claimed 1, duplicate 49
      event records           COMPLETED 1
      payment states          paid 1
      dead-lettered           0
pass  poison message
      parked                  PermanentError 1
      with the reason         bug: refunds can't be applied
      SQS time first          0 s
      after the fix           replayed 1
      refund's claims         taken_over 1
      refunds applied         1
      payment states          refunded 1
      left in the DLQ         0
pass  DynamoDB throttling
      batch item failures     4
      applied at once         6
      applied 180 s later     4
      dead-lettered           0
pass  SQS unavailable at ingest
      answer while it's down  503 try_again
      event ID given out      no
      logged as accepted      0
      answer to the retry     202
      claims                  claimed 1
pass  crash between claim and complete
      claims                  claimed 2, duplicate 1, taken_over 1
      SQS time                180 s
      event records           COMPLETED 3
      payment states          paid 3
      dead-lettered           0
pass  out-of-order delivery
      payment states          refunded 6
      outcomes                applied 11, stale 7

6 of 6 drills passed.
```

## What checks this

| Check | Where |
|---|---|
| Every queue a function reads hides a message for 6 × the function's timeout plus its batching window, and sends it to a DLQ after at least 5 receives | `queue-outlasts-readers` and `queue-redrives` in `tests/infra/test_guardrails.py` |
| Every SQS event source is capped at 5 at most, whatever a deploy passes, and reserved concurrency covers the caps | `queue-concurrency-cap` and `reserved-covers-queues`, same file |
| The values themselves: 180 s, 5 receives, 15 minutes, 0 s, 5 and 5, a lock between 30 s and 180 s, and the 4.65 s call | `tests/infra/test_template.py` |
| Every client: standard mode, 3 attempts, 0.5 s and 1 s (2 s to read for the poller). Only `clients.py` imports boto3, and no function sleeps | `tests/common/test_clients.py` |
| Only failed messages go back, a failed archive sends back the whole batch, and permanent errors are parked at once | `tests/processor/test_handler.py` |
| Each failure drill does what this page records, and fails without the defence it checks | `make drills` and `tests/local/test_drills.py` |
