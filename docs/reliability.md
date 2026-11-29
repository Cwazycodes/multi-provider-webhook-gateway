# Reliability: retries, backoff and queue tuning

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

From the DLQ, `make dlq-inspect` counts what's there and `make replay` sends chosen messages back. [ADR 0001](adr/0001-replay-tool-over-sqs-redrive.md) explains why that tool, and not SQS's own redrive.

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

## What checks this

| Check | Where |
|---|---|
| Every queue a function reads hides a message for 6 × the function's timeout plus its batching window, and sends it to a DLQ after at least 5 receives | `queue-outlasts-readers` and `queue-redrives` in `tests/infra/test_guardrails.py` |
| Every SQS event source is capped at 5 at most, whatever a deploy passes, and reserved concurrency covers the caps | `queue-concurrency-cap` and `reserved-covers-queues`, same file |
| The values themselves: 180 s, 5 receives, 15 minutes, 0 s, 5 and 5, a lock between 30 s and 180 s, and the 4.65 s call | `tests/infra/test_template.py` |
| Every client: standard mode, 3 attempts, 0.5 s and 1 s (2 s to read for the poller). Only `clients.py` imports boto3, and no function sleeps | `tests/common/test_clients.py` |
| Only failed messages go back, a failed archive sends back the whole batch, and permanent errors are parked at once | `tests/processor/test_handler.py` |
