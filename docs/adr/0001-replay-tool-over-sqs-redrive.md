# ADR 0001: Replay the DLQ with our own tool, not SQS's redrive

**Status:** accepted, WG-19

## Context

Messages reach the dead-letter queue (DLQ) in two ways (see `docs/reliability.md`):

- the processor parks a message it can never apply, with `error_type` and `error_reason` attributes;
- SQS moves a message after 5 failed receives, unchanged.

Once the cause is fixed, they need to go back to the main queue. SQS has a built-in way to do that: a DLQ redrive (`StartMessageMoveTask`, or "Start DLQ redrive" in the console) moves a DLQ's messages back to their source queue, at a rate that can be capped at up to 500 a second.

A redrive moves every message, though. In AWS's words, "Amazon SQS doesn't support filtering and modifying messages while redriving them from the dead-letter queue." It has no dry run, and it reports progress only as approximate counts (`ApproximateNumberOfMessagesMoved`), so nothing records which messages went back.

## Decision

`make replay` (`src/webhook_gateway/replay/`) reads the DLQ itself and sends back only what it's asked to:

- **Filters:** `--provider`, `--error-type`, and `--limit` (oldest first). A poison message that will only fail again, or one provider's events, can stay where they are while the rest go back.
- **A dry run by default:** without `--apply` it only lists what it would send. `make dlq-inspect` counts what's there first, by provider, error type and age.
- **An audit trail:** one JSON line per message, giving its DLQ message ID, its new message ID in the main queue, its provider, error type and correlation ID, and when it was first queued. Never its payload.
- **A rate cap:** `--rate`, at most 50 a second, so that a replay doesn't crowd out live events.

Each message goes back with the attributes ingest gave it, not the processor's `error_type` and `error_reason`. It leaves the DLQ only once its send has succeeded.

## Consequences

- A failure between the send and the delete leaves a message in both queues. Replaying it again is harmless: the processor's claim (design note section 7) finds the event already applied and skips it. A test replays the same message twice and checks that the table doesn't change.
- It is code to maintain, where a redrive is a console button. It runs from a laptop, with the operator's own credentials: `ReceiveMessage`, `ChangeMessageVisibility` and `DeleteMessage` on the DLQ, and `SendMessage` on the main queue.
- Reading the DLQ hides each message for a while, as any receive does. The tool releases what it keeps once it finishes, but two replays at the same time would each see only part of the queue. Run one at a time.
- It reads the whole DLQ before it chooses, which suits hundreds or a few thousand messages. For millions, SQS's redrive would be the better tool, filters or not.
