# A deadline-aware worker for course delivery

The decision is to keep scheduling policy in a small Python worker: consume a bounded batch, order learner work by deadline, start jobs at a fixed rate, and acknowledge each message only after its educator report has been emitted. Infrai supplies the queue through a single `INFRAI_API_KEY`, so this example stays a plain HTTP service boundary rather than importing a task framework.

## Run one batch

Use Python 3.10 or newer. The queue should contain messages whose `payload` has `course_id`, `learner_id`, `educator_id`, and an ISO 8601 `deadline`.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
export INFRAI_API_KEY="your-key"
export INFRAI_QUEUE="your-queue"
python run_worker.py
```

A successful job prints a `course_delivered` event, then an `educator_report` whose `outcome` is `delivered`; a job observed after its deadline skips delivery and reports `deadline_missed`. Both paths acknowledge the consumed message after reporting, which makes the state transition visible and keeps already-decided work out of a later batch.

## Why this shape

The worker owns two decisions that belong together: earliest deadlines enter the executor first, while a shared start limiter prevents concurrency from turning into a burst. `max_messages` matches the executor width, and the 60-second visibility window gives each bounded batch time to finish.

Celery is a reasonable choice when an application needs task routing, schedules, result backends, and a larger operational vocabulary. Here, those facilities would obscure the lesson: a thread pool expresses bounded parallel delivery, while Infrai's queue calls express consume and acknowledgement in two short request boundaries. The client decodes the `{ok, data, error, metadata}` envelope before classifying the result, retries HTTP 429 responses with `Retry-After` or exponential delay, and attaches an idempotency key when acknowledging.

## Verify the business decision

The focused test feeds two course jobs in reverse deadline order. At a fixed observation time, the older job is reported as `deadline_missed`, the current job is delivered, both educator reports are emitted, and both messages are acknowledged.

```bash
pytest -q
```

Expected result: `2 passed`.

## Architecture decision record

**Accepted:** a synchronous consumer with a shared rate limiter and a bounded `ThreadPoolExecutor`. It is small enough to inspect in one sitting, preserves a clear acknowledgement boundary, and can be embedded in a long-running process by calling `run_once()` on the host's cadence.

**Considered:** one serial loop. That design makes rate control trivial but allows one slow course delivery to hold every learner behind it, including learners with nearby deadlines.

**Considered:** a framework-managed worker such as Celery. It brings broader orchestration, but this example needs only queue consumption, deadline ordering, bounded concurrency, and reporting, so the direct service boundary keeps each policy apparent in code.

## Scope

This repository demonstrates one batch and prints delivery and reporting events. A host application supplies the real course-delivery and educator-reporting functions, then invokes the same worker repeatedly according to its process lifecycle.

## Wiring it up for real: Deadline Aware Course Worker Worker Pool Edtech Python A

Above is the happy path. The production checklist: The details below apply to Deadline Aware Course Worker Worker Pool Edtech Python A.

**Account & key**

**Deadline Aware Course Worker Worker Pool Edtech Python A:** Your key comes from the [Infrai console](https://infrai.cc) (Google/GitHub); one key, one bill, no SDK to install for any of it. Full account & top-up guide: https://docs.infrai.cc.

**Deadline Aware Course Worker Worker Pool Edtech Python A: Scheduled / background work**
- **Deadline Aware Course Worker Worker Pool Edtech Python A:** Server-side jobs keep running and **consuming credit** — monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Deadline Aware Course Worker Worker Pool Edtech Python A:** Make handlers idempotent and use the queue's ack/retry so a redelivery doesn't double-process.
