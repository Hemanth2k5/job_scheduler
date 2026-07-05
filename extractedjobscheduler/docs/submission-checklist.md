# Submission Checklist

## Deliverable Mapping

| Requirement | Where It Is Implemented |
| --- | --- |
| Source code with setup instructions | `scheduler_app.py`, `README.md` |
| Architecture diagram | `docs/architecture.md` |
| ER diagram | `docs/architecture.md` |
| API documentation | `docs/api.md` |
| Design decisions | `docs/design-decisions.md` |
| Automated tests | `tests/test_scheduler.py` |
| Dashboard | `static/index.html`, `static/app.js`, `static/styles.css` |
| Worker service | `WorkerManager` in `scheduler_app.py`, `docs/worker-service.md` |
| Design guide implementation notes | `docs/design-doc-implementation.md` |

## Core Requirement Coverage

| Requirement | Status |
| --- | --- |
| Authentication | Complete: register/login with hashed passwords and bearer tokens |
| Project management | Complete: organizations, members, projects |
| Multiple queues per project | Complete |
| Queue priority | Complete |
| Queue concurrency limit | Complete |
| Retry policy | Complete: fixed, linear, exponential |
| Pause/resume queue | Complete |
| Queue statistics | Complete |
| Immediate jobs | Complete |
| Delayed jobs | Complete |
| Scheduled jobs | Complete |
| Recurring jobs | Complete: `every:N` and `*/N * * * *` |
| Batch jobs | Complete |
| Worker polling | Complete |
| Atomic claim | Complete: transaction-backed claim |
| Concurrent execution | Complete: worker thread pool |
| Heartbeats | Complete |
| Heartbeat reaper | Complete |
| Idempotency keys | Complete |
| Retry policy snapshotting | Complete |
| Graceful shutdown | Complete |
| Retries | Complete |
| Dead letter queue | Complete |
| Execution logs/history | Complete |
| Dashboard monitoring | Complete |
| Pagination/filtering | Complete for job listing |
| Structured errors | Complete |

## Recommended Demo Flow

1. Run `.\run_all_in_one.bat`.
2. Open `http://127.0.0.1:8000`.
3. Login using `admin@example.com` / `admin123`.
4. Create an `echo` job and show it completes quickly.
5. Create a `sleep` job with `{"seconds":5}` and show it moves through running to completed.
6. Create a `fail` job and show retry history and dead letter behavior.
7. Open Workers tab and show online workers.
8. Open `docs/architecture.md` and explain the ER diagram and atomic claim flow.

## Interview Talking Points

- The system stores current job state in `jobs` and immutable attempt history in `job_executions`.
- Queue concurrency is enforced in the claim query, not only in application memory.
- Worker heartbeats make stale worker detection possible.
- Retries are policy-driven and preserve failure history.
- The dashboard uses polling, which is simpler and reliable for this assignment; WebSockets can be added later.
- SQLite is used for zero-install testing. In production, Postgres with `FOR UPDATE SKIP LOCKED` is the natural upgrade.
