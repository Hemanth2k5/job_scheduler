# Design Decisions

## Why Python Standard Library and SQLite

The assignment asks for a testable project. A dependency-free Python implementation makes it easy to run in VS Code on a fresh machine while still demonstrating the important backend ideas: schema design, atomic claiming, retries, worker heartbeats, logs, and a dashboard.

For production, SQLite should be replaced with Postgres. The schema and service boundaries are designed so that change is mostly in the database connection and claim query.

## Relational Model

The schema is normalized around ownership and execution history:

- `users`, `organizations`, and `organization_members` separate identity from tenancy.
- `projects` own `queues`.
- `queues` reference reusable `retry_policies`.
- `jobs` hold current state and scheduling fields.
- `job_executions` preserve every attempt.
- `execution_retries` records retry decisions.
- `job_logs` stores structured execution logs.
- `scheduled_jobs` stores recurring templates.
- `dead_letter_queue` stores permanent failures separately from live job polling.

## Keys, Constraints, and Cascades

All primary keys are text UUID-style IDs with prefixes for readability. Foreign keys model ownership and history. Tenant-owned data cascades from organization to project to queue to jobs. Execution logs and retry records cascade with jobs because they are not meaningful without the job.

`worker_id` on jobs and executions uses `ON DELETE SET NULL` so historical records survive if a worker row is removed.

## Indexes and Performance

Important indexes:

- `idx_jobs_claim(status, run_at, priority DESC, created_at)` supports worker polling.
- `idx_jobs_queue_status(queue_id, status, created_at)` supports dashboard filtering and queue stats.
- `idx_jobs_idempotency(queue_id, idempotency_key)` prevents duplicate client submissions.
- `idx_jobs_running_heartbeat(status, last_heartbeat_at)` supports stale-worker reaping.
- `idx_job_executions_job(job_id, attempt_no)` supports job detail pages.
- `idx_job_logs_job(job_id, created_at)` supports execution log inspection.
- `idx_scheduled_jobs_due(active, next_run_at)` supports recurring schedule polling.

The API uses pagination for job listing to prevent dashboard requests from scanning unbounded history.

## Atomic Claiming

Claiming is done inside a transaction:

1. Start `BEGIN IMMEDIATE`.
2. Select the highest-priority due job from a non-paused queue.
3. Ensure the queue's active claimed/running count is below its concurrency limit.
4. Update the job to `claimed`.
5. Insert a `job_executions` row.
6. Commit.

This gives at-most-once claiming under SQLite's single-writer lock. In production Postgres, use `FOR UPDATE SKIP LOCKED` for higher concurrency.

## Idempotency

The included demo job handlers are deterministic and safe to retry. Job creation also accepts an optional `idempotency_key`; a unique partial index on `(queue_id, idempotency_key)` returns the existing job instead of creating a duplicate if the same client request is retried.

Manual retry resets a failed or dead-lettered job to `queued` and removes the DLQ entry, but keeps all past execution attempts.

## Policy Snapshotting

When a job is created, the queue's retry policy is copied onto the job row as `max_attempts`, `retry_strategy`, `base_delay_seconds`, and `max_delay_seconds`. That means changing the queue retry policy later does not unexpectedly change already-submitted jobs.

## Retry Strategy

Each queue points to a retry policy with:

- `fixed`: always uses `base_delay_seconds`
- `linear`: `base_delay_seconds * attempt_no`
- `exponential`: `base_delay_seconds * 2^(attempt_no - 1)`

All strategies are capped by `max_delay_seconds`.

## Heartbeat Reaper

Workers write heartbeats while running jobs. The reaper scans stale `claimed` and `running` jobs and recovers them by scheduling a retry or moving them to the dead letter queue. This is more reliable than depending on graceful shutdown because real processes can be killed or lose power without cleanup.

## Graceful Shutdown

The worker manager owns a stop event. On shutdown it stops polling, waits for worker threads, and marks the worker offline. Long-running handlers should heartbeat and check cancellation hooks in a production build.

## Security Trade-offs

Passwords are hashed with PBKDF2. Tokens are stored hashed, not in plaintext. Role-based access control is modeled through `organization_members.role`, but this implementation only enforces membership-level access. Full RBAC would add per-route permission checks.

## Bonus Feature Hooks

- Workflow dependencies: add `job_dependencies(parent_job_id, child_job_id)` and make claim query exclude jobs with unfinished parents.
- Rate limiting: add token bucket counters per queue or organization.
- Distributed locking: use Postgres advisory locks or Redis locks around singleton scheduled tasks.
- Queue sharding: partition jobs by queue ID or hash.
- Event-driven execution: wake workers through a message broker after job creation instead of polling.
- WebSocket live updates: replace dashboard polling with server-sent events or WebSockets.
- AI failure summaries: summarize `job_logs` and `error` fields after DLQ insertion.
