# Architecture

## Runtime View

```mermaid
flowchart LR
  User["Dashboard / API Client"] --> API["HTTP REST API"]
  API --> Auth["Token Auth"]
  API --> DB[("SQLite Relational DB")]
  Worker["Worker Pool"] --> DB
  Scheduler["Recurring Scheduler"] --> DB
  Worker --> Runner["Job Executor"]
  Runner --> DB
  Reaper["Heartbeat Reaper"] --> DB
  Dashboard["Static Dashboard"] --> API
```

The API, scheduler loop, and worker pool run in one process for local testing. The claim algorithm is database-backed and can be moved to multiple processes or machines if they point at the same relational database.

## Job Lifecycle

```mermaid
stateDiagram-v2
  [*] --> Queued
  [*] --> Scheduled
  Scheduled --> Queued: run_at due
  Queued --> Claimed: atomic claim
  Scheduled --> Claimed: due and claimable
  Claimed --> Running
  Running --> Completed
  Running --> Scheduled: retry delay
  Running --> DeadLetter: max attempts reached
  Queued --> Canceled
  Scheduled --> Canceled
```

## ER Diagram

```mermaid
erDiagram
  USERS ||--o{ API_TOKENS : owns
  USERS ||--o{ ORGANIZATION_MEMBERS : belongs_to
  ORGANIZATIONS ||--o{ ORGANIZATION_MEMBERS : has
  ORGANIZATIONS ||--o{ PROJECTS : owns
  PROJECTS ||--o{ QUEUES : owns
  RETRY_POLICIES ||--o{ QUEUES : configures
  QUEUES ||--o{ JOB_BATCHES : groups
  QUEUES ||--o{ JOBS : contains
  JOB_BATCHES ||--o{ JOBS : includes
  WORKERS ||--o{ JOBS : assigned
  WORKERS ||--o{ WORKER_HEARTBEATS : emits
  JOBS ||--o{ JOB_EXECUTIONS : attempts
  JOBS ||--o{ JOB_LOGS : records
  JOB_EXECUTIONS ||--o{ JOB_LOGS : writes
  JOB_EXECUTIONS ||--o{ EXECUTION_RETRIES : creates
  JOBS ||--o{ EXECUTION_RETRIES : tracks
  QUEUES ||--o{ SCHEDULED_JOBS : schedules
  JOBS ||--o| DEAD_LETTER_QUEUE : fails_into
```

## Atomic Claiming

Workers claim with `BEGIN IMMEDIATE`, select one due job from non-paused queues whose active count is below the queue concurrency limit, then update the job to `claimed` and insert a `job_executions` row in the same transaction. State updates use compare-and-swap style `WHERE status = ...` clauses so stale workers cannot blindly overwrite newer state.

This prevents duplicate execution because only one writer can hold the SQLite write lock during claim. In Postgres, the equivalent production pattern would use `SELECT ... FOR UPDATE SKIP LOCKED`.

## Heartbeat Reaper

Workers update `jobs.last_heartbeat_at` and `job_executions.heartbeat_at` while jobs run. The reaper scans for stale `claimed` or `running` jobs whose heartbeat is older than the timeout. It closes the stale execution, then either schedules a retry or moves the job to the dead letter queue.

This is the lease/heartbeat pattern recommended in the design guide. Graceful shutdown is useful, but crash recovery must work even when a process disappears without cleanup.

## Scaling Notes

- Move from SQLite to Postgres for multi-host production use.
- Keep the same schema and change the claim query to row-level locking.
- Add per-tenant rate limiting at the API layer.
- Shard high-volume queues by `queue_id` or hash of `job_id`.
- Move job execution to separate worker processes when payload handlers become CPU-heavy.
