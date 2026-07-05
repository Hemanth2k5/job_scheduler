# Design Document Implementation Notes

The attached architecture guide recommends prioritizing reliability over feature count. This submission keeps the stack zero-install for easy evaluation, but implements the important engineering ideas from that guide.

## Implemented

| Guide Topic | Implementation |
| --- | --- |
| API and worker separation | `api`, `worker`, and all-in-one `serve` commands |
| Database as queue | SQLite relational queue for demo; docs explain Postgres upgrade |
| Atomic claiming | Transaction-backed claim with compare-and-swap status update |
| Queue concurrency | Claim query checks active `claimed`/`running` count against queue limit |
| Priority ordering | Claim query orders by `priority DESC, run_at ASC` |
| Heartbeat/reaper pattern | `last_heartbeat_at`, worker heartbeats, `reap_stale_jobs()` |
| Idempotency | Optional `idempotency_key` with unique partial index |
| Retry policy snapshotting | Retry settings copied onto jobs at creation |
| DLQ lifecycle | DLQ entries include reason, summary, resolve, and retry actions |
| Graceful shutdown | Worker marks `draining`, stops polling, then marks offline |
| Dashboard polling | Dashboard polls every 5 seconds instead of WebSockets |

## Deliberate Scope Choices

This project uses Python standard library and SQLite so reviewers can run it without Docker, npm, or pip. In production, the same design should move to:

- Postgres for `FOR UPDATE SKIP LOCKED`, partial indexes, and row-level concurrency.
- Redis for optional rate limiting, distributed locks, and pub/sub.
- A separate React/Vite frontend for a larger dashboard.
- Docker Compose for API, workers, Postgres, Redis, and dashboard.

## Best Demo Point

Run the API without workers:

```powershell
python scheduler_app.py api --port 8000
```

Create a job. It stays queued. Then start:

```powershell
python scheduler_app.py worker --concurrency 3
```

The worker claims and completes the job. This proves the dashboard is not executing jobs directly.
