# Worker Service

The dashboard does not execute jobs. It only creates jobs through the REST API and shows status.

Job execution is handled by the worker service. In all-in-one demo mode, workers are started inside the same Python process as the API:

```powershell
python scheduler_app.py serve --workers 3 --port 8000
```

For a more realistic distributed demo, run the API and workers separately:

```powershell
python scheduler_app.py api --port 8000
python scheduler_app.py worker --concurrency 3
python scheduler_app.py worker --concurrency 2
```

## How Workers Pick Jobs

Each worker thread runs a loop:

1. Poll the database for due jobs.
2. Start a transaction using `BEGIN IMMEDIATE`.
3. Select one job from a non-paused queue where `run_at <= now`.
4. Check the queue concurrency limit.
5. Update the job to `claimed`.
6. Insert a `job_executions` row.
7. Commit the transaction.
8. Execute the job.
9. Mark it `completed`, schedule a retry, or move it to the dead letter queue.

Because claim and execution-record creation happen in one transaction, two workers cannot claim the same job.

## Heartbeats

Workers write heartbeats to:

- `workers.last_seen_at`
- `worker_heartbeats`
- `jobs.last_heartbeat_at`
- `job_executions.heartbeat_at` for long-running jobs

The dashboard reads these tables to show worker health.

## Reaper

The reaper runs beside the scheduler loop. It scans for `claimed` or `running` jobs whose `last_heartbeat_at` is older than the timeout. Those jobs are treated as abandoned:

- If attempts remain, the job is moved back to `scheduled` with retry delay.
- If attempts are exhausted, the job is moved to the dead letter queue.

This is the safety net for crashes, forced process termination, or machine failure.

## Graceful Shutdown

When Ctrl+C is pressed, the worker stops polling, waits for active threads to finish, and marks itself offline.

## Why Jobs Complete Automatically

If you start the app with `serve --workers 3`, there are already three worker threads running in the background. That is why an immediate `echo` job can finish within a second after you create it.

To demonstrate the difference:

1. Start only the API with `python scheduler_app.py api`.
2. Create a job in the dashboard.
3. See it stay `queued`.
4. Start `python scheduler_app.py worker`.
5. Refresh the dashboard and see the job move to `completed`.
