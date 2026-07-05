# Distributed Job Scheduler

A production-inspired distributed job scheduling platform built for the intern assignment. It uses Python standard library + SQLite so you can open it in VS Code and run it without installing packages.

## Features

- Authentication with bearer tokens
- Organizations, projects, queues, and retry policies
- Immediate, delayed, scheduled, recurring, and batch job creation APIs
- Worker pool that atomically claims jobs, runs jobs concurrently, heartbeats, and shuts down cleanly
- Heartbeat reaper that recovers jobs abandoned by crashed workers
- Idempotency keys and retry-policy snapshotting for safer job submission
- Lifecycle tracking: queued, scheduled, claimed, running, completed, failed, dead letter
- Fixed, linear, and exponential retry backoff
- Execution history, retry history, logs, metrics, and worker assignment
- Responsive web dashboard with queue management, job explorer, worker status, retry actions, and polling updates

## Quick Start

All-in-one mode starts the API, dashboard, scheduler loop, and worker pool together:

```powershell
python scheduler_app.py init
python scheduler_app.py serve --workers 3 --port 8000
```

Open [http://127.0.0.1:8000](http://127.0.0.1:8000).

Demo login:

```text
admin@example.com
admin123
```

## Distributed Worker Demo

To prove the worker is a separate service, run the API in one terminal:

```powershell
python scheduler_app.py api --port 8000
```

Then run one or more workers in other terminals:

```powershell
python scheduler_app.py worker --concurrency 3
python scheduler_app.py worker --concurrency 2
```

If the API is running without a worker, new jobs stay `queued`. As soon as a worker process starts, it polls the database, atomically claims jobs, and completes them.

## One-Click Scripts

Windows helper scripts are included:

```powershell
.\run_all_in_one.bat
.\run_api_only.bat
.\run_worker.bat
.\run_tests.bat
```

## Run Tests

```powershell
python -m unittest discover tests
```

## Useful API Smoke Test

```powershell
$login = Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8000/api/auth/login -ContentType application/json -Body '{"email":"admin@example.com","password":"admin123"}'
$headers = @{ Authorization = "Bearer $($login.token)" }
$projects = Invoke-RestMethod -Headers $headers http://127.0.0.1:8000/api/projects
$projectId = $projects.projects[0].id
$queue = Invoke-RestMethod -Method Post -Headers $headers -Uri "http://127.0.0.1:8000/api/projects/$projectId/queues" -ContentType application/json -Body '{"name":"emails","concurrency_limit":2,"retry_policy":{"strategy":"exponential","max_attempts":3,"base_delay_seconds":3}}'
Invoke-RestMethod -Method Post -Headers $headers -Uri http://127.0.0.1:8000/api/jobs -ContentType application/json -Body "{`"queue_id`":`"$($queue.queue_id)`",`"name`":`"welcome-email`",`"type`":`"echo`",`"payload`":{`"email`":`"user@example.com`"}}"
```

## Job Types Included

- `echo`: returns the payload
- `sleep`: sleeps for `payload.seconds`, heartbeating during execution
- `sum`: sums `payload.numbers`
- `fail`: intentionally fails, useful for testing retries and DLQ

## Deliverables

- Source code: [scheduler_app.py](scheduler_app.py)
- Dashboard: [static/index.html](static/index.html)
- Architecture diagram and ER diagram: [docs/architecture.md](docs/architecture.md)
- API documentation: [docs/api.md](docs/api.md)
- Design decisions: [docs/design-decisions.md](docs/design-decisions.md)
- Worker service explanation: [docs/worker-service.md](docs/worker-service.md)
- Design-doc implementation notes: [docs/design-doc-implementation.md](docs/design-doc-implementation.md)
- Submission checklist: [docs/submission-checklist.md](docs/submission-checklist.md)
- Tests: [tests/test_scheduler.py](tests/test_scheduler.py)
