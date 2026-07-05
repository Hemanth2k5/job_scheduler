# API Documentation

Base URL:

```text
http://127.0.0.1:8000
```

All protected endpoints require:

```text
Authorization: Bearer <token>
```

Errors use:

```json
{
  "error": {
    "code": "bad_request",
    "message": "missing required fields: name"
  }
}
```

## Authentication

### Register

`POST /api/auth/register`

```json
{
  "name": "Demo User",
  "email": "demo@example.com",
  "password": "admin123",
  "organization_name": "Demo Org"
}
```

### Login

`POST /api/auth/login`

```json
{
  "email": "admin@example.com",
  "password": "admin123"
}
```

## Projects

### List Projects

`GET /api/projects`

### Create Project

`POST /api/projects`

```json
{
  "name": "Payments",
  "description": "Background work for billing"
}
```

## Queues

### List Queues For Project

`GET /api/projects/{project_id}/queues`

### Create Queue

`POST /api/projects/{project_id}/queues`

```json
{
  "name": "emails",
  "priority": 10,
  "concurrency_limit": 2,
  "retry_policy": {
    "max_attempts": 3,
    "strategy": "exponential",
    "base_delay_seconds": 5,
    "max_delay_seconds": 300
  }
}
```

### Update Queue

`PATCH /api/queues/{queue_id}`

```json
{
  "concurrency_limit": 4,
  "priority": 20,
  "paused": false
}
```

### Pause / Resume

`POST /api/queues/{queue_id}/pause`

`POST /api/queues/{queue_id}/resume`

### Queue Stats

`GET /api/queues/{queue_id}/stats`

## Jobs

### Create Immediate Job

`POST /api/jobs`

Also supported: `POST /api/queues/{queue_id}/jobs`

```json
{
  "queue_id": "que_x",
  "name": "welcome-email",
  "type": "echo",
  "mode": "immediate",
  "payload": { "email": "user@example.com" },
  "idempotency_key": "client-request-123"
}
```

### Create Delayed Job

```json
{
  "queue_id": "que_x",
  "name": "send-later",
  "type": "echo",
  "mode": "delayed",
  "delay_seconds": 60,
  "payload": { "message": "later" }
}
```

### Create Scheduled Job

```json
{
  "queue_id": "que_x",
  "name": "run-at-time",
  "type": "echo",
  "mode": "scheduled",
  "scheduled_at": "2026-07-02T12:00:00Z",
  "payload": { "message": "scheduled" }
}
```

### Create Recurring Job

`POST /api/jobs`

Also supported: `POST /api/queues/{queue_id}/scheduled-jobs`

```json
{
  "queue_id": "que_x",
  "name": "heartbeat-report",
  "type": "echo",
  "mode": "recurring",
  "cron": "every:30",
  "payload": { "message": "recurring" }
}
```

Supported cron demo formats:

- `every:<seconds>`
- `*/N * * * *`

### Create Batch Jobs

`POST /api/jobs/batch`

Also supported: `POST /api/queues/{queue_id}/jobs/batch`

```json
{
  "queue_id": "que_x",
  "name": "daily-import",
  "jobs": [
    { "name": "step-1", "type": "echo", "payload": { "step": 1 } },
    { "name": "step-2", "type": "sum", "payload": { "numbers": [1, 2, 3] } }
  ]
}
```

### List Jobs

`GET /api/jobs?queue_id={queue_id}&status=queued&limit=50&offset=0`

### Job Detail

`GET /api/jobs/{job_id}`

Returns job data, executions, retry history, and logs.

### Retry Failed Job

`POST /api/jobs/{job_id}/retry`

Only `failed` or `dead_letter` jobs can be retried manually.

### Cancel Job

`POST /api/jobs/{job_id}/cancel`

Only `queued`, `scheduled`, or `claimed` jobs can be canceled.

## Dead Letter Queue

### List Dead Letter Jobs

`GET /api/dead-letter-jobs?project_id={project_id}&queue_id={queue_id}&include_resolved=false`

### Resolve Or Retry DLQ Entry

`POST /api/dead-letter-jobs/{dead_letter_id}/resolve`

```json
{
  "action": "retry"
}
```

Use `"resolve"` to dismiss the entry without retrying.

## Workers

### List Workers

`GET /api/workers`

### Active Jobs For Worker

`GET /api/workers/{worker_id}/jobs`

## Metrics

### System Metrics

`GET /api/metrics`
