import argparse
import hashlib
import hmac
import json
import os
import secrets
import socket
import sqlite3
import sys
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse


JOB_STATUSES = {
    "queued",
    "scheduled",
    "claimed",
    "running",
    "completed",
    "failed",
    "dead_letter",
    "canceled",
}


def utcnow():
    return datetime.now(timezone.utc)


def iso(dt=None):
    return (dt or utcnow()).isoformat(timespec="seconds").replace("+00:00", "Z")


def parse_iso(value):
    if not value:
        return None
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value, timezone.utc)
    text = str(value).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    return datetime.fromisoformat(text).astimezone(timezone.utc)


def new_id(prefix):
    return f"{prefix}_{uuid.uuid4().hex[:24]}"


def json_dumps(value):
    return json.dumps(value, separators=(",", ":"), sort_keys=True)


def hash_password(password, salt=None):
    salt = salt or secrets.token_hex(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode(), salt.encode(), 120000)
    return f"pbkdf2_sha256${salt}${digest.hex()}"


def verify_password(password, stored):
    try:
        _, salt, expected = stored.split("$", 2)
    except ValueError:
        return False
    actual = hash_password(password, salt).split("$", 2)[2]
    return hmac.compare_digest(actual, expected)


def token_hash(token):
    return hashlib.sha256(token.encode()).hexdigest()


def calculate_retry_delay(strategy, attempt_no, base_delay, max_delay):
    base_delay = max(1, int(base_delay or 1))
    max_delay = max(base_delay, int(max_delay or base_delay))
    if strategy == "linear":
        delay = base_delay * attempt_no
    elif strategy == "exponential":
        delay = base_delay * (2 ** max(0, attempt_no - 1))
    else:
        delay = base_delay
    return min(delay, max_delay)


def next_cron_time(cron_expr, after=None):
    """Tiny cron helper for demos: supports every:N and */N * * * *."""
    after = after or utcnow()
    text = (cron_expr or "").strip()
    if text.startswith("every:"):
        seconds = int(text.split(":", 1)[1])
        return after + timedelta(seconds=max(1, seconds))
    parts = text.split()
    if len(parts) == 5 and parts[0].startswith("*/"):
        minutes = int(parts[0][2:])
        return after + timedelta(minutes=max(1, minutes))
    raise ValueError("cron must be every:<seconds> or */N * * * *")


class SchedulerDatabase:
    def __init__(self, path):
        self.path = path

    @contextmanager
    def connect(self):
        conn = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA busy_timeout = 30000")
        try:
            yield conn
        finally:
            conn.close()

    def init_schema(self):
        with self.connect() as conn:
            conn.executescript(SCHEMA_SQL)
            self.apply_lightweight_migrations(conn)

    def apply_lightweight_migrations(self, conn):
        """Keep existing local demo databases compatible as the schema evolves."""
        job_columns = table_columns(conn, "jobs")
        job_additions = {
            "project_id": "TEXT",
            "max_attempts": "INTEGER",
            "retry_strategy": "TEXT",
            "base_delay_seconds": "INTEGER",
            "max_delay_seconds": "INTEGER",
            "idempotency_key": "TEXT",
            "last_heartbeat_at": "TEXT",
            "parent_job_id": "TEXT",
        }
        for name, definition in job_additions.items():
            if name not in job_columns:
                conn.execute(f"ALTER TABLE jobs ADD COLUMN {name} {definition}")

        dlq_columns = table_columns(conn, "dead_letter_queue")
        dlq_additions = {
            "resolved": "INTEGER NOT NULL DEFAULT 0",
            "resolved_at": "TEXT",
            "resolved_by": "TEXT",
            "ai_summary": "TEXT",
        }
        for name, definition in dlq_additions.items():
            if name not in dlq_columns:
                conn.execute(f"ALTER TABLE dead_letter_queue ADD COLUMN {name} {definition}")

        conn.executescript(
            """
            CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_idempotency
              ON jobs(queue_id, idempotency_key)
              WHERE idempotency_key IS NOT NULL;
            CREATE INDEX IF NOT EXISTS idx_jobs_project_status ON jobs(project_id, status, created_at);
            CREATE INDEX IF NOT EXISTS idx_jobs_running_heartbeat ON jobs(status, last_heartbeat_at);
            CREATE INDEX IF NOT EXISTS idx_jobs_batch ON jobs(batch_id);
            """
        )
        conn.execute(
            """UPDATE jobs
               SET project_id = (SELECT project_id FROM queues WHERE queues.id = jobs.queue_id)
               WHERE project_id IS NULL"""
        )
        conn.execute(
            """UPDATE jobs
               SET max_attempts = COALESCE(
                     max_attempts,
                     (SELECT rp.max_attempts
                      FROM queues q JOIN retry_policies rp ON rp.id = q.retry_policy_id
                      WHERE q.id = jobs.queue_id),
                     1
                   ),
                   retry_strategy = COALESCE(
                     retry_strategy,
                     (SELECT rp.strategy
                      FROM queues q JOIN retry_policies rp ON rp.id = q.retry_policy_id
                      WHERE q.id = jobs.queue_id),
                     'fixed'
                   ),
                   base_delay_seconds = COALESCE(
                     base_delay_seconds,
                     (SELECT rp.base_delay_seconds
                      FROM queues q JOIN retry_policies rp ON rp.id = q.retry_policy_id
                      WHERE q.id = jobs.queue_id),
                     5
                   ),
                   max_delay_seconds = COALESCE(
                     max_delay_seconds,
                     (SELECT rp.max_delay_seconds
                      FROM queues q JOIN retry_policies rp ON rp.id = q.retry_policy_id
                      WHERE q.id = jobs.queue_id),
                     300
                   )
               WHERE max_attempts IS NULL
                  OR retry_strategy IS NULL
                  OR base_delay_seconds IS NULL
                  OR max_delay_seconds IS NULL"""
        )

    def create_default_admin(self):
        with self.connect() as conn:
            existing = conn.execute("SELECT id FROM users LIMIT 1").fetchone()
            if existing:
                return None
            user_id = new_id("usr")
            org_id = new_id("org")
            project_id = new_id("prj")
            policy_id = new_id("rpol")
            queue_id = new_id("que")
            now = iso()
            conn.execute("BEGIN")
            conn.execute(
                "INSERT INTO users(id,name,email,password_hash,created_at) VALUES(?,?,?,?,?)",
                (user_id, "Demo Admin", "admin@example.com", hash_password("admin123"), now),
            )
            conn.execute(
                "INSERT INTO organizations(id,name,created_at) VALUES(?,?,?)",
                (org_id, "Demo Organization", now),
            )
            conn.execute(
                "INSERT INTO organization_members(id,organization_id,user_id,role,created_at) VALUES(?,?,?,?,?)",
                (new_id("mem"), org_id, user_id, "owner", now),
            )
            conn.execute(
                "INSERT INTO projects(id,organization_id,name,description,created_at) VALUES(?,?,?,?,?)",
                (project_id, org_id, "Default Project", "Demo project", now),
            )
            conn.execute(
                """INSERT INTO retry_policies
                   (id,name,max_attempts,strategy,base_delay_seconds,max_delay_seconds,created_at)
                   VALUES(?,?,?,?,?,?,?)""",
                (policy_id, "Default exponential", 3, "exponential", 5, 300, now),
            )
            conn.execute(
                """INSERT INTO queues
                   (id,project_id,retry_policy_id,name,priority,concurrency_limit,paused,created_at,updated_at)
                   VALUES(?,?,?,?,?,?,?,?,?)""",
                (queue_id, project_id, policy_id, "default", 10, 2, 0, now, now),
            )
            conn.execute("COMMIT")
            return {"email": "admin@example.com", "password": "admin123"}

    def user_for_token(self, token):
        if not token:
            return None
        with self.connect() as conn:
            row = conn.execute(
                """SELECT u.*
                   FROM api_tokens t
                   JOIN users u ON u.id = t.user_id
                   WHERE t.token_hash = ? AND (t.expires_at IS NULL OR t.expires_at > ?)""",
                (token_hash(token), iso()),
            ).fetchone()
            return dict(row) if row else None

    def create_token(self, user_id):
        token = secrets.token_urlsafe(32)
        with self.connect() as conn:
            conn.execute(
                "INSERT INTO api_tokens(id,user_id,token_hash,created_at,expires_at) VALUES(?,?,?,?,?)",
                (new_id("tok"), user_id, token_hash(token), iso(), iso(utcnow() + timedelta(days=7))),
            )
        return token

    def user_can_access_project(self, user_id, project_id):
        with self.connect() as conn:
            row = conn.execute(
                """SELECT p.id
                   FROM projects p
                   JOIN organization_members om ON om.organization_id = p.organization_id
                   WHERE p.id = ? AND om.user_id = ?""",
                (project_id, user_id),
            ).fetchone()
            return bool(row)

    def queue_for_user(self, user_id, queue_id):
        with self.connect() as conn:
            row = conn.execute(
                """SELECT q.*
                   FROM queues q
                   JOIN projects p ON p.id = q.project_id
                   JOIN organization_members om ON om.organization_id = p.organization_id
                   WHERE q.id = ? AND om.user_id = ?""",
                (queue_id, user_id),
            ).fetchone()
            return dict(row) if row else None

    def create_job(
        self,
        queue_id,
        name,
        job_type,
        payload,
        run_at=None,
        priority=None,
        batch_id=None,
        idempotency_key=None,
        parent_job_id=None,
    ):
        job_id = new_id("job")
        now = iso()
        run_at = run_at or utcnow()
        status = "queued" if run_at <= utcnow() else "scheduled"
        with self.connect() as conn:
            queue = conn.execute(
                """SELECT q.priority, q.project_id, rp.max_attempts, rp.strategy,
                          rp.base_delay_seconds, rp.max_delay_seconds
                   FROM queues q
                   JOIN retry_policies rp ON rp.id = q.retry_policy_id
                   WHERE q.id = ?""",
                (queue_id,),
            ).fetchone()
            if not queue:
                raise ValueError("queue not found")
            if idempotency_key:
                existing = conn.execute(
                    "SELECT id FROM jobs WHERE queue_id=? AND idempotency_key=?",
                    (queue_id, idempotency_key),
                ).fetchone()
                if existing:
                    return existing["id"]
            conn.execute(
                """INSERT INTO jobs
                   (id,queue_id,project_id,batch_id,parent_job_id,idempotency_key,name,type,payload,status,
                    priority,run_at,attempt_count,max_attempts,retry_strategy,base_delay_seconds,max_delay_seconds,
                    created_at,updated_at)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    job_id,
                    queue_id,
                    queue["project_id"],
                    batch_id,
                    parent_job_id,
                    idempotency_key,
                    name,
                    job_type,
                    json_dumps(payload or {}),
                    status,
                    int(priority if priority is not None else queue["priority"]),
                    iso(run_at),
                    0,
                    int(queue["max_attempts"]),
                    queue["strategy"],
                    int(queue["base_delay_seconds"]),
                    int(queue["max_delay_seconds"]),
                    now,
                    now,
                ),
            )
            self.add_log(conn, job_id, None, "info", f"Job created with status {status}")
        return job_id

    def add_log(self, conn, job_id, execution_id, level, message, context=None):
        conn.execute(
            "INSERT INTO job_logs(id,job_id,execution_id,level,message,context,created_at) VALUES(?,?,?,?,?,?,?)",
            (new_id("log"), job_id, execution_id, level, message, json_dumps(context or {}), iso()),
        )

    def claim_next_job(self, worker_id):
        now = iso()
        with self.connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                """SELECT j.*
                   FROM jobs j
                   JOIN queues q ON q.id = j.queue_id
                   WHERE j.status IN ('queued','scheduled')
                     AND j.run_at <= ?
                     AND q.paused = 0
                     AND (
                       SELECT COUNT(1)
                       FROM jobs active
                       WHERE active.queue_id = j.queue_id
                         AND active.status IN ('claimed','running')
                     ) < q.concurrency_limit
                   ORDER BY j.priority DESC, j.run_at ASC, j.created_at ASC
                   LIMIT 1""",
                (now,),
            ).fetchone()
            if not row:
                conn.execute("COMMIT")
                return None
            job = dict(row)
            execution_id = new_id("exec")
            attempt_no = int(job["attempt_count"]) + 1
            cur = conn.execute(
                """UPDATE jobs
                   SET status = 'claimed',
                       worker_id = ?,
                       claimed_at = ?,
                       last_heartbeat_at = ?,
                       attempt_count = ?,
                       updated_at = ?
                   WHERE id = ? AND status IN ('queued','scheduled')""",
                (worker_id, now, now, attempt_no, now, job["id"]),
            )
            if cur.rowcount == 0:
                conn.execute("ROLLBACK")
                return None
            conn.execute(
                """INSERT INTO job_executions
                   (id,job_id,worker_id,attempt_no,status,claimed_at,started_at,heartbeat_at,created_at)
                   VALUES(?,?,?,?,?,?,?,?,?)""",
                (execution_id, job["id"], worker_id, attempt_no, "claimed", now, None, now, now),
            )
            self.add_log(conn, job["id"], execution_id, "info", f"Claimed by worker {worker_id}")
            conn.execute("COMMIT")
            job["execution_id"] = execution_id
            job["attempt_no"] = attempt_no
            return job

    def register_worker(self, worker_id, hostname, concurrency):
        with self.connect() as conn:
            conn.execute(
                """INSERT INTO workers(id,hostname,pid,status,concurrency,started_at,last_seen_at)
                   VALUES(?,?,?,?,?,?,?)
                   ON CONFLICT(id) DO UPDATE SET status='online', last_seen_at=excluded.last_seen_at""",
                (worker_id, hostname, os.getpid(), "online", concurrency, iso(), iso()),
            )
            conn.execute(
                "INSERT INTO worker_heartbeats(id,worker_id,status,active_jobs,created_at) VALUES(?,?,?,?,?)",
                (new_id("whb"), worker_id, "online", 0, iso()),
            )

    def heartbeat_worker(self, worker_id):
        with self.connect() as conn:
            active = conn.execute(
                "SELECT COUNT(1) AS c FROM jobs WHERE worker_id = ? AND status IN ('claimed','running')",
                (worker_id,),
            ).fetchone()["c"]
            conn.execute(
                "UPDATE workers SET status='online', last_seen_at=? WHERE id=?",
                (iso(), worker_id),
            )
            conn.execute(
                "INSERT INTO worker_heartbeats(id,worker_id,status,active_jobs,created_at) VALUES(?,?,?,?,?)",
                (new_id("whb"), worker_id, "online", active, iso()),
            )

    def mark_worker_draining(self, worker_id):
        with self.connect() as conn:
            conn.execute("UPDATE workers SET status='draining', last_seen_at=? WHERE id=?", (iso(), worker_id))

    def mark_worker_offline(self, worker_id):
        with self.connect() as conn:
            conn.execute("UPDATE workers SET status='offline', last_seen_at=? WHERE id=?", (iso(), worker_id))

    def reap_stale_jobs(self, timeout_seconds=60):
        cutoff = iso(utcnow() - timedelta(seconds=timeout_seconds))
        reaped = []
        with self.connect() as conn:
            rows = conn.execute(
                """SELECT *
                   FROM jobs
                   WHERE status IN ('claimed','running')
                     AND COALESCE(last_heartbeat_at, updated_at) < ?
                   ORDER BY COALESCE(last_heartbeat_at, updated_at)
                   LIMIT 50""",
                (cutoff,),
            ).fetchall()

            for row in rows:
                job = dict(row)
                now = iso()
                error = f"Worker heartbeat timeout after {timeout_seconds}s"
                latest_execution = conn.execute(
                    "SELECT id FROM job_executions WHERE job_id=? ORDER BY created_at DESC LIMIT 1",
                    (job["id"],),
                ).fetchone()
                execution_id = latest_execution["id"] if latest_execution else None
                cur = conn.execute(
                    """UPDATE jobs
                       SET error=?, updated_at=?
                       WHERE id=?
                         AND status IN ('claimed','running')
                         AND COALESCE(last_heartbeat_at, updated_at) < ?""",
                    (error, now, job["id"], cutoff),
                )
                if cur.rowcount == 0:
                    continue
                if execution_id:
                    conn.execute(
                        "UPDATE job_executions SET status='failed', completed_at=?, error=? WHERE id=?",
                        (now, error, execution_id),
                    )

                attempt_no = int(job["attempt_count"] or 1)
                max_attempts = int(job["max_attempts"] or 1)
                if attempt_no < max_attempts:
                    delay = calculate_retry_delay(
                        job["retry_strategy"],
                        attempt_no,
                        job["base_delay_seconds"],
                        job["max_delay_seconds"],
                    )
                    next_run = utcnow() + timedelta(seconds=delay)
                    if execution_id:
                        conn.execute(
                            """INSERT INTO execution_retries
                               (id,job_id,execution_id,attempt_no,next_run_at,error,created_at)
                               VALUES(?,?,?,?,?,?,?)""",
                            (new_id("ret"), job["id"], execution_id, attempt_no, iso(next_run), error, now),
                        )
                    conn.execute(
                        """UPDATE jobs
                           SET status='scheduled',
                               run_at=?,
                               worker_id=NULL,
                               last_heartbeat_at=NULL,
                               updated_at=?
                           WHERE id=?""",
                        (iso(next_run), now, job["id"]),
                    )
                    self.add_log(conn, job["id"], execution_id, "warning", "Reaper requeued stale job", {"error": error})
                else:
                    conn.execute(
                        """UPDATE jobs
                           SET status='dead_letter',
                               worker_id=NULL,
                               last_heartbeat_at=NULL,
                               completed_at=?,
                               updated_at=?
                           WHERE id=?""",
                        (now, now, job["id"]),
                    )
                    conn.execute(
                        """INSERT OR IGNORE INTO dead_letter_queue
                           (id,job_id,queue_id,reason,failed_at,created_at,ai_summary)
                           VALUES(?,?,?,?,?,?,?)""",
                        (
                            new_id("dlq"),
                            job["id"],
                            job["queue_id"],
                            error,
                            now,
                            now,
                            failure_summary(error, job),
                        ),
                    )
                    self.add_log(conn, job["id"], execution_id, "error", "Reaper moved stale job to DLQ", {"error": error})
                reaped.append(job["id"])
        return reaped

    def run_due_schedules(self):
        with self.connect() as conn:
            rows = conn.execute(
                "SELECT * FROM scheduled_jobs WHERE active = 1 AND next_run_at <= ? ORDER BY next_run_at LIMIT 25",
                (iso(),),
            ).fetchall()
        for row in rows:
            data = dict(row)
            payload = json.loads(data["payload"])
            self.create_job(data["queue_id"], data["name"], data["type"], payload, utcnow(), data["priority"])
            next_run = next_cron_time(data["cron_expr"], utcnow())
            with self.connect() as conn:
                conn.execute(
                    "UPDATE scheduled_jobs SET last_run_at=?, next_run_at=? WHERE id=?",
                    (iso(), iso(next_run), data["id"]),
                )


class WorkerManager:
    def __init__(self, db, concurrency=2):
        self.db = db
        self.concurrency = concurrency
        self.worker_id = new_id("wrk")
        self.stop_event = threading.Event()
        self.threads = []

    def start(self):
        self.db.register_worker(self.worker_id, socket.gethostname(), self.concurrency)
        heartbeat = threading.Thread(target=self._heartbeat_loop, name="worker-heartbeat", daemon=True)
        scheduler = threading.Thread(target=self._schedule_loop, name="recurring-scheduler", daemon=True)
        heartbeat.start()
        scheduler.start()
        self.threads.extend([heartbeat, scheduler])
        for i in range(self.concurrency):
            thread = threading.Thread(target=self._worker_loop, name=f"job-runner-{i + 1}", daemon=True)
            thread.start()
            self.threads.append(thread)

    def stop(self, timeout=10):
        self.db.mark_worker_draining(self.worker_id)
        self.stop_event.set()
        for thread in self.threads:
            thread.join(timeout=timeout)
        self.db.mark_worker_offline(self.worker_id)

    def _heartbeat_loop(self):
        while not self.stop_event.is_set():
            self.db.heartbeat_worker(self.worker_id)
            self.stop_event.wait(5)

    def _schedule_loop(self):
        while not self.stop_event.is_set():
            try:
                self.db.run_due_schedules()
                self.db.reap_stale_jobs(timeout_seconds=60)
            except Exception as exc:
                print(f"scheduler loop error: {exc}", file=sys.stderr)
            self.stop_event.wait(2)

    def _worker_loop(self):
        while not self.stop_event.is_set():
            job = self.db.claim_next_job(self.worker_id)
            if not job:
                self.stop_event.wait(0.5)
                continue
            self.execute_job(job)

    def execute_job(self, job):
        execution_id = job["execution_id"]
        job_id = job["id"]
        started = utcnow()
        try:
            with self.db.connect() as conn:
                cur = conn.execute(
                    """UPDATE jobs
                       SET status='running',
                           started_at=?,
                           last_heartbeat_at=?,
                           updated_at=?
                       WHERE id=? AND status='claimed'""",
                    (iso(started), iso(started), iso(), job_id),
                )
                if cur.rowcount == 0:
                    self.db.add_log(conn, job_id, execution_id, "warning", "Execution skipped because job was no longer claimed")
                    return
                conn.execute(
                    "UPDATE job_executions SET status='running', started_at=?, heartbeat_at=? WHERE id=?",
                    (iso(started), iso(), execution_id),
                )
                self.db.add_log(conn, job_id, execution_id, "info", "Execution started")

            result = run_job_payload(job["type"], json.loads(job["payload"] or "{}"), self.db, job_id, execution_id)
            finished = utcnow()
            duration_ms = int((finished - started).total_seconds() * 1000)
            with self.db.connect() as conn:
                cur = conn.execute(
                    """UPDATE jobs
                       SET status='completed',
                           completed_at=?,
                           duration_ms=?,
                           result=?,
                           last_heartbeat_at=?,
                           updated_at=?
                       WHERE id=? AND status='running'""",
                    (iso(finished), duration_ms, json_dumps(result), iso(finished), iso(), job_id),
                )
                if cur.rowcount == 0:
                    self.db.add_log(conn, job_id, execution_id, "warning", "Completion ignored because job state changed")
                    return
                conn.execute(
                    """UPDATE job_executions
                       SET status='completed', completed_at=?, duration_ms=?, result=?
                       WHERE id=?""",
                    (iso(finished), duration_ms, json_dumps(result), execution_id),
                )
                self.db.add_log(conn, job_id, execution_id, "info", "Execution completed", {"duration_ms": duration_ms})
        except Exception as exc:
            self._handle_failure(job, str(exc))

    def _handle_failure(self, job, error):
        job_id = job["id"]
        execution_id = job["execution_id"]
        with self.db.connect() as conn:
            max_attempts = int(job.get("max_attempts") or 1)
            attempt_no = int(job["attempt_no"])
            conn.execute(
                "UPDATE job_executions SET status='failed', completed_at=?, error=? WHERE id=?",
                (iso(), error, execution_id),
            )
            if attempt_no < max_attempts:
                delay = calculate_retry_delay(
                    job.get("retry_strategy"),
                    attempt_no,
                    job.get("base_delay_seconds"),
                    job.get("max_delay_seconds"),
                )
                next_run = utcnow() + timedelta(seconds=delay)
                cur = conn.execute(
                    """UPDATE jobs
                       SET status='scheduled',
                           run_at=?,
                           worker_id=NULL,
                           last_heartbeat_at=NULL,
                           error=?,
                           updated_at=?
                       WHERE id=? AND status='running'""",
                    (iso(next_run), error, iso(), job_id),
                )
                if cur.rowcount == 0:
                    self.db.add_log(conn, job_id, execution_id, "warning", "Retry scheduling ignored because job state changed")
                    return
                conn.execute(
                    """INSERT INTO execution_retries
                       (id,job_id,execution_id,attempt_no,next_run_at,error,created_at)
                       VALUES(?,?,?,?,?,?,?)""",
                    (new_id("ret"), job_id, execution_id, attempt_no, iso(next_run), error, iso()),
                )
                self.db.add_log(
                    conn,
                    job_id,
                    execution_id,
                    "warning",
                    f"Execution failed; retry {attempt_no + 1} scheduled in {delay}s",
                    {"error": error},
                )
            else:
                cur = conn.execute(
                    """UPDATE jobs
                       SET status='dead_letter',
                           worker_id=NULL,
                           last_heartbeat_at=NULL,
                           error=?,
                           completed_at=?,
                           updated_at=?
                       WHERE id=? AND status='running'""",
                    (error, iso(), iso(), job_id),
                )
                if cur.rowcount == 0:
                    self.db.add_log(conn, job_id, execution_id, "warning", "DLQ transition ignored because job state changed")
                    return
                conn.execute(
                    """INSERT OR IGNORE INTO dead_letter_queue
                       (id,job_id,queue_id,reason,failed_at,created_at,ai_summary)
                       VALUES(?,?,?,?,?,?,?)""",
                    (new_id("dlq"), job_id, job["queue_id"], error, iso(), iso(), failure_summary(error, job)),
                )
                self.db.add_log(conn, job_id, execution_id, "error", "Moved to dead letter queue", {"error": error})


def run_job_payload(job_type, payload, db, job_id, execution_id):
    if job_type == "echo":
        return {"echo": payload}
    if job_type == "sleep":
        seconds = min(float(payload.get("seconds", 1)), 10)
        deadline = time.time() + seconds
        while time.time() < deadline:
            time.sleep(min(1, deadline - time.time()))
            with db.connect() as conn:
                conn.execute("UPDATE job_executions SET heartbeat_at=? WHERE id=?", (iso(), execution_id))
                conn.execute("UPDATE jobs SET last_heartbeat_at=?, updated_at=? WHERE id=?", (iso(), iso(), job_id))
        return {"slept_seconds": seconds}
    if job_type == "sum":
        numbers = payload.get("numbers", [])
        return {"sum": sum(float(n) for n in numbers)}
    if job_type == "fail":
        raise RuntimeError(payload.get("message", "Intentional failure"))
    raise ValueError(f"Unsupported job type: {job_type}")


class ApiHandler(BaseHTTPRequestHandler):
    server_version = "SchedulerAPI/1.0"

    def do_OPTIONS(self):
        self.send_response(204)
        self._cors()
        self.end_headers()

    def do_GET(self):
        self.route("GET")

    def do_POST(self):
        self.route("POST")

    def do_PATCH(self):
        self.route("PATCH")

    def log_message(self, fmt, *args):
        print("%s - %s" % (self.address_string(), fmt % args))

    @property
    def db(self):
        return self.server.db

    def route(self, method):
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        parts = [p for p in path.split("/") if p]
        query = parse_qs(parsed.query)
        try:
            if method == "GET" and path == "/":
                return self.serve_static("static/index.html", "text/html")
            if method == "GET" and path.startswith("/static/"):
                content_type = "text/css" if path.endswith(".css") else "application/javascript"
                return self.serve_static(path.lstrip("/"), content_type)
            if parts[:2] == ["api", "auth"] and method == "POST":
                return self.handle_auth(parts[2] if len(parts) > 2 else "")

            user = self.require_auth()
            if not user:
                return self.send_json(401, {"error": {"code": "unauthorized", "message": "Missing or invalid token"}})

            if method == "GET" and path == "/api/me":
                return self.send_json(200, {"user": public_user(user)})
            if parts == ["api", "projects"]:
                if method == "GET":
                    return self.list_projects(user)
                if method == "POST":
                    return self.create_project(user)
            if len(parts) == 4 and parts[:2] == ["api", "projects"] and parts[3] == "queues":
                if method == "GET":
                    return self.list_project_queues(user, parts[2])
                if method == "POST":
                    return self.create_queue(user, parts[2])
            if parts[:2] == ["api", "queues"] and len(parts) >= 3:
                if len(parts) == 3 and method == "PATCH":
                    return self.update_queue(user, parts[2])
                if len(parts) == 4 and parts[3] == "stats" and method == "GET":
                    return self.queue_stats(user, parts[2])
                if len(parts) == 4 and parts[3] == "jobs" and method == "POST":
                    return self.create_job_endpoint(user, parts[2])
                if len(parts) == 5 and parts[3] == "jobs" and parts[4] == "batch" and method == "POST":
                    return self.create_batch_jobs(user, parts[2])
                if len(parts) == 4 and parts[3] == "scheduled-jobs" and method == "POST":
                    return self.create_job_endpoint(user, parts[2], recurring_only=True)
                if len(parts) == 4 and parts[3] in {"pause", "resume"} and method == "POST":
                    return self.set_queue_pause(user, parts[2], parts[3] == "pause")
            if parts == ["api", "jobs"] and method == "POST":
                return self.create_job_endpoint(user)
            if parts == ["api", "jobs", "batch"] and method == "POST":
                return self.create_batch_jobs(user)
            if parts == ["api", "jobs"] and method == "GET":
                return self.list_jobs(user, query)
            if len(parts) >= 3 and parts[:2] == ["api", "jobs"]:
                if len(parts) == 3 and method == "GET":
                    return self.job_detail(user, parts[2])
                if len(parts) == 4 and parts[3] == "retry" and method == "POST":
                    return self.retry_job(user, parts[2])
                if len(parts) == 4 and parts[3] == "cancel" and method == "POST":
                    return self.cancel_job(user, parts[2])
            if parts == ["api", "dead-letter-jobs"] and method == "GET":
                return self.list_dead_letters(user, query)
            if len(parts) == 4 and parts[:2] == ["api", "dead-letter-jobs"] and parts[3] == "resolve" and method == "POST":
                return self.resolve_dead_letter(user, parts[2])
            if parts == ["api", "workers"] and method == "GET":
                return self.list_workers(user)
            if len(parts) == 4 and parts[:2] == ["api", "workers"] and parts[3] == "jobs" and method == "GET":
                return self.list_worker_jobs(user, parts[2])
            if parts == ["api", "metrics"] and method == "GET":
                return self.metrics(user)
            return self.send_json(404, {"error": {"code": "not_found", "message": "Route not found"}})
        except ValueError as exc:
            return self.send_json(400, {"error": {"code": "bad_request", "message": str(exc)}})
        except sqlite3.IntegrityError as exc:
            return self.send_json(409, {"error": {"code": "conflict", "message": str(exc)}})
        except Exception as exc:
            print(f"request error: {exc}", file=sys.stderr)
            return self.send_json(500, {"error": {"code": "internal_error", "message": str(exc)}})

    def serve_static(self, relative_path, content_type):
        path = os.path.join(os.path.dirname(__file__), relative_path)
        if not os.path.exists(path):
            return self.send_json(404, {"error": {"code": "not_found", "message": "Static file not found"}})
        with open(path, "rb") as fh:
            data = fh.read()
        self.send_response(200)
        self._cors()
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def handle_auth(self, action):
        data = self.read_json()
        if action == "register":
            return self.register(data)
        if action == "login":
            return self.login(data)
        return self.send_json(404, {"error": {"code": "not_found", "message": "Auth route not found"}})

    def register(self, data):
        require_fields(data, ["name", "email", "password", "organization_name"])
        user_id = new_id("usr")
        org_id = new_id("org")
        now = iso()
        with self.db.connect() as conn:
            conn.execute("BEGIN")
            conn.execute(
                "INSERT INTO users(id,name,email,password_hash,created_at) VALUES(?,?,?,?,?)",
                (user_id, data["name"], data["email"].lower(), hash_password(data["password"]), now),
            )
            conn.execute("INSERT INTO organizations(id,name,created_at) VALUES(?,?,?)", (org_id, data["organization_name"], now))
            conn.execute(
                "INSERT INTO organization_members(id,organization_id,user_id,role,created_at) VALUES(?,?,?,?,?)",
                (new_id("mem"), org_id, user_id, "owner", now),
            )
            project_id = new_id("prj")
            conn.execute(
                "INSERT INTO projects(id,organization_id,name,description,created_at) VALUES(?,?,?,?,?)",
                (project_id, org_id, "Main Project", "", now),
            )
            policy_id = new_id("rpol")
            conn.execute(
                """INSERT INTO retry_policies
                   (id,name,max_attempts,strategy,base_delay_seconds,max_delay_seconds,created_at)
                   VALUES(?,?,?,?,?,?,?)""",
                (policy_id, "Default exponential", 3, "exponential", 5, 300, now),
            )
            conn.execute("COMMIT")
        token = self.db.create_token(user_id)
        return self.send_json(201, {"token": token, "user": {"id": user_id, "email": data["email"].lower()}, "project_id": project_id})

    def login(self, data):
        require_fields(data, ["email", "password"])
        with self.db.connect() as conn:
            row = conn.execute("SELECT * FROM users WHERE email = ?", (data["email"].lower(),)).fetchone()
        if not row or not verify_password(data["password"], row["password_hash"]):
            return self.send_json(401, {"error": {"code": "invalid_credentials", "message": "Invalid email or password"}})
        token = self.db.create_token(row["id"])
        return self.send_json(200, {"token": token, "user": public_user(dict(row))})

    def list_projects(self, user):
        with self.db.connect() as conn:
            rows = conn.execute(
                """SELECT p.*
                   FROM projects p
                   JOIN organization_members om ON om.organization_id = p.organization_id
                   WHERE om.user_id = ?
                   ORDER BY p.created_at DESC""",
                (user["id"],),
            ).fetchall()
        return self.send_json(200, {"projects": [dict(row) for row in rows]})

    def create_project(self, user):
        data = self.read_json()
        require_fields(data, ["name"])
        with self.db.connect() as conn:
            org = conn.execute(
                "SELECT organization_id FROM organization_members WHERE user_id=? ORDER BY created_at LIMIT 1",
                (user["id"],),
            ).fetchone()
            project_id = new_id("prj")
            conn.execute(
                "INSERT INTO projects(id,organization_id,name,description,created_at) VALUES(?,?,?,?,?)",
                (project_id, org["organization_id"], data["name"], data.get("description", ""), iso()),
            )
        return self.send_json(201, {"project_id": project_id})

    def list_project_queues(self, user, project_id):
        if not self.db.user_can_access_project(user["id"], project_id):
            return self.send_json(404, {"error": {"code": "not_found", "message": "Project not found"}})
        with self.db.connect() as conn:
            rows = conn.execute("SELECT * FROM queues WHERE project_id=? ORDER BY name", (project_id,)).fetchall()
        return self.send_json(200, {"queues": [dict(row) for row in rows]})

    def create_queue(self, user, project_id):
        if not self.db.user_can_access_project(user["id"], project_id):
            return self.send_json(404, {"error": {"code": "not_found", "message": "Project not found"}})
        data = self.read_json()
        require_fields(data, ["name"])
        policy_id = new_id("rpol")
        queue_id = new_id("que")
        now = iso()
        retry = data.get("retry_policy", {})
        with self.db.connect() as conn:
            conn.execute(
                """INSERT INTO retry_policies
                   (id,name,max_attempts,strategy,base_delay_seconds,max_delay_seconds,created_at)
                   VALUES(?,?,?,?,?,?,?)""",
                (
                    policy_id,
                    f"{data['name']} retry policy",
                    int(retry.get("max_attempts", 3)),
                    retry.get("strategy", "exponential"),
                    int(retry.get("base_delay_seconds", 5)),
                    int(retry.get("max_delay_seconds", 300)),
                    now,
                ),
            )
            conn.execute(
                """INSERT INTO queues
                   (id,project_id,retry_policy_id,name,priority,concurrency_limit,paused,created_at,updated_at)
                   VALUES(?,?,?,?,?,?,?,?,?)""",
                (
                    queue_id,
                    project_id,
                    policy_id,
                    data["name"],
                    int(data.get("priority", 10)),
                    int(data.get("concurrency_limit", 2)),
                    0,
                    now,
                    now,
                ),
            )
        return self.send_json(201, {"queue_id": queue_id})

    def update_queue(self, user, queue_id):
        queue = self.db.queue_for_user(user["id"], queue_id)
        if not queue:
            return self.send_json(404, {"error": {"code": "not_found", "message": "Queue not found"}})
        data = self.read_json()
        allowed = {"name", "priority", "concurrency_limit", "paused"}
        fields = {k: data[k] for k in data if k in allowed}
        if not fields:
            raise ValueError("no supported fields supplied")
        sets = ", ".join(f"{key}=?" for key in fields)
        values = [fields[key] for key in fields] + [iso(), queue_id]
        with self.db.connect() as conn:
            conn.execute(f"UPDATE queues SET {sets}, updated_at=? WHERE id=?", values)
        return self.send_json(200, {"ok": True})

    def set_queue_pause(self, user, queue_id, paused):
        queue = self.db.queue_for_user(user["id"], queue_id)
        if not queue:
            return self.send_json(404, {"error": {"code": "not_found", "message": "Queue not found"}})
        with self.db.connect() as conn:
            conn.execute("UPDATE queues SET paused=?, updated_at=? WHERE id=?", (1 if paused else 0, iso(), queue_id))
        return self.send_json(200, {"ok": True, "paused": paused})

    def queue_stats(self, user, queue_id):
        queue = self.db.queue_for_user(user["id"], queue_id)
        if not queue:
            return self.send_json(404, {"error": {"code": "not_found", "message": "Queue not found"}})
        with self.db.connect() as conn:
            rows = conn.execute("SELECT status, COUNT(1) AS count FROM jobs WHERE queue_id=? GROUP BY status", (queue_id,)).fetchall()
            recent = conn.execute(
                """SELECT COUNT(1) AS completed_last_hour
                   FROM jobs
                   WHERE queue_id=? AND status='completed' AND completed_at >= ?""",
                (queue_id, iso(utcnow() - timedelta(hours=1))),
            ).fetchone()
        return self.send_json(200, {"queue": queue, "counts": {r["status"]: r["count"] for r in rows}, "throughput": dict(recent)})

    def create_job_endpoint(self, user, queue_id_override=None, recurring_only=False):
        data = self.read_json()
        if queue_id_override:
            data["queue_id"] = queue_id_override
        require_fields(data, ["queue_id", "name", "type"])
        queue = self.db.queue_for_user(user["id"], data["queue_id"])
        if not queue:
            return self.send_json(404, {"error": {"code": "not_found", "message": "Queue not found"}})
        mode = "recurring" if recurring_only else data.get("mode", "immediate")
        if mode == "delayed":
            run_at = utcnow() + timedelta(seconds=int(data.get("delay_seconds", 60)))
        elif mode == "scheduled":
            run_at = parse_iso(data.get("scheduled_at"))
        elif mode == "recurring":
            cron_expr = data.get("cron", "every:60")
            next_run = next_cron_time(cron_expr, utcnow())
            schedule_id = new_id("sch")
            with self.db.connect() as conn:
                conn.execute(
                    """INSERT INTO scheduled_jobs
                       (id,queue_id,name,type,payload,priority,cron_expr,next_run_at,active,created_at)
                       VALUES(?,?,?,?,?,?,?,?,?,?)""",
                    (
                        schedule_id,
                        data["queue_id"],
                        data["name"],
                        data["type"],
                        json_dumps(data.get("payload", {})),
                        int(data.get("priority", queue["priority"])),
                        cron_expr,
                        iso(next_run),
                        1,
                        iso(),
                    ),
                )
            return self.send_json(201, {"scheduled_job_id": schedule_id, "next_run_at": iso(next_run)})
        else:
            run_at = utcnow()
        job_id = self.db.create_job(
            data["queue_id"],
            data["name"],
            data["type"],
            data.get("payload", {}),
            run_at,
            data.get("priority"),
            idempotency_key=data.get("idempotency_key"),
            parent_job_id=data.get("parent_job_id"),
        )
        return self.send_json(201, {"job_id": job_id})

    def create_batch_jobs(self, user, queue_id_override=None):
        data = self.read_json()
        if queue_id_override:
            data["queue_id"] = queue_id_override
        require_fields(data, ["queue_id", "jobs"])
        queue = self.db.queue_for_user(user["id"], data["queue_id"])
        if not queue:
            return self.send_json(404, {"error": {"code": "not_found", "message": "Queue not found"}})
        batch_id = new_id("bat")
        job_ids = []
        with self.db.connect() as conn:
            conn.execute("INSERT INTO job_batches(id,queue_id,name,created_at) VALUES(?,?,?,?)", (batch_id, data["queue_id"], data.get("name", "Batch"), iso()))
        for item in data["jobs"]:
            job_ids.append(
                self.db.create_job(
                    data["queue_id"],
                    item.get("name", "Batch job"),
                    item.get("type", "echo"),
                    item.get("payload", {}),
                    utcnow(),
                    item.get("priority", data.get("priority")),
                    batch_id,
                    item.get("idempotency_key"),
                    item.get("parent_job_id"),
                )
            )
        return self.send_json(201, {"batch_id": batch_id, "job_ids": job_ids})

    def list_jobs(self, user, query):
        status = one(query, "status")
        queue_id = one(query, "queue_id")
        limit = min(int(one(query, "limit", "50")), 100)
        offset = max(int(one(query, "offset", "0")), 0)
        filters = ["om.user_id = ?"]
        params = [user["id"]]
        if queue_id:
            filters.append("j.queue_id = ?")
            params.append(queue_id)
        if status:
            filters.append("j.status = ?")
            params.append(status)
        sql = f"""SELECT j.id,j.queue_id,j.name,j.type,j.status,j.priority,j.run_at,j.attempt_count,
                         j.worker_id,j.created_at,j.updated_at,j.error
                  FROM jobs j
                  JOIN queues q ON q.id = j.queue_id
                  JOIN projects p ON p.id = q.project_id
                  JOIN organization_members om ON om.organization_id = p.organization_id
                  WHERE {' AND '.join(filters)}
                  ORDER BY j.created_at DESC
                  LIMIT ? OFFSET ?"""
        with self.db.connect() as conn:
            rows = conn.execute(sql, params + [limit, offset]).fetchall()
        return self.send_json(200, {"jobs": [dict(row) for row in rows], "limit": limit, "offset": offset})

    def job_detail(self, user, job_id):
        with self.db.connect() as conn:
            job = conn.execute(
                """SELECT j.*
                   FROM jobs j
                   JOIN queues q ON q.id = j.queue_id
                   JOIN projects p ON p.id = q.project_id
                   JOIN organization_members om ON om.organization_id = p.organization_id
                   WHERE j.id=? AND om.user_id=?""",
                (job_id, user["id"]),
            ).fetchone()
            if not job:
                return self.send_json(404, {"error": {"code": "not_found", "message": "Job not found"}})
            executions = conn.execute("SELECT * FROM job_executions WHERE job_id=? ORDER BY created_at DESC", (job_id,)).fetchall()
            logs = conn.execute("SELECT * FROM job_logs WHERE job_id=? ORDER BY created_at DESC LIMIT 100", (job_id,)).fetchall()
            retries = conn.execute("SELECT * FROM execution_retries WHERE job_id=? ORDER BY created_at DESC", (job_id,)).fetchall()
        item = dict(job)
        item["payload"] = json.loads(item["payload"] or "{}")
        item["result"] = json.loads(item["result"] or "null") if item["result"] else None
        return self.send_json(
            200,
            {
                "job": item,
                "executions": [dict(row) for row in executions],
                "logs": [dict(row) for row in logs],
                "retries": [dict(row) for row in retries],
            },
        )

    def retry_job(self, user, job_id):
        with self.db.connect() as conn:
            job = conn.execute(
                """SELECT j.*
                   FROM jobs j
                   JOIN queues q ON q.id = j.queue_id
                   JOIN projects p ON p.id = q.project_id
                   JOIN organization_members om ON om.organization_id = p.organization_id
                   WHERE j.id=? AND om.user_id=?""",
                (job_id, user["id"]),
            ).fetchone()
            if not job:
                return self.send_json(404, {"error": {"code": "not_found", "message": "Job not found"}})
            if job["status"] not in {"failed", "dead_letter"}:
                raise ValueError("only failed or dead_letter jobs can be retried")
            conn.execute(
                """UPDATE jobs
                   SET status='queued', run_at=?, worker_id=NULL, error=NULL, completed_at=NULL, updated_at=?
                   WHERE id=?""",
                (iso(), iso(), job_id),
            )
            conn.execute("DELETE FROM dead_letter_queue WHERE job_id=?", (job_id,))
        return self.send_json(200, {"ok": True})

    def cancel_job(self, user, job_id):
        with self.db.connect() as conn:
            job = conn.execute(
                """SELECT j.*
                   FROM jobs j
                   JOIN queues q ON q.id = j.queue_id
                   JOIN projects p ON p.id = q.project_id
                   JOIN organization_members om ON om.organization_id = p.organization_id
                   WHERE j.id=? AND om.user_id=?""",
                (job_id, user["id"]),
            ).fetchone()
            if not job:
                return self.send_json(404, {"error": {"code": "not_found", "message": "Job not found"}})
            cur = conn.execute(
                """UPDATE jobs
                   SET status='canceled', worker_id=NULL, updated_at=?
                   WHERE id=? AND status IN ('queued','scheduled','claimed')""",
                (iso(), job_id),
            )
            if cur.rowcount == 0:
                raise ValueError("only queued, scheduled, or claimed jobs can be canceled")
            self.db.add_log(conn, job_id, None, "warning", f"Canceled by user {user['id']}")
        return self.send_json(200, {"ok": True})

    def list_dead_letters(self, user, query):
        queue_id = one(query, "queue_id")
        project_id = one(query, "project_id")
        include_resolved = one(query, "include_resolved", "false").lower() == "true"
        limit = min(int(one(query, "limit", "50")), 100)
        offset = max(int(one(query, "offset", "0")), 0)
        filters = ["om.user_id = ?"]
        params = [user["id"]]
        if queue_id:
            filters.append("dlq.queue_id = ?")
            params.append(queue_id)
        if project_id:
            filters.append("p.id = ?")
            params.append(project_id)
        if not include_resolved:
            filters.append("dlq.resolved = 0")
        sql = f"""SELECT dlq.*, j.name AS job_name, j.type AS job_type, j.attempt_count, j.error, q.name AS queue_name
                  FROM dead_letter_queue dlq
                  JOIN jobs j ON j.id = dlq.job_id
                  JOIN queues q ON q.id = dlq.queue_id
                  JOIN projects p ON p.id = q.project_id
                  JOIN organization_members om ON om.organization_id = p.organization_id
                  WHERE {' AND '.join(filters)}
                  ORDER BY dlq.failed_at DESC
                  LIMIT ? OFFSET ?"""
        with self.db.connect() as conn:
            rows = conn.execute(sql, params + [limit, offset]).fetchall()
        return self.send_json(200, {"dead_letter_jobs": [dict(row) for row in rows], "limit": limit, "offset": offset})

    def resolve_dead_letter(self, user, dlq_id):
        data = self.read_json()
        action = data.get("action", "resolve")
        with self.db.connect() as conn:
            row = conn.execute(
                """SELECT dlq.*, j.id AS job_id
                   FROM dead_letter_queue dlq
                   JOIN jobs j ON j.id = dlq.job_id
                   JOIN queues q ON q.id = dlq.queue_id
                   JOIN projects p ON p.id = q.project_id
                   JOIN organization_members om ON om.organization_id = p.organization_id
                   WHERE dlq.id=? AND om.user_id=?""",
                (dlq_id, user["id"]),
            ).fetchone()
            if not row:
                return self.send_json(404, {"error": {"code": "not_found", "message": "Dead letter entry not found"}})
            now = iso()
            conn.execute(
                "UPDATE dead_letter_queue SET resolved=1, resolved_at=?, resolved_by=? WHERE id=?",
                (now, user["id"], dlq_id),
            )
            if action == "retry":
                conn.execute(
                    """UPDATE jobs
                       SET status='queued',
                           run_at=?,
                           worker_id=NULL,
                           last_heartbeat_at=NULL,
                           error=NULL,
                           completed_at=NULL,
                           updated_at=?
                       WHERE id=?""",
                    (now, now, row["job_id"]),
                )
                self.db.add_log(conn, row["job_id"], None, "info", f"DLQ resolved and retried by user {user['id']}")
            else:
                self.db.add_log(conn, row["job_id"], None, "info", f"DLQ resolved by user {user['id']}")
        return self.send_json(200, {"ok": True, "action": action})

    def list_workers(self, user):
        with self.db.connect() as conn:
            rows = conn.execute("SELECT * FROM workers ORDER BY last_seen_at DESC").fetchall()
        return self.send_json(200, {"workers": [dict(row) for row in rows]})

    def list_worker_jobs(self, user, worker_id):
        with self.db.connect() as conn:
            rows = conn.execute(
                """SELECT j.id,j.queue_id,j.name,j.type,j.status,j.priority,j.run_at,
                          j.attempt_count,j.worker_id,j.last_heartbeat_at,j.updated_at
                   FROM jobs j
                   JOIN queues q ON q.id = j.queue_id
                   JOIN projects p ON p.id = q.project_id
                   JOIN organization_members om ON om.organization_id = p.organization_id
                   WHERE j.worker_id=? AND om.user_id=? AND j.status IN ('claimed','running')
                   ORDER BY j.updated_at DESC""",
                (worker_id, user["id"]),
            ).fetchall()
        return self.send_json(200, {"jobs": [dict(row) for row in rows]})

    def metrics(self, user):
        with self.db.connect() as conn:
            counts = conn.execute("SELECT status, COUNT(1) AS count FROM jobs GROUP BY status").fetchall()
            workers = conn.execute("SELECT status, COUNT(1) AS count FROM workers GROUP BY status").fetchall()
            avg = conn.execute("SELECT AVG(duration_ms) AS avg_duration_ms FROM jobs WHERE status='completed'").fetchone()
        return self.send_json(
            200,
            {
                "jobs_by_status": {r["status"]: r["count"] for r in counts},
                "workers_by_status": {r["status"]: r["count"] for r in workers},
                "avg_duration_ms": avg["avg_duration_ms"] or 0,
            },
        )

    def require_auth(self):
        header = self.headers.get("Authorization", "")
        if not header.startswith("Bearer "):
            return None
        return self.db.user_for_token(header.split(" ", 1)[1])

    def read_json(self):
        length = int(self.headers.get("Content-Length", "0") or "0")
        if length == 0:
            return {}
        raw = self.rfile.read(length).decode("utf-8")
        return json.loads(raw)

    def send_json(self, status, payload):
        body = json.dumps(payload, indent=2).encode("utf-8")
        self.send_response(status)
        self._cors()
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _cors(self):
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "Authorization, Content-Type")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, PATCH, OPTIONS")


def require_fields(data, fields):
    missing = [field for field in fields if data.get(field) in (None, "")]
    if missing:
        raise ValueError("missing required fields: " + ", ".join(missing))


def one(query, name, default=None):
    values = query.get(name)
    return values[0] if values else default


def public_user(row):
    return {"id": row["id"], "name": row["name"], "email": row["email"], "created_at": row["created_at"]}


def table_columns(conn, table_name):
    return {row["name"] for row in conn.execute(f"PRAGMA table_info({table_name})").fetchall()}


def failure_summary(error, job):
    job_name = job.get("name", "job")
    job_type = job.get("type", "unknown")
    attempts = job.get("attempt_count", "?")
    return f"{job_name} ({job_type}) failed after {attempts} attempt(s): {error}"


def run_server(db_path, host, port, workers):
    db = SchedulerDatabase(db_path)
    db.init_schema()
    credentials = db.create_default_admin()
    manager = None
    if workers > 0:
        manager = WorkerManager(db, workers)
        manager.start()
    server = ThreadingHTTPServer((host, port), ApiHandler)
    server.db = db
    server.worker_manager = manager

    url = f"http://{host}:{port}"
    print(f"Scheduler API and dashboard running at {url}")
    if workers > 0:
        print(f"Embedded worker pool running with concurrency {workers}")
    else:
        print("No embedded workers are running. Start a worker with: python scheduler_app.py worker")
    if credentials:
        print(f"Demo login: {credentials['email']} / {credentials['password']}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("Shutting down...")
    finally:
        if manager:
            manager.stop()
        server.server_close()


def run_worker_process(db_path, concurrency):
    db = SchedulerDatabase(db_path)
    db.init_schema()
    manager = WorkerManager(db, concurrency)
    manager.start()
    print(f"Worker service {manager.worker_id} running with concurrency {concurrency}")
    print("Press Ctrl+C to stop the worker gracefully.")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("Stopping worker...")
    finally:
        manager.stop()


def main(argv=None):
    parser = argparse.ArgumentParser(description="Distributed Job Scheduler demo")
    parser.add_argument("--db", default="scheduler.db", help="SQLite database path")
    sub = parser.add_subparsers(dest="command")
    sub.add_parser("init", help="Create database schema")
    serve = sub.add_parser("serve", help="Run API server, dashboard, scheduler, and workers")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8000)
    serve.add_argument("--workers", type=int, default=3)
    api = sub.add_parser("api", help="Run only the API server and dashboard")
    api.add_argument("--host", default="127.0.0.1")
    api.add_argument("--port", type=int, default=8000)
    worker = sub.add_parser("worker", help="Run only the worker service")
    worker.add_argument("--concurrency", type=int, default=3)
    args = parser.parse_args(argv)

    db = SchedulerDatabase(args.db)
    if args.command == "init":
        db.init_schema()
        credentials = db.create_default_admin()
        print(f"Initialized {args.db}")
        if credentials:
            print(f"Demo login: {credentials['email']} / {credentials['password']}")
        return 0
    if args.command == "serve":
        run_server(args.db, args.host, args.port, args.workers)
        return 0
    if args.command == "api":
        run_server(args.db, args.host, args.port, workers=0)
        return 0
    if args.command == "worker":
        run_worker_process(args.db, args.concurrency)
        return 0
    parser.print_help()
    return 1


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS users (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  email TEXT NOT NULL UNIQUE,
  password_hash TEXT NOT NULL,
  created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS api_tokens (
  id TEXT PRIMARY KEY,
  user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  token_hash TEXT NOT NULL UNIQUE,
  created_at TEXT NOT NULL,
  expires_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_api_tokens_user ON api_tokens(user_id);

CREATE TABLE IF NOT EXISTS organizations (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS organization_members (
  id TEXT PRIMARY KEY,
  organization_id TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
  user_id TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  role TEXT NOT NULL CHECK(role IN ('owner','admin','developer','viewer')),
  created_at TEXT NOT NULL,
  UNIQUE(organization_id, user_id)
);
CREATE INDEX IF NOT EXISTS idx_org_members_user ON organization_members(user_id);

CREATE TABLE IF NOT EXISTS projects (
  id TEXT PRIMARY KEY,
  organization_id TEXT NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
  name TEXT NOT NULL,
  description TEXT DEFAULT '',
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_projects_org ON projects(organization_id);

CREATE TABLE IF NOT EXISTS retry_policies (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  max_attempts INTEGER NOT NULL DEFAULT 3,
  strategy TEXT NOT NULL CHECK(strategy IN ('fixed','linear','exponential')),
  base_delay_seconds INTEGER NOT NULL DEFAULT 5,
  max_delay_seconds INTEGER NOT NULL DEFAULT 300,
  created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS queues (
  id TEXT PRIMARY KEY,
  project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  retry_policy_id TEXT NOT NULL REFERENCES retry_policies(id),
  name TEXT NOT NULL,
  priority INTEGER NOT NULL DEFAULT 10,
  concurrency_limit INTEGER NOT NULL DEFAULT 1,
  paused INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  UNIQUE(project_id, name)
);
CREATE INDEX IF NOT EXISTS idx_queues_project ON queues(project_id);

CREATE TABLE IF NOT EXISTS job_batches (
  id TEXT PRIMARY KEY,
  queue_id TEXT NOT NULL REFERENCES queues(id) ON DELETE CASCADE,
  name TEXT NOT NULL,
  created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS jobs (
  id TEXT PRIMARY KEY,
  queue_id TEXT NOT NULL REFERENCES queues(id) ON DELETE CASCADE,
  project_id TEXT REFERENCES projects(id) ON DELETE CASCADE,
  batch_id TEXT REFERENCES job_batches(id) ON DELETE SET NULL,
  parent_job_id TEXT REFERENCES jobs(id) ON DELETE SET NULL,
  idempotency_key TEXT,
  name TEXT NOT NULL,
  type TEXT NOT NULL,
  payload TEXT NOT NULL DEFAULT '{}',
  status TEXT NOT NULL CHECK(status IN ('queued','scheduled','claimed','running','completed','failed','dead_letter','canceled')),
  priority INTEGER NOT NULL DEFAULT 10,
  run_at TEXT NOT NULL,
  attempt_count INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER,
  retry_strategy TEXT,
  base_delay_seconds INTEGER,
  max_delay_seconds INTEGER,
  worker_id TEXT REFERENCES workers(id) ON DELETE SET NULL,
  claimed_at TEXT,
  started_at TEXT,
  completed_at TEXT,
  last_heartbeat_at TEXT,
  duration_ms INTEGER,
  result TEXT,
  error TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jobs_claim ON jobs(status, run_at, priority DESC, created_at);
CREATE INDEX IF NOT EXISTS idx_jobs_queue_status ON jobs(queue_id, status, created_at);
CREATE INDEX IF NOT EXISTS idx_jobs_worker ON jobs(worker_id);

CREATE TABLE IF NOT EXISTS workers (
  id TEXT PRIMARY KEY,
  hostname TEXT NOT NULL,
  pid INTEGER NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('online','offline','draining')),
  concurrency INTEGER NOT NULL,
  started_at TEXT NOT NULL,
  last_seen_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_workers_status ON workers(status, last_seen_at);

CREATE TABLE IF NOT EXISTS worker_heartbeats (
  id TEXT PRIMARY KEY,
  worker_id TEXT NOT NULL REFERENCES workers(id) ON DELETE CASCADE,
  status TEXT NOT NULL,
  active_jobs INTEGER NOT NULL,
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_worker_heartbeats_worker ON worker_heartbeats(worker_id, created_at);

CREATE TABLE IF NOT EXISTS job_executions (
  id TEXT PRIMARY KEY,
  job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  worker_id TEXT REFERENCES workers(id) ON DELETE SET NULL,
  attempt_no INTEGER NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('claimed','running','completed','failed')),
  claimed_at TEXT NOT NULL,
  started_at TEXT,
  heartbeat_at TEXT,
  completed_at TEXT,
  duration_ms INTEGER,
  result TEXT,
  error TEXT,
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_job_executions_job ON job_executions(job_id, attempt_no);
CREATE INDEX IF NOT EXISTS idx_job_executions_worker ON job_executions(worker_id, status);

CREATE TABLE IF NOT EXISTS execution_retries (
  id TEXT PRIMARY KEY,
  job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  execution_id TEXT NOT NULL REFERENCES job_executions(id) ON DELETE CASCADE,
  attempt_no INTEGER NOT NULL,
  next_run_at TEXT NOT NULL,
  error TEXT NOT NULL,
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_retries_job ON execution_retries(job_id, created_at);

CREATE TABLE IF NOT EXISTS job_logs (
  id TEXT PRIMARY KEY,
  job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  execution_id TEXT REFERENCES job_executions(id) ON DELETE SET NULL,
  level TEXT NOT NULL CHECK(level IN ('debug','info','warning','error')),
  message TEXT NOT NULL,
  context TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_job_logs_job ON job_logs(job_id, created_at);

CREATE TABLE IF NOT EXISTS scheduled_jobs (
  id TEXT PRIMARY KEY,
  queue_id TEXT NOT NULL REFERENCES queues(id) ON DELETE CASCADE,
  name TEXT NOT NULL,
  type TEXT NOT NULL,
  payload TEXT NOT NULL DEFAULT '{}',
  priority INTEGER NOT NULL DEFAULT 10,
  cron_expr TEXT NOT NULL,
  next_run_at TEXT NOT NULL,
  last_run_at TEXT,
  active INTEGER NOT NULL DEFAULT 1,
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_scheduled_jobs_due ON scheduled_jobs(active, next_run_at);

CREATE TABLE IF NOT EXISTS dead_letter_queue (
  id TEXT PRIMARY KEY,
  job_id TEXT NOT NULL UNIQUE REFERENCES jobs(id) ON DELETE CASCADE,
  queue_id TEXT NOT NULL REFERENCES queues(id) ON DELETE CASCADE,
  reason TEXT NOT NULL,
  failed_at TEXT NOT NULL,
  created_at TEXT NOT NULL,
  resolved INTEGER NOT NULL DEFAULT 0,
  resolved_at TEXT,
  resolved_by TEXT REFERENCES users(id) ON DELETE SET NULL,
  ai_summary TEXT
);
CREATE INDEX IF NOT EXISTS idx_dlq_queue ON dead_letter_queue(queue_id, failed_at);
"""


if __name__ == "__main__":
    raise SystemExit(main())
