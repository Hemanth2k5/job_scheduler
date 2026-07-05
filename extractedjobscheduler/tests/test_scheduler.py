import os
import sqlite3
import tempfile
import time
import unittest
from datetime import timedelta

from scheduler_app import SchedulerDatabase, WorkerManager, calculate_retry_delay, iso, utcnow


class SchedulerTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, "test.db")
        self.db = SchedulerDatabase(self.db_path)
        self.db.init_schema()
        creds = self.db.create_default_admin()
        self.assertIsNotNone(creds)
        with self.db.connect() as conn:
            self.queue_id = conn.execute("SELECT id FROM queues LIMIT 1").fetchone()["id"]
        self.db.register_worker("worker_a", "test-host", 1)
        self.db.register_worker("worker_b", "test-host", 1)

    def tearDown(self):
        self.tmp.cleanup()

    def test_retry_delay_strategies(self):
        self.assertEqual(calculate_retry_delay("fixed", 3, 5, 100), 5)
        self.assertEqual(calculate_retry_delay("linear", 3, 5, 100), 15)
        self.assertEqual(calculate_retry_delay("exponential", 3, 5, 100), 20)
        self.assertEqual(calculate_retry_delay("exponential", 8, 5, 30), 30)

    def test_atomic_claim_allows_only_one_worker_per_job(self):
        job_id = self.db.create_job(self.queue_id, "claim once", "sleep", {"seconds": 0.1})
        first = self.db.claim_next_job("worker_a")
        second = self.db.claim_next_job("worker_b")
        self.assertEqual(first["id"], job_id)
        self.assertIsNone(second)
        with self.db.connect() as conn:
            executions = conn.execute("SELECT COUNT(1) AS c FROM job_executions WHERE job_id=?", (job_id,)).fetchone()["c"]
        self.assertEqual(executions, 1)

    def test_worker_completes_successful_job(self):
        job_id = self.db.create_job(self.queue_id, "sum", "sum", {"numbers": [2, 3, 5]})
        manager = WorkerManager(self.db, concurrency=1)
        manager.start()
        self.wait_for_status(job_id, "completed")
        manager.stop()
        with self.db.connect() as conn:
            row = conn.execute("SELECT status,result FROM jobs WHERE id=?", (job_id,)).fetchone()
        self.assertEqual(row["status"], "completed")
        self.assertIn('"sum":10.0', row["result"])

    def test_failure_retries_then_dead_letters(self):
        with self.db.connect() as conn:
            conn.execute(
                """UPDATE retry_policies
                   SET max_attempts=2, strategy='fixed', base_delay_seconds=1, max_delay_seconds=1
                   WHERE id=(SELECT retry_policy_id FROM queues WHERE id=?)""",
                (self.queue_id,),
            )
        job_id = self.db.create_job(self.queue_id, "always fail", "fail", {"message": "boom"})
        manager = WorkerManager(self.db, concurrency=1)
        manager.start()
        self.wait_for_status(job_id, "dead_letter", timeout=6)
        manager.stop()
        with self.db.connect() as conn:
            job = conn.execute("SELECT status,attempt_count,error FROM jobs WHERE id=?", (job_id,)).fetchone()
            retries = conn.execute("SELECT COUNT(1) AS c FROM execution_retries WHERE job_id=?", (job_id,)).fetchone()["c"]
            dlq = conn.execute("SELECT COUNT(1) AS c FROM dead_letter_queue WHERE job_id=?", (job_id,)).fetchone()["c"]
        self.assertEqual(job["status"], "dead_letter")
        self.assertEqual(job["attempt_count"], 2)
        self.assertEqual(retries, 1)
        self.assertEqual(dlq, 1)

    def test_paused_queue_is_not_claimed(self):
        job_id = self.db.create_job(self.queue_id, "paused", "echo", {"ok": True})
        with self.db.connect() as conn:
            conn.execute("UPDATE queues SET paused=1 WHERE id=?", (self.queue_id,))
        self.assertIsNone(self.db.claim_next_job("worker_a"))
        with self.db.connect() as conn:
            status = conn.execute("SELECT status FROM jobs WHERE id=?", (job_id,)).fetchone()["status"]
        self.assertEqual(status, "queued")

    def test_delayed_job_waits_until_run_at(self):
        job_id = self.db.create_job(self.queue_id, "later", "echo", {}, utcnow() + timedelta(seconds=60))
        self.assertIsNone(self.db.claim_next_job("worker_a"))
        with self.db.connect() as conn:
            conn.execute("UPDATE jobs SET run_at=?, status='queued' WHERE id=?", (iso(utcnow() - timedelta(seconds=1)), job_id))
        claimed = self.db.claim_next_job("worker_a")
        self.assertEqual(claimed["id"], job_id)

    def test_idempotency_key_returns_existing_job(self):
        first = self.db.create_job(self.queue_id, "once", "echo", {"n": 1}, idempotency_key="request-123")
        second = self.db.create_job(self.queue_id, "once duplicate", "echo", {"n": 2}, idempotency_key="request-123")
        self.assertEqual(first, second)
        with self.db.connect() as conn:
            count = conn.execute("SELECT COUNT(1) AS c FROM jobs WHERE queue_id=?", (self.queue_id,)).fetchone()["c"]
        self.assertEqual(count, 1)

    def test_retry_policy_is_snapshotted_on_job_creation(self):
        job_id = self.db.create_job(self.queue_id, "snapshot", "fail", {"message": "boom"})
        with self.db.connect() as conn:
            conn.execute(
                """UPDATE retry_policies
                   SET max_attempts=9, strategy='linear', base_delay_seconds=99
                   WHERE id=(SELECT retry_policy_id FROM queues WHERE id=?)""",
                (self.queue_id,),
            )
            job = conn.execute(
                "SELECT max_attempts,retry_strategy,base_delay_seconds FROM jobs WHERE id=?",
                (job_id,),
            ).fetchone()
        self.assertEqual(job["max_attempts"], 3)
        self.assertEqual(job["retry_strategy"], "exponential")
        self.assertEqual(job["base_delay_seconds"], 5)

    def test_reaper_requeues_stale_running_job(self):
        with self.db.connect() as conn:
            conn.execute(
                """UPDATE retry_policies
                   SET max_attempts=2, strategy='fixed', base_delay_seconds=1, max_delay_seconds=1
                   WHERE id=(SELECT retry_policy_id FROM queues WHERE id=?)""",
                (self.queue_id,),
            )
        job_id = self.db.create_job(self.queue_id, "stale", "sleep", {"seconds": 1})
        claimed = self.db.claim_next_job("worker_a")
        with self.db.connect() as conn:
            conn.execute("UPDATE jobs SET status='running', last_heartbeat_at=? WHERE id=?", (iso(utcnow() - timedelta(seconds=120)), job_id))
            conn.execute("UPDATE job_executions SET status='running' WHERE id=?", (claimed["execution_id"],))
        reaped = self.db.reap_stale_jobs(timeout_seconds=60)
        self.assertEqual(reaped, [job_id])
        with self.db.connect() as conn:
            job = conn.execute("SELECT status,worker_id,error FROM jobs WHERE id=?", (job_id,)).fetchone()
            retries = conn.execute("SELECT COUNT(1) AS c FROM execution_retries WHERE job_id=?", (job_id,)).fetchone()["c"]
        self.assertEqual(job["status"], "scheduled")
        self.assertIsNone(job["worker_id"])
        self.assertIn("heartbeat timeout", job["error"])
        self.assertEqual(retries, 1)

    def wait_for_status(self, job_id, status, timeout=5):
        deadline = time.time() + timeout
        last_status = None
        while time.time() < deadline:
            with self.db.connect() as conn:
                row = conn.execute("SELECT status FROM jobs WHERE id=?", (job_id,)).fetchone()
                last_status = row["status"]
            if last_status == status:
                return
            time.sleep(0.1)
        self.fail(f"job {job_id} did not reach {status}; last status was {last_status}")


if __name__ == "__main__":
    unittest.main()
