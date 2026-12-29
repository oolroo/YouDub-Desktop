"""Persistent SQLite store for headless jobs, attempts and delivery reservations.

The job store is independent from the desktop task database: it owns
``jobs.sqlite`` inside the explicit headless data root. Queue claims, retries,
cancellation and the running→publishing transition are serialized through
SQLite ``BEGIN IMMEDIATE`` transactions and conditional updates.
"""

from __future__ import annotations

import ctypes
import hashlib
import json
import os
import sqlite3
import threading
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Iterator


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def parse_utc(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


class JobStoreError(Exception):
    pass


class JobNotFoundError(JobStoreError):
    code = "JOB_NOT_FOUND"

    def __init__(self, message: str = "Job was not found.") -> None:
        super().__init__(message)
        self.message = message


class JobConflictError(JobStoreError):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


class QueueFullError(JobStoreError):
    code = "QUEUE_FULL"

    def __init__(self, message: str = "Job queue is full.") -> None:
        super().__init__(message)
        self.message = message


class RetryExpiredError(JobStoreError):
    code = "RETRY_EXPIRED"

    def __init__(self, message: str = "Retry window has expired; submit a new job and directory.") -> None:
        super().__init__(message)
        self.message = message


class InstanceLockError(RuntimeError):
    """Raised when another headless instance already owns the data directory."""


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    request_digest TEXT NOT NULL,
    request_json TEXT NOT NULL,
    target_key TEXT NOT NULL UNIQUE,
    video_id TEXT NOT NULL,
    profile TEXT NOT NULL,
    status TEXT NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 0,
    stage TEXT NOT NULL,
    progress REAL,
    graph_json TEXT NOT NULL,
    config_json TEXT NOT NULL,
    input_fingerprint_json TEXT NOT NULL,
    snapshot_json TEXT,
    artifacts_json TEXT,
    delivery_json TEXT,
    result_json TEXT,
    error_json TEXT,
    task_id TEXT,
    compute_done INTEGER NOT NULL DEFAULT 0,
    resume_delivery INTEGER NOT NULL DEFAULT 0,
    video_duration_ms INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    queued_at TEXT NOT NULL,
    started_at TEXT,
    finished_at TEXT,
    compute_completed_at TEXT,
    cancel_requested_at TEXT,
    retry_until TEXT
);

CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status);

CREATE TABLE IF NOT EXISTS job_attempts (
    job_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    task_id TEXT,
    status TEXT NOT NULL,
    stage TEXT,
    artifacts_json TEXT,
    error_json TEXT,
    created_at TEXT NOT NULL,
    started_at TEXT,
    finished_at TEXT,
    PRIMARY KEY (job_id, attempt),
    FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE
);
"""


def _dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


class JobStore:
    """Thread-safe SQLite job repository; one connection guarded by an RLock."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self._lock = threading.RLock()
        self._conn: sqlite3.Connection | None = None

    def open(self) -> None:
        with self._lock:
            if self._conn is not None:
                return
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(str(self.db_path), check_same_thread=False, timeout=30.0)
            try:
                conn.row_factory = sqlite3.Row
                conn.execute("PRAGMA journal_mode=WAL")
                conn.execute("PRAGMA synchronous=FULL")
                conn.execute("PRAGMA foreign_keys=ON")
                conn.execute("PRAGMA busy_timeout=30000")
                conn.executescript(SCHEMA_SQL)
                conn.commit()
            except BaseException:
                conn.close()
                raise
            self._conn = conn

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    def _require_conn(self) -> sqlite3.Connection:
        if self._conn is None:
            raise JobStoreError("Job store is not open.")
        return self._conn

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            conn = self._require_conn()
            if conn.in_transaction:
                yield conn
                return
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
                conn.commit()
            except BaseException:
                conn.rollback()
                raise

    @contextmanager
    def _read(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            yield self._require_conn()

    @staticmethod
    def _row(row: sqlite3.Row | None) -> dict[str, Any] | None:
        if row is None:
            return None
        def load(name: str) -> Any:
            raw = row[name]
            return json.loads(raw) if raw else None

        return {
            "job_id": row["id"],
            "idempotency_key": row["idempotency_key"],
            "request_digest": row["request_digest"],
            "request": load("request_json") or {},
            "target_key": row["target_key"],
            "video_id": row["video_id"],
            "profile": row["profile"],
            "status": row["status"],
            "attempt": int(row["attempt"]),
            "stage": row["stage"],
            "progress": row["progress"],
            "graph": load("graph_json"),
            "config_snapshot": load("config_json") or {},
            "input_fingerprint": load("input_fingerprint_json") or {},
            "snapshot": load("snapshot_json"),
            "artifacts": load("artifacts_json"),
            "delivery": load("delivery_json"),
            "result": load("result_json"),
            "error": load("error_json"),
            "task_id": row["task_id"],
            "compute_done": bool(row["compute_done"]),
            "resume_delivery": bool(row["resume_delivery"]),
            "video_duration_ms": row["video_duration_ms"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
            "queued_at": row["queued_at"],
            "started_at": row["started_at"],
            "finished_at": row["finished_at"],
            "compute_completed_at": row["compute_completed_at"],
            "cancel_requested_at": row["cancel_requested_at"],
            "retry_until": row["retry_until"],
        }

    @staticmethod
    def _attempt_row(row: sqlite3.Row | None) -> dict[str, Any] | None:
        if row is None:
            return None
        return {
            "job_id": row["job_id"],
            "attempt": int(row["attempt"]),
            "task_id": row["task_id"],
            "status": row["status"],
            "stage": row["stage"],
            "artifacts_json": row["artifacts_json"],
            "error_json": row["error_json"],
            "created_at": row["created_at"],
            "started_at": row["started_at"],
            "finished_at": row["finished_at"],
        }

    # ------------------------------------------------------------------
    # Submission / lookup
    # ------------------------------------------------------------------

    def submit_job(
        self,
        *,
        job_id: str,
        idempotency_key: str,
        request_digest: str,
        request: dict[str, Any],
        target_key: str,
        video_id: str,
        profile: str,
        graph: dict[str, Any],
        config_snapshot: dict[str, Any],
        input_fingerprint: dict[str, Any],
        now: str | None = None,
        max_queued: int = 20,
    ) -> tuple[dict[str, Any], bool]:
        now = now or utc_now()
        with self._transaction() as conn:
            existing = conn.execute(
                "SELECT * FROM jobs WHERE idempotency_key = ?", (idempotency_key,)
            ).fetchone()
            if existing is not None:
                if existing["request_digest"] == request_digest:
                    return self._row(existing), False  # type: ignore[return-value]
                raise JobConflictError(
                    "IDEMPOTENCY_CONFLICT",
                    "Idempotency-Key was already used with a different request.",
                )
            occupied = conn.execute(
                "SELECT id FROM jobs WHERE target_key = ?", (target_key,)
            ).fetchone()
            if occupied is not None:
                raise JobConflictError(
                    "TARGET_CONFLICT",
                    "output_dir is already reserved by another job.",
                )
            queued = conn.execute(
                "SELECT COUNT(*) AS count FROM jobs WHERE status = 'queued'"
            ).fetchone()
            if int(queued["count"]) >= int(max_queued):
                raise QueueFullError()
            conn.execute(
                "INSERT INTO jobs ("
                "id, idempotency_key, request_digest, request_json, target_key, video_id, profile, "
                "status, attempt, stage, progress, graph_json, config_json, input_fingerprint_json, "
                "compute_done, resume_delivery, created_at, updated_at, queued_at"
                ") VALUES (?, ?, ?, ?, ?, ?, ?, 'queued', 0, 'queued', NULL, ?, ?, ?, 0, 0, ?, ?, ?)",
                (
                    job_id,
                    idempotency_key,
                    request_digest,
                    _dumps(request),
                    target_key,
                    video_id,
                    profile,
                    _dumps(graph),
                    _dumps(config_snapshot),
                    _dumps(input_fingerprint),
                    now,
                    now,
                    now,
                ),
            )
            row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            return self._row(row), True  # type: ignore[return-value]

    def get_job(self, job_id: str) -> dict[str, Any]:
        with self._read() as conn:
            row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        if row is None:
            raise JobNotFoundError(f"Job {job_id!r} does not exist.")
        return self._row(row)  # type: ignore[return-value]

    def get_job_by_key(self, idempotency_key: str) -> dict[str, Any] | None:
        with self._read() as conn:
            row = conn.execute(
                "SELECT * FROM jobs WHERE idempotency_key = ?", (idempotency_key,)
            ).fetchone()
        return self._row(row)

    def count_queued(self) -> int:
        with self._read() as conn:
            row = conn.execute("SELECT COUNT(*) AS count FROM jobs WHERE status = 'queued'").fetchone()
        return int(row["count"])

    def list_attempts(self, job_id: str) -> list[dict[str, Any]]:
        with self._read() as conn:
            rows = conn.execute(
                "SELECT * FROM job_attempts WHERE job_id = ? ORDER BY attempt ASC", (job_id,)
            ).fetchall()
        return [self._attempt_row(row) for row in rows]  # type: ignore[misc]

    def list_jobs_by_status(self, statuses: Iterable[str]) -> list[dict[str, Any]]:
        values = tuple(statuses)
        if not values:
            return []
        placeholders = ", ".join("?" for _ in values)
        with self._read() as conn:
            rows = conn.execute(
                f"SELECT * FROM jobs WHERE status IN ({placeholders}) ORDER BY rowid ASC", values
            ).fetchall()
        return [self._row(row) for row in rows]  # type: ignore[misc]

    def list_terminal_jobs(self) -> list[dict[str, Any]]:
        with self._read() as conn:
            rows = conn.execute(
                "SELECT * FROM jobs WHERE status IN ('succeeded', 'failed', 'cancelled') ORDER BY rowid ASC"
            ).fetchall()
        return [self._row(row) for row in rows]  # type: ignore[misc]

    # ------------------------------------------------------------------
    # Queue claim and running transitions
    # ------------------------------------------------------------------

    def claim_next(self, now: str | None = None) -> dict[str, Any] | None:
        now = now or utc_now()
        with self._transaction() as conn:
            row = conn.execute(
                "SELECT * FROM jobs WHERE status = 'queued' ORDER BY rowid ASC LIMIT 1"
            ).fetchone()
            if row is None:
                return None
            previous = self._row(row)
            assert previous is not None
            attempt = previous["attempt"] if previous["attempt"] > 0 else 1
            existing = conn.execute(
                "SELECT * FROM job_attempts WHERE job_id = ? AND attempt = ?",
                (previous["job_id"], attempt),
            ).fetchone()
            if existing is not None and existing["task_id"]:
                task_id = existing["task_id"]
                conn.execute(
                    "UPDATE job_attempts SET status = 'running', stage = 'starting', "
                    "started_at = ?, finished_at = NULL, error_json = NULL "
                    "WHERE job_id = ? AND attempt = ?",
                    (now, previous["job_id"], attempt),
                )
            else:
                task_id = str(uuid.uuid4())
                conn.execute(
                    "INSERT INTO job_attempts "
                    "(job_id, attempt, task_id, status, stage, created_at, started_at) "
                    "VALUES (?, ?, ?, 'running', 'starting', ?, ?)",
                    (previous["job_id"], attempt, task_id, now, now),
                )
            conn.execute(
                "UPDATE jobs SET status = 'running', attempt = ?, task_id = ?, stage = 'starting', "
                "progress = NULL, started_at = ?, updated_at = ?, resume_delivery = 0, "
                "finished_at = NULL, error_json = NULL, retry_until = NULL "
                "WHERE id = ? AND status = 'queued'",
                (attempt, task_id, now, now, previous["job_id"]),
            )
            updated = conn.execute("SELECT * FROM jobs WHERE id = ?", (previous["job_id"],)).fetchone()
            claimed = self._row(updated)
            assert claimed is not None
            claimed["claimed_resume_delivery"] = bool(previous["resume_delivery"])
            claimed["previous_attempt"] = previous["attempt"]
            return claimed

    def update_running(
        self,
        job_id: str,
        attempt: int,
        *,
        stage: str | None = None,
        progress: Any = ...,
        now: str | None = None,
    ) -> bool:
        now = now or utc_now()
        sets = ["updated_at = ?"]
        params: list[Any] = [now]
        if stage is not None:
            sets.append("stage = ?")
            params.append(stage)
        if progress is not ...:
            sets.append("progress = ?")
            params.append(progress)
        params.extend([job_id, attempt])
        with self._transaction() as conn:
            cursor = conn.execute(
                f"UPDATE jobs SET {', '.join(sets)} WHERE id = ? AND status = 'running' AND attempt = ?",
                params,
            )
            return cursor.rowcount > 0

    def record_snapshot(
        self, job_id: str, attempt: int, snapshot: dict[str, Any], now: str | None = None
    ) -> bool:
        now = now or utc_now()
        with self._transaction() as conn:
            cursor = conn.execute(
                "UPDATE jobs SET snapshot_json = ?, updated_at = ? "
                "WHERE id = ? AND status = 'running' AND attempt = ?",
                (_dumps(snapshot), now, job_id, attempt),
            )
            return cursor.rowcount > 0

    def record_compute_done(
        self,
        job_id: str,
        attempt: int,
        artifacts: list[dict[str, Any]],
        video_duration_ms: int | None,
        now: str | None = None,
    ) -> bool:
        now = now or utc_now()
        with self._transaction() as conn:
            cursor = conn.execute(
                "UPDATE jobs SET compute_done = 1, artifacts_json = ?, video_duration_ms = ?, "
                "stage = 'staging', compute_completed_at = ?, updated_at = ? "
                "WHERE id = ? AND status = 'running' AND attempt = ?",
                (_dumps(artifacts), video_duration_ms, now, now, job_id, attempt),
            )
            if cursor.rowcount > 0:
                conn.execute(
                    "UPDATE job_attempts SET stage = 'staging', artifacts_json = ? "
                    "WHERE job_id = ? AND attempt = ?",
                    (_dumps(artifacts), job_id, attempt),
                )
                return True
            return False

    def record_delivery(
        self, job_id: str, attempt: int, delivery: dict[str, Any], now: str | None = None
    ) -> bool:
        now = now or utc_now()
        with self._transaction() as conn:
            cursor = conn.execute(
                "UPDATE jobs SET delivery_json = ?, updated_at = ? "
                "WHERE id = ? AND status = 'running' AND attempt = ?",
                (_dumps(delivery), now, job_id, attempt),
            )
            return cursor.rowcount > 0

    def begin_publishing(self, job_id: str, attempt: int, now: str | None = None) -> bool:
        now = now or utc_now()
        with self._transaction() as conn:
            cursor = conn.execute(
                "UPDATE jobs SET status = 'publishing', stage = 'publishing', updated_at = ? "
                "WHERE id = ? AND status = 'running' AND attempt = ?",
                (now, job_id, attempt),
            )
            if cursor.rowcount > 0:
                conn.execute(
                    "UPDATE job_attempts SET status = 'publishing', stage = 'publishing' "
                    "WHERE job_id = ? AND attempt = ?",
                    (job_id, attempt),
                )
                return True
            return False

    def mark_succeeded(
        self, job_id: str, attempt: int, result: dict[str, Any], now: str | None = None
    ) -> bool:
        now = now or utc_now()
        with self._transaction() as conn:
            cursor = conn.execute(
                "UPDATE jobs SET status = 'succeeded', stage = 'published', progress = 1, "
                "result_json = ?, error_json = NULL, retry_until = NULL, finished_at = ?, updated_at = ? "
                "WHERE id = ? AND status = 'publishing' AND attempt = ?",
                (_dumps(result), now, now, job_id, attempt),
            )
            if cursor.rowcount > 0:
                conn.execute(
                    "UPDATE job_attempts SET status = 'succeeded', stage = 'published', "
                    "finished_at = ?, error_json = NULL WHERE job_id = ? AND attempt = ?",
                    (now, job_id, attempt),
                )
                return True
            return False

    # ------------------------------------------------------------------
    # Cancellation
    # ------------------------------------------------------------------

    def cancel_queued(self, job_id: str, now: str | None = None) -> bool:
        now = now or utc_now()
        with self._transaction() as conn:
            cursor = conn.execute(
                "UPDATE jobs SET status = 'cancelled', stage = 'cancelled', finished_at = ?, "
                "updated_at = ?, error_json = NULL, retry_until = NULL "
                "WHERE id = ? AND status = 'queued'",
                (now, now, job_id),
            )
            return cursor.rowcount > 0

    def transition_to_cancelling(
        self, job_id: str, attempt: int | None = None, now: str | None = None
    ) -> bool:
        now = now or utc_now()
        with self._transaction() as conn:
            if attempt is None:
                cursor = conn.execute(
                    "UPDATE jobs SET status = 'cancelling', stage = 'cancelling', "
                    "cancel_requested_at = ?, updated_at = ? WHERE id = ? AND status = 'running'",
                    (now, now, job_id),
                )
            else:
                cursor = conn.execute(
                    "UPDATE jobs SET status = 'cancelling', stage = 'cancelling', "
                    "cancel_requested_at = ?, updated_at = ? WHERE id = ? AND status = 'running' AND attempt = ?",
                    (now, now, job_id, attempt),
                )
            if cursor.rowcount > 0:
                if attempt is None:
                    conn.execute(
                        "UPDATE job_attempts SET status = 'cancelling', stage = 'cancelling' "
                        "WHERE job_id = ? AND attempt = (SELECT MAX(attempt) FROM job_attempts WHERE job_id = ?)",
                        (job_id, job_id),
                    )
                else:
                    conn.execute(
                        "UPDATE job_attempts SET status = 'cancelling', stage = 'cancelling' "
                        "WHERE job_id = ? AND attempt = ?",
                        (job_id, attempt),
                    )
                return True
            return False

    def finalize_cancelled(
        self, job_id: str, attempt: int, now: str | None = None
    ) -> bool:
        now = now or utc_now()
        with self._transaction() as conn:
            cursor = conn.execute(
                "UPDATE jobs SET status = 'cancelled', stage = 'cancelled', progress = NULL, "
                "result_json = NULL, error_json = NULL, retry_until = NULL, finished_at = ?, updated_at = ? "
                "WHERE id = ? AND status IN ('cancelling', 'running') AND attempt = ?",
                (now, now, job_id, attempt),
            )
            if cursor.rowcount > 0:
                conn.execute(
                    "UPDATE job_attempts SET status = 'cancelled', stage = 'cancelled', finished_at = ? "
                    "WHERE job_id = ? AND attempt = ?",
                    (now, job_id, attempt),
                )
                return True
            return False

    # ------------------------------------------------------------------
    # Failure / retry
    # ------------------------------------------------------------------

    def fail_job(
        self,
        job_id: str,
        attempt: int,
        error: dict[str, Any],
        retry_until: str | None,
        now: str | None = None,
    ) -> bool:
        now = now or utc_now()
        with self._transaction() as conn:
            cursor = conn.execute(
                "UPDATE jobs SET status = 'failed', stage = ?, error_json = ?, retry_until = ?, "
                "finished_at = ?, updated_at = ? "
                "WHERE id = ? AND status IN ('running', 'publishing') AND attempt = ?",
                (str(error.get("stage") or "failed"), _dumps(error), retry_until, now, now, job_id, attempt),
            )
            if cursor.rowcount > 0:
                conn.execute(
                    "UPDATE job_attempts SET status = 'failed', stage = ?, error_json = ?, finished_at = ? "
                    "WHERE job_id = ? AND attempt = ?",
                    (str(error.get("stage") or "failed"), _dumps(error), now, job_id, attempt),
                )
                return True
            return False

    def request_retry(
        self, job_id: str, now: str | None = None, max_queued: int = 20
    ) -> dict[str, Any]:
        now = now or utc_now()
        with self._transaction() as conn:
            row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            if row is None:
                raise JobNotFoundError(f"Job {job_id!r} does not exist.")
            job = self._row(row)
            assert job is not None
            if job["status"] != "failed":
                raise JobConflictError(
                    "INVALID_STATE", f"Job cannot be retried in status '{job['status']}'."
                )
            error = job.get("error") or {}
            if error.get("retryable") is not True or not job.get("retry_until"):
                raise JobConflictError("NOT_RETRYABLE", "This failure is not retryable.")
            if parse_utc(now) >= parse_utc(job["retry_until"]):
                raise RetryExpiredError()
            queued = conn.execute(
                "SELECT COUNT(*) AS count FROM jobs WHERE status = 'queued'"
            ).fetchone()
            if int(queued["count"]) >= int(max_queued):
                raise QueueFullError()
            next_attempt = job["attempt"] + 1
            cursor = conn.execute(
                "UPDATE jobs SET status = 'queued', attempt = ?, stage = 'queued', progress = NULL, "
                "error_json = NULL, retry_until = NULL, finished_at = NULL, started_at = NULL, "
                "task_id = NULL, resume_delivery = 0, updated_at = ? "
                "WHERE id = ? AND status = 'failed' AND attempt = ?",
                (next_attempt, now, job_id, job["attempt"]),
            )
            if cursor.rowcount != 1:
                raise JobConflictError("INVALID_STATE", "Job state changed concurrently.")
            updated = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            return self._row(updated)  # type: ignore[return-value]

    def requeue_resume_delivery(
        self, job_id: str, attempt: int, now: str | None = None
    ) -> bool:
        now = now or utc_now()
        with self._transaction() as conn:
            cursor = conn.execute(
                "UPDATE jobs SET status = 'queued', resume_delivery = 1, stage = 'queued', "
                "progress = NULL, finished_at = NULL, started_at = NULL, updated_at = ? "
                "WHERE id = ? AND status IN ('running', 'publishing') AND attempt = ?",
                (now, job_id, attempt),
            )
            if cursor.rowcount > 0:
                conn.execute(
                    "UPDATE job_attempts SET status = 'queued', stage = 'queued', finished_at = NULL "
                    "WHERE job_id = ? AND attempt = ?",
                    (job_id, attempt),
                )
                return True
            return False

    # ------------------------------------------------------------------
    # Statistics
    # ------------------------------------------------------------------

    def stats(self) -> dict[str, Any]:
        with self._read() as conn:
            jobs = [self._row(row) for row in conn.execute("SELECT * FROM jobs").fetchall()]
            attempts = [self._attempt_row(row) for row in conn.execute("SELECT * FROM job_attempts").fetchall()]
        by_status: dict[str, int] = {}
        failures: dict[str, int] = {}
        video_ms = 0
        for job in jobs:
            assert job is not None
            by_status[job["status"]] = by_status.get(job["status"], 0) + 1
            if job["status"] == "failed" and isinstance(job.get("error"), dict):
                code = str(job["error"].get("code") or "UNKNOWN")
                failures[code] = failures.get(code, 0) + 1
            if isinstance(job.get("video_duration_ms"), int):
                video_ms += int(job["video_duration_ms"])
        processing_ms = 0
        for attempt in attempts:
            assert attempt is not None
            if attempt.get("started_at") and attempt.get("finished_at"):
                try:
                    delta = parse_utc(attempt["finished_at"]) - parse_utc(attempt["started_at"])
                    processing_ms += max(0, int(delta.total_seconds() * 1000))
                except (TypeError, ValueError):
                    pass
        return {
            "queue_depth": by_status.get("queued", 0),
            "running": by_status.get("running", 0) + by_status.get("publishing", 0),
            "by_status": by_status,
            "failures": failures,
            "total_processing_ms": processing_ms,
            "video_duration_ms_total": video_ms,
            "processing_time_ratio": (
                (processing_ms / video_ms) if video_ms > 0 else None
            ),
            # Existing DAG workers do not report peak VRAM yet; kept explicitly null.
            "gpu_peak_mb": None,
        }


class InstanceLock:
    """OS-level single-instance lock for one headless data directory.

    Windows uses a named kernel mutex (released by the OS on process death);
    POSIX uses a non-blocking ``flock`` on ``<data_dir>/.headless.lock``.
    """

    def __init__(self, data_dir: Path) -> None:
        self.data_dir = Path(data_dir)
        self._handle: Any = None
        self._fd: int | None = None
        key = os.path.normcase(os.path.abspath(str(self.data_dir)))
        digest = hashlib.sha256(key.encode("utf-8")).hexdigest()[:32]
        if os.name == "nt":
            self._mutex_name = f"Local\\YouDubHeadless-{digest}"
            self._kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            self._kernel32.CreateMutexW.argtypes = [ctypes.c_void_p, ctypes.c_int, ctypes.c_wchar_p]
            self._kernel32.CreateMutexW.restype = ctypes.c_void_p
            self._kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
            self._kernel32.CloseHandle.restype = ctypes.c_int
        else:
            self.lock_path = self.data_dir / ".headless.lock"

    def acquire(self) -> None:
        if self._handle is not None or self._fd is not None:
            raise InstanceLockError("This instance already holds the headless lock.")
        if os.name == "nt":
            handle = self._kernel32.CreateMutexW(None, 0, self._mutex_name)
            last_error = ctypes.get_last_error()
            if not handle:
                raise InstanceLockError("Could not create the headless instance lock.")
            if last_error == 183:  # ERROR_ALREADY_EXISTS
                self._kernel32.CloseHandle(handle)
                raise InstanceLockError(
                    "Another headless instance is already using this data directory."
                )
            self._handle = handle
            return
        import fcntl

        self.data_dir.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(self.lock_path), os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            os.close(fd)
            raise InstanceLockError(
                "Another headless instance is already using this data directory."
            ) from exc
        try:
            os.ftruncate(fd, 0)
            os.write(fd, f"{os.getpid()}\n".encode("ascii"))
        except OSError:
            pass
        self._fd = fd

    def release(self) -> None:
        if os.name == "nt":
            if self._handle is not None:
                handle = self._handle
                self._handle = None
                self._kernel32.CloseHandle(handle)
            return
        if self._fd is not None:
            fd = self._fd
            self._fd = None
            try:
                import fcntl

                fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
            os.close(fd)

    def __enter__(self) -> "InstanceLock":
        self.acquire()
        return self

    def __exit__(self, *_exc: Any) -> None:
        self.release()
