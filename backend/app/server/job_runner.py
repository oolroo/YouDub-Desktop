"""Persistent headless job service built on top of the existing DAG TaskRunner.

P2 owns acceptance, snapshots, queueing, execution, cancellation, retry,
restart recovery, timeouts, readiness and error redaction. Delivery itself is
delegated to an injected publisher implementing ``prepare`` / ``commit`` /
``verify`` (P3). Without a publisher the service fails closed explicitly.
"""

from __future__ import annotations

import asyncio
import copy
import ctypes
import errno
import hashlib
import inspect
import json
import os
import re
import signal
import shutil
import threading
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Protocol

from ..process_utils import terminate_tree
from .errors import AppError
from .job_paths import (
    InvalidInputError,
    InvalidTargetError,
    PathNotAllowedError,
    RootConfigError,
    TargetExistsError,
    assert_no_links,
    partial_dir_for,
    path_key,
    remove_owned_partial,
    resolve_input_path,
    resolve_output_dir,
)
from .job_profiles import (
    JobRequest,
    ProfileAuthorizationError,
    _internal_language,
    _static_node_types,
    build_graph,
)
from .job_store import (
    InstanceLock,
    JobConflictError,
    JobNotFoundError,
    JobStore,
    QueueFullError,
    RetryExpiredError,
    parse_utc,
)
from .settings import LLMProviderConfig, provider_requires_api_key
from .workflows import validate_workflow_document

SECONDS_PER_DAY = 24 * 60 * 60
MAX_RETRY_DAYS = 7
SUCCESS_WORK_RETENTION = timedelta(hours=24)
FAILED_WORK_RETENTION = timedelta(days=MAX_RETRY_DAYS)
ALLOWED_PROFILES = ("subtitles_only", "full_dubbing")

# Failures that retrying the same frozen job cannot fix.
NON_RETRYABLE_CODES = frozenset(
    {
        "REVIEW_REQUIRED",
        "AUTHORIZATION_REQUIRED",
        "INPUT_CHANGED",
        "INPUT_INVALID",
        "SNAPSHOT_INVALID",
        "ARTIFACT_MISSING",
        "TARGET_CONFLICT",
        "INVALID_GRAPH",
        "INVALID_TARGET",
        "PATH_NOT_ALLOWED",
        "ALIGNMENT_FAILED",
        "NO_SPEECH",
        "NO_AUDIO",
        "UNSUPPORTED_INPUT",
        "INVALID_MEDIA",
        "MISSING_OUTPUT",
        "MISSING_UPSTREAM",
        "PUBLISHER_NOT_CONFIGURED",
    }
)


def _fmt_time(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _canonical_language(value: str) -> str:
    return _internal_language(value, allow_auto=value.lower() == "auto")


def _is_link(path: Path) -> bool:
    try:
        if path.is_symlink():
            return True
        is_junction = getattr(path, "is_junction", None)
        return bool(is_junction()) if callable(is_junction) else False
    except OSError:
        return True


def _path_within(path: Path, root: Path) -> bool:
    try:
        if not path.resolve().is_relative_to(root.resolve()):
            return False
    except OSError:
        return False
    try:
        assert_no_links(path)
    except PathNotAllowedError:
        return False
    return True


def _is_disk_full(exc: OSError) -> bool:
    return exc.errno == errno.ENOSPC or getattr(exc, "winerror", None) == 112


# ---------------------------------------------------------------------------
# Publisher protocol (implemented by P3)
# ---------------------------------------------------------------------------


class PublisherUnavailableError(RuntimeError):
    code = "PUBLISHER_NOT_CONFIGURED"
    retryable = False


class PublishConflictError(RuntimeError):
    code = "TARGET_CONFLICT"
    retryable = False


class JobPublisher(Protocol):
    """Delivery interface injected into P2 and implemented by P3 ``job_publish``.

    ``prepare(job, attempt) -> prepared`` runs while the job is ``running``:
    it stages copies/verification beneath ``<output parent>/.partial-<job_id>-<attempt>``
    and returns a JSON-serializable staging description (persisted by P2).

    ``commit(job, attempt, prepared) -> {"output_dir", "manifest"}`` runs only
    after P2 atomically transitions the job to ``publishing``: it performs the
    same-volume non-overwriting rename of the partial directory to the final
    output directory.

    ``verify(job, attempt) -> {"published": bool, "result": {...}|None}`` is
    used for recovery and post-commit confirmation. It must return
    ``published=False`` when the rename has not happened and raise
    ``PublishConflictError`` when the final directory exists but does not match
    this job/attempt/hashes.
    """

    def prepare(self, job: dict[str, Any], attempt: int) -> dict[str, Any]: ...

    def commit(self, job: dict[str, Any], attempt: int, prepared: dict[str, Any]) -> dict[str, Any]: ...

    def verify(self, job: dict[str, Any], attempt: int) -> dict[str, Any]: ...


class UnconfiguredPublisher:
    """Explicit fail-closed default used until P3 supplies a publisher."""

    _MESSAGE = "Headless job publisher is not configured; P3 job_publish must be injected."

    def prepare(self, job: dict[str, Any], attempt: int) -> dict[str, Any]:
        raise PublisherUnavailableError(self._MESSAGE)

    def commit(self, job: dict[str, Any], attempt: int, prepared: dict[str, Any]) -> dict[str, Any]:
        raise PublisherUnavailableError(self._MESSAGE)

    def verify(self, job: dict[str, Any], attempt: int) -> dict[str, Any]:
        raise PublisherUnavailableError(self._MESSAGE)


# ---------------------------------------------------------------------------
# Worker process registry (best-effort restart cleanup)
# ---------------------------------------------------------------------------


class _FILETIME(ctypes.Structure):
    _fields_ = [("dwLowDateTime", ctypes.c_ulong), ("dwHighDateTime", ctypes.c_ulong)]


def _process_create_token(pid: int) -> str | None:
    """Return a PID-reuse-resistant process token for a live process, else None."""
    try:
        if os.name == "nt":
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            kernel32.OpenProcess.argtypes = [ctypes.c_ulong, ctypes.c_int, ctypes.c_ulong]
            kernel32.OpenProcess.restype = ctypes.c_void_p
            kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
            kernel32.CloseHandle.restype = ctypes.c_int
            kernel32.GetExitCodeProcess.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_ulong)]
            kernel32.GetExitCodeProcess.restype = ctypes.c_int
            kernel32.GetProcessTimes.argtypes = [
                ctypes.c_void_p,
                ctypes.POINTER(_FILETIME),
                ctypes.POINTER(_FILETIME),
                ctypes.POINTER(_FILETIME),
                ctypes.POINTER(_FILETIME),
            ]
            kernel32.GetProcessTimes.restype = ctypes.c_int
            handle = kernel32.OpenProcess(0x1000, 0, int(pid))
            if not handle:
                return None
            try:
                exit_code = ctypes.c_ulong(0)
                if not kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)) or exit_code.value != 259:
                    return None
                creation = _FILETIME()
                exit_time = _FILETIME()
                kernel_time = _FILETIME()
                user_time = _FILETIME()
                if not kernel32.GetProcessTimes(
                    handle,
                    ctypes.byref(creation),
                    ctypes.byref(exit_time),
                    ctypes.byref(kernel_time),
                    ctypes.byref(user_time),
                ):
                    return None
                return f"{creation.dwHighDateTime}:{creation.dwLowDateTime}"
            finally:
                kernel32.CloseHandle(handle)
        stat_text = Path(f"/proc/{int(pid)}/stat").read_text(encoding="utf-8", errors="replace")
        tail = stat_text.rsplit(")", 1)[1].split()
        return tail[19]
    except (OSError, ValueError, IndexError):
        return None


class WorkerCleanupError(RuntimeError):
    """Raised when a previously owned stage worker is still alive after termination."""


class WorkerRegistry:
    """Records live stage-worker PIDs so a restarted instance can reap leftovers."""

    def __init__(self, data_dir: Path, terminate_timeout: float = 5.0) -> None:
        self.data_dir = Path(data_dir)
        self.path = self.data_dir / "runtime" / "headless-workers.json"
        self._lock = threading.RLock()
        self.terminate_timeout = max(0.0, float(terminate_timeout))

    def _read(self) -> list[dict[str, Any]]:
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return []
        if not isinstance(raw, list):
            return []
        entries = []
        for item in raw:
            if isinstance(item, dict) and isinstance(item.get("pid"), int):
                entries.append(item)
        return entries

    def _write(self, entries: list[dict[str, Any]]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_name(f".{self.path.name}.{uuid.uuid4().hex}.tmp")
        tmp.write_text(json.dumps(entries, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, self.path)

    def register(self, pid: int) -> None:
        token = _process_create_token(pid)
        with self._lock:
            entries = [item for item in self._read() if item.get("pid") != pid]
            entries.append({"pid": int(pid), "created": token})
            self._write(entries)

    def unregister(self, pid: int) -> None:
        with self._lock:
            entries = [item for item in self._read() if item.get("pid") != pid]
            self._write(entries)

    @staticmethod
    def _owned_entry(entry: dict[str, Any]) -> bool:
        """Only entries with a creation token for a safe, non-self PID are trusted."""
        pid = entry.get("pid")
        created = entry.get("created")
        if not isinstance(pid, int) or isinstance(pid, bool):
            return False
        if pid <= 1 or pid == os.getpid():
            return False
        if not isinstance(created, str) or not created.strip():
            return False
        return True

    def _same_live_process(self, entry: dict[str, Any]) -> bool:
        if not self._owned_entry(entry):
            return False
        token = _process_create_token(int(entry["pid"]))
        if token is None:
            return False
        # A missing/empty creation token never proves ownership and must not match.
        return str(token) == str(entry["created"])

    def recover_stale(self) -> None:
        with self._lock:
            entries = self._read()
            remaining: list[dict[str, Any]] = []
            for entry in entries:
                if not self._owned_entry(entry):
                    # Cannot prove this PID belongs to this service: never terminate it.
                    continue
                if not self._same_live_process(entry):
                    # Process is gone or the PID was reused by another process.
                    continue
                pid = int(entry["pid"])
                try:
                    terminate_tree(pid, lambda entry=entry: not self._same_live_process(entry))
                except Exception:
                    pass
                if self._same_live_process(entry):
                    try:
                        _force_terminate_pid(pid)
                    except Exception:
                        pass
                deadline = time.monotonic() + self.terminate_timeout
                while self._same_live_process(entry) and time.monotonic() < deadline:
                    time.sleep(0.02)
                if self._same_live_process(entry):
                    remaining.append(entry)
            self._write(remaining)
            if remaining:
                pids = ", ".join(str(entry["pid"]) for entry in remaining)
                raise WorkerCleanupError(
                    f"Could not terminate previously owned stage worker(s): {pids}."
                )


def _force_terminate_pid(pid: int) -> None:
    """Fallback when taskkill/process-group termination is unavailable."""
    try:
        target = int(pid)
    except (TypeError, ValueError):
        return
    if isinstance(pid, bool) or target <= 1 or target == os.getpid():
        return
    if os.name == "nt":
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.OpenProcess.argtypes = [ctypes.c_ulong, ctypes.c_int, ctypes.c_ulong]
        kernel32.OpenProcess.restype = ctypes.c_void_p
        kernel32.TerminateProcess.argtypes = [ctypes.c_void_p, ctypes.c_uint]
        kernel32.TerminateProcess.restype = ctypes.c_int
        kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
        kernel32.CloseHandle.restype = ctypes.c_int
        handle = kernel32.OpenProcess(0x0001, 0, target)
        if not handle:
            return
        try:
            kernel32.TerminateProcess(handle, 1)
        finally:
            kernel32.CloseHandle(handle)
        return
    try:
        os.kill(target, signal.SIGKILL)
    except OSError:
        pass


# ---------------------------------------------------------------------------
# Service
# ---------------------------------------------------------------------------


class _JobFailure(Exception):
    def __init__(self, code: str, stage: str, retryable: bool, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.stage = stage
        self.retryable = bool(retryable)
        self.message = message


class _JobCancelled(Exception):
    pass


class _JobStopped(Exception):
    pass


@dataclass
class _ActiveJob:
    job_id: str
    attempt: int
    task_id: str | None = None
    deadline: float = 0.0
    cancel_event: asyncio.Event = field(default_factory=asyncio.Event)
    done_event: asyncio.Event = field(default_factory=asyncio.Event)


class HeadlessJobService:
    """Single-consumer persistent job queue with real DAG execution and injected delivery."""

    def __init__(
        self,
        *,
        store: JobStore,
        settings: Any,
        resources: Any,
        runner: Any,
        db: Any,
        roots: Any,
        publisher: Any = None,
        authorization_check: Any = None,
        readiness_probe: Any = None,
        auth_token: str = "",
        clock: Any = None,
        max_queued: int = 20,
        execution_timeout: float = 6 * 60 * 60,
        poll_interval: float = 0.05,
        logger_path: Path | None = None,
        worker_registry: WorkerRegistry | None = None,
    ) -> None:
        self.store = store
        self.settings = settings
        self.resources = resources
        self.runner = runner
        self.db = db
        self.roots = roots
        self.publisher = publisher if publisher is not None else UnconfiguredPublisher()
        self._publisher_configured = publisher is not None
        self.authorization_check = authorization_check if authorization_check is not None else (lambda: False)
        self.readiness_probe = readiness_probe
        self.auth_token = auth_token or ""
        self.clock = clock if clock is not None else (lambda: datetime.now(timezone.utc))
        self.max_queued = int(max_queued)
        self.execution_timeout = float(execution_timeout)
        self.poll_interval = max(0.001, float(poll_interval))
        self.logger_path = Path(logger_path) if logger_path is not None else self.roots.data_dir / "logs" / "headless-jobs.jsonl"
        self.worker_registry = worker_registry if worker_registry is not None else WorkerRegistry(self.roots.data_dir)
        self.lock = InstanceLock(self.roots.data_dir)
        self._opened = False
        self._stopping = False
        self._consumer_task: asyncio.Task[Any] | None = None
        self._wake = asyncio.Event()
        self._active: dict[str, _ActiveJob] = {}
        self._frozen_providers: dict[str, LLMProviderConfig] | None = None
        self._log_lock = threading.Lock()
        if self.runner is not None:
            if hasattr(self.runner, "_provider_resolver"):
                self.runner._provider_resolver = self.resolve_provider
            if hasattr(self.runner, "_process_hooks") and getattr(self.runner, "_process_hooks", None) is None:
                self.runner._process_hooks = self.worker_registry
            if hasattr(self.runner, "_translation_retry_delays") and self.runner._translation_retry_delays is None:
                self.runner._translation_retry_delays = (5.0, 20.0)
                self.runner._respect_retry_after = True

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def _now(self) -> datetime:
        value = self.clock()
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    def _now_iso(self) -> str:
        return _fmt_time(self._now())

    def open(self) -> None:
        if self._opened:
            return
        self.roots.data_dir.mkdir(parents=True, exist_ok=True)
        self.lock.acquire()
        try:
            self.store.open()
        except BaseException:
            self.lock.release()
            raise
        self._opened = True

    async def start(self) -> None:
        if not self._opened:
            raise RuntimeError("HeadlessJobService.open() must be called before start().")
        self._stopping = False
        self._wake = asyncio.Event()
        try:
            self.worker_registry.recover_stale()
        except WorkerCleanupError as exc:
            self._log("worker_cleanup_failed", str(exc), stage="startup")
            raise
        except Exception as exc:
            self._log(
                "worker_cleanup_failed",
                f"Worker cleanup failed: {type(exc).__name__}",
                stage="startup",
            )
            raise
        try:
            self.db.mark_stale_tasks_failed()
        except Exception:
            pass
        await self._recover()
        try:
            self.cleanup_expired()
        except Exception:
            pass
        self._log("service_started", "Headless job service started.", stage="service")
        self._consumer_task = asyncio.create_task(self._consume_loop())

    async def stop(self) -> None:
        self._stopping = True
        try:
            self._wake.set()
        except Exception:
            pass
        active_jobs = list(self._active.values())
        for active in active_jobs:
            active.cancel_event.set()
            if active.task_id:
                try:
                    await self.runner.cancel_task(active.task_id)
                except AppError:
                    pass
                except Exception:
                    pass
        for active in active_jobs:
            # Never abandon an active job (especially an in-flight publishing commit)
            # and never release the instance lock while a worker still owns it.
            await active.done_event.wait()
        if self._consumer_task is not None:
            try:
                await self._consumer_task
            except asyncio.CancelledError:
                pass
            except Exception:
                pass
            self._consumer_task = None
        if self._opened:
            try:
                self.store.close()
            finally:
                self.lock.release()
                self._opened = False
        self._log("service_stopped", "Headless job service stopped.", stage="service")

    def _notify(self) -> None:
        try:
            self._wake.set()
        except Exception:
            pass

    def _log(
        self,
        event: str,
        message: str = "",
        *,
        job: dict[str, Any] | None = None,
        job_id: str | None = None,
        task_id: str | None = None,
        stage: str | None = None,
        attempt: int | None = None,
    ) -> None:
        try:
            now_dt = self._now()
            resolved_job_id = job_id if job_id is not None else (job.get("job_id") if job else None)
            resolved_task_id = task_id if task_id is not None else (job.get("task_id") if job else None)
            resolved_stage = stage if stage is not None else (job.get("stage") if job else "service")
            resolved_attempt = attempt if attempt is not None else (job.get("attempt") if job else 0)
            elapsed_ms = 0
            if job is not None and job.get("started_at"):
                try:
                    elapsed_ms = max(0, int((now_dt - parse_utc(job["started_at"])).total_seconds() * 1000))
                except (TypeError, ValueError):
                    elapsed_ms = 0
            entry = {
                "ts": _fmt_time(now_dt),
                "job_id": resolved_job_id,
                "task_id": resolved_task_id,
                "stage": resolved_stage,
                "attempt": resolved_attempt,
                "elapsed_ms": elapsed_ms,
                "event": event,
                "message": self._redact(message or ""),
            }
            line = json.dumps(entry, ensure_ascii=False)
            with self._log_lock:
                self.logger_path.parent.mkdir(parents=True, exist_ok=True)
                with self.logger_path.open("a", encoding="utf-8") as handle:
                    handle.write(line + "\n")
        except Exception:
            pass

    # ------------------------------------------------------------------
    # Redaction
    # ------------------------------------------------------------------

    def _known_secrets(self) -> list[str]:
        values: list[str] = []
        if self.auth_token:
            values.append(self.auth_token)
        try:
            for provider in list(getattr(self.settings.config, "llm_providers", [])):
                value = self.settings.secrets.get(provider.id)
                if value:
                    values.append(value)
            for provider in list(getattr(self.settings.config, "image_providers", [])):
                value = self.settings.get_image_api_key(provider.id)
                if value:
                    values.append(value)
            cookies = self.settings.secrets.get(self.settings.YOUTUBE_COOKIES_SECRET_KEY)
            if cookies:
                values.append(cookies)
        except Exception:
            pass
        unique = {item for item in values if isinstance(item, str) and len(item) >= 4}
        return sorted(unique, key=len, reverse=True)

    def _redact(self, value: Any) -> str:
        text = value if isinstance(value, str) else str(value)
        for secret in self._known_secrets():
            text = text.replace(secret, "[REDACTED]")
        text = re.sub(r"(?i)(bearer\s+)[A-Za-z0-9._~+/=-]+", r"\1[REDACTED]", text)
        text = re.sub(
            r"(?i)((?:api[_-]?key|token|secret|password|authorization)\s*[=:]\s*[\"']?)[^\s\"',;}]+",
            r"\1[REDACTED]",
            text,
        )
        text = re.sub(r"sk-[A-Za-z0-9_-]{8,}", "[REDACTED]", text)
        text = " ".join(text.split())
        if len(text) > 500:
            text = text[:500] + "…"
        return text

    def _redact_obj(self, value: Any) -> Any:
        if isinstance(value, str):
            return self._redact(value)
        if isinstance(value, list):
            return [self._redact_obj(item) for item in value]
        if isinstance(value, dict):
            return {str(k): self._redact_obj(v) for k, v in value.items()}
        return value

    # ------------------------------------------------------------------
    # Authorization / config snapshot / readiness
    # ------------------------------------------------------------------

    def _is_authorized(self) -> bool:
        try:
            return self.authorization_check() is True
        except Exception:
            return False

    def _build_config_snapshot(
        self, graph: dict[str, Any], normalized: dict[str, Any]
    ) -> dict[str, Any]:
        referenced: list[str] = []
        for node in graph.get("nodes") or []:
            provider_id = str((node.get("provider") or {}).get("id") or "")
            if not provider_id:
                continue
            if provider_id not in referenced:
                referenced.append(provider_id)
            if node.get("type") == "youdub.translate" and self.settings.get_provider(provider_id) is None:
                raise AppError(
                    503,
                    "CONFIG_UNAVAILABLE",
                    f"Translation provider {provider_id!r} is not configured.",
                )
        providers: dict[str, dict[str, Any]] = {}
        for provider_id in referenced:
            provider = self.settings.get_provider(provider_id)
            if provider is not None:
                providers[provider_id] = provider.model_dump()
        graph_sha = _sha256_text(
            json.dumps(graph, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        )
        return {
            "schema": "youdub.headless.config/v1",
            "template": {
                "id": graph.get("id"),
                "title": graph.get("title"),
                "format": graph.get("format"),
                "format_version": graph.get("formatVersion"),
            },
            "graph_sha256": graph_sha,
            "languages": {
                "source": normalized["source_language"],
                "target": normalized["target_language"],
            },
            "subtitle": copy.deepcopy(normalized["subtitle"]),
            "providers": providers,
            "credential_refs": sorted(providers),
            "models": [
                {
                    "node_id": node.get("id"),
                    "type": node.get("type"),
                    "provider_id": (node.get("provider") or {}).get("id"),
                    "model": (node.get("provider") or {}).get("model"),
                    "device": (node.get("provider") or {}).get("device"),
                }
                for node in graph.get("nodes") or []
            ],
            "processing": {
                "nodes": {
                    node.get("id"): {
                        "type": node.get("type"),
                        "typeVersion": node.get("typeVersion"),
                        "config": copy.deepcopy(node.get("config") or {}),
                        "provider": copy.deepcopy(node.get("provider") or {}),
                    }
                    for node in graph.get("nodes") or []
                }
            },
        }

    def _default_missing(self, profile: str) -> list[dict[str, Any]]:
        missing: list[dict[str, Any]] = []
        if not self._publisher_configured or isinstance(self.publisher, UnconfiguredPublisher):
            missing.append({"resource": "publisher", "reason": "NOT_CONFIGURED"})
        if profile == "full_dubbing" and not self._is_authorized():
            missing.append({"resource": "source_clone_authorization", "reason": "AUTHORIZATION_REQUIRED"})
        try:
            dummy = JobRequest(
                video_id="readiness",
                input_path="readiness.mp4",
                output_dir="readiness",
                profile=profile,
            )
            graph = build_graph(dummy, {"allow_source_clone": True})
            result = self.resources.check_document(graph)
        except Exception:
            missing.append({"resource": "profile", "reason": "CONFIG_UNAVAILABLE"})
            return missing
        for requirement in result.get("requirements") or []:
            if not isinstance(requirement, dict) or requirement.get("ready"):
                continue
            item: dict[str, Any] = {
                "resource": str(
                    requirement.get("resourceId")
                    or requirement.get("providerId")
                    or requirement.get("name")
                    or "resource"
                )
            }
            for key in ("providerId", "model", "name", "reason"):
                if requirement.get(key) is not None:
                    item[key] = requirement[key]
            packages = requirement.get("missingPackages")
            if isinstance(packages, list) and packages:
                item["missingPackages"] = [str(p) for p in packages[:20]]
            if "reason" not in item:
                item["reason"] = "NOT_READY"
            missing.append(item)
        if result.get("status") not in {"ready", None} and not any(
            item.get("resource") not in {"publisher", "source_clone_authorization"} for item in missing
        ):
            missing.append({"resource": "resources", "reason": str(result.get("status"))})
        return missing

    async def check_readiness(self, profile: str) -> dict[str, Any]:
        if profile not in ALLOWED_PROFILES:
            raise AppError(422, "INVALID_PROFILE", "profile must be 'subtitles_only' or 'full_dubbing'.")
        missing: list[dict[str, Any]] = []
        if self.readiness_probe is not None:
            try:
                result = self.readiness_probe(profile)
                if inspect.isawaitable(result):
                    result = await result
                if isinstance(result, bool):
                    if not result:
                        missing.append({"resource": "readiness", "reason": "NOT_READY"})
                elif isinstance(result, dict):
                    raw_missing = result.get("missing")
                    if isinstance(raw_missing, list):
                        for item in raw_missing:
                            if isinstance(item, dict):
                                missing.append(item)
                            else:
                                missing.append({"resource": str(item), "reason": "NOT_READY"})
                    if result.get("ready") is False and not missing:
                        missing.append({"resource": "readiness", "reason": "NOT_READY"})
                else:
                    missing.append({"resource": "readiness", "reason": "INVALID_PROBE_RESULT"})
            except Exception:
                missing.append({"resource": "readiness", "reason": "CHECK_FAILED"})
        else:
            missing.extend(self._default_missing(profile))
        if profile == "full_dubbing" and not self._is_authorized():
            if not any(item.get("resource") == "source_clone_authorization" for item in missing):
                missing.append({"resource": "source_clone_authorization", "reason": "AUTHORIZATION_REQUIRED"})
        missing = self._redact_obj(missing)
        return {"ready": not missing, "profile": profile, "missing": missing}

    # ------------------------------------------------------------------
    # Submission / views / cancel / retry
    # ------------------------------------------------------------------

    async def submit(self, request: JobRequest, idempotency_key: str) -> tuple[dict[str, Any], bool]:
        if not isinstance(request, JobRequest):
            raise AppError(422, "INVALID_REQUEST", "Expected a JobRequest.")
        key = idempotency_key if isinstance(idempotency_key, str) else ""
        key = key.strip()
        if not key or len(key) > 200 or any(ord(ch) < 32 for ch in key):
            raise AppError(422, "INVALID_IDEMPOTENCY_KEY", "A valid Idempotency-Key header is required.")

        try:
            input_abs = _lexical_path(request.input_path)
            output_abs = _lexical_path(request.output_dir)
        except PathNotAllowedError as exc:
            raise AppError(403, "PATH_NOT_ALLOWED", str(exc)) from exc
        try:
            normalized = {
                "video_id": request.video_id,
                "input_path": str(input_abs),
                "output_dir": str(output_abs),
                "profile": request.profile,
                "source_language": _canonical_language(request.source_language),
                "target_language": _canonical_language(request.target_language),
                "subtitle": {
                    "bilingual": request.subtitle.bilingual,
                    "burn_in": request.subtitle.burn_in,
                },
            }
        except ValueError as exc:
            raise AppError(422, "INVALID_REQUEST", str(exc)) from exc
        digest_payload = {
            **normalized,
            "input_path": path_key(input_abs),
            "output_dir": path_key(output_abs),
        }
        digest = _sha256_text(json.dumps(digest_payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")))

        existing = self.store.get_job_by_key(key)
        if existing is not None:
            if existing["request_digest"] == digest:
                return existing, False
            raise AppError(409, "IDEMPOTENCY_CONFLICT", "Idempotency-Key was already used with a different request.")

        try:
            resolved_input = resolve_input_path(self.roots, request.input_path)
        except PathNotAllowedError as exc:
            raise AppError(403, "PATH_NOT_ALLOWED", str(exc)) from exc
        except InvalidInputError as exc:
            raise AppError(422, "INVALID_INPUT", str(exc)) from exc
        try:
            resolved_output = resolve_output_dir(self.roots, request.output_dir)
        except PathNotAllowedError as exc:
            raise AppError(403, "PATH_NOT_ALLOWED", str(exc)) from exc
        except TargetExistsError as exc:
            raise AppError(409, "TARGET_EXISTS", "output_dir already exists; refusing to overwrite.") from exc
        except InvalidTargetError as exc:
            raise AppError(422, "INVALID_TARGET", str(exc)) from exc

        try:
            graph = build_graph(
                request,
                {"allow_source_clone": self._is_authorized()},
            )
        except ProfileAuthorizationError as exc:
            raise AppError(
                403,
                "AUTHORIZATION_REQUIRED",
                "full_dubbing requires explicit source-clone authorization.",
            ) from exc
        except ValueError as exc:
            raise AppError(503, "CONFIG_UNAVAILABLE", "Selected profile graph is unavailable.") from exc

        config_snapshot = self._build_config_snapshot(graph, normalized)
        readiness = await self.check_readiness(request.profile)
        if not readiness["ready"]:
            raise AppError(
                503,
                "SERVICE_NOT_READY",
                "Selected profile is not ready.",
                details={"profile": request.profile, "missing": readiness["missing"]},
            )
        try:
            stat = resolved_input.stat()
        except OSError as exc:
            raise AppError(422, "INVALID_INPUT", "Input file could not be inspected.") from exc
        input_fingerprint = {"size": int(stat.st_size), "mtime_ns": int(stat.st_mtime_ns)}
        job_id = "j_" + uuid.uuid4().hex[:20]
        try:
            job, created = self.store.submit_job(
                job_id=job_id,
                idempotency_key=key,
                request_digest=digest,
                request=normalized,
                target_key=path_key(resolved_output),
                video_id=request.video_id,
                profile=request.profile,
                graph=graph,
                config_snapshot=config_snapshot,
                input_fingerprint=input_fingerprint,
                now=self._now_iso(),
                max_queued=self.max_queued,
            )
        except JobConflictError as exc:
            raise AppError(409, exc.code, exc.message) from exc
        except QueueFullError as exc:
            raise AppError(429, "QUEUE_FULL", str(exc)) from exc
        if created:
            self._log("submitted", "Job accepted and queued.", job=job, stage="queued", attempt=0)
            self._notify()
        return job, created

    def get(self, job_id: str) -> dict[str, Any]:
        try:
            return self.store.get_job(job_id)
        except JobNotFoundError as exc:
            raise AppError(404, "JOB_NOT_FOUND", "Job was not found.") from exc

    async def cancel(self, job_id: str) -> dict[str, Any]:
        for _ in range(6):
            try:
                job = self.store.get_job(job_id)
            except JobNotFoundError as exc:
                raise AppError(404, "JOB_NOT_FOUND", "Job was not found.") from exc
            status = job["status"]
            if status == "queued":
                if self.store.cancel_queued(job_id, now=self._now_iso()):
                    self._log("cancelled", "Queued job cancelled.", job=job, stage="cancelled", attempt=job["attempt"])
                    return self.store.get_job(job_id)
                continue
            if status == "running":
                if self.store.transition_to_cancelling(job_id, job["attempt"], now=self._now_iso()):
                    self._log("cancelling", "Cancellation requested for running job.", job=job, stage="cancelling", attempt=job["attempt"])
                    await self._cancel_active(job_id, job.get("task_id"))
                    current = self.store.get_job(job_id)
                    if current["status"] == "cancelling":
                        self.store.finalize_cancelled(job_id, current["attempt"], now=self._now_iso())
                        current = self.store.get_job(job_id)
                    return current
                continue
            if status == "cancelling":
                await self._cancel_active(job_id, job.get("task_id"))
                current = self.store.get_job(job_id)
                if current["status"] == "cancelling":
                    self.store.finalize_cancelled(job_id, current["attempt"], now=self._now_iso())
                    current = self.store.get_job(job_id)
                return current
            if status == "cancelled":
                return job
            raise AppError(
                409,
                "CANCEL_CONFLICT",
                f"Job cannot be cancelled in status '{status}'.",
            )
        raise AppError(409, "CANCEL_CONFLICT", "Job state changed concurrently.")

    async def _cancel_active(self, job_id: str, task_id: str | None) -> None:
        active = self._active.get(job_id)
        if active is None:
            return
        active.cancel_event.set()
        resolved_task = active.task_id or task_id
        if resolved_task:
            try:
                await self.runner.cancel_task(resolved_task)
            except AppError as exc:
                if exc.code != "TASK_NOT_FOUND":
                    pass
            except Exception:
                pass
        # Wait for the worker to unwind children, persist the final state and release resources.
        await active.done_event.wait()

    async def retry(self, job_id: str) -> dict[str, Any]:
        try:
            job = self.store.request_retry(
                job_id, now=self._now_iso(), max_queued=self.max_queued
            )
        except JobNotFoundError as exc:
            raise AppError(404, "JOB_NOT_FOUND", "Job was not found.") from exc
        except RetryExpiredError as exc:
            raise AppError(410, "RETRY_EXPIRED", str(exc)) from exc
        except QueueFullError as exc:
            raise AppError(429, "QUEUE_FULL", str(exc)) from exc
        except JobConflictError as exc:
            raise AppError(409, exc.code, exc.message) from exc
        self._log("retry", "Job queued for retry.", job=job, stage="queued", attempt=job["attempt"])
        self._notify()
        return job

    def public_view(self, job: dict[str, Any]) -> dict[str, Any]:
        return {
            "job_id": job["job_id"],
            "video_id": job["video_id"],
            "profile": job["profile"],
            "status": job["status"],
            "attempt": job["attempt"],
            "stage": job["stage"],
            "progress": job["progress"],
            "created_at": job["created_at"],
            "started_at": job["started_at"],
            "finished_at": job["finished_at"],
            "updated_at": job["updated_at"],
            "error": job.get("error"),
            "result": job.get("result"),
            "retry_until": job.get("retry_until"),
        }

    def stats(self) -> dict[str, Any]:
        return self.store.stats()

    # ------------------------------------------------------------------
    # Consumer loop and per-job execution
    # ------------------------------------------------------------------

    async def _consume_loop(self) -> None:
        while not self._stopping:
            try:
                job = self.store.claim_next(now=self._now_iso())
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._log("claim_failed", f"Could not claim next job: {type(exc).__name__}", stage="queue")
                await asyncio.sleep(min(0.5, max(0.05, self.poll_interval)))
                continue
            if job is None:
                self._wake.clear()
                try:
                    await asyncio.wait_for(self._wake.wait(), timeout=0.25)
                except asyncio.TimeoutError:
                    pass
                continue
            await self._execute(job)

    async def _execute(self, job: dict[str, Any]) -> None:
        job_id = job["job_id"]
        attempt = job["attempt"]
        active = _ActiveJob(
            job_id=job_id,
            attempt=attempt,
            task_id=job.get("task_id"),
            deadline=time.monotonic() + self.execution_timeout,
        )
        self._active[job_id] = active
        self._log("started", "Job execution started.", job=job, task_id=job.get("task_id"), stage="starting", attempt=attempt)
        try:
            await self._run_attempt(job, active)
        except _JobCancelled:
            current = self.store.get_job(job_id)
            self.store.finalize_cancelled(job_id, attempt, now=self._now_iso())
            self._cleanup_partial_safe(current, attempt)
            self._log("cancelled", "Job cancelled.", job=job, task_id=active.task_id, stage="cancelled", attempt=attempt)
        except _JobStopped:
            pass
        except _JobFailure as failure:
            self._finalize_failure(job_id, attempt, failure)
        except asyncio.CancelledError:
            # Simulated hard crash: leave persisted state untouched for restart recovery.
            raise
        except Exception as exc:
            failure = _JobFailure(
                "INTERNAL_ERROR",
                "internal",
                True,
                self._redact(f"Unexpected internal error: {type(exc).__name__}: {exc}"),
            )
            self._finalize_failure(job_id, attempt, failure)
        finally:
            self._frozen_providers = None
            self._active.pop(job_id, None)
            active.done_event.set()
            try:
                current = self.store.get_job(job_id)
                self._log(
                    "finished",
                    f"Job execution finished with status {current['status']}.",
                    job=current,
                    task_id=active.task_id or current.get("task_id"),
                    stage=current.get("stage") or "finished",
                    attempt=attempt,
                )
            except Exception:
                pass
            try:
                self.cleanup_expired()
            except Exception:
                pass

    def _finalize_failure(self, job_id: str, attempt: int, failure: _JobFailure) -> None:
        now_dt = self._now()
        try:
            current = self.store.get_job(job_id)
        except JobNotFoundError:
            return
        if current["status"] == "cancelling":
            self.store.finalize_cancelled(job_id, attempt, now=_fmt_time(now_dt))
            self._cleanup_partial_safe(current, attempt)
            self._log("cancelled", "Cancelled job finalized.", job=current, stage="cancelled", attempt=attempt)
            return
        if current["status"] not in {"running", "publishing"}:
            return
        retryable = bool(failure.retryable)
        error = {
            "code": failure.code,
            "stage": failure.stage,
            "retryable": retryable,
            "message": self._redact(failure.message or "Job failed."),
        }
        retry_until = _fmt_time(now_dt + timedelta(days=MAX_RETRY_DAYS)) if retryable else None
        self.store.fail_job(job_id, attempt, error, retry_until, now=_fmt_time(now_dt))
        self._cleanup_partial_safe(current, attempt)
        try:
            self._sanitize_internal_task(current.get("task_id"))
        except Exception:
            pass
        self._log(
            "failed",
            f"Job failed at {failure.stage}: {failure.code}.",
            job=current,
            stage=failure.stage,
            attempt=attempt,
        )

    def _sanitize_internal_task(self, task_id: Any) -> None:
        """Best-effort redaction of the internal DAG task's stored error and log lines."""
        if not isinstance(task_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,96}", task_id):
            return
        try:
            task_dir = self.roots.data_dir / "tasks" / task_id
            if _path_within(task_dir, self.roots.data_dir) and task_dir.is_dir():
                log_path = task_dir / "task.log"
                if log_path.is_file() and not _is_link(log_path):
                    original = log_path.read_text(encoding="utf-8", errors="replace")
                    redacted = "\n".join(self._redact(line) for line in original.splitlines())
                    if redacted != original:
                        tmp = log_path.with_name(f".task.log.{uuid.uuid4().hex}.tmp")
                        tmp.write_text(redacted + "\n", encoding="utf-8")
                        os.replace(tmp, log_path)
        except Exception:
            pass
        try:
            task = self.db.get_task(task_id)
            message = task.get("message")
            error = task.get("error")
            new_message = self._redact(message) if isinstance(message, str) else message
            new_error = None
            if isinstance(error, dict):
                new_error = dict(error)
                if "message" in new_error:
                    new_error["message"] = self._redact(str(new_error.get("message") or ""))
            if new_message != message or new_error != error:
                self.db.update_task(task_id, message=new_message, error=new_error)
        except Exception:
            pass

    def _cleanup_partial_safe(self, job: dict[str, Any], attempt: int) -> None:
        try:
            request = job.get("request") or {}
            output = request.get("output_dir")
            if output:
                remove_owned_partial(self.roots, Path(output), job["job_id"], attempt)
        except Exception:
            pass

    async def _cancel_internal(self, task_id: str | None) -> None:
        if not task_id:
            return
        try:
            await self.runner.cancel_task(task_id)
        except AppError:
            pass
        except Exception:
            pass
        try:
            await self.runner.wait_for_task_exit(task_id)
        except Exception:
            pass

    def _check_abort(self, job_id: str) -> None:
        current = self.store.get_job(job_id)
        if current["status"] == "cancelling":
            raise _JobCancelled()
        if current["status"] != "running":
            raise _JobStopped()
        if self._stopping:
            raise _JobFailure("INTERRUPTED", "interrupted", True, "Job interrupted by server shutdown.")

    def _remaining(self, active: _ActiveJob, minimum: float = 0.01) -> float:
        return max(minimum, active.deadline - time.monotonic())

    async def _run_attempt(self, job: dict[str, Any], active: _ActiveJob) -> None:
        job_id = job["job_id"]
        attempt = job["attempt"]
        self._check_abort(job_id)
        if job["profile"] == "full_dubbing" and not self._is_authorized():
            raise _JobFailure(
                "AUTHORIZATION_REQUIRED",
                "config",
                False,
                "full_dubbing requires explicit source-clone authorization.",
            )
        readiness = await self.check_readiness(job["profile"])
        self._check_abort(job_id)
        if not readiness["ready"]:
            resources = ", ".join(
                str(item.get("resource") or item.get("providerId") or "resource")
                for item in readiness["missing"][:8]
            )
            raise _JobFailure(
                "CONFIG_UNAVAILABLE",
                "config",
                True,
                f"Selected profile is not ready: {resources}.",
            )
        self._check_frozen_config(job)
        self._check_abort(job_id)

        # A retry of a job whose compute already completed only retries delivery.
        if job.get("resume_delivery") or (job.get("compute_done") and job.get("artifacts")):
            if not job.get("compute_done") or not job.get("artifacts"):
                raise _JobFailure(
                    "ARTIFACT_MISSING",
                    "delivery",
                    False,
                    "Verified artifacts are missing; retry is not possible, create a new job.",
                )
            valid, reason = self._artifacts_valid(job)
            if not valid:
                raise _JobFailure(
                    "ARTIFACT_MISSING",
                    "delivery",
                    False,
                    reason or "Verified artifacts are missing or corrupted; create a new job.",
                )
            await self._deliver(job, active)
            return

        self.store.update_running(job_id, attempt, stage="snapshot", progress=None, now=self._now_iso())
        self._log("snapshot", "Copying verified private input snapshot.", job=job, stage="snapshot", attempt=attempt)
        snapshot = await asyncio.to_thread(self._ensure_snapshot, job)
        self._check_abort(job_id)
        job = self.store.get_job(job_id)
        await self._run_compute(job, active, snapshot)
        self._check_abort(job_id)
        job = self.store.get_job(job_id)
        await self._deliver(job, active)
        self._log("completed", "Job published successfully.", job=job, task_id=active.task_id, stage="published", attempt=attempt)

    def _ensure_snapshot(self, job: dict[str, Any]) -> dict[str, Any]:
        job_id = job["job_id"]
        attempt = job["attempt"]
        existing = job.get("snapshot")
        if existing:
            try:
                path = Path(str(existing.get("path") or ""))
                if not _path_within(path, self.roots.data_dir) or not path.is_file():
                    raise ValueError("missing")
                if path.stat().st_size != int(existing.get("size", -1)):
                    raise ValueError("size")
                if _sha256_file(path) != existing.get("sha256"):
                    raise ValueError("hash")
                return existing
            except Exception as exc:
                raise _JobFailure(
                    "SNAPSHOT_INVALID",
                    "snapshot",
                    False,
                    "Private input snapshot is missing or corrupted; create a new job.",
                ) from exc

        try:
            source = resolve_input_path(self.roots, job["request"]["input_path"])
        except PathNotAllowedError as exc:
            raise _JobFailure("PATH_NOT_ALLOWED", "snapshot", False, str(exc)) from exc
        except InvalidInputError as exc:
            raise _JobFailure(
                "INPUT_CHANGED",
                "snapshot",
                False,
                "Input file changed or is no longer available after acceptance.",
            ) from exc
        fingerprint = job.get("input_fingerprint") or {}
        try:
            before = source.stat()
            if int(before.st_size) != int(fingerprint.get("size", -1)) or int(before.st_mtime_ns) != int(
                fingerprint.get("mtime_ns", -1)
            ):
                raise _JobFailure(
                    "INPUT_CHANGED",
                    "snapshot",
                    False,
                    "Input file changed after acceptance; submit a new job and directory.",
                )
        except OSError as exc:
            raise _JobFailure(
                "INPUT_CHANGED",
                "snapshot",
                False,
                "Input file changed or is no longer available after acceptance.",
            ) from exc

        work_dir = self._prepare_workdir(job_id, attempt)
        snapshot_dir = work_dir / "snapshot"
        snapshot_dir.mkdir(exist_ok=True)
        destination = snapshot_dir / "source.mp4"
        tmp = snapshot_dir / f".source.{uuid.uuid4().hex}.tmp"
        digest = hashlib.sha256()
        total = 0
        try:
            with source.open("rb") as src, tmp.open("wb") as dst:
                while True:
                    chunk = src.read(1024 * 1024)
                    if not chunk:
                        break
                    dst.write(chunk)
                    digest.update(chunk)
                    total += len(chunk)
                dst.flush()
                os.fsync(dst.fileno())
            after = source.stat()
            if (
                int(after.st_size) != int(fingerprint.get("size", -1))
                or int(after.st_mtime_ns) != int(fingerprint.get("mtime_ns", -1))
                or total != int(fingerprint.get("size", -1))
            ):
                raise _JobFailure(
                    "INPUT_CHANGED",
                    "snapshot",
                    False,
                    "Input file changed while it was being copied; submit a new job and directory.",
                )
            os.replace(tmp, destination)
        except _JobFailure:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass
            raise
        except OSError as exc:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass
            if _is_disk_full(exc):
                raise _JobFailure(
                    "DISK_FULL", "snapshot", True, "Not enough disk space to snapshot the input."
                ) from exc
            raise _JobFailure(
                "SNAPSHOT_FAILED", "snapshot", True, "Could not copy the input into private storage."
            ) from exc
        snapshot = {
            "path": str(destination),
            "sha256": digest.hexdigest(),
            "size": total,
            "source_fingerprint": dict(fingerprint),
            "job_id": job_id,
            "attempt": attempt,
            "copied_at": self._now_iso(),
        }
        self.store.record_snapshot(job_id, attempt, snapshot, now=self._now_iso())
        self._log(
            "snapshot_done",
            f"Private input snapshot copied ({total} bytes).",
            job=job,
            stage="snapshot",
            attempt=attempt,
        )
        return snapshot

    def _prepare_workdir(self, job_id: str, attempt: int) -> Path:
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,96}", job_id) or attempt < 1:
            raise _JobFailure("PATH_NOT_ALLOWED", "workspace", False, "Unsafe job workspace identifier.")
        work_dir = self.roots.data_dir / "jobs" / job_id / f"attempt-{attempt}"
        try:
            assert_no_links(self.roots.data_dir)
            assert_no_links(work_dir)
            work_dir.mkdir(parents=True, exist_ok=True)
        except PathNotAllowedError as exc:
            raise _JobFailure("PATH_NOT_ALLOWED", "workspace", False, str(exc)) from exc
        except OSError as exc:
            if _is_disk_full(exc):
                raise _JobFailure("DISK_FULL", "workspace", True, "Not enough disk space for job working files.") from exc
            raise _JobFailure("WORKSPACE_FAILED", "workspace", True, "Could not create private job workspace.") from exc
        return work_dir

    def _task_progress(self, task: dict[str, Any]) -> tuple[str, float]:
        steps = task.get("steps") or []
        total = len(steps) or 1
        done = sum(1 for step in steps if step.get("status") == "completed")
        current = next(
            (step for step in steps if step.get("status") in {"running", "awaiting_review"}),
            None,
        )
        current_progress = 0.0
        if current is not None and isinstance(current.get("progress"), (int, float)):
            current_progress = max(0.0, min(1.0, float(current["progress"])))
        stage = current.get("id") if current is not None else None
        if stage is None:
            stage = next((step["id"] for step in steps if step.get("status") != "completed"), "compute")
        progress = max(0.0, min(1.0, (done + current_progress) / total))
        return str(stage), progress

    async def _run_compute(
        self, job: dict[str, Any], active: _ActiveJob, snapshot: dict[str, Any]
    ) -> None:
        job_id = job["job_id"]
        attempt = job["attempt"]
        task_id = job.get("task_id")
        if not task_id:
            raise _JobFailure("INTERNAL_ERROR", "compute", True, "Missing internal task id for this attempt.")
        active.task_id = task_id
        providers = job.get("config_snapshot", {}).get("providers") or {}
        self._frozen_providers = {
            str(pid): LLMProviderConfig.model_validate(data) for pid, data in providers.items()
        }
        graph = copy.deepcopy(job["graph"])
        input_ids = [inp.get("id") for inp in graph.get("inputs") or [] if inp.get("required", True)]
        if input_ids != ["video"]:
            raise _JobFailure("CONFIG_UNAVAILABLE", "compute", False, "Unsupported workflow input contract.")
        snapshot_path = Path(snapshot["path"])
        try:
            await self.runner.start_task(
                task_id=task_id,
                graph_document=graph,
                node_runtime_inputs={},
                uploaded_files={"video": snapshot_path},
                source_name=Path(job["request"]["input_path"]).name,
                workflow_id=str(graph.get("id") or "youdub.headless"),
                workflow_version=str(graph.get("formatVersion") or "1"),
                config=copy.deepcopy(job.get("config_snapshot") or {}),
            )
        except AppError as exc:
            code = "CONFIG_UNAVAILABLE" if exc.code in {"INVALID_GRAPH", "MISSING_INPUT_FILE"} else str(exc.code)
            raise _JobFailure(
                code,
                "compute",
                self._is_retryable(code),
                self._redact(exc.message or f"Could not start workflow ({exc.code})."),
            ) from exc
        except Exception as exc:
            raise _JobFailure(
                "COMPUTE_FAILED",
                "compute",
                True,
                self._redact(f"Could not start workflow: {type(exc).__name__}: {exc}"),
            ) from exc

        while True:
            try:
                self._check_abort(job_id)
            except (_JobCancelled, _JobFailure):
                await self._cancel_internal(task_id)
                raise
            task = self.db.get_task(task_id)
            steps = task.get("steps") or []
            review_step = next((step for step in steps if step.get("status") == "awaiting_review"), None)
            if review_step is not None or task.get("status") == "paused":
                node = (review_step or {}).get("id") or next(
                    (step["id"] for step in steps if step.get("status") in {"running", "completed"}),
                    "workflow",
                )
                await self._cancel_internal(task_id)
                raise _JobFailure(
                    "REVIEW_REQUIRED",
                    str(node),
                    False,
                    f"Workflow paused for review at node '{node}'; headless jobs do not perform manual review.",
                )
            stage, progress = self._task_progress(task)
            self.store.update_running(job_id, attempt, stage=stage, progress=progress, now=self._now_iso())
            task_status = task.get("status")
            if task_status == "succeeded":
                break
            if task_status == "failed":
                error = task.get("error") or {}
                code = str(error.get("code") or "TASK_FAILED")
                if not re.fullmatch(r"[A-Za-z0-9_]{1,80}", code):
                    code = "TASK_FAILED"
                failed_step = next((step["id"] for step in steps if step.get("status") == "failed"), None)
                raise _JobFailure(
                    code,
                    str(failed_step or stage),
                    self._is_retryable(code),
                    self._redact(str(error.get("message") or "Workflow task failed.")),
                )
            if task_status == "cancelled":
                raise _JobFailure("TASK_CANCELLED", "compute", True, "Workflow task was cancelled before completion.")
            remaining = active.deadline - time.monotonic()
            if remaining <= 0:
                await self._cancel_internal(task_id)
                raise _JobFailure("TIMEOUT", "compute", True, "Job exceeded the execution time limit.")
            try:
                await asyncio.wait_for(
                    active.cancel_event.wait(), timeout=min(self.poll_interval, max(0.001, remaining))
                )
            except asyncio.TimeoutError:
                pass

        artifacts, video_duration_ms = await asyncio.to_thread(self._collect_artifacts, job)
        self.store.record_compute_done(
            job_id, attempt, artifacts, video_duration_ms, now=self._now_iso()
        )
        self._log(
            "compute_done",
            f"Workflow produced {len(artifacts)} verified artifact references.",
            job=self.store.get_job(job_id),
            task_id=task_id,
            stage="staging",
            attempt=attempt,
        )

    def _collect_artifacts(self, job: dict[str, Any]) -> tuple[list[dict[str, Any]], int | None]:
        task_id = job.get("task_id")
        graph = job.get("graph") or {}
        required = [str(out["id"]) for out in graph.get("outputs") or [] if out.get("required", True)]
        internal = self.db.get_task(task_id)
        artifacts: list[dict[str, Any]] = []
        for output in internal.get("outputs") or []:
            artifact_id = output.get("artifactId")
            port = str(output.get("id") or "")
            if not artifact_id:
                continue
            try:
                path, entry = self.runner.resolve_artifact_path(task_id, artifact_id)
            except AppError as exc:
                raise _JobFailure(
                    "MISSING_OUTPUT", "compute", False, f"Required workflow output '{port}' is missing."
                ) from exc
            if not _path_within(path, self.roots.data_dir) or not path.is_file():
                raise _JobFailure(
                    "INVALID_ARTIFACTS",
                    "compute",
                    False,
                    f"Workflow output '{port}' is not a safe private artifact.",
                )
            artifacts.append(
                {
                    "port": port,
                    "artifact_id": str(artifact_id),
                    "schema_id": entry.get("schemaId"),
                    "name": entry.get("name") or path.name,
                    "mime_type": entry.get("mimeType"),
                    "path": str(path),
                    "size": int(path.stat().st_size),
                    "sha256": _sha256_file(path),
                }
            )
        ports = {artifact["port"] for artifact in artifacts}
        missing = [port for port in required if port not in ports]
        if missing:
            raise _JobFailure(
                "MISSING_OUTPUT",
                "compute",
                False,
                f"Required workflow output(s) missing: {', '.join(missing)}.",
            )
        video_duration_ms: int | None = None
        try:
            node_outputs = self.db.get_latest_node_outputs(task_id, ["prepare"])
            info = (node_outputs.get("prepare") or {}).get("mediaInfo")
            if isinstance(info, dict) and isinstance(info.get("duration_ms"), (int, float)) and info["duration_ms"] > 0:
                video_duration_ms = int(info["duration_ms"])
        except Exception:
            video_duration_ms = None
        return artifacts, video_duration_ms

    def _artifacts_valid(self, job: dict[str, Any]) -> tuple[bool, str | None]:
        artifacts = job.get("artifacts")
        if not isinstance(artifacts, list) or not artifacts:
            return False, "Verified artifacts are missing; create a new job."
        graph = job.get("graph") or {}
        required = [str(out["id"]) for out in graph.get("outputs") or [] if out.get("required", True)]
        ports: set[str] = set()
        for artifact in artifacts:
            if not isinstance(artifact, dict):
                return False, "Verified artifacts are malformed; create a new job."
            path_value = artifact.get("path")
            expected_hash = artifact.get("sha256")
            expected_size = artifact.get("size")
            if not path_value or not expected_hash or not isinstance(expected_size, int):
                return False, "Verified artifacts are missing; create a new job."
            path = Path(str(path_value))
            if not _path_within(path, self.roots.data_dir) or not path.is_file():
                return False, "Verified artifacts are missing; create a new job."
            try:
                if path.stat().st_size != expected_size or _sha256_file(path) != expected_hash:
                    return False, "Verified artifacts are corrupted; create a new job."
            except OSError:
                return False, "Verified artifacts are missing; create a new job."
            ports.add(str(artifact.get("port") or ""))
        if not all(port in ports for port in required):
            return False, "Verified artifacts are incomplete; create a new job."
        return True, None

    def resolve_provider(self, provider_id: str) -> LLMProviderConfig | None:
        if self._frozen_providers is not None:
            return self._frozen_providers.get(provider_id)
        return self.settings.get_provider(provider_id)

    def _check_frozen_config(self, job: dict[str, Any]) -> None:
        graph = job.get("graph") or {}
        snapshot = job.get("config_snapshot") or {}
        digest = _sha256_text(
            json.dumps(graph, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        )
        if snapshot.get("graph_sha256") != digest:
            raise _JobFailure("CONFIG_UNAVAILABLE", "config", True, "Frozen graph snapshot is invalid.")
        try:
            valid, _, _ = validate_workflow_document(graph, list(_static_node_types()))
        except Exception:
            valid = False
        if not valid:
            raise _JobFailure("CONFIG_UNAVAILABLE", "config", True, "Frozen workflow graph is no longer valid.")
        for provider_id, frozen in (snapshot.get("providers") or {}).items():
            if not isinstance(frozen, dict):
                raise _JobFailure("CONFIG_UNAVAILABLE", "config", True, f"Frozen provider '{provider_id}' is invalid.")
            current = self.settings.get_provider(provider_id)
            if current is None or not current.enabled:
                raise _JobFailure(
                    "CONFIG_UNAVAILABLE", "config", True, f"Frozen provider '{provider_id}' is no longer configured."
                )
            frozen_url = str(frozen.get("base_url") or "").strip().rstrip("/")
            current_url = str(current.base_url or "").strip().rstrip("/")
            if current.protocol != frozen.get("protocol") or current_url != frozen_url:
                raise _JobFailure(
                    "CONFIG_UNAVAILABLE", "config", True, f"Frozen provider '{provider_id}' endpoint or protocol changed."
                )
            frozen_default = str(frozen.get("default_model") or "")
            allowed = set(current.models) | {current.default_model}
            matching_nodes = [
                node
                for node in graph.get("nodes") or []
                if str((node.get("provider") or {}).get("id") or "") == provider_id
            ]
            for node in matching_nodes:
                selected = str((node.get("provider") or {}).get("model") or frozen_default)
                if not selected or selected not in allowed:
                    raise _JobFailure(
                        "CONFIG_UNAVAILABLE",
                        "config",
                        True,
                        f"Frozen model for provider '{provider_id}' is no longer available.",
                    )
            if provider_requires_api_key(current):
                try:
                    secret = self.settings.secrets.get(provider_id)
                except Exception:
                    secret = ""
                if not secret or not secret.strip():
                    raise _JobFailure(
                        "CONFIG_UNAVAILABLE",
                        "config",
                        True,
                        f"Credential for provider '{provider_id}' is unavailable.",
                    )

    def _is_retryable(self, code: str) -> bool:
        return code not in NON_RETRYABLE_CODES

    # ------------------------------------------------------------------
    # Delivery (delegated to injected publisher)
    # ------------------------------------------------------------------

    def _publisher_job(self, job: dict[str, Any]) -> dict[str, Any]:
        return {
            "job_id": job["job_id"],
            "attempt": job["attempt"],
            "video_id": job["video_id"],
            "profile": job["profile"],
            "request": copy.deepcopy(job.get("request") or {}),
            "graph": copy.deepcopy(job.get("graph") or {}),
            "config_snapshot": copy.deepcopy(job.get("config_snapshot") or {}),
            "output_dir": (job.get("request") or {}).get("output_dir"),
            "input_path": (job.get("request") or {}).get("input_path"),
            "snapshot": copy.deepcopy(job.get("snapshot")),
            "artifacts": copy.deepcopy(job.get("artifacts") or []),
            "work_dir": str(self.roots.data_dir / "jobs" / job["job_id"] / f"attempt-{attempt_number(job)}"),
            "data_dir": str(self.roots.data_dir),
            "output_root": str(self.roots.output_root),
        }

    async def _publisher_call(
        self, name: str, job: dict[str, Any], attempt: int, prepared: dict[str, Any] | None = None
    ) -> Any:
        method = getattr(self.publisher, name)
        args: list[Any] = [self._publisher_job(job), attempt]
        if name == "commit":
            args.append(prepared)
        if inspect.iscoroutinefunction(method):
            return await method(*args)
        result = await asyncio.to_thread(method, *args)
        if inspect.isawaitable(result):
            return await result
        return result

    def _publisher_failure(self, exc: BaseException, stage: str) -> _JobFailure:
        if isinstance(exc, PublisherUnavailableError):
            return _JobFailure(
                "PUBLISHER_NOT_CONFIGURED",
                stage,
                False,
                self._redact(str(exc) or "Publisher is not configured."),
            )
        if isinstance(exc, PublishConflictError):
            return _JobFailure(
                "TARGET_CONFLICT",
                stage,
                False,
                self._redact(str(exc) or "Final output conflicts with this job."),
            )
        code = getattr(exc, "code", None)
        if not isinstance(code, str) or not re.fullmatch(r"[A-Za-z0-9_]{1,80}", code):
            code = "DELIVERY_FAILED"
        retryable = getattr(exc, "retryable", True)
        if not isinstance(retryable, bool):
            retryable = True
        return _JobFailure(code, stage, retryable, self._redact(str(exc) or "Delivery failed."))

    @staticmethod
    def _normalize_verify_result(raw: Any) -> tuple[bool, Any]:
        if not isinstance(raw, dict):
            raise ValueError("invalid verify result")
        if "published" in raw:
            published = raw.get("published")
            if not isinstance(published, bool):
                raise ValueError("invalid verify result")
            return published, raw.get("result")
        state = raw.get("state")
        if state == "published":
            return True, raw.get("result")
        if state in {"not_published", "staging"}:
            return False, None
        raise ValueError("invalid verify result")

    async def _verify_published(self, job: dict[str, Any]) -> tuple[str, Any]:
        try:
            raw = await asyncio.wait_for(
                self._publisher_call("verify", job, job["attempt"]),
                timeout=max(5.0, min(self.execution_timeout, 300.0)),
            )
            published, result = self._normalize_verify_result(raw)
        except PublishConflictError as exc:
            return "conflict", self._redact(str(exc) or "Final output conflicts with this job.")
        except PublisherUnavailableError as exc:
            return "error", _JobFailure(
                "PUBLISHER_NOT_CONFIGURED",
                "publishing",
                False,
                self._redact(str(exc) or "Publisher is not configured."),
            )
        except asyncio.TimeoutError:
            return "error", _JobFailure(
                "DELIVERY_FAILED", "publishing", True, "Publisher verification timed out."
            )
        except Exception as exc:
            return "error", self._publisher_failure(exc, "publishing")
        if published:
            return "published", self._normalize_result(result, job)
        return "not_published", None

    @staticmethod
    def _normalize_result(result: Any, job: dict[str, Any]) -> dict[str, Any]:
        manifest = "result.json"
        if isinstance(result, dict) and isinstance(result.get("manifest"), str):
            candidate = result["manifest"].strip()
            if candidate and Path(candidate).name == candidate and candidate not in {".", ".."}:
                manifest = candidate
        return {
            "output_dir": str(Path((job.get("request") or {}).get("output_dir") or "")),
            "manifest": manifest,
        }

    async def _deliver(self, job: dict[str, Any], active: _ActiveJob) -> None:
        job_id = job["job_id"]
        attempt = job["attempt"]
        self._check_abort(job_id)
        valid, reason = self._artifacts_valid(job)
        if not valid:
            raise _JobFailure(
                "ARTIFACT_MISSING",
                "delivery",
                False,
                reason or "Verified artifacts are missing; create a new job.",
            )
        try:
            resolve_output_dir(self.roots, job["request"]["output_dir"])
        except PathNotAllowedError as exc:
            raise _JobFailure("PATH_NOT_ALLOWED", "delivery", False, str(exc)) from exc
        except TargetExistsError as exc:
            raise _JobFailure(
                "TARGET_CONFLICT", "delivery", False, "output_dir already exists; refusing to overwrite."
            ) from exc
        except InvalidTargetError as exc:
            raise _JobFailure("INVALID_TARGET", "delivery", False, str(exc)) from exc
        self.store.update_running(job_id, attempt, stage="staging", now=self._now_iso())
        try:
            prepared = await asyncio.wait_for(
                self._publisher_call("prepare", job, attempt), timeout=self._remaining(active)
            )
        except asyncio.TimeoutError as exc:
            raise _JobFailure("TIMEOUT", "delivery", True, "Job exceeded the execution time limit.") from exc
        except (_JobFailure, _JobCancelled, _JobStopped):
            raise
        except Exception as exc:
            raise self._publisher_failure(exc, "delivery") from exc
        if not isinstance(prepared, dict):
            raise _JobFailure(
                "DELIVERY_FAILED", "delivery", True, "Publisher prepare returned an invalid staging description."
            )
        try:
            json.dumps(prepared, ensure_ascii=False)
        except (TypeError, ValueError) as exc:
            raise _JobFailure(
                "DELIVERY_FAILED",
                "delivery",
                True,
                "Publisher prepare returned a non-serializable staging description.",
            ) from exc
        self.store.record_delivery(job_id, attempt, prepared, now=self._now_iso())
        self._log("staged", "Publisher staged and verified the delivery bundle.", job=job, stage="staging", attempt=attempt)
        # Cancellation/stop may have won while staging was running in a worker thread.
        self._check_abort(job_id)
        try:
            resolve_output_dir(self.roots, job["request"]["output_dir"])
        except PathNotAllowedError as exc:
            raise _JobFailure("PATH_NOT_ALLOWED", "publishing", False, str(exc)) from exc
        except TargetExistsError as exc:
            raise _JobFailure(
                "TARGET_CONFLICT", "publishing", False, "output_dir already exists; refusing to overwrite."
            ) from exc
        except InvalidTargetError as exc:
            raise _JobFailure("INVALID_TARGET", "publishing", False, str(exc)) from exc

        # Do not enter the publishing critical section once the execution deadline
        # has passed; otherwise a timed-out job could still rename its output.
        if time.monotonic() >= active.deadline:
            raise _JobFailure("TIMEOUT", "delivery", True, "Job exceeded the execution time limit.")
        if not self.store.begin_publishing(job_id, attempt, now=self._now_iso()):
            current = self.store.get_job(job_id)
            if current["status"] == "cancelling":
                raise _JobCancelled()
            raise _JobStopped()
        self._log("publishing", "Publishing delivery bundle.", job=job, stage="publishing", attempt=attempt)

        # Once publishing has won the conditional transition, the short atomic commit
        # must run to completion in the foreground: never detach it behind a timeout or
        # cancellation, and always reconcile/verify before recording the terminal state.
        publish_task = asyncio.create_task(self._publish_after_commit(job, attempt, prepared))
        cancelled_during_publish = False
        while True:
            try:
                await asyncio.shield(publish_task)
                break
            except asyncio.CancelledError:
                cancelled_during_publish = True
                if publish_task.done():
                    break
                continue
        if publish_task.done() and not publish_task.cancelled():
            failure = publish_task.exception()
            if failure is not None:
                if cancelled_during_publish and isinstance(failure, _JobFailure):
                    self._finalize_failure(job_id, attempt, failure)
                    raise asyncio.CancelledError() from failure
                raise failure
        if cancelled_during_publish:
            raise asyncio.CancelledError()

    async def _publish_after_commit(
        self, job: dict[str, Any], attempt: int, prepared: dict[str, Any]
    ) -> dict[str, Any]:
        job_id = job["job_id"]
        try:
            await self._publisher_call("commit", job, attempt, prepared)
            verification = await self._verify_published(job)
            if verification[0] == "published":
                result = verification[1]
            elif verification[0] == "not_published":
                raise _JobFailure(
                    "DELIVERY_FAILED", "publishing", True, "Publisher did not confirm the delivery."
                )
            elif verification[0] == "conflict":
                raise _JobFailure(
                    "TARGET_CONFLICT",
                    "publishing",
                    False,
                    verification[1] or "Final output conflicts with this job.",
                )
            else:
                raise verification[1]
        except _JobFailure:
            raise
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # Reconcile: the rename may have completed before the error/connection loss.
            verification = await self._verify_published(job)
            if verification[0] == "published":
                result = verification[1]
            elif verification[0] == "conflict":
                raise _JobFailure(
                    "TARGET_CONFLICT",
                    "publishing",
                    False,
                    verification[1] or "Final output conflicts with this job.",
                ) from exc
            else:
                raise self._publisher_failure(exc, "publishing") from exc
        result = self._normalize_result(result, job)
        if not self.store.mark_succeeded(job_id, attempt, result, now=self._now_iso()):
            current = self.store.get_job(job_id)
            if current["status"] == "succeeded":
                return result
            raise _JobFailure(
                "DELIVERY_FAILED", "publishing", True, "Could not record the published result."
            )
        return result

    # ------------------------------------------------------------------
    # Restart recovery
    # ------------------------------------------------------------------

    async def _recover(self) -> None:
        now_dt = self._now()
        now = _fmt_time(now_dt)
        for job in self.store.list_jobs_by_status(("running", "cancelling", "publishing")):
            job_id = job["job_id"]
            attempt = job["attempt"]
            status = job["status"]
            try:
                if status == "cancelling":
                    self.store.finalize_cancelled(job_id, attempt, now=now)
                    self._cleanup_partial_safe(job, attempt)
                    self._log("recovered_cancelled", "Restart completed a pending cancellation.", job=job, stage="cancelled", attempt=attempt)
                    continue
                if status == "running":
                    if job.get("compute_done") and job.get("artifacts"):
                        valid, _ = self._artifacts_valid(job)
                        if valid:
                            self.store.requeue_resume_delivery(job_id, attempt, now=now)
                            self._log("recovered_delivery", "Restart resumed delivery-only recovery.", job=job, stage="queued", attempt=attempt)
                            continue
                        self.store.fail_job(
                            job_id,
                            attempt,
                            {
                                "code": "ARTIFACT_MISSING",
                                "stage": "delivery",
                                "retryable": False,
                                "message": "Verified artifacts are missing or corrupted; create a new job.",
                            },
                            None,
                            now=now,
                        )
                        self._log("recovered_failed", "Restart found missing verified artifacts.", job=job, stage="delivery", attempt=attempt)
                        continue
                    self.store.fail_job(
                        job_id,
                        attempt,
                        {
                            "code": "INTERRUPTED",
                            "stage": "interrupted",
                            "retryable": True,
                            "message": "Job interrupted by service restart; retry with a new internal task.",
                        },
                        _fmt_time(now_dt + timedelta(days=MAX_RETRY_DAYS)),
                        now=now,
                    )
                    self._log("recovered_interrupted", "Restart marked interrupted compute as INTERRUPTED.", job=job, stage="interrupted", attempt=attempt)
                    continue
                if status == "publishing":
                    state, payload = await self._verify_published(job)
                    if state == "published":
                        self.store.mark_succeeded(job_id, attempt, payload, now=self._now_iso())
                        self._log("recovered_published", "Restart reconciled a published delivery.", job=job, stage="published", attempt=attempt)
                        continue
                    if state == "not_published":
                        if job.get("compute_done") and job.get("artifacts"):
                            valid, _ = self._artifacts_valid(job)
                            if valid:
                                self.store.requeue_resume_delivery(job_id, attempt, now=now)
                                self._log("recovered_delivery", "Restart resumed an unpublished delivery.", job=job, stage="queued", attempt=attempt)
                                continue
                        self.store.fail_job(
                            job_id,
                            attempt,
                            {
                                "code": "ARTIFACT_MISSING",
                                "stage": "delivery",
                                "retryable": False,
                                "message": "Verified artifacts are missing; create a new job.",
                            },
                            None,
                            now=now,
                        )
                        continue
                    if state == "conflict":
                        error = {
                            "code": "TARGET_CONFLICT",
                            "stage": "publishing",
                            "retryable": False,
                            "message": self._redact(str(payload or "Final output conflicts with this job.")),
                        }
                        self.store.fail_job(job_id, attempt, error, None, now=now)
                        self._log("recovered_failed", "Restart detected a conflicting final output.", job=job, stage="publishing", attempt=attempt)
                        continue
                    failure = payload if isinstance(payload, _JobFailure) else _JobFailure(
                        "DELIVERY_FAILED", "publishing", True, "Delivery recovery failed."
                    )
                    error = {
                        "code": failure.code,
                        "stage": failure.stage,
                        "retryable": failure.retryable,
                        "message": self._redact(failure.message),
                    }
                    retry_until = _fmt_time(now_dt + timedelta(days=MAX_RETRY_DAYS)) if failure.retryable else None
                    self.store.fail_job(job_id, attempt, error, retry_until, now=now)
                    self._log("recovered_failed", f"Restart delivery recovery failed: {failure.code}.", job=job, stage=failure.stage, attempt=attempt)
            except Exception as exc:
                self._log("recovery_error", f"Recovery failed for job: {type(exc).__name__}", job=job, stage=status, attempt=attempt)

    # ------------------------------------------------------------------
    # Retention cleanup
    # ------------------------------------------------------------------

    @staticmethod
    def _remove_tree_under(root: Path, target: Path) -> bool:
        try:
            if not _path_within(target.parent, root):
                return False
            if _is_link(target):
                return False
            if not target.exists():
                return False
            if target.is_dir():
                shutil.rmtree(target)
                return True
            target.unlink()
            return True
        except OSError:
            return False

    def cleanup_expired(self) -> int:
        now = self._now()
        removed = 0
        for job in self.store.list_terminal_jobs():
            finished = job.get("finished_at")
            if not finished:
                continue
            try:
                age = now - parse_utc(finished)
            except (TypeError, ValueError):
                continue
            retention = SUCCESS_WORK_RETENTION if job["status"] == "succeeded" else FAILED_WORK_RETENTION
            if age < retention:
                continue
            job_id = job["job_id"]
            did_remove = False
            if re.fullmatch(r"[A-Za-z0-9_-]{1,96}", job_id):
                work_root = self.roots.data_dir / "jobs"
                job_work = work_root / job_id
                did_remove = self._remove_tree_under(work_root, job_work) or did_remove
            try:
                attempts = self.store.list_attempts(job_id)
            except Exception:
                attempts = []
            task_ids = {str(a["task_id"]) for a in attempts if a.get("task_id")}
            if job.get("task_id"):
                task_ids.add(str(job["task_id"]))
            tasks_root = self.roots.data_dir / "tasks"
            for task_id in task_ids:
                if re.fullmatch(r"[A-Za-z0-9_-]{1,96}", task_id):
                    did_remove = self._remove_tree_under(tasks_root, tasks_root / task_id) or did_remove
            for attempt_row in attempts or [{"attempt": job.get("attempt", 0)}]:
                try:
                    attempt_number = int(attempt_row.get("attempt") or 0)
                    if attempt_number >= 1 and remove_owned_partial(
                        self.roots, Path(job["request"]["output_dir"]), job_id, attempt_number
                    ):
                        did_remove = True
                except Exception:
                    pass
            if did_remove:
                removed += 1
                self._log("cleanup", "Removed expired job working files.", job=job, stage="cleanup", attempt=job.get("attempt"))
        return removed


def attempt_number(job: dict[str, Any]) -> int:
    return int(job.get("attempt") or 0)


def _lexical_path(raw: object) -> Path:
    """Normalize a request path lexically (local absolute, no link checks yet)."""
    from .job_paths import _normalize_local_path

    return _normalize_local_path(raw, error_cls=PathNotAllowedError)
