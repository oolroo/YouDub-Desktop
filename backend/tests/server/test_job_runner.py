"""P2 job service tests: real DAG integration, persistence, races, recovery, timeout and redaction."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import shutil
import subprocess
import sys
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from backend.app.server.dag import TaskRunner
from backend.app.server.db import Database
from backend.app.server.errors import AppError
from backend.app.server.events import EventHub
from backend.app.server.job_paths import validate_roots
from backend.app.server.job_profiles import JobRequest, build_graph
from backend.app.server.job_runner import (
    HeadlessJobService,
    PublishConflictError,
    UnconfiguredPublisher,
    WorkerRegistry,
)
from backend.app.server.job_store import InstanceLock, InstanceLockError, JobStore
from backend.app.server.resources import ResourceManager
from backend.app.server.settings import LLMProviderConfig, SettingsStore

WORKTREE = Path(__file__).resolve().parents[3]
AUTH_TOKEN = "secret-token-xyz"


@pytest.fixture(autouse=True)
def default_test_device(monkeypatch):
    """Override the parent tmp_path-based fixture; worker tests use worktree-local temp dirs."""
    monkeypatch.setenv("YOUDUB_DESKTOP_DATA_DIR", str(WORKTREE / ".pytest-jobs-runtime"))
    monkeypatch.setenv("DEVICE", "cpu")


@contextmanager
def worktree_tmp():
    parent = WORKTREE / ".pytest-jobs"
    parent.mkdir(exist_ok=True)
    path = parent / f"case-{uuid.uuid4().hex}"
    path.mkdir()
    try:
        yield path
    finally:
        shutil.rmtree(path, ignore_errors=True)
        try:
            parent.rmdir()
        except OSError:
            pass


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


PORT_FILES = {
    "video": "final.mp4",
    "audio": "mixed.wav",
    "source-subtitles": "original.srt",
    "translated-subtitles": "translated.srt",
}


class FakePublisher:
    """Test double for the P3 JobPublisher protocol (prepare/commit/verify)."""

    def __init__(self) -> None:
        self.prepare_calls: list[tuple[str, int]] = []
        self.commit_calls: list[tuple[str, int]] = []
        self.verify_calls: list[tuple[str, int]] = []
        self.fail_prepare = None
        self.fail_commit = None
        self.fail_verify = None
        self.verify_override = None
        self.prepare_block: threading.Event | None = None
        self.prepare_entered: threading.Event | None = None
        self.commit_block: threading.Event | None = None
        self.commit_entered: threading.Event | None = None

    @staticmethod
    def _maybe_raise(failure, *args):
        if failure is None:
            return
        result = failure(*args) if callable(failure) else failure
        if result is not None:
            raise result

    def prepare(self, job: dict, attempt: int) -> dict:
        self.prepare_calls.append((job["job_id"], attempt))
        if self.prepare_entered is not None:
            self.prepare_entered.set()
        if self.prepare_block is not None:
            self.prepare_block.wait(10)
        self._maybe_raise(self.fail_prepare, job, attempt)
        output_dir = Path(job["request"]["output_dir"])
        partial = output_dir.parent / f".partial-{job['job_id']}-{attempt}"
        partial.mkdir(parents=True, exist_ok=True)
        files = {}
        for artifact in job["artifacts"]:
            name = PORT_FILES.get(artifact["port"], f"{artifact['port']}.bin")
            destination = partial / name
            shutil.copy2(artifact["path"], destination)
            files[name] = {"bytes": destination.stat().st_size, "sha256": sha256_file(destination)}
        manifest = {
            "job_id": job["job_id"],
            "attempt": attempt,
            "video_id": job["video_id"],
            "profile": job["profile"],
            "files": files,
        }
        (partial / "result.json").write_text(json.dumps(manifest, ensure_ascii=False), encoding="utf-8")
        return {"partial_dir": str(partial), "manifest": manifest}

    def commit(self, job: dict, attempt: int, prepared: dict) -> dict:
        self.commit_calls.append((job["job_id"], attempt))
        if self.commit_entered is not None:
            self.commit_entered.set()
        if self.commit_block is not None:
            self.commit_block.wait(10)
        self._maybe_raise(self.fail_commit, job, attempt, prepared)
        output_dir = Path(job["request"]["output_dir"])
        partial = Path(prepared["partial_dir"])
        if output_dir.exists() or output_dir.is_symlink():
            raise PublishConflictError("output_dir already exists; refusing to overwrite")
        output_dir.parent.mkdir(parents=True, exist_ok=True)
        os.replace(partial, output_dir)
        return {"output_dir": str(output_dir), "manifest": "result.json"}

    def verify(self, job: dict, attempt: int) -> dict:
        self.verify_calls.append((job["job_id"], attempt))
        self._maybe_raise(self.fail_verify, job, attempt)
        if self.verify_override is not None:
            return self.verify_override(job, attempt) if callable(self.verify_override) else self.verify_override
        output_dir = Path(job["request"]["output_dir"])
        if not output_dir.exists():
            return {"published": False}
        try:
            manifest = json.loads((output_dir / "result.json").read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise PublishConflictError("final output exists without a readable manifest") from exc
        if manifest.get("job_id") != job["job_id"] or manifest.get("attempt") != attempt:
            raise PublishConflictError("final output belongs to another job or attempt")
        return {"published": True, "result": {"output_dir": str(output_dir), "manifest": "result.json"}}


class FakeDag:
    """Real TaskRunner with stage subprocesses stubbed to deterministic small artifacts."""

    def __init__(self) -> None:
        self.stage_calls: list[tuple[str, str, str]] = []
        self.translate_calls: list[dict] = []
        self.prepare_received: list[tuple[str, str, str, bytes]] = []
        self.translate_failures: list[BaseException | None] = []
        self.paused_transcript = False
        self.gate_predicate = None

    def install(self, runner, monkeypatch) -> None:
        monkeypatch.setattr(runner, "_maybe_extract_cover", lambda *a, **k: (None, None))
        fake = self

        async def run_stage(task_id: str, node_id: str, spec: dict) -> dict:
            operation = spec["operation"]
            fake.stage_calls.append((task_id, node_id, operation))
            if fake.gate_predicate is not None:
                gate = fake.gate_predicate(operation, spec)
                if gate is not None:
                    entered, release = gate
                    entered.set()
                    await release.wait()
            inputs = spec["inputFiles"]
            work = Path(spec["workDir"])
            if operation == "media.prepare/v1":
                source = Path(inputs["video"])
                data = source.read_bytes()
                fake.prepare_received.append((task_id, node_id, str(source), data))
                wav = work / "source.wav"
                wav.write_bytes(b"RIFF-fake-source-audio")
                return {"artifacts": {"sourceAudio": str(wav)}, "outputs": {"mediaInfo": {"duration_ms": 1000}}}
            if operation == "audio.separate/v1":
                source = inputs["sourceAudio"]
                return {"artifacts": {"vocals": source, "background": source}, "outputs": {}}
            if operation == "speech.transcribe/v1":
                segment = {"id": "s1", "start_ms": 0, "end_ms": 1000, "text": "Hello"}
                if fake.paused_transcript:
                    segment["source_unmatched"] = True
                return {"artifacts": {}, "outputs": {"transcript": {"detected_language": "en", "segments": [segment]}}}
            if operation == "speech.reference/v1":
                return {"artifacts": {}, "outputs": {"references": {}}}
            if operation == "speech.synthesize/v1":
                return {"artifacts": {}, "outputs": {"speechAudio": {"segments": []}}}
            if operation == "audio.mix/v1":
                timeline = {
                    "segments": [
                        {
                            "segment_id": "s1",
                            "source_start_ms": 0,
                            "source_end_ms": 1000,
                            "dubbed_start_ms": 0,
                            "dubbed_end_ms": 1000,
                        }
                    ]
                }
                return {"artifacts": {"finalAudio": inputs["background"]}, "outputs": {"dubbedTimeline": timeline}}
            if operation == "subtitles.align/v1":
                return {
                    "artifacts": {},
                    "outputs": {
                        "alignedSubtitles": {
                            "segments": [
                                {
                                    "segment_id": "s1",
                                    "source_start_ms": 0,
                                    "source_end_ms": 1000,
                                    "dubbed_start_ms": 0,
                                    "dubbed_end_ms": 1000,
                                }
                            ]
                        }
                    },
                }
            if operation == "media.export/v1":
                out_dir = work / "export_out"
                out_dir.mkdir(parents=True, exist_ok=True)
                video = out_dir / "video.mp4"
                video.write_bytes(b"exported-mp4")
                audio = out_dir / "audio.wav"
                audio.write_bytes(b"RIFF-mixed")
                source_srt = out_dir / "source.srt"
                source_srt.write_text("1\n00:00:00,000 --> 00:00:01,000\nHello\n", encoding="utf-8")
                translated_srt = out_dir / "translated.srt"
                translated_srt.write_text("1\n00:00:00,000 --> 00:00:01,000\n你好\n", encoding="utf-8")
                return {
                    "artifacts": {
                        "video": str(video),
                        "audio": str(audio),
                        "sourceSubtitles": str(source_srt),
                        "translatedSubtitles": str(translated_srt),
                    },
                    "outputs": {},
                }
            raise AssertionError(f"Unexpected stage operation: {operation}")

        monkeypatch.setattr(runner, "_run_stage_subprocess", run_stage)

        async def fake_translate(transcript, **kwargs):
            fake.translate_calls.append(
                {
                    "provider": kwargs.get("provider"),
                    "api_key": kwargs.get("api_key"),
                    "model": kwargs.get("model"),
                    "segment_count": len(transcript.get("segments", [])),
                }
            )
            if fake.translate_failures:
                failure = fake.translate_failures.pop(0)
                if failure is not None:
                    raise failure
            return {
                "source_language": "en",
                "target_language": "zh",
                "segments": [{"segment_id": "s1", "text": "你好"}],
            }

        monkeypatch.setattr("backend.app.server.dag.translate_transcript", fake_translate)


def build_env(
    base: Path,
    monkeypatch,
    *,
    fake_dag: FakeDag | None = None,
    publisher=None,
    use_default_publisher: bool = False,
    readiness_probe=None,
    authorization=None,
    clock=None,
    execution_timeout: float = 10.0,
    poll_interval: float = 0.005,
    max_queued: int = 20,
    provider_secret: str = "live-secret-key-1",
    configure_dir: bool = True,
):
    for name in ("input", "output", "data", "config"):
        (base / name).mkdir(parents=True, exist_ok=True)
    roots = validate_roots(
        input_root=base / "input",
        output_root=base / "output",
        data_dir=base / "data",
        config_dir=base / "config",
    )
    settings = SettingsStore(config_dir=base / "config")
    if configure_dir:
        settings.configure_data_dir(str(base / "data"))
    if provider_secret is not None:
        settings.secrets.set("openai", provider_secret)
    events = EventHub()
    db = Database()
    db.open(base / "data" / "youdub.sqlite")
    resources = ResourceManager(settings, events)
    runner = TaskRunner(db, settings, resources, events)
    fake = fake_dag or FakeDag()
    fake.install(runner, monkeypatch)
    if use_default_publisher:
        publisher_obj = None
    else:
        publisher_obj = publisher if publisher is not None else FakePublisher()
    auth = authorization if authorization is not None else {"allow": True}
    probe = readiness_probe or (lambda profile: {"ready": True, "missing": []})
    service = HeadlessJobService(
        store=JobStore(base / "data" / "jobs.sqlite"),
        settings=settings,
        resources=resources,
        runner=runner,
        db=db,
        roots=roots,
        publisher=publisher_obj,
        authorization_check=(lambda: auth["allow"]) if isinstance(auth, dict) else authorization,
        readiness_probe=probe,
        auth_token=AUTH_TOKEN,
        clock=clock,
        max_queued=max_queued,
        execution_timeout=execution_timeout,
        poll_interval=poll_interval,
    )
    return SimpleNamespace(
        base=base,
        roots=roots,
        settings=settings,
        events=events,
        db=db,
        resources=resources,
        runner=runner,
        fake=fake,
        publisher=publisher_obj if publisher_obj is not None else service.publisher,
        service=service,
        store=service.store,
        auth=auth,
    )


async def start_env(env) -> None:
    env.service.open()
    await env.service.start()


async def stop_env(env) -> None:
    try:
        await env.service.stop()
    finally:
        env.db.close()


def make_request(env, name: str, *, profile: str = "subtitles_only", video_id: str | None = None, **extra) -> JobRequest:
    input_path = env.base / "input" / f"{name}.mp4"
    if not input_path.exists():
        input_path.write_bytes(f"video-bytes-{name}".encode("utf-8"))
    payload = {
        "video_id": video_id or name,
        "input_path": str(input_path),
        "output_dir": str(env.base / "output" / name / "v1"),
        "profile": profile,
    }
    payload.update(extra)
    return JobRequest.model_validate(payload)


async def wait_status(env, job_id: str, statuses: set[str], timeout: float = 8.0) -> dict:
    deadline = time.monotonic() + timeout
    while True:
        job = env.store.get_job(job_id)
        if job["status"] in statuses:
            return job
        if time.monotonic() > deadline:
            raise AssertionError(
                f"Timed out waiting for {statuses}; status={job['status']} stage={job['stage']} error={job.get('error')}"
            )
        await asyncio.sleep(0.01)


def test_store_submit_idempotency_target_and_fifo_uniqueness():
    with worktree_tmp() as base:
        store = JobStore(base / "jobs.sqlite")
        store.open()
        try:
            request = {
                "video_id": "abc",
                "input_path": str(base / "a.mp4"),
                "output_dir": str(base / "out" / "abc"),
                "profile": "subtitles_only",
            }
            common = {
                "request": request,
                "graph": {"id": "g", "nodes": [], "edges": [], "inputs": [], "outputs": []},
                "config_snapshot": {"credential_refs": []},
                "input_fingerprint": {"size": 1, "mtime_ns": 1},
                "now": "2026-01-01T00:00:00.000Z",
            }
            job, created = store.submit_job(
                job_id="j_one",
                idempotency_key="key-1",
                request_digest="digest-1",
                target_key="out/abc",
                video_id="abc",
                profile="subtitles_only",
                max_queued=2,
                **common,
            )
            assert created is True and job["status"] == "queued" and job["attempt"] == 0
            replay, created = store.submit_job(
                job_id="j_other",
                idempotency_key="key-1",
                request_digest="digest-1",
                target_key="out/abc",
                video_id="abc",
                profile="subtitles_only",
                max_queued=2,
                **common,
            )
            assert created is False and replay["job_id"] == "j_one"
            from backend.app.server.job_store import JobConflictError

            with pytest.raises(JobConflictError):
                store.submit_job(
                    job_id="j_other",
                    idempotency_key="key-1",
                    request_digest="digest-different",
                    target_key="out/other",
                    video_id="abc",
                    profile="subtitles_only",
                    max_queued=2,
                    **common,
                )
            with pytest.raises(JobConflictError):
                store.submit_job(
                    job_id="j_two",
                    idempotency_key="key-2",
                    request_digest="digest-2",
                    target_key="out/abc",
                    video_id="other",
                    profile="subtitles_only",
                    max_queued=2,
                    **common,
                )
            job2, created = store.submit_job(
                job_id="j_two",
                idempotency_key="key-2",
                request_digest="digest-2",
                target_key="out/two",
                video_id="two",
                profile="subtitles_only",
                max_queued=2,
                **{**common, "request": {**request, "video_id": "two"}},
            )
            assert created and job2["status"] == "queued"
            from backend.app.server.job_store import QueueFullError

            with pytest.raises(QueueFullError):
                store.submit_job(
                    job_id="j_three",
                    idempotency_key="key-3",
                    request_digest="digest-3",
                    target_key="out/three",
                    video_id="three",
                    profile="subtitles_only",
                    max_queued=2,
                    **common,
                )
            # FIFO by insertion order; claim moves queued→running once.
            first = store.claim_next(now="2026-01-01T00:00:01.000Z")
            assert first["job_id"] == "j_one" and first["status"] == "running" and first["attempt"] == 1
            assert first["task_id"]
            second = store.claim_next(now="2026-01-01T00:00:01.000Z")
            assert second["job_id"] == "j_two"
            assert store.claim_next(now="2026-01-01T00:00:02.000Z") is None
            attempts = store.list_attempts("j_one")
            assert len(attempts) == 1 and attempts[0]["task_id"] == first["task_id"]
        finally:
            store.close()


def test_instance_lock_is_exclusive_and_released():
    with worktree_tmp() as base:
        data = base / "data"
        data.mkdir()
        lock1 = InstanceLock(data)
        lock1.acquire()
        lock2 = InstanceLock(data)
        with pytest.raises(InstanceLockError):
            lock2.acquire()
        lock1.release()
        lock2.acquire()
        lock2.release()


def test_headless_translation_retry_policy_helpers(monkeypatch):
    from backend.app.server import llm

    assert llm._parse_retry_after("7") == 7.0
    assert llm._parse_retry_after(" 0 ") == 0.0
    assert llm._parse_retry_after(None) is None
    assert llm._parse_retry_after("not-a-date") is None
    # Existing desktop callers keep their original 1s/2s exponential delays.
    assert llm._translation_retry_delay(1, None, None, False) == 1.0
    assert llm._translation_retry_delay(2, None, None, False) == 2.0
    assert llm._translation_retry_delay(1, None, 30.0, False) == 1.0
    # Headless policy: 5s then 20s, extended when a server sends a larger Retry-After.
    assert llm._translation_retry_delay(1, (5.0, 20.0), None, True) == 5.0
    assert llm._translation_retry_delay(2, (5.0, 20.0), None, True) == 20.0
    assert llm._translation_retry_delay(1, (5.0, 20.0), 30.0, True) == 30.0
    assert llm._translation_retry_delay(2, (5.0, 20.0), 2.0, True) == 20.0


def test_service_configures_headless_translation_retry_policy(monkeypatch):
    with worktree_tmp() as base:
        env = build_env(base, monkeypatch)
        assert env.runner._translation_retry_delays == (5.0, 20.0)
        assert env.runner._respect_retry_after is True


def test_worker_registry_terminates_leftover_worker_process():
    with worktree_tmp() as base:
        proc = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(60)"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        registry = WorkerRegistry(base)
        try:
            registry.register(proc.pid)
            assert registry.path.is_file()
            assert any(entry["pid"] == proc.pid for entry in json.loads(registry.path.read_text(encoding="utf-8")))
            registry.recover_stale()
            proc.wait(timeout=8)
            assert proc.poll() is not None
            entries = json.loads(registry.path.read_text(encoding="utf-8")) if registry.path.exists() else []
            assert entries == []
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)
            try:
                registry.unregister(proc.pid)
            except OSError:
                pass


def test_worker_registry_skips_missing_token_low_pid_and_self(monkeypatch):
    with worktree_tmp() as base:
        from backend.app.server import job_runner as jr

        proc = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(60)"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            registry = WorkerRegistry(base, terminate_timeout=0.1)
            calls: list[tuple] = []
            monkeypatch.setattr(jr, "terminate_tree", lambda *a, **k: calls.append(("tree", a[0])))
            monkeypatch.setattr(jr, "_force_terminate_pid", lambda pid: calls.append(("force", pid)))
            self_token = jr._process_create_token(os.getpid())
            entries = [
                {"pid": proc.pid, "created": None},
                {"pid": proc.pid, "created": ""},
                {"pid": proc.pid, "created": "wrong-token"},
                {"pid": 0, "created": "token"},
                {"pid": 1, "created": "token"},
                {"pid": -3, "created": "token"},
                {"pid": os.getpid(), "created": self_token},
            ]
            registry.path.parent.mkdir(parents=True, exist_ok=True)
            registry.path.write_text(json.dumps(entries), encoding="utf-8")
            assert registry._same_live_process({"pid": proc.pid, "created": None}) is False
            assert registry._same_live_process({"pid": os.getpid(), "created": self_token}) is False
            registry.recover_stale()
            assert calls == []
            assert proc.poll() is None
            assert json.loads(registry.path.read_text(encoding="utf-8")) == []
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)


def test_worker_registry_failed_termination_is_not_silently_cleared(monkeypatch):
    with worktree_tmp() as base:
        from backend.app.server import job_runner as jr
        from backend.app.server.job_runner import WorkerCleanupError

        proc = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(60)"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            registry = WorkerRegistry(base, terminate_timeout=0.15)
            registry.register(proc.pid)
            real_tree = jr.terminate_tree
            real_force = jr._force_terminate_pid
            monkeypatch.setattr(jr, "terminate_tree", lambda *a, **k: None)
            monkeypatch.setattr(jr, "_force_terminate_pid", lambda pid: None)
            with pytest.raises(WorkerCleanupError):
                registry.recover_stale()
            entries = json.loads(registry.path.read_text(encoding="utf-8"))
            assert any(entry["pid"] == proc.pid and entry.get("created") for entry in entries)
            assert proc.poll() is None

            monkeypatch.setattr(jr, "terminate_tree", real_tree)
            monkeypatch.setattr(jr, "_force_terminate_pid", real_force)
            registry.recover_stale()
            proc.wait(timeout=8)
            assert proc.poll() is not None
            assert json.loads(registry.path.read_text(encoding="utf-8")) == []
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)


def test_service_start_fails_closed_when_owned_worker_cleanup_fails(monkeypatch):
    with worktree_tmp() as base:
        from backend.app.server import job_runner as jr
        from backend.app.server.job_runner import WorkerCleanupError

        proc = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(60)"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        env = build_env(base, monkeypatch)
        try:
            registry = WorkerRegistry(base / "data", terminate_timeout=0.1)
            registry.register(proc.pid)
            env.service.worker_registry = registry
            monkeypatch.setattr(jr, "terminate_tree", lambda *a, **k: None)
            monkeypatch.setattr(jr, "_force_terminate_pid", lambda pid: None)

            async def scenario():
                env.service.open()
                try:
                    request = make_request(env, "blocked-start")
                    job, _ = await env.service.submit(request, "key-blocked-start")
                    with pytest.raises(WorkerCleanupError):
                        await env.service.start()
                    assert env.service._consumer_task is None
                    assert env.store.get_job(job["job_id"])["status"] == "queued"
                finally:
                    await env.service.stop()
                    env.db.close()
                assert env.service._opened is False
                probe = InstanceLock(base / "data")
                probe.acquire()
                probe.release()

            asyncio.run(scenario())
            assert proc.poll() is None
            entries = json.loads(registry.path.read_text(encoding="utf-8"))
            assert any(entry["pid"] == proc.pid and entry.get("created") for entry in entries)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)


@pytest.mark.parametrize("profile", ["subtitles_only", "full_dubbing"])
def test_real_dag_job_end_to_end_binds_private_snapshot_and_collects_artifacts(monkeypatch, profile):
    with worktree_tmp() as base:
        env = build_env(base, monkeypatch)

        async def scenario():
            await start_env(env)
            try:
                request = make_request(env, f"job-{profile}", profile=profile)
                original_bytes = Path(request.input_path).read_bytes()
                job, created = await env.service.submit(request, f"key-{profile}")
                assert created is True and job["status"] == "queued"
                final = await wait_status(env, job["job_id"], {"succeeded", "failed"})
                assert final["status"] == "succeeded", final
                assert final["stage"] == "published" and final["progress"] == 1
                assert final["attempt"] == 1 and final["error"] is None
                assert final["result"] == {
                    "output_dir": str(Path(request.output_dir).resolve()),
                    "manifest": "result.json",
                }
                output_dir = Path(request.output_dir)
                final_files = {p.name for p in output_dir.iterdir()}
                expected = {"final.mp4", "original.srt", "translated.srt", "result.json"}
                if profile == "full_dubbing":
                    expected.add("mixed.wav")
                assert final_files == expected
                manifest = json.loads((output_dir / "result.json").read_text(encoding="utf-8"))
                assert manifest["job_id"] == job["job_id"] and manifest["attempt"] == 1

                # Real TaskRunner ran every node; the snapshot is private and byte-identical.
                assert env.fake.stage_calls, "DAG stages were not executed"
                assert len(env.fake.prepare_received) == 1
                _, _, snapshot_path, received = env.fake.prepare_received[0]
                assert received == original_bytes
                snapshot = final["snapshot"]
                assert snapshot["sha256"] == hashlib.sha256(original_bytes).hexdigest()
                assert Path(snapshot_path).resolve().is_relative_to((base / "data").resolve())
                assert Path(snapshot_path).resolve() != Path(request.input_path).resolve()
                assert Path(request.input_path).read_bytes() == original_bytes

                expected_ports = {"video", "source-subtitles", "translated-subtitles"}
                if profile == "full_dubbing":
                    expected_ports.add("audio")
                assert {artifact["port"] for artifact in final["artifacts"]} == expected_ports
                attempts = env.store.list_attempts(job["job_id"])
                assert len(attempts) == 1
                assert attempts[0]["task_id"] == final["task_id"]
                assert json.loads(attempts[0]["artifacts_json"])
                internal_task = env.db.get_task(final["task_id"])
                assert internal_task["status"] == "succeeded"
                assert {o["id"] for o in internal_task["outputs"]} == expected_ports

                assert env.publisher.prepare_calls == [(job["job_id"], 1)]
                assert env.publisher.commit_calls == [(job["job_id"], 1)]
                assert env.publisher.verify_calls[-1] == (job["job_id"], 1)

                # Snapshot/config contain frozen providers but never secret material.
                raw_config = json.dumps(final["config_snapshot"], ensure_ascii=False)
                assert "live-secret-key-1" not in raw_config
                assert "api_key" not in raw_config.lower()
                assert final["config_snapshot"]["providers"]["openai"]["base_url"] == "https://api.deepseek.com/v1"
                assert final["config_snapshot"]["credential_refs"] == ["openai"]
                assert all(node["autoContinue"] is True for node in final["graph"]["nodes"])
                frozen = final["config_snapshot"]["providers"]["openai"]
                assert env.fake.translate_calls[-1]["provider"].base_url == frozen["base_url"]
                assert env.fake.translate_calls[-1]["api_key"] == "live-secret-key-1"
                assert final["video_duration_ms"] == 1000
            finally:
                await stop_env(env)

        asyncio.run(scenario())


def test_frozen_provider_survives_default_model_switch_and_key_rotation(monkeypatch):
    with worktree_tmp() as base:
        env = build_env(base, monkeypatch)

        async def scenario():
            env.service.open()
            try:
                request = make_request(env, "frozen")
                job, created = await env.service.submit(request, "key-frozen")
                assert created
                old_provider = env.settings.get_provider("openai")
                assert old_provider.default_model == "deepseek-chat"
                env.settings.upsert_provider(
                    old_provider.model_copy(
                        update={"default_model": "deepseek-reasoner", "models": ["deepseek-chat", "deepseek-reasoner"]}
                    )
                )
                env.settings.secrets.set("openai", "rotated-secret-key-2")
                await env.service.start()
                final = await wait_status(env, job["job_id"], {"succeeded", "failed"})
                assert final["status"] == "succeeded", final
                assert final["config_snapshot"]["providers"]["openai"]["default_model"] == "deepseek-chat"
                call = env.fake.translate_calls[-1]
                assert call["provider"].default_model == "deepseek-chat"
                assert call["api_key"] == "rotated-secret-key-2"
                assert "rotated-secret-key-2" not in json.dumps(final, ensure_ascii=False)
            finally:
                await stop_env(env)

        asyncio.run(scenario())


def test_missing_credential_fails_config_unavailable_then_retry_reads_latest_key(monkeypatch):
    with worktree_tmp() as base:
        env = build_env(base, monkeypatch)

        async def scenario():
            env.service.open()
            try:
                request = make_request(env, "cred")
                job, _ = await env.service.submit(request, "key-cred")
                env.settings.secrets.delete("openai")
                await env.service.start()
                failed = await wait_status(env, job["job_id"], {"failed"})
                assert failed["error"]["code"] == "CONFIG_UNAVAILABLE"
                assert failed["error"]["retryable"] is True
                assert "openai" in failed["error"]["message"]
                assert env.publisher.prepare_calls == []
                assert env.fake.stage_calls == []
                env.settings.secrets.set("openai", "restored-secret-key-3")
                retried = await env.service.retry(job["job_id"])
                assert retried["status"] == "queued" and retried["attempt"] == 2
                final = await wait_status(env, job["job_id"], {"succeeded", "failed"})
                assert final["status"] == "succeeded", final
                assert final["attempt"] == 2
                assert env.fake.translate_calls[-1]["api_key"] == "restored-secret-key-3"
            finally:
                await stop_env(env)

        asyncio.run(scenario())


def test_removed_frozen_model_reports_config_unavailable_without_switching(monkeypatch):
    with worktree_tmp() as base:
        env = build_env(base, monkeypatch)

        async def scenario():
            env.service.open()
            try:
                request = make_request(env, "model")
                job, _ = await env.service.submit(request, "key-model")
                provider = env.settings.get_provider("openai")
                env.settings.upsert_provider(
                    provider.model_copy(update={"default_model": "new-only-model", "models": ["new-only-model"]})
                )
                await env.service.start()
                failed = await wait_status(env, job["job_id"], {"failed"})
                assert failed["error"]["code"] == "CONFIG_UNAVAILABLE"
                assert failed["error"]["retryable"] is True
                assert env.fake.stage_calls == [] and env.publisher.prepare_calls == []
                assert failed["config_snapshot"]["providers"]["openai"]["default_model"] == "deepseek-chat"
            finally:
                await stop_env(env)

        asyncio.run(scenario())


def test_authorization_is_rechecked_at_execution(monkeypatch):
    with worktree_tmp() as base:
        auth = {"allow": True}
        env = build_env(base, monkeypatch, authorization=auth)

        async def scenario():
            env.service.open()
            try:
                request = make_request(env, "dub", profile="full_dubbing")
                job, _ = await env.service.submit(request, "key-dub")
                auth["allow"] = False
                await env.service.start()
                failed = await wait_status(env, job["job_id"], {"failed"})
                assert failed["error"]["code"] == "AUTHORIZATION_REQUIRED"
                assert failed["error"]["retryable"] is False
                assert failed["retry_until"] is None
                assert env.fake.stage_calls == [] and env.publisher.prepare_calls == []
            finally:
                await stop_env(env)

        asyncio.run(scenario())


def test_submission_refuses_unauthorized_dubbing(monkeypatch):
    with worktree_tmp() as base:
        env = build_env(base, monkeypatch, authorization={"allow": False})

        async def scenario():
            env.service.open()
            try:
                request = make_request(env, "dub", profile="full_dubbing")
                with pytest.raises(AppError) as excinfo:
                    await env.service.submit(request, "key-dub")
                assert excinfo.value.status_code == 403
                assert excinfo.value.code == "AUTHORIZATION_REQUIRED"
                assert env.store.count_queued() == 0
            finally:
                await stop_env(env)

        asyncio.run(scenario())


def test_paused_review_is_terminated_and_recorded_as_review_required(monkeypatch):
    with worktree_tmp() as base:
        fake = FakeDag()
        fake.paused_transcript = True
        env = build_env(base, monkeypatch, fake_dag=fake)

        async def scenario():
            await start_env(env)
            try:
                request = make_request(env, "review")
                job, _ = await env.service.submit(request, "key-review")
                failed = await wait_status(env, job["job_id"], {"failed"})
                assert failed["error"]["code"] == "REVIEW_REQUIRED"
                assert failed["error"]["stage"] == "recognize"
                assert failed["error"]["retryable"] is False
                assert "recognize" in failed["error"]["message"]
                internal = env.db.get_task(failed["task_id"])
                assert internal["status"] == "cancelled"
                assert not env.runner.has_active_runs()
                assert env.publisher.prepare_calls == []
                retry = None
                with pytest.raises(AppError) as excinfo:
                    retry = await env.service.retry(job["job_id"])
                assert excinfo.value.status_code == 409
                assert excinfo.value.code == "NOT_RETRYABLE"
            finally:
                await stop_env(env)

        asyncio.run(scenario())


def test_cancel_queued_is_direct_and_idempotent(monkeypatch):
    with worktree_tmp() as base:
        env = build_env(base, monkeypatch)

        async def scenario():
            env.service.open()
            try:
                request = make_request(env, "queued")
                job, _ = await env.service.submit(request, "key-queued")
                cancelled = await env.service.cancel(job["job_id"])
                assert cancelled["status"] == "cancelled"
                assert cancelled["stage"] == "cancelled"
                assert cancelled["error"] is None and cancelled["finished_at"] is not None
                again = await env.service.cancel(job["job_id"])
                assert again["status"] == "cancelled"
                with pytest.raises(AppError) as excinfo:
                    await env.service.retry(job["job_id"])
                assert excinfo.value.status_code == 409
            finally:
                await stop_env(env)

        asyncio.run(scenario())


def test_cancel_running_stops_dag_and_never_publishes(monkeypatch):
    with worktree_tmp() as base:
        fake = FakeDag()
        entered = asyncio.Event()
        release_event = asyncio.Event()

        def gate(operation, spec):
            if operation == "speech.transcribe/v1":
                return entered, release_event
            return None

        fake.gate_predicate = gate
        env = build_env(base, monkeypatch, fake_dag=fake)

        async def scenario():
            await start_env(env)
            try:
                request = make_request(env, "running")
                job, _ = await env.service.submit(request, "key-running")
                await asyncio.wait_for(entered.wait(), timeout=5)
                assert env.store.get_job(job["job_id"])["status"] == "running"
                cancelled = await env.service.cancel(job["job_id"])
                assert cancelled["status"] == "cancelled"
                assert cancelled["finished_at"] is not None
                assert cancelled["error"] is None
                internal = env.db.get_task(cancelled["task_id"])
                assert internal["status"] == "cancelled"
                assert not env.runner.has_active_runs()
                assert env.publisher.prepare_calls == [] and env.publisher.commit_calls == []
                assert not Path(request.output_dir).exists()
            finally:
                await stop_env(env)

        asyncio.run(scenario())


def test_cancel_during_staging_wins_and_cleans_owned_partial(monkeypatch):
    with worktree_tmp() as base:
        publisher = FakePublisher()
        publisher.prepare_entered = threading.Event()
        publisher.prepare_block = threading.Event()
        env = build_env(base, monkeypatch, publisher=publisher)

        async def scenario():
            await start_env(env)
            try:
                request = make_request(env, "staging")
                job, _ = await env.service.submit(request, "key-staging")
                deadline = time.monotonic() + 5
                while not publisher.prepare_entered.is_set() and time.monotonic() < deadline:
                    await asyncio.sleep(0.01)
                assert publisher.prepare_entered.is_set()
                assert env.store.get_job(job["job_id"])["status"] == "running"
                cancel_task = asyncio.create_task(env.service.cancel(job["job_id"]))
                deadline = time.monotonic() + 5
                while env.store.get_job(job["job_id"])["status"] != "cancelling" and time.monotonic() < deadline:
                    await asyncio.sleep(0.01)
                assert env.store.get_job(job["job_id"])["status"] == "cancelling"
                publisher.prepare_block.set()
                cancelled = await asyncio.wait_for(cancel_task, timeout=5)
                assert cancelled["status"] == "cancelled"
                assert publisher.commit_calls == []
                partial = Path(request.output_dir).parent / f".partial-{job['job_id']}-1"
                assert not partial.exists()
                assert not Path(request.output_dir).exists()
            finally:
                if publisher.prepare_block is not None:
                    publisher.prepare_block.set()
                await stop_env(env)

        asyncio.run(scenario())


def test_publish_wins_race_and_cancel_returns_conflict(monkeypatch):
    with worktree_tmp() as base:
        publisher = FakePublisher()
        publisher.commit_entered = threading.Event()
        publisher.commit_block = threading.Event()
        env = build_env(base, monkeypatch, publisher=publisher)

        async def scenario():
            await start_env(env)
            try:
                request = make_request(env, "race")
                job, _ = await env.service.submit(request, "key-race")
                deadline = time.monotonic() + 5
                while not publisher.commit_entered.is_set() and time.monotonic() < deadline:
                    await asyncio.sleep(0.01)
                assert publisher.commit_entered.is_set()
                assert env.store.get_job(job["job_id"])["status"] == "publishing"
                with pytest.raises(AppError) as excinfo:
                    await env.service.cancel(job["job_id"])
                assert excinfo.value.status_code == 409
                assert excinfo.value.code == "CANCEL_CONFLICT"
                assert env.store.get_job(job["job_id"])["status"] == "publishing"
                publisher.commit_block.set()
                final = await wait_status(env, job["job_id"], {"succeeded", "failed"})
                assert final["status"] == "succeeded", final
                assert final["result"]["output_dir"] == str(Path(request.output_dir).resolve())
                assert len(publisher.commit_calls) == 1
            finally:
                if publisher.commit_block is not None:
                    publisher.commit_block.set()
                await stop_env(env)

        asyncio.run(scenario())


def test_deadline_before_publishing_prevents_commit_and_cleans_partial(monkeypatch):
    with worktree_tmp() as base:
        publisher = FakePublisher()
        publisher.prepare_entered = threading.Event()
        publisher.prepare_block = threading.Event()
        publisher.commit_entered = threading.Event()
        env = build_env(base, monkeypatch, publisher=publisher, execution_timeout=10.0)

        async def scenario():
            await start_env(env)
            try:
                request = make_request(env, "deadline-before-publish")
                job, _ = await env.service.submit(request, "key-deadline-before-publish")
                deadline = time.monotonic() + 5
                while not publisher.prepare_entered.is_set() and time.monotonic() < deadline:
                    await asyncio.sleep(0.01)
                assert publisher.prepare_entered.is_set()
                active = env.service._active[job["job_id"]]
                active.deadline = time.monotonic() - 1.0
                publisher.prepare_block.set()
                failed = await wait_status(env, job["job_id"], {"failed", "succeeded"})
                await asyncio.sleep(0.1)
                assert failed["status"] == "failed"
                assert failed["error"]["code"] == "TIMEOUT"
                assert failed["error"]["retryable"] is True
                assert publisher.commit_calls == []
                assert not publisher.commit_entered.is_set()
                assert not Path(request.output_dir).exists()
                assert not (Path(request.output_dir).parent / f".partial-{job['job_id']}-1").exists()
            finally:
                publisher.prepare_block.set()
                publisher.commit_block and publisher.commit_block.set()
                await stop_env(env)

        asyncio.run(scenario())


def test_commit_is_awaited_past_deadline_and_reconciled_without_false_failure(monkeypatch):
    with worktree_tmp() as base:
        publisher = FakePublisher()
        publisher.commit_entered = threading.Event()
        publisher.commit_block = threading.Event()
        env = build_env(base, monkeypatch, publisher=publisher, execution_timeout=3.0)

        async def scenario():
            await start_env(env)
            try:
                request = make_request(env, "deadline-during-publish")
                job, _ = await env.service.submit(request, "key-deadline-during-publish")
                deadline = time.monotonic() + 6
                while not publisher.commit_entered.is_set() and time.monotonic() < deadline:
                    await asyncio.sleep(0.01)
                assert publisher.commit_entered.is_set()
                assert env.store.get_job(job["job_id"])["status"] == "publishing"
                # Blocked longer than the execution limit: commit must stay foreground and
                # must not be abandoned as a failed job while its rename is still in flight.
                await asyncio.sleep(3.2)
                current = env.store.get_job(job["job_id"])
                assert current["status"] == "publishing", current
                publisher.commit_block.set()
                final = await wait_status(env, job["job_id"], {"succeeded", "failed"})
                assert final["status"] == "succeeded", final
                assert final["error"] is None
                assert final["result"] == {
                    "output_dir": str(Path(request.output_dir)),
                    "manifest": "result.json",
                }
                assert (Path(request.output_dir) / "result.json").is_file()
                assert publisher.commit_calls == [(job["job_id"], 1)]
            finally:
                publisher.commit_block.set()
                await stop_env(env)

        asyncio.run(scenario())


def test_shutdown_waits_for_publishing_commit_and_keeps_instance_lock(monkeypatch):
    with worktree_tmp() as base:
        from backend.app.server import job_runner as jr

        publisher = FakePublisher()
        publisher.commit_entered = threading.Event()
        publisher.commit_block = threading.Event()
        env = build_env(base, monkeypatch, publisher=publisher, execution_timeout=10.0)
        original_wait_for = asyncio.wait_for

        async def fail_drain_wait_for(awaitable, timeout=None, **kwargs):
            if timeout in (30.0, 5.0):
                close = getattr(awaitable, "close", None)
                if callable(close):
                    close()
                raise asyncio.TimeoutError
            return await original_wait_for(awaitable, timeout=timeout, **kwargs)

        async def scenario():
            await start_env(env)
            stop_task = None
            try:
                request = make_request(env, "shutdown-publish")
                job, _ = await env.service.submit(request, "key-shutdown-publish")
                deadline = time.monotonic() + 6
                while not publisher.commit_entered.is_set() and time.monotonic() < deadline:
                    await asyncio.sleep(0.01)
                assert publisher.commit_entered.is_set()
                assert env.store.get_job(job["job_id"])["status"] == "publishing"
                # Simulate an old-style drain timeout path: shutdown must not abandon an
                # in-flight publishing commit or release the single-instance lock early.
                monkeypatch.setattr(jr.asyncio, "wait_for", fail_drain_wait_for)
                stop_task = asyncio.create_task(env.service.stop())
                await asyncio.sleep(0.25)
                assert stop_task.done() is False
                assert env.service._opened is True
                probe = InstanceLock(base / "data")
                with pytest.raises(InstanceLockError):
                    probe.acquire()
                assert env.store.get_job(job["job_id"])["status"] == "publishing"

                publisher.commit_block.set()
                await original_wait_for(stop_task, timeout=8.0)
                assert env.service._opened is False
                probe.acquire()
                probe.release()
                env.store.open()
                try:
                    final = env.store.get_job(job["job_id"])
                finally:
                    env.store.close()
                assert final["status"] == "succeeded", final
                assert final["result"]["output_dir"] == str(Path(request.output_dir))
                assert (Path(request.output_dir) / "result.json").is_file()
                assert publisher.commit_calls == [(job["job_id"], 1)]
            finally:
                publisher.commit_block.set()
                if stop_task is not None and not stop_task.done():
                    try:
                        await original_wait_for(stop_task, timeout=8.0)
                    except BaseException:
                        pass
                await env.service.stop()
                env.db.close()

        asyncio.run(scenario())


def test_delivery_failure_then_concurrent_retry_reuses_compute_and_rotates_attempt(monkeypatch):
    with worktree_tmp() as base:
        publisher = FakePublisher()
        holder = {"now": datetime(2026, 2, 1, tzinfo=timezone.utc)}
        env = build_env(base, monkeypatch, publisher=publisher, clock=lambda: holder["now"])

        async def scenario():
            await start_env(env)
            try:
                publisher.fail_prepare = RuntimeError("temporary staging disk error")
                request = make_request(env, "retry")
                job, _ = await env.service.submit(request, "key-retry")
                failed = await wait_status(env, job["job_id"], {"failed"})
                assert failed["error"]["code"] == "DELIVERY_FAILED"
                assert failed["error"]["retryable"] is True
                assert failed["compute_done"] is True and failed["artifacts"]
                assert failed["retry_until"] == "2026-02-08T00:00:00.000Z"
                assert env.db.get_task(failed["task_id"])["status"] == "succeeded"
                stage_calls_before = len(env.fake.stage_calls)
                assert len(publisher.prepare_calls) == 1 and publisher.commit_calls == []

                publisher.fail_prepare = None
                results = await asyncio.gather(
                    env.service.retry(job["job_id"]),
                    env.service.retry(job["job_id"]),
                    return_exceptions=True,
                )
                ok = [item for item in results if not isinstance(item, BaseException)]
                errors = [item for item in results if isinstance(item, AppError)]
                assert len(ok) == 1, results
                assert len(errors) == 1 and errors[0].status_code == 409
                assert ok[0]["status"] == "queued" and ok[0]["attempt"] == 2
                final = await wait_status(env, job["job_id"], {"succeeded", "failed"})
                assert final["status"] == "succeeded", final
                assert final["attempt"] == 2
                assert len(env.fake.stage_calls) == stage_calls_before
                assert len(publisher.prepare_calls) == 2 and len(publisher.commit_calls) == 1
                assert final["task_id"] != failed["task_id"]

                # Expiry is evaluated against the injected UTC clock.
                expired_request = make_request(env, "expired")
                publisher.fail_prepare = RuntimeError("temporary staging disk error")
                job2, _ = await env.service.submit(expired_request, "key-expired")
                failed2 = await wait_status(env, job2["job_id"], {"failed"})
                assert failed2["error"]["retryable"] is True
                assert failed2["retry_until"] == "2026-02-08T00:00:00.000Z"
                holder["now"] = datetime(2026, 2, 9, tzinfo=timezone.utc)
                with pytest.raises(AppError) as excinfo:
                    await env.service.retry(job2["job_id"])
                assert excinfo.value.status_code == 410
                assert excinfo.value.code == "RETRY_EXPIRED"
            finally:
                await stop_env(env)

        asyncio.run(scenario())


def test_nonretryable_dag_failure_cannot_retry(monkeypatch):
    with worktree_tmp() as base:
        fake = FakeDag()
        fake.translate_failures = [AppError(502, "ALIGNMENT_FAILED", "无法关联字幕段")]
        env = build_env(base, monkeypatch, fake_dag=fake)

        async def scenario():
            await start_env(env)
            try:
                request = make_request(env, "align")
                job, _ = await env.service.submit(request, "key-align")
                failed = await wait_status(env, job["job_id"], {"failed"})
                assert failed["error"]["code"] == "ALIGNMENT_FAILED"
                assert failed["error"]["retryable"] is False
                assert failed["retry_until"] is None
                assert failed["error"]["stage"] == "translate"
                with pytest.raises(AppError) as excinfo:
                    await env.service.retry(job["job_id"])
                assert excinfo.value.status_code == 409
                assert excinfo.value.code == "NOT_RETRYABLE"
            finally:
                await stop_env(env)

        asyncio.run(scenario())


def test_delivery_retry_missing_artifact_reports_artifact_missing_without_recompute(monkeypatch):
    with worktree_tmp() as base:
        publisher = FakePublisher()
        env = build_env(base, monkeypatch, publisher=publisher)

        async def scenario():
            await start_env(env)
            try:
                publisher.fail_prepare = RuntimeError("temporary staging disk error")
                request = make_request(env, "artifact")
                job, _ = await env.service.submit(request, "key-artifact")
                failed = await wait_status(env, job["job_id"], {"failed"})
                assert failed["error"]["code"] == "DELIVERY_FAILED"
                stage_calls = len(env.fake.stage_calls)
                victim = Path(failed["artifacts"][0]["path"])
                victim.unlink()
                publisher.fail_prepare = None
                await env.service.retry(job["job_id"])
                final = await wait_status(env, job["job_id"], {"failed", "succeeded"})
                assert final["status"] == "failed"
                assert final["attempt"] == 2
                assert final["error"]["code"] == "ARTIFACT_MISSING"
                assert final["error"]["retryable"] is False
                assert len(env.fake.stage_calls) == stage_calls
                assert len(publisher.prepare_calls) == 1
                assert publisher.commit_calls == []
            finally:
                await stop_env(env)

        asyncio.run(scenario())


def test_retry_after_compute_failure_reuses_snapshot_and_new_task_id(monkeypatch):
    with worktree_tmp() as base:
        fake = FakeDag()
        fake.translate_failures = [AppError(503, "STAGE_FAILED", "temporary upstream failure")]
        env = build_env(base, monkeypatch, fake_dag=fake)

        async def scenario():
            await start_env(env)
            try:
                request = make_request(env, "snapshot")
                job, _ = await env.service.submit(request, "key-snapshot")
                failed = await wait_status(env, job["job_id"], {"failed"})
                assert failed["error"]["code"] == "STAGE_FAILED"
                assert failed["error"]["retryable"] is True
                assert failed["compute_done"] is False
                snapshot = failed["snapshot"]
                assert snapshot is not None
                snapshot_file = Path(snapshot["path"])
                assert snapshot_file.is_file()
                first_task_id = failed["task_id"]
                first_snapshot_hash = snapshot["sha256"]
                # The source may disappear after terminal failure; a retry must reuse the verified snapshot.
                Path(request.input_path).unlink()
                retried = await env.service.retry(job["job_id"])
                assert retried["attempt"] == 2 and retried["status"] == "queued"
                final = await wait_status(env, job["job_id"], {"succeeded", "failed"})
                assert final["status"] == "succeeded", final
                assert final["attempt"] == 2
                assert final["task_id"] != first_task_id
                assert env.store.list_attempts(job["job_id"])[0]["task_id"] == first_task_id
                assert final["snapshot"]["sha256"] == first_snapshot_hash
                assert Path(final["snapshot"]["path"]) == snapshot_file
                assert len(env.fake.prepare_received) == 2
                # TaskRunner binds the private snapshot into its own private task inputs
                # (hard link or copy inside data_dir); the original snapshot remains intact.
                task_input_path = Path(env.fake.prepare_received[-1][2])
                assert task_input_path.resolve().is_relative_to((base / "data" / "tasks").resolve())
                assert env.fake.prepare_received[-1][3] == b"video-bytes-snapshot"
                assert snapshot_file.read_bytes() == b"video-bytes-snapshot"
                assert len(publisher_commit_calls := env.publisher.commit_calls) == 1
            finally:
                await stop_env(env)

        asyncio.run(scenario())


def test_source_changed_before_snapshot_fails_explicitly_without_deleting_source(monkeypatch):
    with worktree_tmp() as base:
        env = build_env(base, monkeypatch)

        async def scenario():
            env.service.open()
            try:
                request = make_request(env, "changed")
                job, _ = await env.service.submit(request, "key-changed")
                Path(request.input_path).write_bytes(b"changed-bytes")
                await env.service.start()
                failed = await wait_status(env, job["job_id"], {"failed"})
                assert failed["error"]["code"] == "INPUT_CHANGED"
                assert failed["error"]["retryable"] is False
                assert failed["snapshot"] is None
                assert Path(request.input_path).read_bytes() == b"changed-bytes"
                assert env.publisher.prepare_calls == []
            finally:
                await stop_env(env)

        asyncio.run(scenario())


def test_timeout_cancels_child_work_then_next_job_runs(monkeypatch):
    with worktree_tmp() as base:
        fake = FakeDag()
        entered = asyncio.Event()
        never = asyncio.Event()

        def gate(operation, spec):
            if operation == "media.prepare/v1":
                source = Path(spec["inputFiles"]["video"])
                if source.read_bytes() == b"video-bytes-first":
                    return entered, never
            return None

        fake.gate_predicate = gate
        env = build_env(base, monkeypatch, fake_dag=fake, execution_timeout=0.3, poll_interval=0.01)

        async def scenario():
            await start_env(env)
            try:
                first_request = make_request(env, "first")
                second_request = make_request(env, "second")
                first_job, _ = await env.service.submit(first_request, "key-first")
                second_job, _ = await env.service.submit(second_request, "key-second")
                await asyncio.wait_for(entered.wait(), timeout=5)
                failed = await wait_status(env, first_job["job_id"], {"failed"}, timeout=5)
                assert failed["error"]["code"] == "TIMEOUT"
                assert failed["error"]["retryable"] is True
                assert env.db.get_task(failed["task_id"])["status"] == "cancelled"
                final = await wait_status(env, second_job["job_id"], {"succeeded", "failed"}, timeout=5)
                assert final["status"] == "succeeded", final
                assert not env.runner.has_active_runs()
                assert len(env.publisher.commit_calls) == 1
                assert env.publisher.commit_calls[0][0] == second_job["job_id"]
            finally:
                await stop_env(env)

        asyncio.run(scenario())


def test_graceful_shutdown_interrupts_running_job_and_keeps_queued(monkeypatch):
    with worktree_tmp() as base:
        fake = FakeDag()
        entered = asyncio.Event()
        release_event = asyncio.Event()

        def gate(operation, spec):
            if operation == "speech.transcribe/v1":
                return entered, release_event
            return None

        fake.gate_predicate = gate
        env = build_env(base, monkeypatch, fake_dag=fake)

        async def scenario():
            await start_env(env)
            try:
                first_request = make_request(env, "shutdown-first")
                second_request = make_request(env, "shutdown-second")
                first_job, _ = await env.service.submit(first_request, "key-shutdown-first")
                second_job, _ = await env.service.submit(second_request, "key-shutdown-second")
                await asyncio.wait_for(entered.wait(), timeout=5)
                await env.service.stop()
                env.store.open()
                try:
                    current = env.store.get_job(first_job["job_id"])
                    assert current["status"] == "failed"
                    assert current["error"]["code"] == "INTERRUPTED"
                    assert current["error"]["retryable"] is True
                    assert env.store.get_job(second_job["job_id"])["status"] == "queued"
                finally:
                    env.store.close()
                assert env.publisher.commit_calls == []
                assert not Path(first_request.output_dir).exists()
            finally:
                env.db.close()

        asyncio.run(scenario())


def test_restart_keeps_queued_jobs_and_runs_them(monkeypatch):
    with worktree_tmp() as base:
        env_a = build_env(base, monkeypatch)

        async def first():
            env_a.service.open()
            try:
                request = make_request(env_a, "persist")
                job, _ = await env_a.service.submit(request, "key-persist")
                assert env_a.store.get_job(job["job_id"])["status"] == "queued"
                return job
            finally:
                await stop_env(env_a)

        job = asyncio.run(first())
        env_b = build_env(base, monkeypatch)

        async def second():
            await start_env(env_b)
            try:
                final = await wait_status(env_b, job["job_id"], {"succeeded", "failed"})
                assert final["status"] == "succeeded", final
                assert final["attempt"] == 1
            finally:
                await stop_env(env_b)

        asyncio.run(second())


def test_restart_marks_running_job_interrupted_and_retry_runs_new_task(monkeypatch):
    with worktree_tmp() as base:
        env_a = build_env(base, monkeypatch)

        async def first():
            env_a.service.open()
            try:
                request = make_request(env_a, "interrupted")
                job, _ = await env_a.service.submit(request, "key-interrupted")
                claimed = env_a.store.claim_next()
                assert claimed["status"] == "running" and claimed["task_id"]
                old_task_id = claimed["task_id"]
            finally:
                await stop_env(env_a)
            return job, old_task_id

        job, old_task_id = asyncio.run(first())
        env_b = build_env(base, monkeypatch)

        async def second():
            await start_env(env_b)
            try:
                deadline = time.monotonic() + 5
                while env_b.store.get_job(job["job_id"])["status"] == "running" and time.monotonic() < deadline:
                    await asyncio.sleep(0.01)
                failed = env_b.store.get_job(job["job_id"])
                assert failed["status"] == "failed"
                assert failed["error"]["code"] == "INTERRUPTED"
                assert failed["error"]["retryable"] is True
                assert failed["retry_until"] is not None
                assert failed["attempt"] == 1
                retried = await env_b.service.retry(job["job_id"])
                assert retried["attempt"] == 2
                final = await wait_status(env_b, job["job_id"], {"succeeded", "failed"})
                assert final["status"] == "succeeded", final
                assert final["task_id"] != old_task_id
            finally:
                await stop_env(env_b)

        asyncio.run(second())


def _make_publishing_job(env, base, name, *, renamed: bool, conflict: bool = False):
    """Drive a real compute attempt, then leave the job in the publishing state."""
    publisher = env.publisher
    publisher.fail_commit = RuntimeError("simulated rename interruption")

    async def run():
        await start_env(env)
        request = make_request(env, name)
        job, _ = await env.service.submit(request, f"key-{name}")
        failed = await wait_status(env, job["job_id"], {"failed"})
        assert failed["error"]["code"] == "DELIVERY_FAILED" and failed["compute_done"] is True
        publisher.fail_commit = None
        # Keep the consumer from claiming by doing retry+claim without yielding.
        retried = env.store.request_retry(job["job_id"], now=utc_now(), max_queued=20)
        assert retried["attempt"] == 2
        claimed = env.store.claim_next()
        assert claimed["job_id"] == job["job_id"] and claimed["status"] == "running" and claimed["attempt"] == 2
        assert env.store.begin_publishing(job["job_id"], 2, now=utc_now())
        current = env.store.get_job(job["job_id"])
        assert current["status"] == "publishing"
        if conflict:
            target = Path(current["request"]["output_dir"])
            target.mkdir(parents=True, exist_ok=True)
            (target / "result.json").write_text(json.dumps({"job_id": "someone-else", "attempt": 1}), encoding="utf-8")
        elif renamed:
            prepared = publisher.prepare(current, 2)
            publisher.commit(current, 2, prepared)
            assert Path(current["request"]["output_dir"]).is_dir()
        else:
            # Leave a stale partial as if the process died during staging.
            publisher.prepare(current, 2)
        await stop_env(env)
        return current

    return asyncio.run(run())


@pytest.mark.parametrize("renamed,conflict,expected", [(True, False, "succeeded"), (False, False, "succeeded"), (False, True, "failed")])
def test_restart_publishing_recovery(monkeypatch, renamed, conflict, expected):
    with worktree_tmp() as base:
        env_a = build_env(base, monkeypatch)
        job = _make_publishing_job(env_a, base, f"publish-{renamed}-{conflict}", renamed=renamed, conflict=conflict)
        env_b = build_env(base, monkeypatch)

        async def verify_restart():
            await start_env(env_b)
            try:
                if conflict:
                    deadline = time.monotonic() + 5
                    while env_b.store.get_job(job["job_id"])["status"] == "publishing" and time.monotonic() < deadline:
                        await asyncio.sleep(0.01)
                    failed = env_b.store.get_job(job["job_id"])
                    assert failed["status"] == "failed"
                    assert failed["error"]["code"] == "TARGET_CONFLICT"
                    assert failed["error"]["retryable"] is False
                    target = Path(job["request"]["output_dir"])
                    manifest = json.loads((target / "result.json").read_text(encoding="utf-8"))
                    assert manifest["job_id"] == "someone-else"
                    assert env_b.publisher.commit_calls == []
                else:
                    final = await wait_status(env_b, job["job_id"], {"succeeded", "failed"})
                    assert final["status"] == expected, final
                    assert final["attempt"] == 2
                    assert final["stage"] == "published"
                    if renamed:
                        # Rename already happened before the simulated power loss; never rename twice.
                        assert env_b.publisher.commit_calls == []
                        assert env_b.publisher.prepare_calls == []
                        assert len(env_b.fake.stage_calls) == 0
                    else:
                        # Not renamed: resume delivery for the same attempt without recomputing.
                        assert env_b.publisher.commit_calls == [(job["job_id"], 2)]
                        assert len(env_b.publisher.prepare_calls) == 1
                        assert len(env_b.fake.stage_calls) == 0
                        assert not (Path(job["request"]["output_dir"]).parent / f".partial-{job['job_id']}-2").exists()
            finally:
                await stop_env(env_b)

        asyncio.run(verify_restart())


def test_restart_finishes_cancelling_jobs_without_publishing(monkeypatch):
    with worktree_tmp() as base:
        env_a = build_env(base, monkeypatch)

        async def first():
            env_a.service.open()
            try:
                request = make_request(env_a, "cancelling")
                job, _ = await env_a.service.submit(request, "key-cancelling")
                claimed = env_a.store.claim_next()
                assert claimed["status"] == "running"
                assert env_a.store.transition_to_cancelling(job["job_id"], 1, now=utc_now())
                return job
            finally:
                await stop_env(env_a)

        job = asyncio.run(first())
        env_b = build_env(base, monkeypatch)

        async def second():
            await start_env(env_b)
            try:
                deadline = time.monotonic() + 5
                while env_b.store.get_job(job["job_id"])["status"] == "cancelling" and time.monotonic() < deadline:
                    await asyncio.sleep(0.01)
                final = env_b.store.get_job(job["job_id"])
                assert final["status"] == "cancelled"
                assert final["error"] is None and final["finished_at"] is not None
                assert env_b.publisher.commit_calls == []
                assert not Path(job["request"]["output_dir"]).exists()
            finally:
                await stop_env(env_b)

        asyncio.run(second())


def test_unconfigured_publisher_fails_explicitly(monkeypatch):
    with worktree_tmp() as base:
        env = build_env(base, monkeypatch, use_default_publisher=True)

        async def scenario():
            await start_env(env)
            try:
                assert isinstance(env.service.publisher, UnconfiguredPublisher)
                request = make_request(env, "nopub")
                job, _ = await env.service.submit(request, "key-nopub")
                failed = await wait_status(env, job["job_id"], {"failed"})
                assert failed["error"]["code"] == "PUBLISHER_NOT_CONFIGURED"
                assert failed["error"]["retryable"] is False
                assert failed["compute_done"] is True
                assert not Path(request.output_dir).exists()
                assert env.fake.stage_calls, "compute should still have completed before delivery failed"
            finally:
                await stop_env(env)

        asyncio.run(scenario())


def test_readiness_reports_missing_resources_and_authorization_without_secrets(monkeypatch):
    with worktree_tmp() as base:
        env = build_env(base, monkeypatch, use_default_publisher=True)

        class StubResources:
            def check_document(self, document):
                requirements = [
                    {
                        "providerId": "whisper",
                        "model": "large-v3-turbo",
                        "resourceId": "whisper",
                        "name": "Whisper",
                        "ready": False,
                        "reason": "Model weights not downloaded (api_key=super-secret-provider-key)",
                    },
                    {"providerId": "youdub.media", "name": "FFmpeg", "ready": True},
                ]
                if any(node["type"] == "youdub.synthesize" for node in document["nodes"]):
                    requirements.append(
                        {"providerId": "voxcpm", "model": "VoxCPM2", "resourceId": "voxcpm", "name": "VoxCPM2", "ready": False}
                    )
                return {"status": "missing", "requirements": requirements}

        env.service.resources = StubResources()
        env.service.authorization_check = lambda: False
        env.service.readiness_probe = None

        async def scenario():
            subtitles = await env.service.check_readiness("subtitles_only")
            assert subtitles["ready"] is False
            resources = {item["resource"] for item in subtitles["missing"]}
            assert "publisher" in resources
            assert "whisper" in resources
            assert "source_clone_authorization" not in resources
            assert "voxcpm" not in resources
            serialized = json.dumps(subtitles, ensure_ascii=False)
            assert "super-secret-provider-key" not in serialized
            assert "REDACTED" in serialized

            dubbing = await env.service.check_readiness("full_dubbing")
            resources = {item["resource"] for item in dubbing["missing"]}
            assert "voxcpm" in resources
            assert "source_clone_authorization" in resources
            assert dubbing["ready"] is False
            with pytest.raises(AppError) as excinfo:
                await env.service.check_readiness("unknown")
            assert excinfo.value.status_code == 422

        asyncio.run(scenario())


def test_redaction_keeps_secrets_out_of_errors_snapshots_database_and_logs(monkeypatch):
    with worktree_tmp() as base:
        publisher = FakePublisher()
        provider_secret = "super-secret-provider-key-123"
        env = build_env(base, monkeypatch, publisher=publisher, provider_secret=provider_secret)
        publisher.fail_prepare = RuntimeError(
            f"upload failed Authorization: Bearer {AUTH_TOKEN} api_key={provider_secret} token=leak-me"
        )

        async def scenario():
            await start_env(env)
            try:
                request = make_request(env, "redact")
                job, _ = await env.service.submit(request, "key-redact")
                failed = await wait_status(env, job["job_id"], {"failed"})
                message = failed["error"]["message"]
                assert AUTH_TOKEN not in message
                assert provider_secret not in message
                assert "leak-me" not in message
                assert "Traceback" not in message
                assert "[REDACTED]" in message
                view = json.dumps(env.service.public_view(failed), ensure_ascii=False)
                for secret in (AUTH_TOKEN, provider_secret, "leak-me"):
                    assert secret not in view
                raw_rows = []
                import sqlite3

                conn = sqlite3.connect(env.store.db_path)
                try:
                    for table in ("jobs", "job_attempts"):
                        for row in conn.execute(f"SELECT * FROM {table}"):
                            raw_rows.append(repr(tuple(row)))
                finally:
                    conn.close()
                raw = "\n".join(raw_rows)
                for secret in (AUTH_TOKEN, provider_secret, "leak-me"):
                    assert secret not in raw
                db_bytes = env.store.db_path.read_bytes()
                for secret in (AUTH_TOKEN, provider_secret):
                    assert secret.encode("utf-8") not in db_bytes
                log_file = base / "data" / "logs" / "headless-jobs.jsonl"
                assert log_file.is_file()
                log_text = log_file.read_text(encoding="utf-8")
                for secret in (AUTH_TOKEN, provider_secret, "leak-me"):
                    assert secret not in log_text
                entries = [json.loads(line) for line in log_text.splitlines() if line.strip()]
                assert entries
                for entry in entries:
                    for field in ("job_id", "task_id", "stage", "attempt", "elapsed_ms", "event"):
                        assert field in entry
            finally:
                await stop_env(env)

        asyncio.run(scenario())


def test_retention_cleanup_and_statistics(monkeypatch):
    with worktree_tmp() as base:
        publisher = FakePublisher()
        publisher.fail_prepare = lambda job, attempt: (
            RuntimeError("temporary staging disk error") if job["video_id"] == "fail" else None
        )
        t0 = datetime(2026, 3, 1, 12, 0, tzinfo=timezone.utc)
        holder = {"now": t0}
        env = build_env(base, monkeypatch, publisher=publisher, clock=lambda: holder["now"])

        async def scenario():
            await start_env(env)
            try:
                ok_request = make_request(env, "ok")
                fail_request = make_request(env, "fail")
                ok_job, _ = await env.service.submit(ok_request, "key-ok")
                fail_job, _ = await env.service.submit(fail_request, "key-fail")
                ok_final = await wait_status(env, ok_job["job_id"], {"succeeded", "failed"})
                assert ok_final["status"] == "succeeded", ok_final
                fail_final = await wait_status(env, fail_job["job_id"], {"failed"})
                assert fail_final["error"]["code"] == "DELIVERY_FAILED"
                assert fail_final["error"]["retryable"] is True

                ok_workspace = base / "data" / "jobs" / ok_job["job_id"]
                ok_task_dir = base / "data" / "tasks" / ok_final["task_id"]
                fail_workspace = base / "data" / "jobs" / fail_job["job_id"]
                fail_task_dir = base / "data" / "tasks" / fail_final["task_id"]
                assert ok_workspace.is_dir() and ok_task_dir.is_dir()
                assert fail_workspace.is_dir() and fail_task_dir.is_dir()
                ok_output = Path(ok_request.output_dir)
                assert (ok_output / "result.json").is_file()

                stats = env.service.stats()
                assert stats["queue_depth"] == 0
                assert stats["by_status"].get("succeeded") == 1
                assert stats["by_status"].get("failed") == 1
                assert stats["failures"].get("DELIVERY_FAILED") == 1
                assert stats["total_processing_ms"] >= 0
                assert stats["video_duration_ms_total"] == 2000
                assert "gpu_peak_mb" in stats

                holder["now"] = t0 + timedelta(hours=25)
                removed = env.service.cleanup_expired()
                assert removed >= 1
                assert not ok_workspace.exists() and not ok_task_dir.exists()
                assert fail_workspace.is_dir() and fail_task_dir.is_dir()
                assert Path(ok_request.input_path).is_file()
                assert Path(fail_request.input_path).is_file()
                assert (ok_output / "result.json").is_file()
                assert env.store.get_job(ok_job["job_id"])["status"] == "succeeded"
                assert env.store.get_job(fail_job["job_id"])["result"] is None

                holder["now"] = t0 + timedelta(days=2)
                env.service.cleanup_expired()
                assert fail_workspace.is_dir() and fail_task_dir.is_dir()

                holder["now"] = t0 + timedelta(days=8)
                env.service.cleanup_expired()
                assert not fail_workspace.exists() and not fail_task_dir.exists()
                assert Path(fail_request.input_path).is_file()
                assert env.store.get_job(fail_job["job_id"])["status"] == "failed"
                assert env.store.get_job(fail_job["job_id"])["error"]["code"] == "DELIVERY_FAILED"
            finally:
                await stop_env(env)

        asyncio.run(scenario())
