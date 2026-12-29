"""Shared test doubles/helpers for P2 job API tests (not collected as tests)."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import threading
import uuid
from contextlib import contextmanager
from pathlib import Path

from backend.app.server.job_runner import PublishConflictError

WORKTREE = Path(__file__).resolve().parents[3]
AUTH_TOKEN = "secret-token-xyz"
PORT_FILES = {
    "video": "final.mp4",
    "audio": "mixed.wav",
    "source-subtitles": "original.srt",
    "translated-subtitles": "translated.srt",
}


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


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


class FakePublisher:
    """Test double for the P3 publisher.prepare/commit/verify interface."""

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
    """Installs deterministic stage/translation doubles on a real TaskRunner."""

    def __init__(self) -> None:
        self.stage_calls: list[tuple[str, str, str]] = []
        self.translate_calls: list[dict] = []
        self.prepare_received: list[tuple[str, str, str, bytes]] = []
        self.translate_failures: list[BaseException | None] = []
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


def make_request(base: Path, name: str, *, profile: str = "subtitles_only", video_id: str | None = None, **extra):
    from backend.app.server.job_profiles import JobRequest

    input_path = base / "input" / f"{name}.mp4"
    if not input_path.exists():
        input_path.write_bytes(f"video-bytes-{name}".encode("utf-8"))
    payload = {
        "video_id": video_id or name,
        "input_path": str(input_path),
        "output_dir": str(base / "output" / name / "v1"),
        "profile": profile,
    }
    payload.update(extra)
    return JobRequest.model_validate(payload)
