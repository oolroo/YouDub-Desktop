"""P2 HTTP contract tests for the dedicated headless FastAPI app."""

from __future__ import annotations

import asyncio
import json
import os
import time
import uuid
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from backend.app.server.errors import AppError
from backend.app.server.job_paths import RootConfigError
from backend.app.server.job_store import InstanceLockError
from backend.app.server.jobs_api import create_headless_app

from backend.tests.server.test_job_support import (
    AUTH_TOKEN,
    FakeDag,
    FakePublisher,
    make_request,
    worktree_tmp,
)

WORKTREE = __import__("pathlib").Path(__file__).resolve().parents[3]


@pytest.fixture(autouse=True)
def default_test_device(monkeypatch):
    """Override the parent tmp_path-based fixture; these tests use worktree-local temp dirs."""
    monkeypatch.setenv("YOUDUB_DESKTOP_DATA_DIR", str(WORKTREE / ".pytest-jobs-runtime"))
    monkeypatch.setenv("DEVICE", "cpu")


AUTH = {"Authorization": f"Bearer {AUTH_TOKEN}"}


def build_app(
    base,
    monkeypatch,
    *,
    publisher="default",
    readiness_probe=None,
    allow_source_clone: bool = True,
    authorization_check=None,
    auth_token=AUTH_TOKEN,
    max_queued: int = 20,
    execution_timeout: float = 10.0,
    poll_interval: float = 0.005,
    clock=None,
    fake_dag=None,
    idle: bool = False,
):
    for name in ("input", "output", "data", "config"):
        (base / name).mkdir(parents=True, exist_ok=True)
    publisher_obj = FakePublisher() if publisher == "default" else publisher
    if readiness_probe is None:
        readiness_probe = lambda profile: {"ready": True, "missing": []}
    app = create_headless_app(
        input_root=base / "input",
        output_root=base / "output",
        data_dir=base / "data",
        config_dir=base / "config",
        auth_token=auth_token,
        allow_source_clone=allow_source_clone,
        authorization_check=authorization_check,
        publisher=publisher_obj,
        readiness_probe=readiness_probe,
        max_queued=max_queued,
        execution_timeout=execution_timeout,
        poll_interval=poll_interval,
        clock=clock,
    )
    if auth_token:
        app.state.settings.secrets.set("openai", "live-api-key-1")
    fake = fake_dag or FakeDag()
    fake.install(app.state.runner, monkeypatch)
    if idle:
        service = app.state.jobs

        async def idle_loop():
            while not getattr(service, "_stopping", False):
                await asyncio.sleep(0.01)

        monkeypatch.setattr(service, "_consume_loop", idle_loop)
    return SimpleNamespace(app=app, fake=fake, publisher=publisher_obj, service=app.state.jobs)


def payload_for(base, name: str, *, profile: str = "subtitles_only", video_id: str | None = None, **extra):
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
    return payload


def post_job(client, key, payload):
    headers = dict(AUTH)
    if key is not None:
        headers["Idempotency-Key"] = key
    return client.post("/api/v1/jobs", headers=headers, json=payload)


def wait_job(client, job_id: str, statuses: set[str], timeout: float = 8.0) -> dict:
    deadline = time.monotonic() + timeout
    while True:
        response = client.get(f"/api/v1/jobs/{job_id}", headers=AUTH)
        assert response.status_code == 200, response.text
        data = response.json()
        if data["status"] in statuses:
            return data
        if time.monotonic() > deadline:
            raise AssertionError(data)
        time.sleep(0.01)


def test_auth_route_surface_and_disabled_docs(monkeypatch):
    with worktree_tmp() as base:
        env = build_app(base, monkeypatch, idle=True)
        app = env.app
        assert app.docs_url is None and app.redoc_url is None and app.openapi_url is None
        with TestClient(app) as client:
            health = client.get("/api/health")
            assert health.status_code == 200 and health.json()["ok"] is True
            assert "secret" not in health.text.lower()

            for headers in (
                {},
                {"Authorization": "Bearer wrong"},
                {"Authorization": f"Basic {AUTH_TOKEN}"},
                {"Authorization": AUTH_TOKEN},
                {"X-API-Key": AUTH_TOKEN},
            ):
                response = client.get("/api/v1/jobs/j_missing", headers=headers)
                assert response.status_code == 401, headers
                assert response.json()["error"]["code"] == "UNAUTHORIZED"

            # Query-string tokens are explicitly ignored in headless mode.
            response = client.get(f"/api/v1/jobs/j_missing?token={AUTH_TOKEN}")
            assert response.status_code == 401

            missing = client.get("/api/v1/jobs/j_missing", headers=AUTH)
            assert missing.status_code == 404
            assert missing.json()["error"]["code"] == "JOB_NOT_FOUND"

            for path in ("/docs", "/redoc", "/openapi.json"):
                assert client.get(path, headers=AUTH).status_code == 404, path

            for path in ("/api/tasks", "/api/settings", "/api/setup", "/api/workflow-documents", "/api/node-types", "/api/resources"):
                assert client.get(path, headers=AUTH).status_code == 404, path
            assert client.post("/api/tasks", headers=AUTH, json={}).status_code == 404
            assert client.get("/api/v1/unknown", headers=AUTH).status_code == 404


def test_submission_validation_idempotency_conflicts_and_queue_full(monkeypatch):
    with worktree_tmp() as base:
        env = build_app(base, monkeypatch, idle=True, max_queued=2)
        with TestClient(env.app) as client:
            payload = payload_for(base, "first")

            # Missing key / malformed JSON / schema errors.
            assert post_job(client, None, payload).status_code == 422
            assert post_job(client, "   ", payload).status_code == 422
            bad_json = client.post(
                "/api/v1/jobs",
                headers={**AUTH, "Idempotency-Key": "bad-json"},
                content="{not json",
            )
            assert bad_json.status_code == 422

            missing_field = dict(payload)
            missing_field.pop("profile")
            assert post_job(client, "missing-field", missing_field).status_code == 422
            wrong_type = {**payload, "subtitle": {"bilingual": "true", "burn_in": True}}
            assert post_job(client, "wrong-type", wrong_type).status_code == 422
            unknown = {**payload, "api_key": "SUPER-SECRET-BODY"}
            unknown_response = post_job(client, "unknown", unknown)
            assert unknown_response.status_code == 422
            assert "SUPER-SECRET-BODY" not in unknown_response.text

            # Path errors: escapes / unsafe forms are 403; invalid inputs are 422; existing targets are 409.
            outside = base / "outside.mp4"
            outside.write_bytes(b"x")
            assert post_job(client, "outside", {**payload, "input_path": str(outside)}).status_code == 403
            assert post_job(client, "relative", {**payload, "input_path": "relative.mp4"}).status_code == 403
            assert post_job(client, "unc", {**payload, "input_path": r"\\server\share\a.mp4"}).status_code == 403
            assert post_job(client, "missing-input", {**payload, "input_path": str(base / "input" / "nope.mp4")}).status_code == 422
            wrong_suffix = base / "input" / "movie.mov"
            wrong_suffix.write_bytes(b"x")
            assert post_job(client, "suffix", {**payload, "input_path": str(wrong_suffix)}).status_code == 422
            existing_target = base / "output" / "exists"
            existing_target.mkdir()
            assert post_job(client, "existing-target", {**payload, "output_dir": str(existing_target)}).status_code == 409
            outside_target = base / "elsewhere" / "v1"
            assert post_job(client, "outside-target", {**payload, "output_dir": str(outside_target)}).status_code == 403

            created = post_job(client, "key-first", payload)
            assert created.status_code == 202, created.text
            created_body = created.json()
            assert set(created_body) == {"job_id", "status"}
            assert created_body["status"] == "queued"
            job_id = created_body["job_id"]

            view = client.get(f"/api/v1/jobs/{job_id}", headers=AUTH).json()
            assert view["job_id"] == job_id and view["video_id"] == "first"
            assert view["profile"] == "subtitles_only"
            assert view["status"] == "queued" and view["attempt"] == 0 and view["stage"] == "queued"
            assert view["progress"] is None and view["error"] is None and view["result"] is None
            assert view["created_at"] and view["started_at"] is None and view["finished_at"] is None
            assert view["retry_until"] is None

            # Same key + normalized request returns 200 original job without enqueueing again.
            windows_payload = {
                **payload,
                "input_path": str(base / "input" / "first.mp4").replace("/", "\\"),
                "output_dir": str(base / "output" / "first" / "v1").replace("/", "\\"),
            }
            replay = post_job(client, "key-first", windows_payload)
            assert replay.status_code == 200, replay.text
            assert replay.json() == {"job_id": job_id, "status": "queued"}
            assert env.service.stats()["queue_depth"] == 1

            conflict = post_job(client, "key-first", {**payload, "video_id": "different"})
            assert conflict.status_code == 409
            assert conflict.json()["error"]["code"] == "IDEMPOTENCY_CONFLICT"

            target_conflict = post_job(
                client,
                "key-other",
                {**payload, "video_id": "other", "output_dir": str(base / "output" / "first" / "v1").upper() if os.name == "nt" else payload["output_dir"]},
            )
            assert target_conflict.status_code == 409
            assert target_conflict.json()["error"]["code"] == "TARGET_CONFLICT"

            second = payload_for(base, "second")
            second_response = post_job(client, "key-second", second)
            assert second_response.status_code == 202, second_response.text

            # Queue full, but an idempotent replay still returns the original job.
            third = payload_for(base, "third")
            full = post_job(client, "key-third", third)
            assert full.status_code == 429
            assert full.json()["error"]["code"] == "QUEUE_FULL"
            assert post_job(client, "key-first", payload).status_code == 200

            # Cancelling a queued job frees a queue slot.
            cancelled = client.post(f"/api/v1/jobs/{job_id}/cancel", headers=AUTH)
            assert cancelled.status_code == 202
            assert cancelled.json()["status"] == "cancelled"
            assert env.publisher.prepare_calls == []
            third_retry = post_job(client, "key-third", third)
            assert third_retry.status_code == 202, third_retry.text


def test_ready_endpoint_authorization_and_missing_resources(monkeypatch):
    with worktree_tmp() as base:
        env = build_app(
            base,
            monkeypatch,
            idle=True,
            allow_source_clone=False,
            readiness_probe=lambda profile: {"ready": True, "missing": []},
        )
        with TestClient(env.app) as client:
            assert client.get("/api/v1/ready").status_code == 401
            assert client.get("/api/v1/ready", headers=AUTH).status_code == 422
            assert client.get("/api/v1/ready?profile=bogus", headers=AUTH).status_code == 422
            subs = client.get("/api/v1/ready?profile=subtitles_only", headers=AUTH)
            assert subs.status_code == 200 and subs.json()["ready"] is True
            dubbing = client.get("/api/v1/ready?profile=full_dubbing", headers=AUTH)
            assert dubbing.status_code == 503
            body = dubbing.json()
            assert body["ready"] is False
            assert any(item["resource"] == "source_clone_authorization" for item in body["missing"])
            assert "live-api-key-1" not in dubbing.text

            payload = payload_for(base, "dub", profile="full_dubbing")
            unauthorized = post_job(client, "key-dub", payload)
            assert unauthorized.status_code == 403
            assert unauthorized.json()["error"]["code"] == "AUTHORIZATION_REQUIRED"
            assert env.service.stats()["queue_depth"] == 0

    with worktree_tmp() as base:
        secret = "leak-me-secret-value"
        env = build_app(
            base,
            monkeypatch,
            idle=True,
            readiness_probe=lambda profile: {
                "ready": False,
                "missing": [{"resource": "whisper", "reason": f"Model missing (api_key={secret})"}],
            },
        )
        with TestClient(env.app) as client:
            ready = client.get("/api/v1/ready?profile=subtitles_only", headers=AUTH)
            assert ready.status_code == 503
            assert secret not in ready.text
            assert "REDACTED" in ready.text
            assert "apiKeyHint" not in ready.text
            payload = payload_for(base, "not-ready")
            response = post_job(client, "key-not-ready", payload)
            assert response.status_code == 503
            assert response.json()["error"]["code"] == "SERVICE_NOT_READY"
            assert secret not in response.text
            assert env.service.stats()["queue_depth"] == 0


def test_http_end_to_end_success_failure_retry_and_conflict_codes(monkeypatch):
    with worktree_tmp() as base:
        fake = FakeDag()
        fake.translate_failures = [None, AppError(503, "STAGE_FAILED", "temporary upstream failure")]
        env = build_app(base, monkeypatch, fake_dag=fake)
        with TestClient(env.app) as client:
            payload = payload_for(base, "ok")
            created = post_job(client, "key-ok", payload)
            assert created.status_code == 202, created.text
            job_id = created.json()["job_id"]
            final = wait_job(client, job_id, {"succeeded", "failed"})
            assert final["status"] == "succeeded", final
            assert final["stage"] == "published" and final["progress"] == 1 and final["attempt"] == 1
            assert final["error"] is None and final["retry_until"] is None
            expected_output = str((base / "output" / "ok" / "v1").resolve())
            assert final["result"] == {"output_dir": expected_output, "manifest": "result.json"}
            output_dir = base / "output" / "ok" / "v1"
            assert {p.name for p in output_dir.iterdir()} == {"final.mp4", "original.srt", "translated.srt", "result.json"}
            assert "live-api-key-1" not in json.dumps(final, ensure_ascii=False)

            assert client.post(f"/api/v1/jobs/{job_id}/cancel", headers=AUTH).status_code == 409
            assert client.post(f"/api/v1/jobs/{job_id}/retry", headers=AUTH).status_code == 409
            assert client.post("/api/v1/jobs/j_missing/cancel", headers=AUTH).status_code == 404
            assert client.post("/api/v1/jobs/j_missing/retry", headers=AUTH).status_code == 404

            failing_payload = payload_for(base, "retryable")
            failed_create = post_job(client, "key-retryable", failing_payload)
            assert failed_create.status_code == 202
            failed_id = failed_create.json()["job_id"]
            failed = wait_job(client, failed_id, {"failed", "succeeded"})
            assert failed["status"] == "failed"
            error = failed["error"]
            assert error["code"] == "STAGE_FAILED" and error["stage"] == "translate"
            assert error["retryable"] is True and isinstance(error["message"], str)
            assert "Traceback" not in error["message"]
            assert AUTH_TOKEN not in json.dumps(failed) and "live-api-key-1" not in json.dumps(failed)
            assert failed["result"] is None and failed["retry_until"].endswith("Z")
            assert client.post(f"/api/v1/jobs/{failed_id}/cancel", headers=AUTH).status_code == 409

            retried = client.post(f"/api/v1/jobs/{failed_id}/retry", headers=AUTH)
            assert retried.status_code == 202, retried.text
            assert retried.json()["job_id"] == failed_id
            assert retried.json()["status"] == "queued" and retried.json()["attempt"] == 2
            final_retry = wait_job(client, failed_id, {"succeeded", "failed"})
            assert final_retry["status"] == "succeeded", final_retry
            assert final_retry["attempt"] == 2


def test_instance_lock_misconfiguration_and_required_token(monkeypatch):
    with worktree_tmp() as base:
        for name in ("input", "output", "data", "config"):
            (base / name).mkdir()
        with pytest.raises(RootConfigError):
            create_headless_app(
                input_root=base / "input",
                output_root=base / "input" / "nested",
                data_dir=base / "data",
                config_dir=base / "config",
                auth_token="tok",
                publisher=FakePublisher(),
            )
        with pytest.raises(RootConfigError):
            create_headless_app(
                input_root=base / "input",
                output_root=base / "output",
                data_dir="relative/data",
                config_dir=base / "config",
                auth_token="tok",
                publisher=FakePublisher(),
            )
        monkeypatch.delenv("YOUDUB_AUTH_TOKEN", raising=False)
        with pytest.raises(ValueError):
            create_headless_app(
                input_root=base / "input",
                output_root=base / "output",
                data_dir=base / "data",
                config_dir=base / "config",
                auth_token=None,
                publisher=FakePublisher(),
            )

    with worktree_tmp() as base:
        env_one = build_app(base, monkeypatch, idle=True)
        env_two = build_app(base, monkeypatch, idle=True)
        with TestClient(env_one.app):
            with pytest.raises((InstanceLockError, RuntimeError)):
                with TestClient(env_two.app):
                    pass
        # The lock is released with the first instance's lifespan.
        with TestClient(env_two.app) as client:
            assert client.get("/api/health").status_code == 200


def test_cli_headless_entrypoint_selection_and_validation(monkeypatch, capsys):
    from backend.app.server import __main__ as entry

    with worktree_tmp() as base:
        for name in ("input", "output", "data", "config"):
            (base / name).mkdir()
        roots = [
            "--input-root", str(base / "input"),
            "--output-root", str(base / "output"),
            "--data-dir", str(base / "data"),
            "--config-dir", str(base / "config"),
        ]
        with pytest.raises(SystemExit) as excinfo:
            entry.main(["--headless", "--data-dir", str(base / "data")])
        assert excinfo.value.code == 2
        assert "input-root" in capsys.readouterr().err

        with pytest.raises(SystemExit) as excinfo:
            entry.main(["--headless", "--host", "0.0.0.0", *roots])
        assert excinfo.value.code == 2
        assert "127.0.0.1" in capsys.readouterr().err

        monkeypatch.delenv("YOUDUB_AUTH_TOKEN", raising=False)
        with pytest.raises(SystemExit) as excinfo:
            entry.main(["--headless", *roots])
        assert excinfo.value.code == 2

        # A valid headless invocation selects the dedicated factory (and never runs a server here).
        calls = {}

        def fake_create_headless(**kwargs):
            calls["headless"] = kwargs
            return object()

        def fake_create_app(**kwargs):
            calls["desktop"] = kwargs
            return object()

        monkeypatch.setenv("YOUDUB_AUTH_TOKEN", "cli-token-should-not-leak")
        monkeypatch.setattr(entry, "create_headless_app", fake_create_headless, raising=False)
        monkeypatch.setattr(entry, "create_app", fake_create_app)
        monkeypatch.setattr(entry.uvicorn.Server, "run", lambda self, *a, **k: None)
        assert entry.main(["--headless", "--allow-source-clone", *roots]) == 0
        assert "headless" in calls and "desktop" not in calls
        kwargs = calls["headless"]
        assert os.path.normcase(str(kwargs["input_root"])) == os.path.normcase(str(base / "input"))
        assert os.path.normcase(str(kwargs["output_root"])) == os.path.normcase(str(base / "output"))
        assert os.path.normcase(str(kwargs["data_dir"])) == os.path.normcase(str(base / "data"))
        assert os.path.normcase(str(kwargs["config_dir"])) == os.path.normcase(str(base / "config"))
        assert kwargs["allow_source_clone"] is True

        calls.clear()
        assert entry.main([]) == 0
        assert "desktop" in calls and "headless" not in calls
