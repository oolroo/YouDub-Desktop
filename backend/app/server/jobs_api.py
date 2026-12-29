"""Dedicated FastAPI application for the headless job service (P2 API surface).

This app is independent from the desktop ``create_app``: it never mounts
desktop routes, static assets, docs or OpenAPI, and it requires
``YOUDUB_AUTH_TOKEN`` with Authorization Bearer only.
"""

from __future__ import annotations

import asyncio
import hmac
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Callable

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import ValidationError
from starlette.exceptions import HTTPException as StarletteHTTPException

from ..v1.errors import AppError
from .dag import TaskRunner
from .db import Database
from .events import EventHub
from .job_paths import RootConfigError, validate_roots
from .job_profiles import JobRequest
from .job_runner import HeadlessJobService
from .job_store import JobStore
from .resources import APP_VERSION, ResourceManager
from .settings import SettingsStore, default_config_dir


def _validation_details(exc: ValidationError) -> list[dict[str, Any]]:
    details: list[dict[str, Any]] = []
    for error in exc.errors():
        details.append(
            {
                "loc": [str(part) for part in error.get("loc", ())],
                "msg": str(error.get("msg") or "Invalid value."),
                "type": str(error.get("type") or "value_error"),
            }
        )
    return details


def create_headless_app(
    *,
    input_root: str | Path,
    output_root: str | Path,
    data_dir: str | Path,
    config_dir: str | Path | None = None,
    auth_token: str | None = None,
    allow_source_clone: bool = False,
    authorization_check: Callable[[], Any] | None = None,
    publisher: Any = None,
    llm_transport: Any = None,
    readiness_probe: Callable[[str], Any] | None = None,
    clock: Callable[[], Any] | None = None,
    max_queued: int = 20,
    execution_timeout: float = 6 * 60 * 60,
    poll_interval: float = 0.05,
) -> FastAPI:
    """Create the dedicated headless app; invalid config fails at startup."""
    resolved_token = (auth_token if auth_token is not None else os.getenv("YOUDUB_AUTH_TOKEN", "")).strip()
    if not resolved_token:
        raise ValueError("YOUDUB_AUTH_TOKEN is required in headless mode.")
    resolved_config_dir = (
        Path(config_dir).expanduser() if config_dir is not None else default_config_dir()
    )
    roots = validate_roots(
        input_root=input_root,
        output_root=output_root,
        data_dir=data_dir,
        config_dir=resolved_config_dir,
    )

    settings = SettingsStore(config_dir=roots.config_dir)
    events = EventHub()
    db = Database()
    resources = ResourceManager(settings, events)
    runner = TaskRunner(db, settings, resources, events, llm_transport=llm_transport)
    store = JobStore(roots.data_dir / "jobs.sqlite")
    if authorization_check is None:
        allow = allow_source_clone is True
        authorization_check = lambda: allow
    service = HeadlessJobService(
        store=store,
        settings=settings,
        resources=resources,
        runner=runner,
        db=db,
        roots=roots,
        publisher=publisher,
        authorization_check=authorization_check,
        readiness_probe=readiness_probe,
        auth_token=resolved_token,
        clock=clock,
        max_queued=max_queued,
        execution_timeout=execution_timeout,
        poll_interval=poll_interval,
    )

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        events.bind_loop(asyncio.get_running_loop())
        service.open()
        try:
            try:
                # Re-check roots at startup (case aliases, links/junctions) before creating directories.
                validate_roots(
                    input_root=roots.input_root,
                    output_root=roots.output_root,
                    data_dir=roots.data_dir,
                    config_dir=roots.config_dir,
                )
                settings.configure_data_dir(str(roots.data_dir))
                try:
                    roots.output_root.mkdir(parents=True, exist_ok=True)
                except OSError as exc:
                    raise RootConfigError("output_root is not writable.") from exc
                db.open(roots.data_dir / "youdub.sqlite")
                db.mark_stale_tasks_failed()
                runner.ensure_seeded_templates()
                await service.start()
                yield
            finally:
                await service.stop()
        finally:
            db.close()

    app = FastAPI(
        title="YouDub Headless Jobs",
        version=APP_VERSION,
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        lifespan=lifespan,
    )

    app.state.settings = settings
    app.state.events = events
    app.state.db = db
    app.state.resources = resources
    app.state.runner = runner
    app.state.job_store = store
    app.state.jobs = service
    app.state.roots = roots
    app.state.auth_token = resolved_token

    @app.exception_handler(AppError)
    async def _handle_app_error(_request: Request, exc: AppError) -> JSONResponse:
        return JSONResponse(status_code=exc.status_code, content=exc.to_payload())

    @app.exception_handler(RequestValidationError)
    async def _handle_request_validation(_request: Request, exc: RequestValidationError) -> JSONResponse:
        details = [
            {
                "loc": [str(part) for part in error.get("loc", ())],
                "msg": str(error.get("msg") or "Invalid value."),
                "type": str(error.get("type") or "value_error"),
            }
            for error in exc.errors()
        ]
        return JSONResponse(
            status_code=422,
            content={
                "error": {
                    "code": "VALIDATION_ERROR",
                    "message": "Invalid request payload.",
                    "details": details,
                }
            },
        )

    @app.exception_handler(StarletteHTTPException)
    async def _handle_http_exception(_request: Request, exc: StarletteHTTPException) -> JSONResponse:
        code = "NOT_FOUND" if exc.status_code == 404 else f"HTTP_{exc.status_code}"
        message = "Not found." if exc.status_code == 404 else "Request failed."
        return JSONResponse(status_code=exc.status_code, content={"error": {"code": code, "message": message}})

    @app.exception_handler(Exception)
    async def _handle_unexpected(_request: Request, _exc: Exception) -> JSONResponse:
        return JSONResponse(
            status_code=500,
            content={"error": {"code": "INTERNAL_ERROR", "message": "Internal server error."}},
        )

    @app.middleware("http")
    async def _auth_middleware(request: Request, call_next: Any) -> Any:
        if request.method == "GET" and request.url.path == "/api/health":
            return await call_next(request)
        header = request.headers.get("authorization", "")
        scheme, _, credentials = header.partition(" ")
        candidate = credentials.strip()
        if scheme.lower() != "bearer" or not candidate or not hmac.compare_digest(candidate, resolved_token):
            return JSONResponse(
                status_code=401,
                content={"error": {"code": "UNAUTHORIZED", "message": "Invalid or missing bearer token."}},
            )
        return await call_next(request)

    @app.get("/api/health")
    async def health() -> dict[str, Any]:
        return {"ok": True, "version": APP_VERSION}

    @app.post("/api/v1/jobs")
    async def create_job(request: Request) -> JSONResponse:
        try:
            body = await request.json()
        except Exception as exc:
            raise AppError(422, "INVALID_JSON", "Request body must be valid JSON.") from exc
        try:
            payload = JobRequest.model_validate(body)
        except ValidationError as exc:
            raise AppError(
                422,
                "VALIDATION_ERROR",
                "Invalid request payload.",
                details=_validation_details(exc),
            ) from exc
        key = request.headers.get("idempotency-key", "")
        job, created = await service.submit(payload, key)
        return JSONResponse(
            status_code=202 if created else 200,
            content={"job_id": job["job_id"], "status": job["status"]},
        )

    @app.get("/api/v1/jobs/{job_id}")
    async def get_job(job_id: str) -> dict[str, Any]:
        return service.public_view(service.get(job_id))

    @app.post("/api/v1/jobs/{job_id}/cancel")
    async def cancel_job(job_id: str) -> JSONResponse:
        job = await service.cancel(job_id)
        return JSONResponse(status_code=202, content=service.public_view(job))

    @app.post("/api/v1/jobs/{job_id}/retry")
    async def retry_job(job_id: str) -> JSONResponse:
        job = await service.retry(job_id)
        return JSONResponse(status_code=202, content=service.public_view(job))

    @app.get("/api/v1/ready")
    async def ready(profile: str | None = None) -> JSONResponse:
        if profile is None or not profile.strip():
            raise AppError(422, "INVALID_PROFILE", "profile query parameter is required.")
        result = await service.check_readiness(profile)
        content = {**result, "checked_at": service._now_iso()}
        return JSONResponse(status_code=200 if result.get("ready") else 503, content=content)

    return app
