"""CLI entry point for launching the YouDub FastAPI server."""

from __future__ import annotations

import argparse
import ipaddress
import os
from pathlib import Path

import uvicorn

from .api import create_app
from .jobs_api import create_headless_app


def _is_loopback_host(host: str) -> bool:
    value = (host or "").strip().lower()
    if value == "localhost":
        return True
    try:
        return ipaddress.ip_address(value).is_loopback
    except ValueError:
        return False


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="YouDub FastAPI runtime backend")
    parser.add_argument("--host", default=os.getenv("YOUDUB_HOST", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=int(os.getenv("YOUDUB_PORT", "8765")))
    parser.add_argument("--config-dir", type=Path, default=None)
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--web-dist", type=Path, default=None)
    # Explicit opt-in headless mode. Desktop mode never requires or uses these.
    parser.add_argument("--headless", action="store_true")
    parser.add_argument("--input-root", type=Path, default=None)
    parser.add_argument("--output-root", type=Path, default=None)
    parser.add_argument("--allow-source-clone", action="store_true")
    args = parser.parse_args(argv)

    if args.headless:
        missing = [
            flag
            for flag, value in (
                ("--input-root", args.input_root),
                ("--output-root", args.output_root),
                ("--data-dir", args.data_dir),
            )
            if value is None
        ]
        if missing:
            parser.error("--headless requires explicit " + ", ".join(missing) + ".")
        if not _is_loopback_host(args.host):
            parser.error("--headless only listens on loopback hosts (for example 127.0.0.1).")
        try:
            app = create_headless_app(
                config_dir=args.config_dir,
                data_dir=args.data_dir,
                input_root=args.input_root,
                output_root=args.output_root,
                allow_source_clone=args.allow_source_clone,
            )
        except (ValueError, OSError) as exc:
            parser.error(str(exc))
        config = uvicorn.Config(app, host=args.host, port=args.port, log_level="warning")
        server = uvicorn.Server(config)
        state = getattr(app, "state", None)
        if state is not None:
            state.request_shutdown = lambda: setattr(server, "should_exit", True)
        server.run()
        return 0

    if args.data_dir is not None:
        os.environ["YOUDUB_DATA_DIR"] = str(args.data_dir.expanduser().resolve())
    if args.config_dir is not None:
        os.environ["YOUDUB_CONFIG_DIR"] = str(args.config_dir.expanduser().resolve())

    app = create_app(config_dir=args.config_dir, web_dist=args.web_dist)
    config = uvicorn.Config(app, host=args.host, port=args.port, log_level="warning")
    server = uvicorn.Server(config)
    state = getattr(app, "state", None)
    if state is not None:
        state.request_shutdown = lambda: setattr(server, "should_exit", True)
    server.run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
