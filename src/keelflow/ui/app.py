"""HTTP server for the operator console: JSON API under /api/* plus the
static React build. Stdlib only — same posture as `keelflow admin`:
no auth, bind locally or front it with your own gateway. This is a
dev/ops console, not a production-exposed surface (docs/ui.md).

Routing mirrors UiContractService one-to-one:

    GET /api/definitions[?kind=workflow|state-machine]
    GET /api/definitions/{kind}/{name}
    GET /api/runs[?workflow&status&outcome&search&limit&cursor]
    GET /api/runs/{run_id}
    GET /api/entities/search[?type&q&limit]
    GET /api/entities/{type}/{id}

Everything else falls through to static files, with SPA fallback to
index.html for client-side routes.
"""
from __future__ import annotations

import asyncio
import json
import mimetypes
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

from ..contract.service import UiContractService
from .api import (
    ApiError,
    api_definition_detail,
    api_definitions,
    api_entities_search,
    api_entity_detail,
    api_run_detail,
    api_runs,
    error_body,
)

STATIC_DIR = Path(__file__).parent / "static"

# loop dedicated to the server thread — handlers schedule coroutines
# onto it from worker threads and block on the future. psycopg async
# connections are created per-request inside the loop, so nothing
# crosses thread boundaries.


class KeelflowHTTPServer(ThreadingHTTPServer):
    """ThreadingHTTPServer carrying the console's asyncio loop and its
    owner thread, so `serve` can start/stop them with the server."""

    _keelflow_loop: asyncio.AbstractEventLoop
    _keelflow_loop_thread: threading.Thread


def make_server(
    contract: UiContractService,
    storage,
    host: str = "127.0.0.1",
    port: int = 8420,
    actor_id: str = "console-operator",
) -> KeelflowHTTPServer:
    loop = asyncio.new_event_loop()
    loop_thread = threading.Thread(target=loop.run_forever, daemon=True)

    from ..sdk import Actor, JobContext

    def op_ctx() -> JobContext:
        # the console's operator identity — no-auth posture means this
        # is a deployment-level statement, not a login. Audit trails
        # record it faithfully as an operator action.
        return JobContext(actor=Actor.user(actor_id))

    async def _with_uow(fn, *args):
        session = await storage.connect()
        try:
            async with session.begin() as uow:
                return await fn(contract, uow, *args)
        finally:
            await session.close()

    def run_async(fn, *args) -> Any:
        fut = asyncio.run_coroutine_threadsafe(_with_uow(fn, *args), loop)
        return fut.result(timeout=30)

    class H(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        # ── helpers ──────────────────────────────────────────────

        def _send_json(self, body: Any, status: int = 200):
            data = json.dumps(body, default=str).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _send_file(self, path: Path):
            try:
                data = path.read_bytes()
            except OSError:
                return self._send_json(
                    error_body("not-found", "asset not found"), 404)
            ctype = mimetypes.guess_type(str(path))[0] or "application/octet-stream"
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        # ── routing ──────────────────────────────────────────────

        def do_GET(self):
            p = urlparse(self.path)
            path, qs = p.path, parse_qs(p.query)
            try:
                if path.startswith("/api/"):
                    return self._api(path, qs)
                return self._static(path)
            except ApiError as exc:
                return self._send_json(error_body(exc.code, str(exc)),
                                       exc.status)
            except Exception as exc:  # noqa: BLE001 — boundary: never 500-opaque
                return self._send_json(
                    error_body("internal", f"{type(exc).__name__}: {exc}"),
                    500)

        def do_POST(self):
            from .api import api_resume_run, api_resume_step

            p = urlparse(self.path)
            path, qs = p.path, parse_qs(p.query)
            try:
                if not path.startswith("/api/"):
                    return self._send_json(
                        error_body("not-found", "no such endpoint"), 404)
                seg = [unquote(s) for s in path.split("/") if s][1:]
                if len(seg) == 3 and seg[0] == "runs" and seg[2] == "resume":
                    body, status = run_async(
                        api_resume_run, qs, seg[1], op_ctx())
                    return self._send_json(body, status)
                if (len(seg) == 5 and seg[0] == "runs"
                        and seg[2] == "steps" and seg[4] == "resume"):
                    body, status = run_async(
                        api_resume_step, qs, seg[1], seg[3], op_ctx())
                    return self._send_json(body, status)
                return self._send_json(
                    error_body("not-found", f"no such endpoint: {path}"), 404)
            except ApiError as exc:
                return self._send_json(error_body(exc.code, str(exc)),
                                       exc.status)
            except Exception as exc:  # noqa: BLE001
                return self._send_json(
                    error_body("internal", f"{type(exc).__name__}: {exc}"),
                    500)

        def _api(self, path: str, qs):
            seg = [unquote(s) for s in path.split("/") if s][1:]  # drop 'api'
            if seg == ["definitions"]:
                body, status = run_async(api_definitions, qs)
                return self._send_json(body, status)
            if len(seg) == 3 and seg[0] == "definitions":
                body, status = run_async(
                    api_definition_detail, qs, seg[1], seg[2])
                return self._send_json(body, status)
            if seg == ["runs"]:
                body, status = run_async(api_runs, qs)
                return self._send_json(body, status)
            if len(seg) == 2 and seg[0] == "runs":
                body, status = run_async(api_run_detail, qs, seg[1])
                return self._send_json(body, status)
            if seg == ["entities", "search"]:
                body, status = run_async(api_entities_search, qs)
                return self._send_json(body, status)
            if len(seg) == 4 and seg[0] == "entities" and seg[3] == "history":
                from .api import api_entity_history
                body, status = run_async(
                    api_entity_history, qs, seg[1], seg[2])
                return self._send_json(body, status)
            if len(seg) == 3 and seg[0] == "entities":
                body, status = run_async(api_entity_detail, qs, seg[1], seg[2])
                return self._send_json(body, status)
            return self._send_json(
                error_body("not-found", f"no such endpoint: {path}"), 404)

        def _static(self, path: str):
            if not STATIC_DIR.is_dir():
                if path in ("/", ""):
                    self.send_response(200)
                    self.send_header("Content-Type", "text/plain; charset=utf-8")
                    msg = ("keelflow operator console API is running, but no"
                           " UI build is present (src/keelflow/ui/static"
                           " missing). Build the React client"
                           " (src/keelflow-ui) or consume /api/* directly.\n")
                    self.send_header("Content-Length", str(len(msg.encode())))
                    self.end_headers()
                    self.wfile.write(msg.encode())
                    return
                return self._send_json(
                    error_body("not-found", "no UI build present"), 404)
            rel = path.lstrip("/") or "index.html"
            target = (STATIC_DIR / rel).resolve()
            # containment: never serve outside static/
            if not str(target).startswith(str(STATIC_DIR.resolve())):
                return self._send_json(error_body("forbidden", "nope"), 403)
            if target.is_file():
                return self._send_file(target)
            # SPA fallback: client-side routes render index.html
            index = STATIC_DIR / "index.html"
            if index.is_file():
                return self._send_file(index)
            return self._send_json(error_body("not-found", "not found"), 404)

    server = KeelflowHTTPServer((host, port), H)
    server._keelflow_loop = loop
    server._keelflow_loop_thread = loop_thread
    return server


def serve(contract: UiContractService, storage,
          host: str = "127.0.0.1", port: int = 8420,
          actor_id: str = "console-operator") -> None:
    """Blocking serve — Ctrl+C to stop. Used by `keelflow serve --ui`."""
    server = make_server(contract, storage, host, port, actor_id=actor_id)
    server._keelflow_loop_thread.start()
    print(f"keelflow operator console on http://{host}:{port}"
          " — NO AUTH: localhost/ops-network use only")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server._keelflow_loop.call_soon_threadsafe(
            server._keelflow_loop.stop)
        server.server_close()
