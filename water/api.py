"""A site's HTTP API on FastAPI, the web framework Healthy lists for WATER.

Same endpoints, checks and answers as the standard-library server in ``water/peer.py``: both
only parse the request and call ``SiteEndpoints``. What FastAPI adds is a typed, documented API:
open ``/docs`` on any running site to read and try every endpoint.

Request bodies are declared as strict Pydantic models (no type coercion: a version sent as the
string "1" is refused, not converted), and a malformed request gets a 400 with the reason, as on
the standard-library server. Message contents are then decoded by ``water/wire.py``, the one
place that decides what a message means.
"""

from __future__ import annotations

import socket
import threading
import time
from typing import Any

import uvicorn
from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field
from starlette.middleware.base import RequestResponseEndpoint
from starlette.responses import Response

from water.peer import MAX_BODY, SiteEndpoints
from water.workflows import CATALOG


class Envelope(BaseModel):
    """One message between sites. ``msg`` is decoded and checked by ``water/wire.py``."""

    model_config = ConfigDict(strict=True)

    v: int = Field(description="wire format version")
    src: str = Field(description="sending site; must be a known peer")
    dst: str = Field(description="receiving site; must be this site")
    sent_tick: int = Field(description="the sender's tick when it sent the message")
    msg: dict[str, Any] = Field(description="Telemetry, Offer or Result, tagged by 'kind'")


class SubmitRequest(BaseModel):
    """An operator asks this site to run one of its sample workflows."""

    model_config = ConfigDict(strict=True)

    workflow: str = Field(description=f"one of {sorted(CATALOG)}")
    privacy: str | None = Field(
        default=None,
        description="omit to use the workflow's own label; null submits it unlabelled",
    )


def _reply(result: tuple[int, Any]) -> JSONResponse:
    code, body = result
    return JSONResponse(status_code=code, content=body)


def create_app(ep: SiteEndpoints) -> FastAPI:
    app = FastAPI(
        title=f"WATER site: {ep.name}",
        description=(
            "One site of the WATER prototype federation. Sites talk only through this API; "
            "there is no coordinator."
        ),
        version="0.1",
    )

    @app.exception_handler(RequestValidationError)
    async def _malformed(request: Request, exc: RequestValidationError) -> JSONResponse:
        return JSONResponse(
            status_code=400,
            content={"error": "malformed request", "detail": jsonable_encoder(exc.errors())},
        )

    @app.middleware("http")
    async def _size_limit(request: Request, call_next: RequestResponseEndpoint) -> Response:
        if request.method == "POST":
            length = int(request.headers.get("content-length") or 0)
            if length <= 0 or length > MAX_BODY:
                return JSONResponse(status_code=400, content={"error": "missing or oversized body"})
        return await call_next(request)

    @app.get("/health", summary="Is this site up?")
    def health() -> JSONResponse:
        return _reply(ep.health())

    @app.get("/status", summary="What this site knows and has done so far")
    def status() -> JSONResponse:
        return _reply(ep.status())

    @app.post("/messages", summary="Federation messages from a peer (a batch of envelopes)")
    def messages(envelopes: list[Envelope]) -> JSONResponse:
        return _reply(ep.messages([e.model_dump() for e in envelopes]))

    @app.post("/submit", summary="Submit one sample workflow at this site")
    def submit(req: SubmitRequest) -> JSONResponse:
        return _reply(ep.submit(req.model_dump(exclude_unset=True)))

    return app


class FastAPIFrontend:
    """Serves ``create_app`` with uvicorn in a background thread, on a socket bound up front so
    the real port is known even when 0 (any free port) was asked for."""

    kind = "fastapi"

    def __init__(self, ep: SiteEndpoints, host: str, port: int) -> None:
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind((host, port))
        # Listen now, as the standard-library server does when it is created: a client that
        # connects before uvicorn has started then waits in the backlog instead of being refused.
        self._sock.listen(128)
        self.port: int = self._sock.getsockname()[1]
        config = uvicorn.Config(create_app(ep), log_level="warning", access_log=False)
        self._server = uvicorn.Server(config)
        self._thread = threading.Thread(
            target=self._server.run, kwargs={"sockets": [self._sock]}, name="http", daemon=True
        )

    def start(self) -> None:
        self._thread.start()
        deadline = time.time() + 10.0
        while not self._server.started and self._thread.is_alive() and time.time() < deadline:
            time.sleep(0.01)
        if not self._server.started:
            raise RuntimeError("the FastAPI server did not start")

    def stop(self) -> None:
        self._server.should_exit = True
        if self._thread.is_alive():
            self._thread.join(timeout=5.0)
        self._sock.close()
