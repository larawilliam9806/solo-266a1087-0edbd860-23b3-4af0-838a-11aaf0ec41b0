"""FastAPI service: serve object byte ranges from the 2+1 XOR stripe store.

Endpoints
---------
GET  /healthz                                         liveness / readiness hint
GET  /                                                service info
GET  /api/v1/objects/{object_id}/meta                 manifest geometry/hashes
GET  /api/v1/objects/{object_id}/range?offset=&length=  raw object bytes
GET  /range?offset=&length=                           alias for the configured
                                                      (single) object
POST /api/v1/objects/{object_id}/restripe             re-encode the object at
                                                      a new stripe width

The range endpoint touches only the stripes covered by ``[offset,
offset+length)``.  Every returned byte comes from a slice whose SHA-256
matches the manifest -- either fetched directly or reconstructed from the
other two slices and digest-checked.  If any covered stripe cannot be made
trustworthy the call fails with HTTP 502 and names the blocked stripes; no
partial object bytes are returned.

Restripe
--------
``POST .../restripe`` with body ``{"stripe_data_bytes": <positive even>}``
rebuilds the object from the current verified slices, re-encodes it as
2+1 XOR stripes at the new width and atomically switches the manifest.
Reads in progress finish on the old layout; the commit waits for them and
new reads afterwards use the new width (as does ``/meta`` and any restart,
since ``manifest.json`` on disk is the single pointer to the active
layout).  If the object cannot be reconstructed, the write fails, or the
process stops before the switch, the old layout keeps serving reads.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from pathlib import Path
from typing import Any

import httpx
from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse, Response

from .config import Settings
from .layout_store import CommitWaitTimeout, LayoutStore
from .manifest import Manifest, fetch_manifest
from .recovery import StripeRecovery, recover_stripe
from .restripe import (
    InvalidStripeWidth,
    RestripeError,
    discard_staging,
    gc_unreferenced_layouts,
    run_restripe,
    validate_new_width,
)
from .source_client import ShardSourceClient
from .stripe import RangeError, resolve_end, stripe_spans

logger = logging.getLogger("archive-recovery")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)


def _error(status_code: int, body: dict[str, Any]) -> JSONResponse:
    return JSONResponse(status_code=status_code, content=body)


def _object_dir(settings: Settings, object_id: str) -> Path:
    return Path(settings.data_dir) / "objects" / object_id


@contextlib.asynccontextmanager
async def lifespan(app: FastAPI):
    settings = Settings.from_env()
    app.state.settings = settings
    store = LayoutStore()
    app.state.layouts = store
    app.state.restripe_lock = asyncio.Lock()
    source = ShardSourceClient(settings.shard_base_url, settings.shard_timeout_seconds)
    app.state.source = source

    # A restripe interrupted before its commit leaves a staging directory
    # and/or an unreferenced layouts/<gen>/ directory behind; no manifest
    # ever references them, so drop them best-effort.
    object_id = settings.manifest_url.rstrip("/").rsplit("/", 1)[-1]
    try:
        object_dir = _object_dir(settings, object_id)
        discard_staging(object_dir)
        gc_unreferenced_layouts(object_dir)
    except Exception as exc:  # noqa: BLE001 - startup cleanup must not crash
        logger.warning("could not clean stale restripe artifacts: %s", exc)

    # The shard source (and its seed step) may still be starting; wait for
    # the manifest instead of crashing the API container.
    async with httpx.AsyncClient(timeout=10.0) as manifest_client:
        for attempt in range(1, settings.manifest_retries + 1):
            try:
                manifest = await fetch_manifest(settings.manifest_url, manifest_client)
                store.set_initial(manifest)
                logger.info(
                    "manifest loaded for %s: %d stripes, slice_bytes=%d, "
                    "stripe_data_bytes=%d (source=%s)",
                    manifest.object_id,
                    manifest.stripe_count,
                    manifest.slice_bytes,
                    manifest.stripe_data_bytes,
                    settings.shard_base_url,
                )
                break
            except Exception as exc:  # noqa: BLE001 - startup retry boundary
                if attempt == 1 or attempt % 5 == 0:
                    logger.warning(
                        "manifest fetch attempt %d/%d failed: %s: %s",
                        attempt,
                        settings.manifest_retries,
                        type(exc).__name__,
                        exc,
                    )
                await asyncio.sleep(1.0)

    if store.current() is None:
        logger.error(
            "could not load manifest from %s after %d attempts; "
            "range requests will return 503",
            settings.manifest_url,
            settings.manifest_retries,
        )

    try:
        yield
    finally:
        await source.aclose()


async def serve_range(
    app: FastAPI, object_id: str, offset: int, length: int
) -> Response:
    """Core range-serving logic shared by the canonical and alias routes."""
    settings: Settings = app.state.settings
    store: LayoutStore = app.state.layouts

    # Hold a read slot for the whole request: the manifest snapshot below
    # is the single layout this request uses, and a restripe commit waits
    # for the slot to be released before flipping the on-disk pointer.
    async with store.read() as manifest:
        if manifest is None:
            return _error(
                503,
                {
                    "error": "manifest_unavailable",
                    "message": "The manifest could not be loaded from the shard source.",
                },
            )
        if object_id != manifest.object_id:
            return _error(
                404,
                {
                    "error": "unknown_object",
                    "object_id": object_id,
                    "known_object_id": manifest.object_id,
                },
            )
        if length > settings.max_range_bytes:
            return _error(
                413,
                {
                    "error": "range_too_large",
                    "length": length,
                    "max_length": settings.max_range_bytes,
                },
            )

        try:
            end = resolve_end(offset, length, manifest.object_size)
        except RangeError as exc:
            return _error(
                416,
                {
                    "error": "range_not_satisfiable",
                    "detail": str(exc),
                    "object_id": object_id,
                    "object_size": manifest.object_size,
                    "offset": offset,
                    "length": length,
                },
            )

        clamped = end < offset + length
        spans = stripe_spans(offset, end, manifest.stripe_data_bytes)

        logger.info(
            "range object=%s offset=%d length=%d end=%d stripes=%s",
            object_id,
            offset,
            length,
            end,
            [s.stripe for s in spans],
        )

        results: list[StripeRecovery] = await asyncio.gather(
            *(recover_stripe(app.state.source, manifest, span) for span in spans)
        )

        blocked = [r for r in results if not r.ok]
        if blocked:
            logger.warning(
                "range blocked object=%s offset=%d length=%d stripes=%s",
                object_id,
                offset,
                length,
                [r.stripe for r in blocked],
            )
            return _error(
                502,
                {
                    "error": "stripe_blocked",
                    "message": (
                        "The requested segment could not be fully verified and "
                        "recovered; no object bytes are returned."
                    ),
                    "object_id": object_id,
                    "offset": offset,
                    "requested_length": length,
                    "served_end": end,
                    "object_size": manifest.object_size,
                    "stripes_accessed": [r.stripe for r in results],
                    "blocked_stripes": [r.to_blocked_dict() for r in blocked],
                    "recovered_stripes": [
                        r.stripe for r in results if r.recovered_slices
                    ],
                },
            )

        body = b"".join(r.segment or b"" for r in results)
        recovered = [r.stripe for r in results if r.recovered_slices]
        headers = {
            "Content-Type": "application/octet-stream",
            "Content-Length": str(len(body)),
            "Cache-Control": "no-store",
            "X-Object-Id": object_id,
            "X-Offset": str(offset),
            "X-Length": str(len(body)),
            "X-Requested-Length": str(length),
            "X-Object-Size": str(manifest.object_size),
            "X-Stripe-Data-Bytes": str(manifest.stripe_data_bytes),
            "X-Layout-Generation": str(manifest.raw.get("layout_generation", 1)),
            "X-Stripes-Accessed": ",".join(str(r.stripe) for r in results),
            "X-Recovered-Stripes": ",".join(str(s) for s in recovered)
            if recovered
            else "none",
            "X-Verification": "sha256-slice-manifest",
        }
        if clamped:
            headers["X-Range-Clamped"] = "true"
        return Response(content=body, headers=headers)


def create_app() -> FastAPI:
    app = FastAPI(
        title="Archive Range Recovery API",
        version="1.1.0",
        description=(
            "Offset/length object reads over 2-data + 1-XOR-parity stripes "
            "with manifest SHA-256 verification, automatic reconstruction "
            "and online re-striping to a new stripe width."
        ),
        lifespan=lifespan,
    )

    @app.get("/", tags=["meta"])
    async def root() -> dict[str, Any]:
        manifest: Manifest | None = app.state.layouts.current()
        return {
            "service": "archive-range-recovery-api",
            "version": app.version,
            "docs": "/docs",
            "endpoints": [
                "/healthz",
                "/range?offset=0&length=1024",
                "/api/v1/objects/{object_id}/meta",
                "/api/v1/objects/{object_id}/range?offset=0&length=1024",
                "POST /api/v1/objects/{object_id}/restripe",
            ],
            "manifest_loaded": manifest is not None,
            "object_id": manifest.object_id if manifest else None,
        }

    @app.get("/healthz", tags=["meta"])
    async def healthz() -> dict[str, Any]:
        manifest: Manifest | None = app.state.layouts.current()
        return {
            "status": "ok",
            "service": "archive-range-recovery-api",
            "manifest_loaded": manifest is not None,
            "object_id": manifest.object_id if manifest else None,
        }

    @app.get("/api/v1/objects/{object_id}/meta", tags=["objects"])
    async def object_meta(object_id: str) -> JSONResponse:
        manifest: Manifest | None = app.state.layouts.current()
        if manifest is None:
            return _error(
                503,
                {
                    "error": "manifest_unavailable",
                    "message": "The manifest could not be loaded from the shard source.",
                },
            )
        if object_id != manifest.object_id:
            return _error(
                404,
                {
                    "error": "unknown_object",
                    "object_id": object_id,
                    "known_object_id": manifest.object_id,
                },
            )
        return JSONResponse(
            content={
                "object_id": manifest.object_id,
                "encoding": manifest.encoding,
                "object_size": manifest.object_size,
                "object_sha256": manifest.object_sha256,
                "stripe_data_bytes": manifest.stripe_data_bytes,
                "slice_bytes": manifest.slice_bytes,
                "stripe_count": manifest.stripe_count,
                "layout_generation": manifest.raw.get("layout_generation", 1),
                "layout_dir": manifest.raw.get("layout_dir", ""),
                "restripe_in_progress": app.state.restripe_lock.locked(),
                "stripes": [
                    {
                        "stripe": stripe,
                        "slices": {
                            sid: manifest.expected_sha(stripe, sid)
                            for sid in ("a", "b", "p")
                        },
                    }
                    for stripe in range(manifest.stripe_count)
                ],
            }
        )

    range_responses = {
        200: {
            "content": {
                "application/octet-stream": {
                    "schema": {"type": "string", "format": "binary"}
                }
            }
        },
        416: {"description": "Range outside the object"},
        502: {"description": "One or more covered stripes are unrecoverable"},
        503: {"description": "Manifest unavailable"},
    }

    @app.get(
        "/api/v1/objects/{object_id}/range",
        tags=["objects"],
        summary="Read a byte range of the object with stripe recovery",
        responses=range_responses,
    )
    async def read_object_range(
        object_id: str,
        offset: int = Query(0, ge=0, description="Byte offset into the object"),
        length: int = Query(..., ge=1, description="Number of bytes to read"),
    ) -> Response:
        return await serve_range(app, object_id, offset, length)

    @app.get(
        "/range",
        tags=["objects"],
        summary="Convenience alias: read a range of the configured object",
        responses=range_responses,
    )
    async def read_range_alias(
        offset: int = Query(0, ge=0),
        length: int = Query(..., ge=1),
    ) -> Response:
        manifest: Manifest | None = app.state.layouts.current()
        if manifest is None:
            return _error(
                503,
                {
                    "error": "manifest_unavailable",
                    "message": "The manifest could not be loaded from the shard source.",
                },
            )
        return await serve_range(app, manifest.object_id, offset, length)

    @app.post(
        "/api/v1/objects/{object_id}/restripe",
        tags=["objects"],
        summary="Re-encode the object at a new stripe width (2+1 XOR)",
        responses={
            200: {"description": "Layout switched (or already at that width)"},
            409: {"description": "Another restripe is already running"},
            422: {"description": "stripe_data_bytes is not a positive even int"},
            502: {"description": "Original object could not be reconstructed"},
            500: {"description": "Writing the new layout failed"},
            503: {"description": "Restripe unavailable / commit wait timed out"},
        },
    )
    async def restripe_object(object_id: str, request: Request) -> JSONResponse:
        settings: Settings = app.state.settings
        store: LayoutStore = app.state.layouts
        manifest = store.current()
        if manifest is None:
            return _error(
                503,
                {
                    "error": "manifest_unavailable",
                    "message": "The manifest could not be loaded from the shard source.",
                },
            )
        if object_id != manifest.object_id:
            return _error(
                404,
                {
                    "error": "unknown_object",
                    "object_id": object_id,
                    "known_object_id": manifest.object_id,
                },
            )

        try:
            body = await request.json()
        except Exception:  # noqa: BLE001 - any JSON parse failure -> 422
            body = None
        new_width_raw = body.get("stripe_data_bytes") if isinstance(body, dict) else None
        try:
            new_width = validate_new_width(
                new_width_raw,
                max_stripe_data_bytes=settings.restripe_max_stripe_data_bytes,
                max_stripe_count=settings.restripe_max_stripe_count,
                object_size=manifest.object_size,
            )
        except InvalidStripeWidth as exc:
            return _error(exc.status_code, exc.to_body())

        if new_width == manifest.stripe_data_bytes:
            return JSONResponse(
                content={
                    "ok": True,
                    "changed": False,
                    "message": "object already uses this stripe width",
                    "object_id": manifest.object_id,
                    "stripe_data_bytes": manifest.stripe_data_bytes,
                    "slice_bytes": manifest.slice_bytes,
                    "stripe_count": manifest.stripe_count,
                }
            )

        lock: asyncio.Lock = app.state.restripe_lock
        if lock.locked():
            return _error(
                409,
                {
                    "error": "restripe_in_progress",
                    "message": "another restripe is already running for this object",
                    "object_id": object_id,
                },
            )

        async with lock:
            started = time.monotonic()
            logger.info(
                "restripe start object=%s width %d -> %d",
                object_id,
                manifest.stripe_data_bytes,
                new_width,
            )
            try:
                result = await run_restripe(
                    source=app.state.source,
                    store=store,
                    object_dir=_object_dir(settings, object_id),
                    new_width=new_width,
                    fetch_concurrency=settings.restripe_fetch_concurrency,
                    commit_wait_seconds=settings.restripe_commit_wait_seconds,
                    pause_after_stage_seconds=settings.restripe_pause_after_stage_seconds,
                )
            except CommitWaitTimeout as exc:
                logger.warning("restripe commit wait timed out: %s", exc)
                return _error(
                    503,
                    {
                        "error": "restripe_commit_timeout",
                        "message": str(exc),
                        "hint": "in-flight reads kept the old layout; retry later",
                    },
                )
            except RestripeError as exc:
                logger.warning(
                    "restripe failed object=%s: %s", object_id, exc.message
                )
                return _error(exc.status_code, exc.to_body())

            logger.info(
                "restripe committed object=%s width=%d stripes=%d in %.1fs",
                object_id,
                new_width,
                result["stripe_count"],
                time.monotonic() - started,
            )
            return JSONResponse(content=result)

    return app


app = create_app()
