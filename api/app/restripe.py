"""Re-stripe an object to a new stripe width (2 data + 1 XOR parity slices).

Flow of a restripe request (see ``api/app/main.py`` for the HTTP wiring):

1. ``validate_new_width`` -- the requested width must be a positive even
   number of bytes (two equal data slices) and stay within configured
   sanity limits.
2. ``reconstruct_object`` -- rebuild the original object bytes from the
   *current* slices, verifying every slice against the manifest SHA-256
   (reconstructing a slice from the other two when needed) and finally
   checking the whole-object digest.  If any stripe is unrecoverable the
   restripe fails with 502 and nothing on disk is touched.
3. ``build_restriped_layout`` -- re-encode the object at the new width in
   the same ``xor-2data+1parity`` format and build the new manifest.  The
   object id, object bytes (``object_size`` / ``object_sha256``) are
   preserved.
4. ``stage_layout`` -- write the new slices + manifest into a staging
   directory and atomically rename it to ``layouts/<generation>/``.  A
   crash or write failure here leaves the active layout untouched.
5. ``commit_manifest`` -- atomically replace ``manifest.json`` (write temp
   file + ``os.replace``).  This single rename is the switch: before it,
   every reader (and every restart) sees the old layout; after it, they
   see the new one.  Called from :class:`~app.layout_store.LayoutStore`
   only after in-flight reads have drained.
6. ``cleanup_layout`` -- best-effort removal of the superseded layout
   directory once the commit has succeeded.

On-disk layout under ``objects/<object_id>/``::

    manifest.json                 # active manifest; "layout_dir" points at
                                  # the active layout (absent => "stripes/")
    stripes/                      # generation-1 layout written by seed.py
    layouts/000002/stripes/...    # layout produced by the first restripe
    layouts/000002/manifest.json  # audit copy of that generation's manifest
    .restripe-staging/            # transient; never referenced by a manifest
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import shutil
import time
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Any

from .manifest import Manifest, parse_manifest
from .recovery import StripeRecovery, recover_stripe
from .source_client import ShardSourceClient
from .stripe import ENCODING_NAME, SLICE_IDS, StripeSpan, encode_stripe, sha256_hex

logger = logging.getLogger("archive-recovery")

STAGING_DIR_NAME = ".restripe-staging"
DEFAULT_LAYOUT_DIR = ""  # manifest without "layout_dir" => <object>/stripes/


# --------------------------------------------------------------------------
# errors


class RestripeError(Exception):
    """Base class for restripe failures; maps to an HTTP error body."""

    status_code = 500
    code = "restripe_failed"

    def __init__(self, message: str, **extra: Any) -> None:
        super().__init__(message)
        self.message = message
        self.extra = extra

    def to_body(self) -> dict[str, Any]:
        return {"error": self.code, "message": self.message, **self.extra}


class InvalidStripeWidth(RestripeError):
    status_code = 422
    code = "invalid_stripe_width"


class RestripeUnavailable(RestripeError):
    status_code = 503
    code = "restripe_unavailable"


class RestripeBlocked(RestripeError):
    status_code = 502
    code = "restripe_source_blocked"


class RestripeWriteError(RestripeError):
    status_code = 500
    code = "restripe_write_failed"


class RestripeCommitTimeout(RestripeError):
    status_code = 503
    code = "restripe_commit_timeout"


# --------------------------------------------------------------------------
# validation


def validate_new_width(
    value: Any,
    *,
    max_stripe_data_bytes: int,
    max_stripe_count: int,
    object_size: int,
) -> int:
    """Validate the requested stripe width (bytes, positive even)."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise InvalidStripeWidth(
            "stripe_data_bytes must be an integer number of bytes, "
            f"got {value!r}",
            stripe_data_bytes=value,
        )
    if value <= 0 or value % 2 != 0:
        raise InvalidStripeWidth(
            "stripe_data_bytes must be a positive even number of bytes "
            f"(two equal data slices), got {value}",
            stripe_data_bytes=value,
        )
    if value > max_stripe_data_bytes:
        raise InvalidStripeWidth(
            f"stripe_data_bytes {value} exceeds the configured maximum "
            f"{max_stripe_data_bytes}",
            stripe_data_bytes=value,
            max_stripe_data_bytes=max_stripe_data_bytes,
        )
    stripe_count = -(-object_size // value)  # ceil
    if stripe_count > max_stripe_count:
        raise InvalidStripeWidth(
            f"width {value} would produce {stripe_count} stripes, above the "
            f"configured maximum {max_stripe_count}",
            stripe_data_bytes=value,
            max_stripe_count=max_stripe_count,
        )
    return value


def validate_layout_dir(layout_dir: str) -> str:
    """Guard against path escapes in a manifest's ``layout_dir`` field."""
    if layout_dir == DEFAULT_LAYOUT_DIR:
        return layout_dir
    parts = layout_dir.split("/")
    if (
        PurePosixPath(layout_dir).is_absolute()
        or any(part in ("", ".", "..") for part in parts)
    ):
        raise ValueError(f"unsafe layout_dir in manifest: {layout_dir!r}")
    return layout_dir


def layout_dir_of(manifest: Manifest) -> str:
    """The layout directory referenced by a manifest ("" = legacy stripes/)."""
    raw = manifest.raw.get("layout_dir", DEFAULT_LAYOUT_DIR)
    if not isinstance(raw, str):
        raise ValueError(f"layout_dir must be a string, got {raw!r}")
    return validate_layout_dir(raw)


def layout_generation_of(manifest: Manifest) -> int:
    raw = manifest.raw.get("layout_generation", 1)
    try:
        generation = int(raw)
    except (TypeError, ValueError):
        return 1
    return max(generation, 1)


# --------------------------------------------------------------------------
# step 2: rebuild the original object from the current slices


async def reconstruct_object(
    source: ShardSourceClient,
    manifest: Manifest,
    *,
    concurrency: int = 16,
) -> bytes:
    """Rebuild the full object bytes from verified slices.

    Every stripe is fetched through the normal recovery path (per-slice
    SHA-256 against the manifest, XOR reconstruction from the other two
    slices when one is bad).  The concatenated bytes must match the
    manifest's ``object_sha256`` (when present).
    """
    semaphore = asyncio.Semaphore(max(1, concurrency))

    async def run(span: StripeSpan) -> StripeRecovery:
        async with semaphore:
            return await recover_stripe(source, manifest, span)

    spans = []
    for stripe in range(manifest.stripe_count):
        base = stripe * manifest.stripe_data_bytes
        hi = min(manifest.stripe_data_bytes, manifest.object_size - base)
        spans.append(StripeSpan(stripe=stripe, lo=0, hi=hi))

    results = await asyncio.gather(*(run(span) for span in spans))
    blocked = [r for r in results if not r.ok]
    if blocked:
        raise RestripeBlocked(
            "the original object could not be reconstructed from the "
            "current slices; the active layout is unchanged",
            blocked_stripes=[r.to_blocked_dict() for r in blocked],
            stripes_accessed=[r.stripe for r in results],
        )

    object_bytes = b"".join(r.segment or b"" for r in results)
    if len(object_bytes) != manifest.object_size:
        raise RestripeBlocked(
            f"reconstructed {len(object_bytes)} bytes but manifest "
            f"object_size={manifest.object_size}; layout unchanged"
        )
    if manifest.object_sha256:
        digest = hashlib.sha256(object_bytes).hexdigest()
        if digest != manifest.object_sha256:
            raise RestripeBlocked(
                "reconstructed object fails the whole-object SHA-256 check "
                f"(got {digest}, expected {manifest.object_sha256}); "
                "layout unchanged"
            )
    return object_bytes


# --------------------------------------------------------------------------
# step 3: encode the object at the new width (pure, unit-testable)


def build_restriped_layout(
    object_bytes: bytes,
    *,
    object_id: str,
    new_width: int,
    generation: int,
    layout_dir: str,
    previous_width: int,
) -> tuple[dict[str, Any], list[tuple[int, str, bytes]]]:
    """Encode ``object_bytes`` into 2+1 stripes of ``new_width`` bytes.

    Returns ``(manifest_payload, slices)`` where ``slices`` is a list of
    ``(stripe_index, slice_id, payload)`` ready to be written to disk.
    """
    if new_width <= 0 or new_width % 2 != 0:
        raise ValueError(f"new_width must be a positive even int, got {new_width}")
    slice_bytes = new_width // 2
    object_size = len(object_bytes)
    stripe_count = -(-object_size // new_width) if object_size else 0

    slices: list[tuple[int, str, bytes]] = []
    stripes_manifest = []
    for stripe in range(stripe_count):
        start = stripe * new_width
        region = object_bytes[start : start + new_width]
        if len(region) < new_width:  # zero-pad the final partial stripe
            region = region + b"\x00" * (new_width - len(region))
        encoded = encode_stripe(region, slice_bytes)
        for slice_id in SLICE_IDS:
            slices.append((stripe, slice_id, encoded[slice_id]))
        stripes_manifest.append(
            {
                "stripe": stripe,
                "slices": {
                    slice_id: {"sha256": sha256_hex(encoded[slice_id])}
                    for slice_id in SLICE_IDS
                },
            }
        )

    manifest_payload: dict[str, Any] = {
        "version": 1,
        "encoding": ENCODING_NAME,
        "object_id": object_id,
        "object_size": object_size,
        "object_sha256": sha256_hex(object_bytes),
        "stripe_data_bytes": new_width,
        "slice_bytes": slice_bytes,
        "stripe_count": stripe_count,
        "layout_generation": generation,
        "layout_dir": layout_dir,
        "previous_stripe_data_bytes": previous_width,
        "created_by": "api/app/restripe.py",
        "restriped_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "stripes": stripes_manifest,
    }
    return manifest_payload, slices


# --------------------------------------------------------------------------
# steps 4-6: staging, atomic commit, cleanup (all synchronous filesystem I/O)


def _fsync_dir(path: Path) -> None:
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _write_file(path: Path, data: bytes) -> None:
    with open(path, "wb") as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())


def discard_staging(object_dir: Path) -> None:
    """Remove a leftover staging directory (crash/interrupted restripe)."""
    staging = object_dir / STAGING_DIR_NAME
    if staging.is_dir():
        shutil.rmtree(staging, ignore_errors=True)


def gc_unreferenced_layouts(object_dir: Path) -> None:
    """Remove ``layouts/<gen>/`` directories the active manifest ignores.

    A restripe that was interrupted after staging but before the commit
    leaves a fully written but unreferenced layout directory behind.
    ``manifest.json`` is the single pointer to the active layout, so any
    ``layouts/*`` entry it does not name is garbage.  Best-effort; called
    once at API startup.
    """
    layouts_root = object_dir / "layouts"
    if not layouts_root.is_dir():
        return
    try:
        payload = json.loads((object_dir / "manifest.json").read_text(encoding="utf-8"))
        active = payload.get("layout_dir", DEFAULT_LAYOUT_DIR)
        if not isinstance(active, str):
            raise ValueError("layout_dir is not a string")
        validate_layout_dir(active)
    except Exception as exc:  # noqa: BLE001 - never delete on doubt
        logger.warning(
            "skipping layout GC in %s: manifest unreadable (%s)", object_dir, exc
        )
        return
    for child in layouts_root.iterdir():
        if not child.is_dir():
            continue
        if f"layouts/{child.name}" == active:
            continue
        logger.info("removing unreferenced layout directory %s", child)
        shutil.rmtree(child, ignore_errors=True)


def stage_layout(
    object_dir: Path,
    layout_dir: str,
    slices: list[tuple[int, str, bytes]],
    manifest_payload: dict[str, Any],
) -> Path:
    """Write the new layout to ``object_dir/layout_dir`` via a staging dir.

    Nothing outside the staging directory is modified until the final
    atomic ``os.rename``; the active manifest/layout are untouched, so a
    failure or crash here leaves reads on the old layout.
    """
    validate_layout_dir(layout_dir)
    if not layout_dir:
        raise RestripeWriteError("refusing to stage over the legacy stripes/ dir")
    if not object_dir.is_dir():
        raise RestripeUnavailable(
            f"object data directory {object_dir} is not accessible; "
            "check DATA_DIR / volume mounts"
        )

    staging = object_dir / STAGING_DIR_NAME
    if staging.is_dir():
        # leftover from a crashed/interrupted restripe: safe to replace,
        # no manifest ever references the staging directory.
        shutil.rmtree(staging, ignore_errors=True)
    elif staging.exists():
        raise RestripeWriteError(
            f"staging path {staging} exists and is not a directory; "
            "refusing to remove it"
        )

    final_dir = object_dir / layout_dir
    try:
        stripes_root = staging / "stripes"
        for stripe, slice_id, payload in slices:
            target_dir = stripes_root / str(stripe)
            target_dir.mkdir(parents=True, exist_ok=True)
            _write_file(target_dir / f"{slice_id}.bin", payload)
        _write_file(
            staging / "manifest.json",
            (json.dumps(manifest_payload, indent=2, sort_keys=True) + "\n").encode(),
        )
        _fsync_dir(stripes_root)
        _fsync_dir(staging)

        if final_dir.exists():
            # Unreferenced by the active manifest (it points elsewhere), so
            # this can only be garbage from an interrupted earlier attempt.
            shutil.rmtree(final_dir)
        final_dir.parent.mkdir(parents=True, exist_ok=True)
        os.rename(staging, final_dir)
        _fsync_dir(final_dir.parent)
        _fsync_dir(object_dir)
    except OSError as exc:
        shutil.rmtree(staging, ignore_errors=True)
        raise RestripeWriteError(
            f"failed to write the new layout under {object_dir}: "
            f"{type(exc).__name__}: {exc}; the active layout is unchanged"
        ) from exc
    return final_dir


def commit_manifest(object_dir: Path, manifest_payload: dict[str, Any]) -> None:
    """Atomically replace ``manifest.json`` -- the actual layout switch.

    ``os.replace`` is atomic: readers (and restarts) see either the old or
    the new manifest, never a partial one, and both reference complete
    on-disk layouts at this point.
    """
    tmp = object_dir / f".manifest.json.tmp.{os.getpid()}"
    data = (json.dumps(manifest_payload, indent=2, sort_keys=True) + "\n").encode()
    try:
        _write_file(tmp, data)
        os.replace(tmp, object_dir / "manifest.json")
    except OSError as exc:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        raise RestripeWriteError(
            f"failed to commit {object_dir / 'manifest.json'}: "
            f"{type(exc).__name__}: {exc}; the active layout is unchanged"
        ) from exc
    _fsync_dir(object_dir)  # best effort after the pointer flip


def cleanup_layout(object_dir: Path, layout_dir: str, *, keep: str) -> None:
    """Best-effort removal of a superseded layout directory.

    Only ever called *after* the manifest pointer has moved away from
    ``layout_dir``; failures leave harmless garbage and are only logged.
    """
    if layout_dir == keep:
        return
    try:
        validate_layout_dir(layout_dir)
        target = (
            object_dir / "stripes"
            if layout_dir == DEFAULT_LAYOUT_DIR
            else object_dir / layout_dir
        )
        if target.is_dir():
            shutil.rmtree(target)
    except Exception as exc:  # noqa: BLE001 - cleanup must never fail the switch
        logger.warning(
            "could not remove superseded layout %r in %s: %s: %s",
            layout_dir,
            object_dir,
            type(exc).__name__,
            exc,
        )


# --------------------------------------------------------------------------
# orchestration helper used by the HTTP layer


async def run_restripe(
    *,
    source: ShardSourceClient,
    store: "Any",
    object_dir: Path,
    new_width: int,
    fetch_concurrency: int,
    commit_wait_seconds: float,
    pause_after_stage_seconds: float = 0.0,
) -> dict[str, Any]:
    """Execute the full restripe against the store's current manifest.

    ``store`` is a :class:`~app.layout_store.LayoutStore`.  Returns the
    success response payload.  Raises :class:`RestripeError` subclasses on
    failure; in every failure mode the previously active layout keeps
    serving reads.
    """
    old_manifest = store.current()
    if old_manifest is None:
        raise RestripeUnavailable("no manifest is loaded")

    started = time.monotonic()
    old_width = old_manifest.stripe_data_bytes
    # Resolved up front so a corrupt layout_dir fails before any disk write.
    old_layout_dir = layout_dir_of(old_manifest)
    generation = layout_generation_of(old_manifest) + 1
    layout_dir = f"layouts/{generation:06d}"

    # 1. rebuild the original bytes from verified slices (old layout).
    object_bytes = await reconstruct_object(
        source, old_manifest, concurrency=fetch_concurrency
    )
    reconstructed_at = time.monotonic()

    # 2. encode the new layout (CPU-bound: keep the event loop free).
    manifest_payload, slices = await asyncio.to_thread(
        build_restriped_layout,
        object_bytes,
        object_id=old_manifest.object_id,
        new_width=new_width,
        generation=generation,
        layout_dir=layout_dir,
        previous_width=old_width,
    )
    new_manifest = parse_manifest(manifest_payload)  # self-check

    # 3. stage the new layout on disk (no reader is disturbed).
    await asyncio.to_thread(
        stage_layout, object_dir, layout_dir, slices, manifest_payload
    )
    staged_at = time.monotonic()

    # Test hook (RESTRIPE_PAUSE_AFTER_STAGE_SECONDS, default 0): pause
    # between staging and the commit so "stopped before the switch" can be
    # exercised deterministically.  Reads keep using the old layout.
    if pause_after_stage_seconds > 0:
        await asyncio.sleep(pause_after_stage_seconds)

    # 4. commit: wait for in-flight reads, flip the on-disk pointer and the
    #    in-memory manifest atomically with respect to readers.
    try:
        drained = await store.commit(
            new_manifest,
            lambda: commit_manifest(object_dir, manifest_payload),
            commit_wait_seconds,
        )
    except Exception:
        # The pointer was never flipped (or the wait timed out): the staged
        # layout is unreferenced garbage; remove it best-effort.
        shutil.rmtree(object_dir / layout_dir, ignore_errors=True)
        raise
    committed_at = time.monotonic()

    # 5. the switch is done; drop the superseded layout (best effort).
    old_layout_dir = layout_dir_of(old_manifest)
    await asyncio.to_thread(
        cleanup_layout, object_dir, old_layout_dir, keep=layout_dir
    )

    return {
        "ok": True,
        "changed": True,
        "object_id": old_manifest.object_id,
        "object_size": old_manifest.object_size,
        "object_sha256": new_manifest.object_sha256,
        "encoding": new_manifest.encoding,
        "previous_stripe_data_bytes": old_width,
        "stripe_data_bytes": new_width,
        "slice_bytes": new_manifest.slice_bytes,
        "stripe_count": new_manifest.stripe_count,
        "layout_generation": generation,
        "layout_dir": layout_dir,
        "reads_drained_at_commit": drained,
        "timing_ms": {
            "reconstruct": round((reconstructed_at - started) * 1000, 1),
            "encode_and_stage": round((staged_at - reconstructed_at) * 1000, 1),
            "commit_wait_and_switch": round((committed_at - staged_at) * 1000, 1),
            "total": round((committed_at - started) * 1000, 1),
        },
    }
