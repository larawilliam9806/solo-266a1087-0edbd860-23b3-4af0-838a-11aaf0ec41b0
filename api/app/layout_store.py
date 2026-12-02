"""Concurrency control for the active stripe layout.

The API serves every range request against exactly one manifest (one stripe
geometry).  A restripe operation prepares the new layout on disk first and
only then *commits*: it waits for in-flight reads to drain, flips the
on-disk manifest pointer and swaps the in-memory manifest while new reads
are briefly held at the gate.  Readers therefore never observe a torn
layout:

* while the new layout is being *generated* (fetching slices, writing
  staging files) reads proceed undisturbed against the old manifest;
* during the short *commit* window new readers wait, in-flight readers
  finish with the old manifest, and everyone unblocked afterwards sees the
  new manifest;
* if the commit never happens (reconstruction failed, disk write failed,
  process stopped before the switch) the old manifest stays active and the
  on-disk pointer still references the old, complete layout.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import AsyncIterator, Callable

from .manifest import Manifest


class CommitWaitTimeout(Exception):
    """In-flight reads did not drain within the configured budget."""

    def __init__(self, wait_seconds: float, in_flight: int) -> None:
        super().__init__(
            f"timed out after {wait_seconds:g}s waiting for {in_flight} "
            "in-flight read(s) to finish"
        )
        self.wait_seconds = wait_seconds
        self.in_flight = in_flight


class LayoutStore:
    """Holds the active manifest and gates reads during a layout commit."""

    def __init__(self) -> None:
        self._manifest: Manifest | None = None
        self._cond = asyncio.Condition()
        self._in_flight = 0
        self._committing = False

    # -- reader side -----------------------------------------------------

    def current(self) -> Manifest | None:
        """Non-blocking peek at the active manifest (meta/health probes)."""
        return self._manifest

    def set_initial(self, manifest: Manifest) -> None:
        self._manifest = manifest

    @contextlib.asynccontextmanager
    async def read(self) -> AsyncIterator[Manifest | None]:
        """Snapshot the active manifest for the duration of one request.

        The caller holds a *read slot* until the context exits; a layout
        commit waits for all read slots to be released before flipping the
        on-disk pointer, so the manifest yielded here stays consistent with
        the on-disk layout for the whole request.
        """
        async with self._cond:
            while self._committing:
                await self._cond.wait()
            self._in_flight += 1
            manifest = self._manifest
        try:
            yield manifest
        finally:
            async with self._cond:
                self._in_flight -= 1
                self._cond.notify_all()

    # -- writer side -----------------------------------------------------

    @property
    def in_flight_reads(self) -> int:
        return self._in_flight

    async def commit(
        self,
        manifest: Manifest,
        commit_fn: Callable[[], None],
        wait_seconds: float,
    ) -> int:
        """Swap the active layout once in-flight reads have drained.

        ``commit_fn`` performs the atomic on-disk pointer flip (it must be
        fast -- readers are held while it runs).  Only after it returns
        successfully is the in-memory manifest replaced.  Returns the number
        of in-flight reads the commit had to wait for.

        Raises :class:`CommitWaitTimeout` if reads do not drain within
        ``wait_seconds``; in that case ``commit_fn`` is never called and the
        old layout stays active everywhere.
        """
        async with self._cond:
            self._committing = True
            try:
                drained = self._in_flight
                deadline = time.monotonic() + wait_seconds
                while self._in_flight > 0:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise CommitWaitTimeout(wait_seconds, self._in_flight)
                    try:
                        await asyncio.wait_for(self._cond.wait(), remaining)
                    except asyncio.TimeoutError:
                        raise CommitWaitTimeout(
                            wait_seconds, self._in_flight
                        ) from None
                commit_fn()
                self._manifest = manifest
                return drained
            finally:
                self._committing = False
                self._cond.notify_all()
