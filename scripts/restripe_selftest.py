#!/usr/bin/env python3
"""End-to-end self-test for online re-striping (stripe-width changes).

Runs against a live stack (Docker Compose or the local uvicorn pair) and
verifies, against the original object bytes from seed.py:

  full mode (default):
    1. baseline reads + meta at the current stripe width,
    2. input validation (odd/zero/negative/non-integer widths -> 422,
       unknown object -> 404, same width -> changed:false),
    3. CONCURRENT READS DURING THE SWITCH: reader threads hammer range
       reads while the restripe commits; every read must return correct
       bytes and exactly one consistent layout (checked via the
       X-Stripe-Data-Bytes / X-Stripes-Accessed headers),
    4. a second restripe request while one is running -> 409,
    5. after the switch: meta + reads use the new width, bytes identical,
    6. restripe FAILURE MODES keep the old layout serving:
       a. original not reconstructable (two slices of one stripe down)
          -> 502 restripe_source_blocked,
       b. staging write fails (a file blocks the staging path)
          -> 500 restripe_write_failed,
    7. a restripe over a RECOVERABLE single-slice fault still succeeds
       (XOR reconstruction feeds the re-encode),
    8. final reads at the new width are byte-identical.

  verify mode:  meta width == --expect-width and reads match the original
                (used after a service restart to prove persistence).
  restore mode: restripe back to --restore-width and verify.

Exit code is 0 only if every check passes.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import threading
import time
from pathlib import Path

import httpx

# Same cross-stripe demo range as scripts/selftest.py: [65480, 65640)
# straddles offset 65536 -- a stripe boundary in the seeded 64 KiB layout
# and in the 16 KiB / 4 KiB layouts used here.
OFFSET = 65480
LENGTH = 160

READ_RANGES = [
    (OFFSET, LENGTH),   # crosses 65536 (marker range)
    (100, 100),         # stripe 0 in every layout
    (32700, 128),       # crosses 32768 (a/b split at 64 KiB, stripe split below)
    (0, 8192),          # object head
    (131000, 3000),     # mid object
    (179000, 2000),     # clamped tail read (object is 180000 bytes)
]


class Reporter:
    def __init__(self) -> None:
        self.passed = 0
        self.failed = 0
        self.failures: list[str] = []

    def check(self, name: str, ok: bool, detail: str = "") -> None:
        if ok:
            self.passed += 1
            print(f"  PASS  {name}")
        else:
            self.failed += 1
            self.failures.append(f"{name} :: {detail}")
            print(f"  FAIL  {name} -- {detail}")

    def section(self, title: str) -> None:
        print(f"\n=== {title} ===")


def expected_stripes(offset: int, length: int, size: int, width: int) -> str:
    end = min(size, offset + length)
    return ",".join(str(s) for s in range(offset // width, (end - 1) // width + 1))


def wait_healthy(client: httpx.Client, path: str, tries: int = 90) -> None:
    for _ in range(tries):
        try:
            r = client.get(path)
            if r.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(1.0)
    raise RuntimeError(f"service did not become healthy at {path}")


class ConcurrentReaders:
    """Hammer range reads from threads while a restripe commits."""

    def __init__(self, api_url: str, oid: str, original: bytes) -> None:
        self.api_url = api_url
        self.oid = oid
        self.original = original
        self.size = len(original)
        self.stop = threading.Event()
        self.failures: list[str] = []
        self.lock = threading.Lock()
        self.reads = 0
        self.widths_seen: set[int] = set()
        self.threads: list[threading.Thread] = []

    def _reader(self, start: int) -> None:
        idx = start
        with httpx.Client(base_url=self.api_url, timeout=30.0) as client:
            while not self.stop.is_set():
                off, ln = READ_RANGES[idx % len(READ_RANGES)]
                idx += 1
                try:
                    r = client.get(
                        f"/api/v1/objects/{self.oid}/range",
                        params={"offset": off, "length": ln},
                    )
                    end = min(self.size, off + ln)
                    expected = self.original[off:end]
                    problems = []
                    if r.status_code != 200:
                        problems.append(f"status={r.status_code} body={r.text[:200]}")
                    else:
                        if r.content != expected:
                            problems.append(
                                f"bytes mismatch off={off} len={ln} "
                                f"sha={hashlib.sha256(r.content).hexdigest()[:12]}"
                            )
                        width_hdr = r.headers.get("x-stripe-data-bytes")
                        stripes_hdr = r.headers.get("x-stripes-accessed", "")
                        if width_hdr is None:
                            problems.append("missing X-Stripe-Data-Bytes header")
                        else:
                            width = int(width_hdr)
                            want = expected_stripes(off, ln, self.size, width)
                            if stripes_hdr != want:
                                problems.append(
                                    f"layout mix: width={width} but "
                                    f"stripes={stripes_hdr!r} (want {want!r})"
                                )
                            with self.lock:
                                self.widths_seen.add(width)
                    with self.lock:
                        self.reads += 1
                        if problems:
                            self.failures.append(
                                f"range({off},{ln}): " + "; ".join(problems)
                            )
                except httpx.HTTPError as exc:
                    with self.lock:
                        self.failures.append(f"range({off},{ln}): {exc}")

    def run_during(self, seconds_before: float, action, seconds_after: float):
        """Start readers, run ``action`` mid-stream, stop readers, return it."""
        self.threads = [
            threading.Thread(target=self._reader, args=(i,), daemon=True)
            for i in range(8)
        ]
        for t in self.threads:
            t.start()
        time.sleep(seconds_before)
        result = action()
        time.sleep(seconds_after)
        self.stop.set()
        for t in self.threads:
            t.join(timeout=10)
        return result


def post_restripe(client: httpx.Client, oid: str, width: int) -> httpx.Response:
    return client.post(
        f"/api/v1/objects/{oid}/restripe",
        json={"stripe_data_bytes": width},
        timeout=120.0,
    )


def check_read(
    rep: Reporter,
    api: httpx.Client,
    oid: str,
    original: bytes,
    offset: int,
    length: int,
    width: int,
    label: str,
) -> None:
    r = api.get(
        f"/api/v1/objects/{oid}/range", params={"offset": offset, "length": length}
    )
    size = len(original)
    end = min(size, offset + length)
    rep.check(f"{label}: status 200", r.status_code == 200, f"status={r.status_code} body={r.text[:300]}")
    if r.status_code != 200:
        return
    rep.check(f"{label}: bytes identical", r.content == original[offset:end],
              f"sha={hashlib.sha256(r.content).hexdigest()[:16]}")
    rep.check(
        f"{label}: served at width {width}",
        r.headers.get("x-stripe-data-bytes") == str(width),
        r.headers.get("x-stripe-data-bytes", ""),
    )
    rep.check(
        f"{label}: stripes match width {width}",
        r.headers.get("x-stripes-accessed") == expected_stripes(offset, length, size, width),
        r.headers.get("x-stripes-accessed", ""),
    )


def check_meta(rep: Reporter, api: httpx.Client, oid: str, size: int, width: int, label: str) -> dict:
    r = api.get(f"/api/v1/objects/{oid}/meta")
    rep.check(f"{label}: meta 200", r.status_code == 200, r.text[:200])
    meta = r.json() if r.status_code == 200 else {}
    rep.check(f"{label}: meta width {width}", meta.get("stripe_data_bytes") == width,
              str(meta.get("stripe_data_bytes")))
    rep.check(f"{label}: meta slice_bytes {width // 2}", meta.get("slice_bytes") == width // 2,
              str(meta.get("slice_bytes")))
    rep.check(
        f"{label}: meta stripe_count",
        meta.get("stripe_count") == (size + width - 1) // width,
        str(meta.get("stripe_count")),
    )
    rep.check(f"{label}: meta object_size unchanged", meta.get("object_size") == size,
              str(meta.get("object_size")))
    return meta


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api", default="http://127.0.0.1:8000")
    parser.add_argument("--source", default="http://127.0.0.1:8081")
    parser.add_argument("--object-id", default="demo-archive-001")
    parser.add_argument(
        "--mode", choices=("full", "verify", "restore"), default="full"
    )
    parser.add_argument("--expect-width", type=int, default=None)
    parser.add_argument("--restore-width", type=int, default=65536)
    parser.add_argument(
        "--original",
        default=str(
            Path(__file__).resolve().parents[1]
            / "data"
            / "objects"
            / "demo-archive-001"
            / "object.bin"
        ),
    )
    parser.add_argument(
        "--data-dir",
        default=str(Path(__file__).resolve().parents[1] / "data"),
        help="host data dir (for the write-failure injection)",
    )
    args = parser.parse_args()

    original = Path(args.original).read_bytes()
    size = len(original)
    oid = args.object_id
    rep = Reporter()
    api = httpx.Client(base_url=args.api, timeout=60.0)
    src = httpx.Client(base_url=args.source, timeout=15.0)

    print(f"API    : {args.api}")
    print(f"Source : {args.source}")
    print(f"Object : {oid} ({size} bytes), mode={args.mode}")

    try:
        wait_healthy(api, "/healthz")
        wait_healthy(src, "/health")

        if args.mode == "verify":
            rep.section("verify: layout persisted across restart")
            width = args.expect_width
            if width is None:
                width = api.get(f"/api/v1/objects/{oid}/meta").json()["stripe_data_bytes"]
                print(f"  (no --expect-width; using current meta width {width})")
            check_meta(rep, api, oid, size, width, "verify")
            for off, ln in READ_RANGES:
                check_read(rep, api, oid, original, off, ln, width, f"verify read [{off},{ln})")
            return _finish(rep)

        if args.mode == "restore":
            rep.section(f"restore: restripe back to {args.restore_width}")
            r = post_restripe(api, oid, args.restore_width)
            rep.check("restore restripe 200", r.status_code == 200, r.text[:400])
            check_meta(rep, api, oid, size, args.restore_width, "restore")
            check_read(rep, api, oid, original, OFFSET, LENGTH, args.restore_width, "restore cross read")
            return _finish(rep)

        # ---------------- full mode ----------------
        rep.section("0. health, fault reset, baseline")
        rep.check("faults reset", src.post("/faults/reset").status_code == 200)
        meta0 = api.get(f"/api/v1/objects/{oid}/meta").json()
        w0 = meta0["stripe_data_bytes"]
        w1 = 16384 if w0 != 16384 else 32768
        w2 = 4096 if w0 != 4096 else 8192
        print(f"  widths: current={w0} -> target1={w1} -> target2={w2}")
        rep.check("baseline meta sane", meta0.get("object_size") == size, str(meta0.get("object_size")))
        check_read(rep, api, oid, original, OFFSET, LENGTH, w0, "baseline cross read")

        rep.section("1. input validation")
        for bad, label in (
            (w1 + 1, "odd"),
            (0, "zero"),
            (-4096, "negative"),
            ("16384", "string"),
            (None, "missing"),
        ):
            body = {} if bad is None else {"stripe_data_bytes": bad}
            r = api.post(f"/api/v1/objects/{oid}/restripe", json=body)
            rep.check(
                f"width {label} -> 422 invalid_stripe_width",
                r.status_code == 422 and r.json().get("error") == "invalid_stripe_width",
                f"status={r.status_code} body={r.text[:200]}",
            )
        r = api.post("/api/v1/objects/nope/restripe", json={"stripe_data_bytes": w1})
        rep.check("unknown object -> 404", r.status_code == 404
                  and r.json().get("error") == "unknown_object", r.text[:200])
        r = post_restripe(api, oid, w0)
        rep.check("same width -> changed:false",
                  r.status_code == 200 and r.json().get("changed") is False, r.text[:300])
        check_meta(rep, api, oid, size, w0, "validation left layout untouched")

        rep.section("2. concurrent reads during the switch + 409 for a parallel restripe")
        # Slow the reconstruction down so the switch window is wide and the
        # second restripe request definitely overlaps the first.
        src.post("/faults", json={"object_id": oid, "stripe": 0, "slice": "a", "mode": "delay", "sleep_ms": 1200})
        src.post("/faults", json={"object_id": oid, "stripe": 0, "slice": "b", "mode": "delay", "sleep_ms": 1200})
        readers = ConcurrentReaders(args.api, oid, original)
        holder: dict[str, httpx.Response] = {}

        def fire_restripe() -> None:
            def _call() -> None:
                holder["r1"] = post_restripe(api, oid, w1)
            t = threading.Thread(target=_call)
            t.start()
            time.sleep(0.15)  # let restripe #1 get going before #2 arrives
            holder["r2"] = post_restripe(api, oid, w1)
            t.join(timeout=120)

        readers.run_during(0.4, fire_restripe, 0.6)
        src.post("/faults/reset")

        r1 = holder.get("r1")
        r2 = holder.get("r2")
        rep.check("restripe #1 committed (200, changed:true)",
                  r1 is not None and r1.status_code == 200 and r1.json().get("changed") is True,
                  f"r1={r1.status_code if r1 else None} {r1.text[:300] if r1 else ''}")
        rep.check("restripe #2 rejected with 409 restripe_in_progress",
                  r2 is not None and r2.status_code == 409
                  and r2.json().get("error") == "restripe_in_progress",
                  f"r2={r2.status_code if r2 else None} {r2.text[:200] if r2 else ''}")
        if r1 is not None and r1.status_code == 200:
            body = r1.json()
            rep.check("restripe reports new geometry",
                      body.get("stripe_data_bytes") == w1
                      and body.get("stripe_count") == (size + w1 - 1) // w1
                      and body.get("previous_stripe_data_bytes") == w0,
                      json.dumps(body)[:400])
        rep.check("readers saw zero errors during the switch",
                  not readers.failures, "; ".join(readers.failures[:5]))
        rep.check("readers actually ran through the switch window",
                  readers.reads >= 20, f"reads={readers.reads}")
        rep.check("readers observed BOTH layouts (old and new width)",
                  readers.widths_seen == {w0, w1},
                  f"widths_seen={sorted(readers.widths_seen)}")

        rep.section("3. after the switch: meta + reads use the new width")
        check_meta(rep, api, oid, size, w1, "post-switch")
        for off, ln in READ_RANGES:
            check_read(rep, api, oid, original, off, ln, w1, f"post-switch read [{off},{ln})")

        rep.section("4. failure: original not reconstructable -> 502, old layout keeps serving")
        r = src.post("/faults", json={"object_id": oid, "stripe": 2, "slice": "a", "mode": "corrupt"})
        r = src.post("/faults", json={"object_id": oid, "stripe": 2, "slice": "p", "mode": "timeout", "sleep_ms": 8000})
        rep.check("faults injected on stripe 2 (a corrupt + p timeout)", r.status_code == 200)
        r = post_restripe(api, oid, w2)
        body = r.json() if r.headers.get("content-type", "").startswith("application/json") else {}
        rep.check("restripe rejected 502 restripe_source_blocked",
                  r.status_code == 502 and body.get("error") == "restripe_source_blocked",
                  f"status={r.status_code} body={r.text[:300]}")
        rep.check("blocked report names stripe 2",
                  any(b.get("stripe") == 2 for b in body.get("blocked_stripes", [])),
                  json.dumps(body)[:400])
        check_read(rep, api, oid, original, 100, 100, w1, "healthy stripe still served")
        check_meta(rep, api, oid, size, w1, "layout unchanged after 502")
        src.post("/faults/reset")

        rep.section("5. failure: staging write fails -> 500, old layout keeps serving")
        staging_block = Path(args.data_dir) / "objects" / oid / ".restripe-staging"
        try:
            staging_block.write_bytes(b"blocked")  # a FILE where a dir is needed
            r = post_restripe(api, oid, w2)
            body = r.json() if r.headers.get("content-type", "").startswith("application/json") else {}
            rep.check("restripe fails 500 restripe_write_failed",
                      r.status_code == 500 and body.get("error") == "restripe_write_failed",
                      f"status={r.status_code} body={r.text[:300]}")
            check_read(rep, api, oid, original, OFFSET, LENGTH, w1, "reads continue after write failure")
            check_meta(rep, api, oid, size, w1, "layout unchanged after 500")
        finally:
            staging_block.unlink(missing_ok=True)

        rep.section("6. restripe succeeds over a RECOVERABLE slice fault")
        r = src.post("/faults", json={"object_id": oid, "stripe": 3, "slice": "b", "mode": "corrupt"})
        rep.check("inject recoverable corrupt (3,b)", r.status_code == 200)
        r = post_restripe(api, oid, w2)
        rep.check("restripe to w2 committed despite corrupt slice",
                  r.status_code == 200 and r.json().get("changed") is True,
                  f"status={r.status_code} body={r.text[:400]}")
        src.post("/faults/reset")
        check_meta(rep, api, oid, size, w2, "post-recoverable-restripe")
        for off, ln in READ_RANGES:
            check_read(rep, api, oid, original, off, ln, w2, f"w2 read [{off},{ln})")

        print(f"\n  layout left at width {w2} (run --mode restore to go back to {args.restore_width})")

    finally:
        api.close()
        src.close()

    return _finish(rep)


def _finish(rep: Reporter) -> int:
    print(f"\n{'=' * 60}")
    print(f"RESTRIPE SELF-TEST RESULT: {rep.passed} passed, {rep.failed} failed")
    if rep.failures:
        print("Failures:")
        for f in rep.failures:
            print(f"  - {f}")
        return 1
    print("All restripe checks passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
