"""Unit tests for the restripe machinery (api/app/restripe.py, layout_store.py).

Run from the repository root:
    PYTHONPATH=api python3 -m unittest discover -s tests -v
"""

from __future__ import annotations

import asyncio
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "api"))

from app.layout_store import CommitWaitTimeout, LayoutStore  # noqa: E402
from app.manifest import parse_manifest  # noqa: E402
from app.restripe import (  # noqa: E402
    InvalidStripeWidth,
    RestripeBlocked,
    RestripeWriteError,
    build_restriped_layout,
    cleanup_layout,
    commit_manifest,
    discard_staging,
    layout_dir_of,
    layout_generation_of,
    reconstruct_object,
    stage_layout,
    validate_layout_dir,
    validate_new_width,
)
from app.stripe import encode_stripe, sha256_hex, xor_bytes  # noqa: E402

LIMITS = dict(max_stripe_data_bytes=1 << 20, max_stripe_count=1000)


def make_object(size: int) -> bytes:
    return bytes((i * 31 + 7) & 0xFF for i in range(size))


class WidthValidationTests(unittest.TestCase):
    def test_valid_widths(self) -> None:
        for width in (2, 4, 4096, 65536):
            self.assertEqual(
                validate_new_width(width, object_size=100, **LIMITS), width
            )

    def test_rejects_non_positive_and_odd(self) -> None:
        for bad in (0, -2, 3, 65537):
            with self.assertRaises(InvalidStripeWidth, msg=f"width {bad}"):
                validate_new_width(bad, object_size=100, **LIMITS)

    def test_rejects_non_integer_types(self) -> None:
        for bad in ("4096", 4096.0, True, None, [4096]):
            with self.assertRaises(InvalidStripeWidth, msg=f"width {bad!r}"):
                validate_new_width(bad, object_size=100, **LIMITS)

    def test_rejects_excessive_width_and_stripe_count(self) -> None:
        with self.assertRaises(InvalidStripeWidth):
            validate_new_width(2 << 20, object_size=100, **LIMITS)  # > max width
        with self.assertRaises(InvalidStripeWidth):
            validate_new_width(2, object_size=10_000, **LIMITS)  # 5000 > 1000 stripes


class LayoutDirTests(unittest.TestCase):
    def test_default_and_generation(self) -> None:
        manifest = parse_manifest(_manifest_payload(size=64, width=16))
        self.assertEqual(layout_dir_of(manifest), "")
        self.assertEqual(layout_generation_of(manifest), 1)

    def test_rejects_unsafe_layout_dir(self) -> None:
        for bad in ("/etc", "../x", "a/../../b", "layouts//x", "./x"):
            with self.assertRaises(ValueError, msg=bad):
                validate_layout_dir(bad)
        self.assertEqual(validate_layout_dir("layouts/000002"), "layouts/000002")


def _manifest_payload(size: int, width: int, **extra) -> dict:
    obj = make_object(size)
    payload, _ = build_restriped_layout(
        obj,
        object_id="obj",
        new_width=width,
        generation=extra.pop("generation", 1),
        layout_dir=extra.pop("layout_dir", ""),
        previous_width=width,
    )
    payload.update(extra)
    return payload


class BuildLayoutTests(unittest.TestCase):
    def roundtrip(self, size: int, width: int) -> None:
        obj = make_object(size)
        payload, slices = build_restriped_layout(
            obj,
            object_id="obj",
            new_width=width,
            generation=2,
            layout_dir="layouts/000002",
            previous_width=65536,
        )
        # manifest passes the API's own structural validation
        manifest = parse_manifest(payload)
        self.assertEqual(manifest.object_size, size)
        self.assertEqual(manifest.stripe_data_bytes, width)
        self.assertEqual(manifest.slice_bytes, width // 2)
        self.assertEqual(manifest.object_sha256, sha256_hex(obj))
        self.assertEqual(
            manifest.stripe_count, (size + width - 1) // width if size else 0
        )

        # regroup slices and rebuild the object from a/b only
        by_stripe: dict[int, dict[str, bytes]] = {}
        for stripe, slice_id, data in slices:
            by_stripe.setdefault(stripe, {})[slice_id] = data
        self.assertEqual(len(by_stripe), manifest.stripe_count)
        rebuilt = b""
        for stripe in sorted(by_stripe):
            parts = by_stripe[stripe]
            k = width // 2
            self.assertEqual({len(d) for d in parts.values()}, {k})
            # parity relation holds and digests match the manifest
            self.assertEqual(parts["p"], xor_bytes(parts["a"], parts["b"]))
            for sid in ("a", "b", "p"):
                self.assertEqual(
                    sha256_hex(parts[sid]), manifest.expected_sha(stripe, sid)
                )
            rebuilt += parts["a"] + parts["b"]
        self.assertEqual(rebuilt[:size], obj)
        self.assertEqual(rebuilt[size:], b"\x00" * (len(rebuilt) - size))  # padding

    def test_roundtrip_various_geometries(self) -> None:
        for size, width in (
            (180_000, 65_536),  # the demo geometry re-encoded to itself
            (180_000, 16_384),
            (180_000, 4_096),
            (100, 2),           # minimum legal width, tiny object
            (1, 2),             # single byte object, mostly padding
            (65_536, 65_536),   # exactly one full stripe
            (65_537, 65_536),   # one full stripe + 1 byte
        ):
            self.roundtrip(size, width)

    def test_rejects_odd_width(self) -> None:
        with self.assertRaises(ValueError):
            build_restriped_layout(
                b"abcd",
                object_id="obj",
                new_width=3,
                generation=2,
                layout_dir="layouts/000002",
                previous_width=4,
            )


class StageCommitTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.object_dir = Path(self.tmp.name) / "objects" / "obj"
        self.object_dir.mkdir(parents=True)
        self.size, self.width = 5000, 1024
        self.obj = make_object(self.size)
        # generation 1: legacy stripes/ layout + manifest without layout_dir
        payload1, slices1 = build_restriped_layout(
            self.obj,
            object_id="obj",
            new_width=self.width,
            generation=1,
            layout_dir="",
            previous_width=self.width,
        )
        payload1.pop("layout_dir")
        payload1.pop("layout_generation")
        for stripe, sid, data in slices1:
            d = self.object_dir / "stripes" / str(stripe)
            d.mkdir(parents=True, exist_ok=True)
            (d / f"{sid}.bin").write_bytes(data)
        (self.object_dir / "manifest.json").write_text(json.dumps(payload1))
        self.payload1 = payload1

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _stage_gen2(self, new_width: int = 256):
        payload2, slices2 = build_restriped_layout(
            self.obj,
            object_id="obj",
            new_width=new_width,
            generation=2,
            layout_dir="layouts/000002",
            previous_width=self.width,
        )
        final = stage_layout(self.object_dir, "layouts/000002", slices2, payload2)
        return payload2, slices2, final

    def test_stage_does_not_touch_active_layout(self) -> None:
        before = (self.object_dir / "manifest.json").read_bytes()
        payload2, slices2, final = self._stage_gen2()
        # staging renamed into place; active manifest still generation 1
        self.assertEqual((self.object_dir / "manifest.json").read_bytes(), before)
        self.assertFalse((self.object_dir / ".restripe-staging").exists())
        self.assertTrue((final / "manifest.json").is_file())
        # every slice landed with the right bytes
        for stripe, sid, data in slices2:
            self.assertEqual(
                (final / "stripes" / str(stripe) / f"{sid}.bin").read_bytes(), data
            )

    def test_commit_flips_pointer_atomically(self) -> None:
        payload2, _, _ = self._stage_gen2()
        commit_manifest(self.object_dir, payload2)
        on_disk = json.loads((self.object_dir / "manifest.json").read_text())
        self.assertEqual(on_disk["stripe_data_bytes"], 256)
        self.assertEqual(on_disk["layout_dir"], "layouts/000002")
        parse_manifest(on_disk)  # still a valid manifest

    def test_crash_before_commit_keeps_old_layout(self) -> None:
        # stage a new layout, then "crash": no commit.  The manifest on disk
        # must still resolve to the old layout and the old slices are intact.
        before = (self.object_dir / "manifest.json").read_bytes()
        self._stage_gen2()
        self.assertEqual((self.object_dir / "manifest.json").read_bytes(), before)
        self.assertTrue((self.object_dir / "stripes" / "0" / "a.bin").is_file())

    def test_staging_path_blocked_by_file_fails_safely(self) -> None:
        (self.object_dir / ".restripe-staging").write_bytes(b"junk")
        before = (self.object_dir / "manifest.json").read_bytes()
        payload2, slices2 = build_restriped_layout(
            self.obj,
            object_id="obj",
            new_width=256,
            generation=2,
            layout_dir="layouts/000002",
            previous_width=self.width,
        )
        with self.assertRaises(RestripeWriteError):
            stage_layout(self.object_dir, "layouts/000002", slices2, payload2)
        self.assertEqual((self.object_dir / "manifest.json").read_bytes(), before)
        self.assertFalse((self.object_dir / "layouts").exists())

    def test_stale_staging_dir_is_discarded(self) -> None:
        stale = self.object_dir / ".restripe-staging" / "stripes" / "0"
        stale.mkdir(parents=True)
        (stale / "a.bin").write_bytes(b"partial")
        discard_staging(self.object_dir)
        self.assertFalse((self.object_dir / ".restripe-staging").exists())
        # and stage_layout also recovers from a leftover staging dir
        self._stage_gen2()
        self.assertTrue((self.object_dir / "layouts" / "000002").is_dir())

    def test_cleanup_removes_only_superseded_layout(self) -> None:
        payload2, _, final = self._stage_gen2()
        commit_manifest(self.object_dir, payload2)
        cleanup_layout(self.object_dir, "", keep="layouts/000002")
        self.assertFalse((self.object_dir / "stripes").exists())
        self.assertTrue(final.is_dir())
        # cleanup of the active layout is a no-op
        cleanup_layout(self.object_dir, "layouts/000002", keep="layouts/000002")
        self.assertTrue(final.is_dir())

    def test_gc_removes_layouts_the_manifest_does_not_reference(self) -> None:
        from app.restripe import gc_unreferenced_layouts

        # simulate: gen2 staged + committed, then gen3 staged but the
        # process died before the commit -> manifest still points at gen2.
        payload2, _, final2 = self._stage_gen2()
        commit_manifest(self.object_dir, payload2)
        payload3, slices3 = build_restriped_layout(
            self.obj,
            object_id="obj",
            new_width=128,
            generation=3,
            layout_dir="layouts/000003",
            previous_width=256,
        )
        stage_layout(self.object_dir, "layouts/000003", slices3, payload3)
        self.assertTrue((self.object_dir / "layouts" / "000003").is_dir())

        gc_unreferenced_layouts(self.object_dir)
        self.assertTrue(final2.is_dir(), "active layout must survive GC")
        self.assertFalse(
            (self.object_dir / "layouts" / "000003").exists(),
            "unreferenced staged layout must be collected",
        )
        # manifest still points at gen2 -> old layout keeps serving
        on_disk = json.loads((self.object_dir / "manifest.json").read_text())
        self.assertEqual(on_disk["layout_dir"], "layouts/000002")

    def test_gc_keeps_everything_when_manifest_unreadable(self) -> None:
        from app.restripe import gc_unreferenced_layouts

        payload3, slices3 = build_restriped_layout(
            self.obj,
            object_id="obj",
            new_width=128,
            generation=3,
            layout_dir="layouts/000003",
            previous_width=256,
        )
        stage_layout(self.object_dir, "layouts/000003", slices3, payload3)
        (self.object_dir / "manifest.json").write_text("{not json")
        gc_unreferenced_layouts(self.object_dir)
        self.assertTrue((self.object_dir / "layouts" / "000003").is_dir())


class FakeSource:
    """Duck-typed stand-in for ShardSourceClient over in-memory slices."""

    def __init__(self, slices: dict[tuple[int, str], bytes]) -> None:
        self.slices = dict(slices)
        self.fail: set[tuple[int, str]] = set()

    async def fetch_slice(self, object_id: str, stripe: int, slice_id: str) -> bytes:
        from app.source_client import SliceFetchError

        if (stripe, slice_id) in self.fail:
            raise SliceFetchError("timeout", "injected")
        return self.slices[(stripe, slice_id)]


def encode_object(obj: bytes, width: int) -> dict[tuple[int, str], bytes]:
    slices: dict[tuple[int, str], bytes] = {}
    k = width // 2
    for i, start in enumerate(range(0, len(obj), width)):
        region = obj[start : start + width]
        region += b"\x00" * (width - len(region))
        for sid, data in encode_stripe(region, k).items():
            slices[(i, sid)] = data
    return slices


class ReconstructTests(unittest.IsolatedAsyncioTestCase):
    async def test_reconstructs_and_verifies_object(self) -> None:
        obj = make_object(180_000)
        width = 16_384
        payload, _ = build_restriped_layout(
            obj,
            object_id="obj",
            new_width=width,
            generation=1,
            layout_dir="",
            previous_width=width,
        )
        manifest = parse_manifest(payload)
        source = FakeSource(encode_object(obj, width))
        rebuilt = await reconstruct_object(source, manifest, concurrency=4)
        self.assertEqual(rebuilt, obj)

    async def test_reconstructs_via_xor_when_slice_fails(self) -> None:
        obj = make_object(50_000)
        width = 8_192
        payload, _ = build_restriped_layout(
            obj,
            object_id="obj",
            new_width=width,
            generation=1,
            layout_dir="",
            previous_width=width,
        )
        manifest = parse_manifest(payload)
        source = FakeSource(encode_object(obj, width))
        source.fail.add((2, "a"))  # one slice down -> XOR from b,p
        rebuilt = await reconstruct_object(source, manifest, concurrency=4)
        self.assertEqual(rebuilt, obj)

    async def test_blocked_when_stripe_unrecoverable(self) -> None:
        obj = make_object(50_000)
        width = 8_192
        payload, _ = build_restriped_layout(
            obj,
            object_id="obj",
            new_width=width,
            generation=1,
            layout_dir="",
            previous_width=width,
        )
        manifest = parse_manifest(payload)
        source = FakeSource(encode_object(obj, width))
        source.fail.update({(1, "a"), (1, "p")})  # two slices of stripe 1 down
        with self.assertRaises(RestripeBlocked):
            await reconstruct_object(source, manifest, concurrency=4)


class LayoutStoreTests(unittest.IsolatedAsyncioTestCase):
    def _manifest(self, width: int):
        return parse_manifest(_manifest_payload(size=64, width=width))

    async def test_read_snapshots_current_manifest(self) -> None:
        store = LayoutStore()
        store.set_initial(self._manifest(16))
        async with store.read() as manifest:
            self.assertEqual(manifest.stripe_data_bytes, 16)
        self.assertEqual(store.in_flight_reads, 0)

    async def test_commit_waits_for_in_flight_read(self) -> None:
        store = LayoutStore()
        store.set_initial(self._manifest(16))
        new = self._manifest(32)
        committed: list[str] = []

        async def reader() -> None:
            async with store.read() as manifest:
                self.assertEqual(manifest.stripe_data_bytes, 16)
                await asyncio.sleep(0.2)
                # the commit must not have happened while we held the slot
                self.assertEqual(committed, [])

        async def writer() -> None:
            await asyncio.sleep(0.02)
            drained = await store.commit(
                new, lambda: committed.append("disk-flip"), wait_seconds=5
            )
            self.assertEqual(drained, 1)

        await asyncio.gather(reader(), writer())
        self.assertEqual(committed, ["disk-flip"])
        self.assertIs(store.current(), new)

    async def test_reader_arriving_during_commit_gets_new_layout(self) -> None:
        store = LayoutStore()
        store.set_initial(self._manifest(16))
        new = self._manifest(32)
        gate = asyncio.Event()
        seen: list[int] = []

        async def slow_reader() -> None:
            async with store.read():
                await asyncio.sleep(0.15)

        async def writer() -> None:
            await asyncio.sleep(0.02)
            await store.commit(new, lambda: None, wait_seconds=5)
            gate.set()

        async def late_reader() -> None:
            await asyncio.sleep(0.05)  # arrives while commit waits for drain
            async with store.read() as manifest:
                seen.append(manifest.stripe_data_bytes)

        await asyncio.gather(slow_reader(), writer(), late_reader())
        self.assertTrue(gate.is_set())
        self.assertEqual(seen, [32])

    async def test_commit_timeout_keeps_old_layout(self) -> None:
        store = LayoutStore()
        store.set_initial(self._manifest(16))
        called: list[bool] = []

        async def stuck_reader() -> None:
            async with store.read():
                await asyncio.sleep(0.5)

        reader = asyncio.create_task(stuck_reader())
        await asyncio.sleep(0.02)
        with self.assertRaises(CommitWaitTimeout):
            await store.commit(
                self._manifest(32), lambda: called.append(True), wait_seconds=0.1
            )
        self.assertEqual(called, [])  # commit_fn never ran
        self.assertEqual(store.current().stripe_data_bytes, 16)
        # store is usable again once the reader finishes
        await reader
        async with store.read() as manifest:
            self.assertEqual(manifest.stripe_data_bytes, 16)


if __name__ == "__main__":
    unittest.main(verbosity=2)
