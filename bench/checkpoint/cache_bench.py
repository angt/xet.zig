#!/usr/bin/env python3
"""Compare verified checkpoint cache fills and reads using the same native client."""
import argparse
import ctypes as C
import itertools
import json
import os
import random
import sys
import tempfile
import time
import zlib
from pathlib import Path

try:
    import resource
except ImportError:
    resource = None

from bench import checkpoint_files, positive, seeded_cas
from loader import Native, tensor_ranges


class Entry(C.Structure):
    _fields_ = [("id", C.c_ubyte * 32), ("size", C.c_uint64)]


class Span(C.Structure):
    _fields_ = [("ptr", C.c_void_p), ("size", C.c_size_t)]


def entries(files):
    return (Entry * len(files))(*(f["entry"] for f in files))


def ok(error):
    if error:
        raise RuntimeError(error.decode())


class Cache(Native):
    def __init__(self, url, lib):
        super().__init__(url, lib)
        self.lib.checkpoint_parse_id.argtypes = [C.c_char_p, C.POINTER(C.c_ubyte * 32)]
        self.lib.checkpoint_parse_id.restype = C.c_char_p
        self.lib.checkpoint_pin.argtypes = [
            C.c_void_p, C.c_char_p, C.c_bool, C.c_bool, C.POINTER(Entry), C.c_size_t, C.POINTER(Span), C.POINTER(C.c_void_p),
        ]
        self.lib.checkpoint_prefetch.argtypes = [C.c_void_p, C.c_size_t]
        self.lib.checkpoint_prefetch.restype = C.c_char_p
        self.lib.checkpoint_pin.restype = C.c_char_p
        self.lib.checkpoint_unpin.argtypes = [C.c_void_p, C.c_void_p]
        self.lib.checkpoint_unpin.restype = None
        self.lib.checkpoint_populate.argtypes = [C.c_void_p, C.c_char_p, C.c_bool, C.POINTER(Entry), C.c_size_t]
        self.lib.checkpoint_populate.restype = C.c_char_p
        self.lib.checkpoint_populate_pack.argtypes = [C.c_void_p, C.c_char_p, C.POINTER(Entry), C.c_size_t, C.c_size_t]
        self.lib.checkpoint_populate_pack.restype = C.c_char_p


view_from_memory = C.pythonapi.PyMemoryView_FromMemory
view_from_memory.argtypes = [C.c_void_p, C.c_ssize_t, C.c_int]
view_from_memory.restype = C.py_object
clock = time.perf_counter_ns


def read_bytes():
    try:
        lines = Path("/proc/self/io").read_text().splitlines()
    except OSError:
        return None
    for line in lines:
        if line.startswith("read_bytes:"):
            return int(line.split()[1])
    return None


def measure(client, path, layout, files, pattern, consumer, trial, state, seed, targeted):
    request = entries(files)
    spans = (Span * len(files))()
    handle = C.c_void_p()
    disk_before = read_bytes()
    before = resource.getrusage(resource.RUSAGE_SELF) if resource else None
    start = clock()
    ok(client.lib.checkpoint_pin(client.ctx, os.fsencode(path), layout == "pack", targeted, request, len(request),
                                 spans, C.byref(handle)))
    pinned = clock()
    views = []
    try:
        # The native handle owns the read-only memory through the last CRC.
        views = [view_from_memory(s.ptr, s.size, 0x100) for s in spans]
        work = []
        for i, e in enumerate(files):
            def get(_, pos, size):
                if pos > spans[i].size or size > spans[i].size - pos:
                    raise ValueError("truncated safetensors header")
                if targeted and size:
                    ok(client.lib.checkpoint_prefetch(spans[i].ptr + pos, size))
                return bytes(views[i][pos:pos + size])
            ranges = tensor_ranges(e, get)
            if pattern == "one":
                k = random.Random(~(seed + trial)).randrange(len(e["tensors"])) if e["tensors"] else 0
                ranges = itertools.islice(ranges, k, k + 1)
            work.extend((i, off, size, e["tensors"][name]) for _, name, off, size in ranges)
        random.Random(seed).shuffle(work)
        parsed = clock()

        def scan():
            for i, off, size, expected in work:
                with views[i][off:off + size] as view:
                    if zlib.crc32(bytes(view) if consumer == "copy" else view) != expected:
                        raise ValueError("tensor CRC mismatch")

        if targeted:
            for i, off, size, _ in work:
                if size:
                    ok(client.lib.checkpoint_prefetch(spans[i].ptr + off, size))
        scan()
        end = clock()
        after = resource.getrusage(resource.RUSAGE_SELF) if resource else None
        disk_after = read_bytes()
        disk_bytes = disk_after - disk_before if disk_after is not None and disk_before is not None else None
        again = clock()
        scan()
        resident = clock() - again
    finally:
        for v in views:
            v.release()
        close = clock()
        client.lib.checkpoint_unpin(client.ctx, handle)
        closed = clock()
    return dict(kind="read", trial=trial, state=state, policy="targeted" if targeted else "default", layout=layout, pattern=pattern, consumer=consumer,
                shards=len(files), tensors=len(work), bytes=sum(t[2] for t in work), pin_ns=pinned-start,
                header_ns=parsed-pinned, scan_ns=end-parsed, ready_ns=end-start, resident_ns=resident,
                unpin_ns=closed-close, disk_bytes=disk_bytes, minor=after.ru_minflt-before.ru_minflt if after else None,
                major=after.ru_majflt-before.ru_majflt if after else None)


def advise(path, layout, files, state):
    paths = [path] if layout == "pack" else [path / f["id"] for f in files]
    for p in paths:
        with p.open("rb", buffering=0) as f:
            if state == "evict":
                os.fsync(f.fileno())
                os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
            else:
                while f.read(1 << 20):
                    pass


def output(row):
    print(json.dumps(row), flush=True)


def run(args, root, server, client, files):
    layouts = ("loose", "pack")
    unique = list({bytes(f["entry"].id): f for f in files}.values())
    packed = entries(unique)
    for trial in range(args.fill_rounds + 1):
        for layout in layouts if trial % 2 else reversed(layouts):
            path = root / layout
            # Each population writes a fresh generation over an empty target.
            if layout == "loose":
                path.mkdir(exist_ok=True)
                for f in files:
                    (path / f["id"]).unlink(missing_ok=True)
            else:
                path.unlink(missing_ok=True)
            counts = server.counts.copy()
            start = clock()
            if layout == "pack":
                ok(client.lib.checkpoint_populate_pack(client.ctx, os.fsencode(path), packed, len(packed), args.pack_jobs))
            else:
                ok(client.lib.checkpoint_populate(client.ctx, os.fsencode(path), False, packed, len(packed)))
            elapsed = clock() - start
            if trial == 0:
                continue
            disk = list(path.iterdir()) if layout == "loose" else [path]
            output(dict(kind="fill", trial=trial, layout=layout, fill_ns=elapsed, jobs=args.pack_jobs if layout == "pack" else 1,
                        bytes=sum(f["size"] for f in unique), files=len(disk),
                        allocated=sum(p.stat().st_blocks * 512 for p in disk) if hasattr(os.stat_result, "st_blocks") else None, **(server.counts - counts)))

    before = server.counts.copy()
    for trial in range(1, args.rounds + 1):
        cases = [(state, pattern, consumer, layout, targeted)
                 for state, pattern, consumer, layout in itertools.product(args.states, ("one", "all"), ("view", "copy"), layouts)
                 for targeted in ((False, True) if pattern == "one" and sys.platform != "win32" else (False,))]
        random.Random(2026 + trial).shuffle(cases)
        for state, pattern, consumer, layout, targeted in cases:
            path = root / layout
            # For a single-shard query condition only the requested loose file.
            subset = files if pattern == "all" else [files[random.Random(args.seed + trial).randrange(len(files))]]
            advise(path, layout, subset, state)
            output(measure(client, path, layout, subset, pattern, consumer, trial, state, args.seed, targeted))
    if server.counts != before:
        raise AssertionError("cache hits performed CAS requests")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--lib", required=True, type=Path)
    ap.add_argument("--input-shards", nargs="+", type=Path)
    ap.add_argument("--shards", type=positive, default=4)
    ap.add_argument("--tensors", type=positive, default=64)
    ap.add_argument("--tensor-kib", type=positive, default=256)
    ap.add_argument("--pack-jobs", type=positive, default=1, help="simultaneous whole-file downloads during pack fill")
    ap.add_argument("--rounds", type=positive, default=9)
    ap.add_argument("--fill-rounds", type=positive, default=3)
    ap.add_argument("--states", nargs="+", choices=("warm", "evict"), default=["warm"])
    ap.add_argument("--seed", type=int, default=0)
    args = ap.parse_args()
    if "evict" in args.states and not (hasattr(os, "posix_fadvise") and hasattr(os, "POSIX_FADV_DONTNEED")):
        ap.error("--states evict requires POSIX_FADV_DONTNEED on this host")
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        files, paths = checkpoint_files(root, args)
        with seeded_cas(root, paths, files) as server:
            client = Cache(server.url, str(args.lib.resolve()))
            try:
                for f in files:
                    f["entry"] = Entry(size=f["size"])
                    ok(client.lib.checkpoint_parse_id(f["id"].encode(), C.byref(f["entry"].id)))
                run(args, root, server, client, files)
            finally:
                client.close()


if __name__ == "__main__":
    main()
