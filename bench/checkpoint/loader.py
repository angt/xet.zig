import ctypes as C
import json
import mmap
import os
import random
import struct
import sys
import threading
import time
import zlib
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path

MIB = 1 << 20


class ReadRange(C.Structure):
    _fields_ = [
        ("id", C.c_char_p),
        ("start", C.c_uint64),
        ("dest", C.c_void_p),
        ("length", C.c_size_t),
    ]


class Native:
    def __init__(self, url, lib):
        self.lib = C.CDLL(lib)
        self.lib.checkpoint_open.argtypes = [C.c_char_p]
        self.lib.checkpoint_open.restype = C.c_void_p
        self.lib.checkpoint_read.argtypes = [
            C.c_void_p,
            C.c_char_p,
            C.c_uint64,
            C.c_uint64,
            C.c_void_p,
            C.c_size_t,
        ]
        self.lib.checkpoint_read.restype = C.c_char_p
        self.lib.checkpoint_save.argtypes = [C.c_void_p, C.c_char_p, C.c_uint64, C.c_char_p]
        self.lib.checkpoint_save.restype = C.c_char_p
        self.lib.checkpoint_close.argtypes = [C.c_void_p]
        self.lib.checkpoint_close.restype = None
        self.read_ranges = getattr(self.lib, "checkpoint_read_ranges", None)
        if self.read_ranges:
            self.read_ranges.argtypes = [C.c_void_p, C.POINTER(ReadRange), C.c_size_t, C.c_size_t]
            self.read_ranges.restype = C.c_char_p
        self.ctx = self.lib.checkpoint_open(url.encode())
        if not self.ctx:
            raise RuntimeError("could not create native client")

    def cache(self, size, retain):
        configure = self.lib.checkpoint_cache
        configure.argtypes = [C.c_void_p, C.c_size_t, C.c_bool]
        configure.restype = C.c_char_p
        error = configure(self.ctx, size, retain)
        if error:
            raise RuntimeError(error.decode())

    def read(self, entry, start, dest):
        if dest:
            address = C.addressof(C.c_char.from_buffer(dest))
            error = self.lib.checkpoint_read(
                self.ctx, entry["id"].encode(), entry["size"], start, address, len(dest)
            )
            if error:
                raise RuntimeError(error.decode())

    def read_batch(self, work, jobs):
        buffers = [bytearray(size) for _, _, _, size in work]
        ranges = (ReadRange * len(work))()
        for i, ((entry, _, pos, _), buf) in enumerate(zip(work, buffers, strict=True)):
            address = C.addressof(C.c_char.from_buffer(buf)) if buf else None
            ranges[i] = ReadRange(entry["id"].encode(), pos, address, len(buf))
        error = self.read_ranges(self.ctx, ranges, len(work), jobs)
        if error:
            raise RuntimeError(error.decode())
        return buffers

    def save(self, entry, path):
        error = self.lib.checkpoint_save(
            self.ctx, entry["id"].encode(), entry["size"], os.fsencode(path)
        )
        if error:
            raise RuntimeError(error.decode())

    def close(self):
        self.lib.checkpoint_close(self.ctx)


class HfXet:
    def __init__(self, url, fill):
        import hf_xet

        self.file_info = hf_xet.XetFileInfo
        self.session = hf_xet.XetSession()
        auth = dict(endpoint=url, token="fixture", token_expiry_unix_secs=4102444800)
        self.group = self.session.new_download_stream_group(**auth)
        self.files = self.session.new_file_download_group(**auth) if fill else None

    def read(self, entry, start, dest):
        if not dest:
            return
        info = self.file_info(entry["id"], entry["size"])
        bounds = {} if len(dest) == info.file_size else {"start": start, "end": start + len(dest)}
        pos = 0
        view = memoryview(dest)
        for chunk in self.group.download_stream(info, **bounds):
            view[pos : pos + len(chunk)] = chunk
            pos += len(chunk)
        if pos != len(dest):
            raise IOError("short hf_xet read")

    def save(self, entry, path):
        info = self.file_info(entry["id"], entry["size"])
        self.files.start_download_file(info, str(path)).result()

    def close(self):
        if self.files is not None:
            self.files.wait_to_finish()
        self.group.finish()


def rss_kib():
    fields = dict(RssAnon=None, VmHWM=None)
    try:
        lines = Path("/proc/self/status").read_text().splitlines()
    except OSError:
        if sys.platform == "darwin" or sys.platform.startswith("freebsd"):
            import resource
            peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            fields["VmHWM"] = peak // 1024 if sys.platform == "darwin" else peak
        return fields
    for line in lines:
        key, _, value = line.partition(":")
        if key in ("RssAnon", "VmHWM"):
            fields[key] = int(value.split()[0])
    return fields


def read_at(read, entry, offset, size):
    data = bytearray(size)
    read(entry, offset, data)
    return data


def tensor_ranges(entry, get):
    (n,) = struct.unpack("<Q", get(entry, 0, 8))
    if n > min(100_000_000, entry["size"] - 8):
        raise ValueError("invalid safetensors header length")
    header = json.loads(get(entry, 8, n))
    for name, tensor in header.items():
        if name == "__metadata__":
            continue
        a, b = tensor["data_offsets"]
        if not 0 <= a <= b <= entry["size"] - 8 - n:
            raise ValueError(f"invalid tensor offsets: {name}")
        yield entry, name, 8 + n + a, b - a


def check(crc, expected):
    if expected is not None and crc != expected:
        raise ValueError(f"CRC32 mismatch: {crc:#010x} != {expected:#010x}")


def scatter(entries, get, seed):
    work = [item for entry in entries for item in tensor_ranges(entry, get)]
    if seed is not None:
        random.Random(seed).shuffle(work)
    total = 0
    for entry, name, offset, size in work:
        data = get(entry, offset, size)
        check(zlib.crc32(data), entry.get("tensors", {}).get(name))
        total += len(data)
        del data
    return total


def reference_batch(client, work, pool):
    # Give reference clients the same adjacent runs, in flight together.
    buffers = [b""] * len(work)
    runs = []
    for i in sorted(range(len(work)), key=lambda i: (work[i][0]["id"], work[i][2])):
        entry, _, pos, size = work[i]
        if not size:
            continue
        if not runs or runs[-1][0]["id"] != entry["id"] or runs[-1][2] != pos:
            runs.append([entry, pos, pos, []])
        runs[-1][2] += size
        runs[-1][3].append(i)

    def read(run):
        entry, start, end, indices = run
        data = memoryview(read_at(client.read, entry, start, end - start))
        for i in indices:
            _, _, pos, size = work[i]
            buffers[i] = data[pos - start : pos - start + size]

    list(pool.map(read, runs))
    return buffers


def batched_scatter(entries, client, get, seed, job):
    def header(entry):
        prefix = get(entry, 0, min(8192, entry["size"]))

        def read_prefix(entry, pos, n):
            data = prefix[pos : pos + n]
            if len(data) < n:
                data += get(entry, pos + len(data), n - len(data))
            return data

        return list(tensor_ranges(entry, read_prefix))

    jobs = job["range_jobs"]
    read_batch = getattr(client, "read_ranges", None)
    total = 0
    with ThreadPoolExecutor(max_workers=jobs) as pool:
        work = [item for shard in pool.map(header, entries) for item in shard]
        if seed is not None:
            random.Random(seed).shuffle(work)
        start = 0
        while start < len(work):
            end, size = start, 0
            while end < min(len(work), start + job["batch_tensors"]):
                n = work[end][3]
                if end > start and size + n > job["batch_bytes"]:
                    break
                end += 1
                size += n
            window = work[start:end]
            if read_batch:
                buffers = client.read_batch(window, jobs)
            else:
                buffers = reference_batch(client, window, pool)
            for (entry, name, _, _), data in zip(window, buffers, strict=True):
                check(zlib.crc32(data), entry["tensors"][name])
            del data, buffers
            total += size
            start = end
    return total


def mapped_scatter(entries, paths, seed):
    with ExitStack() as stack:
        maps = {}
        for entry, path in zip(entries, paths, strict=True):
            file = stack.enter_context(path.open("rb"))
            maps[entry["name"]] = stack.enter_context(
                mmap.mmap(file.fileno(), 0, access=mmap.ACCESS_READ)
            )

        def get(entry, offset, size):
            return maps[entry["name"]][offset : offset + size]

        return scatter(entries, get, seed)


def populate(client, entry, path):
    client.save(entry, path)
    with path.open("rb") as file, mmap.mmap(file.fileno(), 0, access=mmap.ACCESS_READ) as data:
        if len(data) != entry["size"]:
            raise IOError("incomplete cached file")
        check(zlib.crc32(data), entry["crc"])


def measure(job, ready=None):
    entries, mode = job["entries"], job["mode"]
    paths = [Path(e["path"]) if "path" in e else Path(job["dir"]) / e["name"] for e in entries]
    engine = job["engine"]
    if engine in ("zig", "xet-core"):
        client = Native(job["url"], job["lib"])
    elif engine == "hf_xet":
        client = HfXet(job["url"], mode in ("cold-file", "cold-file-batch", "stage-first"))
    else:
        client = None
    files = {e["name"]: p for e, p in zip(entries, paths, strict=True)}

    def remote_get(entry, offset, size):
        return read_at(client.read, entry, offset, size)

    if engine == "zig" and job.get("cache_bytes"):
        client.cache(job["cache_bytes"], not job.get("inflight_only"))
    if job.get("prime"):
        for entry in entries:
            check(zlib.crc32(remote_get(entry, 0, entry["size"])), entry["crc"])
        ready()
    kept = []
    before = rss_kib()["RssAnon"]
    start = time.monotonic()
    done = 0
    stopped = False
    foreground = None
    try:
        if mode == "shared-page":
            n = job["readers"]
            gate = threading.Barrier(n + 1, timeout=30)

            def page():
                gate.wait()
                data = remote_get(entries[0], 0, 4096)
                check(zlib.crc32(data), entries[0]["page_crc"])
                return len(data)

            with ThreadPoolExecutor(max_workers=n) as pool:
                tasks = [pool.submit(page) for _ in range(n)]
                start = time.monotonic()
                gate.wait()
                done = sum(task.result() for task in tasks)
                foreground = time.monotonic() - start
        elif mode == "mmap-scatter":
            done = mapped_scatter(entries, paths, job["seed"])
        elif mode in ("range-ordered", "range-scatter"):
            done = scatter(entries, remote_get, job["seed"] if mode == "range-scatter" else None)
        elif mode in ("batch-ordered", "batch-scatter"):
            seed = job["seed"] if mode == "batch-scatter" else None
            done = batched_scatter(entries, client, remote_get, seed, job)
        elif mode in ("cold-file", "cold-file-batch", "stage-first"):
            with ThreadPoolExecutor(max_workers=job["jobs"]) as pool:
                fills = [
                    pool.submit(populate, client, e, p) for e, p in zip(entries, paths, strict=True)
                ]
                if mode == "cold-file-batch":
                    done = batched_scatter(entries, client, remote_get, job["seed"], job)
                elif mode == "cold-file":
                    done = scatter(entries, remote_get, job["seed"])
                if mode != "stage-first":
                    foreground = time.monotonic() - start
                for fill in fills:
                    fill.result()
            if mode == "stage-first":
                done = mapped_scatter(entries, paths, job["seed"])
        elif mode == "read-full":
            for e in entries:
                if done + e["size"] > job["limit"]:
                    stopped = True
                    break
                data = remote_get(e, 0, e["size"]) if client else files[e["name"]].read_bytes()
                if len(data) != e["size"]:
                    raise IOError("incomplete shard")
                kept.append(data)
                done += len(data)
                check(zlib.crc32(data), e.get("crc"))
        elif mode == "seq-read":
            buf = memoryview(bytearray(min(16 * MIB, max(e["size"] for e in entries))))
            for e in entries:
                crc = 0
                if client:
                    for pos in range(0, e["size"], len(buf)):
                        part = buf[: min(len(buf), e["size"] - pos)]
                        client.read(e, pos, part)
                        crc = zlib.crc32(part, crc)
                else:
                    pos = 0
                    with files[e["name"]].open("rb", buffering=0) as file:
                        while n := file.readinto(buf):
                            crc = zlib.crc32(buf[:n], crc)
                            pos += n
                    if pos != e["size"]:
                        raise IOError("incomplete sequential read")
                done += e["size"]
                check(crc, e.get("crc"))
        else:
            raise ValueError(mode)
        elapsed = time.monotonic() - start
        rss = rss_kib()
        return dict(
            seconds=foreground if foreground is not None else elapsed,
            ready_s=elapsed,
            logical_bytes=done,
            anon_delta_kib=rss["RssAnon"] - before if before is not None and rss["RssAnon"] is not None else None,
            peak_rss_kib=rss["VmHWM"],
            retained_bytes=sum(map(len, kept)),
            stopped=stopped,
        )
    finally:
        if client:
            client.close()
