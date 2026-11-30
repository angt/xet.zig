import ctypes as C
import json
import mmap
import os
import random
import struct
import time
import zlib
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path

MIB = 1 << 20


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
        self.ctx = self.lib.checkpoint_open(url.encode())
        if not self.ctx:
            raise RuntimeError("could not create native client")

    def read(self, entry, start, dest):
        if dest:
            address = C.addressof(C.c_char.from_buffer(dest))
            error = self.lib.checkpoint_read(
                self.ctx, entry["id"].encode(), entry["size"], start, address, len(dest)
            )
            if error:
                raise RuntimeError(error.decode())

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
    fields = {}
    for line in Path("/proc/self/status").read_text().splitlines():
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


def measure(job):
    entries, mode = job["entries"], job["mode"]
    paths = [Path(e["path"]) if "path" in e else Path(job["dir"]) / e["name"] for e in entries]
    engine = job["engine"]
    if engine in ("zig", "xet-core"):
        client = Native(job["url"], job["lib"])
    elif engine == "hf_xet":
        client = HfXet(job["url"], mode in ("cold-file", "stage-first"))
    else:
        client = None
    files = {e["name"]: p for e, p in zip(entries, paths, strict=True)}

    def remote_get(entry, offset, size):
        return read_at(client.read, entry, offset, size)

    kept = []
    before = rss_kib()["RssAnon"]
    start = time.monotonic()
    done = 0
    stopped = False
    foreground = None
    try:
        if mode == "mmap-scatter":
            done = mapped_scatter(entries, paths, job["seed"])
        elif mode in ("range-ordered", "range-scatter"):
            done = scatter(entries, remote_get, job["seed"] if mode == "range-scatter" else None)
        elif mode in ("cold-file", "stage-first"):
            with ThreadPoolExecutor(max_workers=job["jobs"]) as pool:
                fills = [
                    pool.submit(populate, client, e, p) for e, p in zip(entries, paths, strict=True)
                ]
                if mode == "cold-file":
                    done = scatter(entries, remote_get, job["seed"])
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
            anon_delta_kib=rss["RssAnon"] - before,
            peak_rss_kib=rss["VmHWM"],
            retained_bytes=sum(map(len, kept)),
            stopped=stopped,
        )
    finally:
        if client:
            client.close()
