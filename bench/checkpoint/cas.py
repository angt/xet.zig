"""Loopback CAS for hf_xet uploads and whole-file or ranged stream downloads."""

import json
import re
import struct
import threading
import time
from bisect import bisect_left, bisect_right
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def digest(data):
    return "".join(f"{word:016x}" for word in struct.unpack("<4Q", data))


class CAS(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 256

    def __init__(self, delay_ms):
        super().__init__(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server_port}"
        self.objects = {}
        self.files = {}
        self.delay = delay_ms / 1000
        self.counts = Counter()
        self.lock = threading.Lock()

    def add_object(self, key, data):
        raw, wire = [0], [0]
        while wire[-1] < len(data):
            at = wire[-1]
            packed = int.from_bytes(data[at + 1 : at + 4], "little")
            size = int.from_bytes(data[at + 5 : at + 8], "little")
            if not size or at + 8 + packed > len(data):
                raise ValueError("invalid Xorb frame")
            raw.append(raw[-1] + size)
            wire.append(at + 8 + packed)
        self.objects[key] = (data, raw, wire)

    def add_shard(self, data):
        if data[:14] != b"HFRepoMetaData":
            raise ValueError("invalid shard")
        at = 48
        while data[at : at + 32] != bytes([255]) * 32:
            key = digest(data[at : at + 32])
            flags, count = struct.unpack_from("<II", data, at + 32)
            at += 48
            terms = []
            for _ in range(count):
                size, first, end = struct.unpack_from("<III", data, at + 36)
                terms.append((digest(data[at : at + 32]), size, first, end))
                at += 48
            self.files[key] = terms
            at += 48 * ((count if flags & (1 << 31) else 0) + bool(flags & (1 << 30)))

    def plan(self, key, start, stop, version):
        terms, locations = [], {}
        pos = skip = 0
        for obj, size, first, end in self.files[key]:
            if pos < stop and start < pos + size:
                _, raw, wire = self.objects[obj]
                left = raw[first] + max(0, start - pos)
                right = raw[first] + min(size, stop - pos)
                a = bisect_right(raw, left, first, end + 1) - 1
                b = bisect_left(raw, right, a + 1, end + 1)
                if not terms:
                    skip = left - raw[a]
                chunks = {"start": a, "end": b}
                byte_range = {"start": wire[a], "end": wire[b] - 1}
                url = f"{self.url}/object/{obj}/{wire[a]}/{wire[b]}"
                terms.append(dict(hash=obj, range=chunks, unpacked_length=raw[b] - raw[a]))
                location = (
                    dict(url=url, ranges=[dict(chunks=chunks, bytes=byte_range)])
                    if version == "v2"
                    else dict(url=url, range=chunks, url_range=byte_range)
                )
                locations.setdefault(obj, []).append(location)
            pos += size
        return {
            "terms": terms,
            "offset_into_first_range": skip,
            "xorbs" if version == "v2" else "fetch_info": locations,
        }

    def batch(self, keys):
        files, ranges, fetches = {}, {}, {}
        for key in keys:
            files[key] = self.plan(key, 0, 1 << 64, "v1")["terms"]
            for obj, _, a, b in self.files[key]:
                ranges.setdefault(obj, []).append((a, b))
        for obj, spans in ranges.items():
            wire = self.objects[obj][2]
            grants = fetches[obj] = []
            for a, b in sorted(spans):
                if grants and a <= grants[-1]["range"]["end"]:
                    previous = grants.pop()["range"]
                    a, b = previous["start"], max(previous["end"], b)
                grants.append(dict(
                    url=f"{self.url}/object/{obj}/{wire[a]}/{wire[b]}",
                    range=dict(start=a, end=b),
                    url_range=dict(start=wire[a], end=wire[b] - 1),
                ))
        return dict(files=files, fetch_info=fetches)


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def log_message(self, *args):
        pass

    def reply(self, status, body=b"", headers=()):
        if not isinstance(body, (bytes, memoryview)):
            body = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        for k, v in headers:
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        data = self.rfile.read(int(self.headers["Content-Length"]))
        if self.path == "/v1/reconstructions":
            keys = [item["hash"] for item in json.loads(data)]
            if any(key not in self.server.files for key in keys):
                return self.reply(404)
            with self.server.lock:
                self.server.counts["plans"] += 1
            if self.server.delay:
                time.sleep(self.server.delay)
            return self.reply(200, self.server.batch(keys))
        if self.path.startswith("/v1/xorbs/"):
            self.server.add_object(self.path.rsplit("/", 1)[1], data)
            return self.reply(200, {"was_inserted": True})
        if self.path in ("/v1/shards", "/v2/shards"):
            self.server.add_shard(data)
            return self.reply(
                200, b'{"type":"result"}\n' if self.path.startswith("/v2") else {"result": 1}
            )
        self.reply(404)

    def do_GET(self):
        parts = self.path.split("/")
        match = re.fullmatch(r"bytes=(\d+)-(\d+)", self.headers.get("Range", ""))
        lo, end = (int(match[1]), int(match[2]) + 1) if match else (0, 1 << 63)
        if len(parts) == 4 and parts[2] == "reconstructions" and parts[3] in self.server.files:
            with self.server.lock:
                self.server.counts["plans"] += 1
            if self.server.delay:
                time.sleep(self.server.delay)
            return self.reply(200, self.server.plan(parts[3], lo, end, parts[1]))
        if len(parts) == 5 and parts[1] == "object":
            data = self.server.objects[parts[2]][0]
            if not (match and int(parts[3]) <= lo < end <= int(parts[4]) <= len(data)):
                return self.reply(416)
            with self.server.lock:
                self.server.counts["gets"] += 1
                self.server.counts["wire_bytes"] += end - lo
            if self.server.delay:
                time.sleep(self.server.delay)
            return self.reply(
                206, memoryview(data)[lo:end], [("Content-Range", f"bytes {lo}-{end - 1}/{len(data)}")]
            )
        self.reply(404)

    def do_HEAD(self):
        self.reply(404)
