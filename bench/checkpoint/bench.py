#!/usr/bin/env python3
import argparse
import csv
import json
import mmap
import os
import random
import re
import struct
import subprocess
import sys
import tempfile
import threading
import zlib
from contextlib import contextmanager
from pathlib import Path

from loader import MIB, measure, tensor_ranges


def positive(value):
    n = int(value)
    if n < 1:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return n


def fixture(root, n_shards, n_tensors, tensor_bytes, seed):
    rng = random.Random(seed)
    entries = []
    for i in range(n_shards):
        path = root / f"model-{i:05}.safetensors"
        header = {
            f"expert.{j}.weight": dict(
                dtype="U8", shape=[tensor_bytes], data_offsets=[j * tensor_bytes, (j + 1) * tensor_bytes]
            )
            for j in range(n_tensors)
        }
        encoded = json.dumps(header, separators=(",", ":")).encode()
        encoded += b" " * (-len(encoded) % 8)
        prefix = struct.pack("<Q", len(encoded)) + encoded
        crc, tensors = zlib.crc32(prefix), {}
        with path.open("wb") as out:
            out.write(prefix)
            for name in header:
                data = rng.randbytes(tensor_bytes)
                out.write(data)
                tensors[name] = zlib.crc32(data)
                crc = zlib.crc32(data, crc)
        entries.append(dict(name=path.name, size=path.stat().st_size, crc=crc, tensors=tensors))
    return entries


def index_shard(path, i):
    entry = dict(name=f"shard-{i}", size=path.stat().st_size)
    with path.open("rb") as file, mmap.mmap(file.fileno(), 0, access=mmap.ACCESS_READ) as data:
        entry["crc"] = zlib.crc32(data)
        ranges = tensor_ranges(entry, lambda _, pos, n: data[pos : pos + n])
        with memoryview(data) as view:
            entry["tensors"] = {name: zlib.crc32(view[pos : pos + n]) for _, name, pos, n in ranges}
    return entry


def hub_shards(home, model, revision):
    hub = home / "hub"
    repo = hub / ("models--" + model.replace("/", "--"))
    ref = repo / "refs" / revision
    commit = ref.read_text().strip() if ref.is_file() else revision
    tree_file = repo / "trees" / (commit + ".json")
    tree = json.loads(tree_file.read_bytes())["files"] if tree_file.is_file() else None

    def locate(name):
        if tree is None:
            return repo / "snapshots" / commit / name
        item = tree.get(name, {})
        key = item.get("xet_hash")
        paths = [hub / "blobs" / key[:2] / key] if key else []
        paths += [repo / "blobs" / item[k] for k in ("lfs_sha256", "blob_id") if item.get(k)]
        return next((p for p in paths if p.is_file()), None)

    index = locate("model.safetensors.index.json")
    names = (
        sorted(set(json.loads(index.read_bytes())["weight_map"].values()))
        if index and index.is_file()
        else ["model.safetensors"]
    )
    shards = [locate(name) for name in names]
    if not all(p and p.is_file() for p in shards):
        raise FileNotFoundError(f"incomplete checkpoint for {model}@{commit}")
    return shards


def mount_source(path):
    def unescape(s):
        return re.sub(r"\\([0-7]{3})", lambda m: chr(int(m[1], 8)), s)

    try:
        mounts = [line.split()[:2] for line in Path("/proc/self/mounts").read_text().splitlines()]
    except OSError:
        return "unknown"
    path = path.resolve()
    return next(
        (
            source
            for source, mount in sorted(mounts, key=lambda m: -len(m[1]))
            if path.is_relative_to(unescape(mount))
        ),
        "unknown",
    )


def checkpoint_files(root, args):
    if args.input_shards:
        return [index_shard(p, i) for i, p in enumerate(args.input_shards)], args.input_shards
    files = fixture(root, args.shards, args.tensors, args.tensor_kib * 1024, args.seed)
    return files, [root / f["name"] for f in files]


@contextmanager
def seeded_cas(root, paths, entries, delay_ms=0):
    from cas import CAS

    os.environ.update(
        HF_XET_CACHE=str(root / "seed-cache"),
        HF_XET_CHUNK_CACHE_SIZE_BYTES="0",
        HF_XET_SHARD_CACHE_SIZE_LIMIT="0",
        NO_PROXY="127.0.0.1",
        no_proxy="127.0.0.1",
    )
    import hf_xet

    with CAS(delay_ms) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            session = hf_xet.XetSession()
            with session.new_upload_commit(
                endpoint=server.url, token="fixture", token_expiry_unix_secs=4102444800
            ) as commit:
                uploads = [
                    commit.start_upload_file(str(p), sha256=hf_xet.SKIP_SHA256) for p in paths
                ]
            for e, upload in zip(entries, uploads, strict=True):
                e["id"] = upload.result().xet_info.hash
            yield server
        finally:
            server.shutdown()
            thread.join()


def main():
    ap = argparse.ArgumentParser(description="Replay safetensors checkpoint reads.")
    ap.add_argument("--lib", type=Path)
    ap.add_argument(
        "--core-lib", type=Path, help="compare the native Rust reference in place of the Python binding"
    )
    ap.add_argument("--rounds", type=positive, default=3)
    ap.add_argument("--shards", type=positive, default=4)
    ap.add_argument("--tensors", type=positive, default=64, help="tensors per generated shard")
    ap.add_argument("--tensor-kib", type=positive, default=256)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--readers", type=positive, help="only run simultaneous independent 4 KiB reads")
    ap.add_argument("--jobs", type=positive, default=2, help="concurrent whole-file fills")
    ap.add_argument("--range-jobs", type=positive, default=4, help="concurrent batched ranges")
    ap.add_argument("--batch-tensors", type=positive, default=64)
    ap.add_argument("--batch-mib", type=positive, default=16, help="batch payload budget; larger tensors run alone")
    ap.add_argument("--cache-mib", type=positive, help="enable a bounded Xorb cache")
    policy = ap.add_mutually_exclusive_group()
    policy.add_argument("--prime", action="store_true", help="read and check every shard before timing")
    policy.add_argument("--inflight-only", action="store_true", help="retain no runs after use")
    ap.add_argument("--delay-ms", type=float, default=0, help="extra delay per CAS GET")
    ap.add_argument(
        "--retain-limit-mib", type=positive, default=512, help="cap on retained shard payload"
    )
    source = ap.add_mutually_exclusive_group()
    source.add_argument(
        "--input-shards", nargs="+", type=Path, help="seed the loopback CAS from these safetensors files"
    )
    source.add_argument("--files", nargs="+", type=Path, help="run on these mounted safetensors shards")
    source.add_argument("--hf-home", type=Path, help="run on shards in this Hub cache")
    ap.add_argument("--model", default="Qwen/Qwen3-Omni-30B-A3B-Instruct")
    ap.add_argument("--revision", default="main")
    ap.add_argument("--max-shards", type=positive, help="limit the mounted checkpoint")
    ap.add_argument(
        "--scenarios",
        nargs="+",
        choices=["info", "mmap-scatter", "read-full", "seq-read"],
        help="mounted scenarios, in order",
    )
    args = ap.parse_args()
    if args.delay_ms < 0:
        ap.error("delay must be nonnegative")
    measured_files = args.files or args.hf_home
    if (args.prime or args.inflight_only) and not args.cache_mib:
        ap.error("--prime and --inflight-only require --cache-mib")
    if args.cache_mib and (measured_files or args.core_lib):
        ap.error("--cache-mib requires the loopback CAS and the Python reference")
    if measured_files and args.readers:
        ap.error("--readers requires the loopback CAS")
    if not measured_files and not args.lib:
        ap.error("supply --lib or use zig build bench-checkpoint")
    if not measured_files and (args.scenarios or args.max_shards):
        ap.error("--scenarios and --max-shards require a mounted checkpoint")

    writer = None

    def run(engine, mode, entries, root, trial, server=None, backend=None):
        nonlocal writer
        before = server.counts.copy() if server else {}
        job = dict(
            engine=engine,
            mode=mode,
            entries=entries,
            dir=str(root),
            seed=args.seed,
            cache_bytes=(args.cache_mib or 0) * MIB if engine == "zig" or (engine == "hf_xet" and not args.inflight_only) else 0,
            prime=args.prime and engine != "local",
            inflight_only=args.inflight_only and engine == "zig",
            jobs=args.jobs,
            readers=args.readers,
            range_jobs=args.range_jobs,
            batch_tensors=args.batch_tensors,
            batch_bytes=args.batch_mib * MIB,
            limit=args.retain_limit_mib * MIB,
            url=server.url if server else None,
            lib=str((args.core_lib if engine == "xet-core" else args.lib).resolve())
            if args.lib
            else None,
        )
        with tempfile.TemporaryDirectory() as cache:
            env = {k: v for k, v in os.environ.items() if not k.startswith("HF_XET_")}
            env.update(
                HF_XET_CACHE=cache,
                HF_XET_CHUNK_CACHE_SIZE_BYTES=str(0 if args.inflight_only else job["cache_bytes"]),
                HF_XET_SHARD_CACHE_SIZE_LIMIT="0",
                NO_PROXY="127.0.0.1",
                no_proxy="127.0.0.1",
            )
            with subprocess.Popen(
                [sys.executable, __file__, "_worker"],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=env,
            ) as worker:
                worker.stdin.write(json.dumps(job) + "\n")
                worker.stdin.flush()
                if job["prime"]:
                    if worker.stdout.readline().strip() != "ready":
                        raise RuntimeError("cache priming failed")
                    before = server.counts.copy()
                    worker.stdin.write("go\n")
                output, _ = worker.communicate()
                if worker.returncode:
                    raise subprocess.CalledProcessError(worker.returncode, worker.args)
        delta = server.counts - before if server else {}
        unknown = None if measured_files else 0
        row = dict(
            trial=trial,
            engine=backend or engine,
            scenario=mode,
            cache_bytes=job["cache_bytes"],
            primed=job["prime"],
            inflight_only=job["inflight_only"],
            **json.loads(output),
            plans=delta.get("plans", unknown),
            gets=delta.get("gets", unknown),
            wire_bytes=delta.get("wire_bytes", unknown),
        )
        if writer is None:
            writer = csv.DictWriter(sys.stdout, fieldnames=row)
            writer.writeheader()
        writer.writerow(row)
        sys.stdout.flush()

    if measured_files:
        paths = args.files or hub_shards(args.hf_home, args.model, args.revision)
        paths = paths[: args.max_shards]
        entries = [
            dict(path=str(p.resolve()), name=str(i), size=p.stat().st_size) for i, p in enumerate(paths)
        ]
        print(
            f"{len(paths)} shards, {sum(e['size'] for e in entries)} bytes, mount sources "
            f"{sorted(set(map(mount_source, paths)))}",
            file=sys.stderr,
        )
        for trial in range(1, args.rounds + 1):
            for mode in args.scenarios or ("mmap-scatter", "mmap-scatter", "read-full", "seq-read"):
                if mode == "info":
                    for p, e in zip(paths, entries, strict=True):
                        print(f"{mount_source(p)}\t{e['size']}\t{p.resolve()}", file=sys.stderr)
                else:
                    run("local", mode, entries, Path("."), trial)
        return

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        entries, paths = checkpoint_files(root, args)
        if args.readers:
            entries, paths = entries[:1], paths[:1]
            if entries[0]["size"] <= 4096:
                ap.error("--readers needs a file larger than 4 KiB")
            with paths[0].open("rb") as file:
                entries[0]["page_crc"] = zlib.crc32(file.read(4096))
        originals = [dict(e, path=str(p.resolve())) for e, p in zip(entries, paths, strict=True)]
        with seeded_cas(root, paths, entries, args.delay_ms) as server:
            for trial in range(1, args.rounds + 1):
                engines = ("zig", "xet-core" if args.core_lib else "hf_xet")
                if args.readers:
                    for engine in engines if trial % 2 else reversed(engines):
                        run(engine, "shared-page", entries, root, trial, server)
                    continue
                for mode in ("read-full", "seq-read", "mmap-scatter"):
                    run("local", mode, originals, root, trial)
                for engine in engines if trial % 2 else reversed(engines):
                    for mode in (
                        "read-full",
                        "seq-read",
                        "range-ordered",
                        "range-scatter",
                        "batch-ordered",
                        "batch-scatter",
                        "cold-file-batch",
                        "cold-file",
                        "stage-first",
                    ):
                        with tempfile.TemporaryDirectory(dir=root) as cache:
                            run(engine, mode, entries, Path(cache), trial, server)
                            if mode == "cold-file":
                                run(
                                    "local",
                                    "mmap-scatter",
                                    entries,
                                    Path(cache),
                                    trial,
                                    server,
                                    engine,
                                )


if __name__ == "__main__":
    if sys.argv[1:] == ["_worker"]:
        def ready():
            print("ready", flush=True)
            if sys.stdin.readline().strip() != "go":
                raise RuntimeError("benchmark canceled")

        print(json.dumps(measure(json.loads(sys.stdin.readline()), ready)))
    else:
        main()
