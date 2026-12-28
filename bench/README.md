# Benchmarks

Run these commands from the repository root. Start with Zig 0.17.1 and
`ReleaseFast`. Keep the compiler, filesystem and concurrency settings fixed
when comparing runs. The read and snapshot benchmarks run offline. The
checkpoint benchmarks use a loopback CAS or files on an existing mount.

## Chunk hashing

```sh
zig build bench-hash -Doptimize=fast -Dcpu=native
```

Run this after Zig upgrades on the same machine. Each round hashes 1 GiB
per implementation on one thread. The benchmark splits 16 MiB of seeded
data with the Xet chunker, alternates which implementation runs first and
compares every digest outside the timer. Negative changes favor Xet.

Xet uses its own BLAKE3 for 8–128 KiB chunks on little-endian targets
where Zig suggests at least four SIMD lanes of `u32`. Otherwise both
columns use Zig's standard library. When Zig consistently matches or
beats Xet, retest full downloads on the affected targets before removing
the specialization from `hash.data`.

## Read buffers and Linux I/O

```sh
zig version
uname -r
zig build bench-read -Doptimize=ReleaseFast -- threaded 8
```

The last argument is a window from 1 to 64. Try 1, 8 and 32. The cold case
uses it for reconstruction. The whole-file cache hit has one reader. The
remaining cases use the window as the number of readers.

The threaded mode uses the process I/O runtime. On Linux, compare it with
`std.Io.Evented` using a compiler that supports both modes. The benchmark
checks for `net_accept` in `std.Io.Operation` and rejects evented mode on Zig
0.17.1. Both modes compile with `0.18.0-dev.1708+99ab0934a`.

```sh
zig build bench-read -Doptimize=ReleaseFast -- evented 8
```

The host must allow io_uring setup. Setup failures stop the run. This Zig
0.18 development snapshot also lacks Linux evented hostname lookup. Use
threaded I/O for HTTP clients that need DNS.

The benchmark writes a local Xorb and makes positional reads and writes to one
temporary file. Each case rotates the paths, discards a warm-up round, and
reports 12 samples per path. Every output byte is checked outside the timer.
Timings exclude fsync, HTTP, directory lookups and filesystem daemon overhead.

| Case         | Work per sample                                                |
| ------------ | -------------------------------------------------------------- |
| `cold`       | Verify 16 MiB from eight ranges without retaining decoded runs |
| `whole`      | Write the cached 16 MiB file in one logical read               |
| `sequential` | Assign sixteen 1 MiB reads in ascending offset order           |
| `scatter`    | Read all 4,096 pages of the file in permuted order             |
| `tiny`       | Read 1,024 distinct cached 4 KiB files in permuted order       |

With multiple readers, sequential requests can finish out of order. Here
`cold` refers to decoded data. The OS page cache is warm.

`stream` and `direct` bypass the decoded cache in the cold case. `stream` uses
a file writer. `direct` decodes into a preallocated buffer and writes the
result to the file. `copy` stages cached output in the same kind of
preallocated buffer before writing. `writer` gives the cache the file writer
directly. `borrow` holds the returned vector through `writeVecAll` and then
releases it. Compare median `ns` within each case.

## Snapshot ingestion

```sh
zig build bench -Doptimize=ReleaseFast
zig build bench -Doptimize=ReleaseFast -- threaded 1
zig build bench -Doptimize=ReleaseFast -- evented 1
zig build bench -Doptimize=ReleaseFast -- uring 1
zig build bench -Doptimize=ReleaseFast -- serial dir /path/to/tree
```

The default mode is `serial` and the default scale is one. All modes write
objects to one temporary file. The timer includes the final file sync. Shards
use positional writes. Xorb writes use the selected backend.

- `serial` writes one Xorb at a time.
- `threaded` and `evented` schedule up to eight writes with `std.Io.concurrent`.
- `uring` submits raw Linux io_uring writes for Xorbs. Other operations use
  the process runtime. This measures a different path from `evented`.

The scale multiplies the generated file count. Cases include empty files,
small unique and duplicate files, one chunk per Xorb, random and zero-filled
8 MiB inputs, warm snapshots and edits to one chunk. The mixed tree replaces
every hundredth file in a 1,024-file tree. `dir` walks a stable tree and
streams each regular file through a reusable buffer.

Each CSV row reports elapsed time, logical throughput and counters for one
case. Compare `logical_B` with `input_B` and `encoded_B` when reuse skips
work. `xet_peak_B` counts live bytes at the allocator's peak.
`backend_submits` counts Xorb write jobs, or submission calls in `uring` mode.

## Checkpoint loading

`bench-checkpoint` compares safetensors reads through xet.zig and xet-core.
Use Python 3.10+ and the `hf_xet` wheel to seed the loopback CAS. Run the
following in a virtual environment. To select a different interpreter, pass
`-Dpython=/path/to/python` to the Zig build.

```sh
python3 -m pip install hf_xet==1.8.0
zig build bench-checkpoint -Doptimize=ReleaseFast
zig build bench-checkpoint -Doptimize=ReleaseFast -- --delay-ms 2 --rounds 6
zig build bench-checkpoint -Doptimize=ReleaseFast -- --readers 64 --delay-ms 5 --shards 1 --tensors 16
zig build bench-checkpoint -Doptimize=ReleaseFast -- --input-shards samples/*.safetensors
```

The fixture uploads four deterministic shards to an in-memory loopback CAS.
Each contains 64 tensors of 256 KiB. `--input-shards` uses real local shards
and keeps their encoded Xorbs in server memory. Both clients read the same
stored objects, with decoded and disk chunk caches disabled by default. Each
trial alternates client order and starts a fresh process per scenario. The
loader checks CRC32 against the original files and tensors. Timings include
these checks.

To compare sharing and retention, rerun with each policy separately.

```sh
zig build bench-checkpoint -Doptimize=ReleaseFast -- --cache-mib 128 --inflight-only
zig build bench-checkpoint -Doptimize=ReleaseFast -- --cache-mib 128
zig build bench-checkpoint -Doptimize=ReleaseFast -- --cache-mib 128 --prime
```

`--cache-mib` sets the Zig decoded RAM budget and the Python binding's disk
chunk cache setting. The two caches have different contents and admission
rules. Each worker gets an empty directory. `--prime` reads and checks every
shard once in that worker before the timer and request counters start. Inspect
`gets` and `wire_bytes` to determine actual reuse. Peak RSS includes priming.
`--inflight-only` shares Zig reservations until their last reader leaves and
keeps the reference chunk cache disabled. Shard caching stays disabled. These
cache options apply only to the loopback comparison with the Python binding.

The default Rust client uses the released Python binding. To benchmark native
xet-core directly, build the adapter at the revision pinned in
[Cargo.toml](checkpoint/reference/Cargo.toml). Both native clients then write
into Python-owned buffers and use native whole-file downloads for cache fills.

```sh
RUSTFLAGS="-C target-cpu=native" cargo build --release --manifest-path bench/checkpoint/reference/Cargo.toml
zig build bench-checkpoint -Doptimize=ReleaseFast -- \
    --core-lib bench/checkpoint/reference/target/release/libcheckpoint_reference.so
```

| Scenario          | Measured work                                             |
| ----------------- | --------------------------------------------------------- |
| `read-full`       | Keep whole shards in memory up to the retention limit     |
| `seq-read`        | Read in order through one reusable buffer of up to 16 MiB |
| `range-ordered`   | Read headers, then tensors in header order                |
| `range-scatter`   | Read headers, then tensors in seeded random order         |
| `batch-ordered`   | Batch adjacent ranges in windows of ordered tensors       |
| `batch-scatter`   | Batch adjacent ranges after shuffling the tensors         |
| `cold-file-batch` | Run batched scatter during background file downloads      |
| `cold-file`       | Run individual scatter reads during background downloads  |
| `mmap-scatter`    | Map original or populated files and copy shuffled tensors |
| `stage-first`     | Time both the full download and the mapped scatter        |

`read-full` stops before keeping another shard would exceed
`--retain-limit-mib` (512 by default). Memory is sampled before releasing the
buffers. The two `cold-file` scenarios keep foreground reads on the remote
client. `--jobs` limits background downloads (two by default). The `local`
rows use the original files. After `cold-file`, the loader also reopens the
populated copies for a separate `mmap-scatter` pass.

`--readers N` runs only `shared-page`. A barrier releases N independent reads
of the first 4 KiB of the same shard. Each reader verifies its own buffer. The
Zig adapter shares one download session for partial reads. Whole-file
downloads stay verified. The CSV counts actual transfers, including requests
from any reader that starts after the previous transfer has finished.

Batched reads use up to `--range-jobs` concurrent ranges (4 by default). Each
window holds up to `--batch-tensors` tensors (64) and `--batch-mib` MiB of
tensor payload (16). A larger tensor runs alone. The loader reads up to 8 KiB
of each header first and fetches any missing suffix. The Rust controls use the
same windows and merge rules with a worker pool.

CSV reports foreground seconds, seconds until both foreground and fills finish
(`ready_s`), bytes consumed, end-of-load anonymous RSS growth, process peak
RSS, reconstruction requests, object GETs and encoded object response bytes.
Setup and interpreter startup are outside the timer. The host page cache stays
active. The loopback fixture issues explicit tensor ranges. FUSE page faults,
hf-mount's adaptive readahead and the production CDN require a runner
measurement.

On a runner, replay the filesystem workload directly. Only Python is required.
The first two passes close and reopen every mapping. Their cache state depends
on the mount's existing contents and whether its background fills have
finished.

```sh
python3 bench/checkpoint/bench.py --hf-home /mnt/cache \
    --model Qwen/Qwen3-Omni-30B-A3B-Instruct --rounds 1 --max-shards 2 \
    --retain-limit-mib 10240 --scenarios mmap-scatter mmap-scatter read-full seq-read
```

`--files PATH ...` accepts explicit shard paths. `--hf-home` resolves Hub
snapshot and tree layouts. Use `--scenarios info` for the resolved paths,
sizes and mount sources. On a real mount the CAS counters are unavailable and
there is no reference CRC to compare against.

## Mapped checkpoint cache

`bench-cache` compares a single immutable pack with one loose file per
distinct shard. Both use verified xet.zig downloads. Loose files are
published individually. The pack is published as one generation. Readers
with the old generation open keep their original bytes.

The pack stores a little-endian header, a linear-probing table of 32-bit
slots and 48-byte records containing the full Xet ID, offset and length.
Each slot combines a one-based record number with a short fingerprint.
Lookups compare the full ID. The BLAKE3 checksum covers the index. The
first payload starts on a 4 KiB boundary. Each uncompressed shard starts
on a 64-byte boundary. Keep the mapping alive for all borrowed views.

```sh
zig build bench-cache -Doptimize=ReleaseFast -- --states warm evict --rounds 9
zig build bench-cache -Doptimize=ReleaseFast -- --input-shards samples/*.safetensors
zig build bench-cache -Doptimize=ReleaseFast -- --shards 1024 --tensors 1 --tensor-kib 64
```

Use the same Python environment as `bench-checkpoint`. Set `TMPDIR` to the
filesystem under test. The benchmark discards the first fill of each layout
and alternates fill order. Both fills are serial by default. `--pack-jobs`
controls pack workers only. Compare the reported job counts. Fill timings
include buffered publication and exclude a durability sync.

The fixture supports batch reconstruction and combines adjacent chunk
ranges within one Xorb. To exercise pack fills for many small files, run

```sh
zig build bench-cache -Doptimize=ReleaseFast -- \
    --shards 192 --tensors 1 --tensor-kib 1 --pack-jobs 4
```

Read the JSON lines by `kind`.

- `fill` records elapsed time, logical and allocated bytes, file count,
  reconstruction requests, object GETs and encoded response bytes.
- `read` separates mapping and ID lookup, header parsing, the first scan,
  a second scan on live mappings and unmapping. Both scans check CRC32.
  Any CAS request during the read phase fails the run.

Read trials shuffle the cases. The sparse case rotates the selected shard
and tensor. On POSIX it compares default readahead with `MADV_RANDOM` and
page-aligned `MADV_WILLNEED` for the relevant index, header and tensor pages.
Windows uses the default mapping policy.

`warm` reads the files before timing. `evict` syncs them and asks the OS
to discard clean pages. It requires `POSIX_FADV_DONTNEED` support in Python.
An eviction request cannot guarantee a cold disk read. Missing counters
are reported as null.
