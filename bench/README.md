# Benchmark

Run the benchmarks from the repository root with `ReleaseFast`.

## Read buffers and Linux I/O

```sh
zig version
uname -r
zig build bench-read -Doptimize=ReleaseFast -- threaded 8
zig build bench-read -Doptimize=ReleaseFast -- evented 8
```

Use the same compiler, filesystem and worker count for each pair. The last
argument sets the concurrency window from 1 to 64. Try 1, 8 and 32. The
threaded mode uses the process I/O runtime. On Linux, `evented` initializes
`std.Io.Evented` and propagates setup failures. Zig 0.17.1's Linux evented
implementation references a missing `net_accept` operation. Use a newer
compiler for that mode. The evented benchmarks build with Zig
`0.18.0-dev.1708+99ab0934a`. Its Linux backend still lacks hostname lookup,
so keep HTTP clients on threaded I/O when they need DNS.

The benchmark writes a local Xorb and makes positional reads and writes to
one temporary file. Each case rotates the paths, discards a warm-up round,
and reports 12 samples per path. Every output byte is checked outside the
timer. The OS page cache stays warm. Timings exclude fsync, HTTP, directory
lookups and filesystem daemon overhead.

| Case | Work per sample |
| --- | --- |
| cold | Reconstruct and verify a 16 MiB file from eight ranges with no retained data |
| whole | Write all eight cached ranges as one logical read |
| sequential | Issue sixteen 1 MiB reads in order |
| scatter | Read all 4,096 pages of the file in permuted order |
| tiny | Read 1,024 distinct cached 4 KiB files in permuted order |

`stream` and `direct` bypass the decoded cache in the cold case. `stream`
uses a file writer. `direct` decodes into a preallocated buffer and writes
the result to the file. `copy` stages cached output in the same kind of
preallocated buffer before writing. `writer` gives the cache
the file writer directly. `borrow` holds the returned vector through
`writeVecAll` and then releases it. Compare median `ns` within each case.

## Snapshot ingestion

```sh
zig build bench -Doptimize=ReleaseFast
zig build bench -Doptimize=ReleaseFast -- threaded 1
zig build bench -Doptimize=ReleaseFast -- evented 1
zig build bench -Doptimize=ReleaseFast -- uring 1
zig build bench -Doptimize=ReleaseFast -- serial dir /path/to/tree
```

The benchmark runs offline and writes every object into one temporary file. The
`serial` mode uses positional calls. The `threaded` and `evented` modes
run the same `std.Io.concurrent` tasks on the chosen runtime. The Linux
`uring` mode submits raw io_uring requests only for object writes.

For the generated cases, the scale multiplies the file count. They cover empty
files, tiny unique and duplicate files, one chunk per Xorb, random and zero-filled
8 MiB files, warm snapshots, one dirty chunk, and a 1,024-file tree with every
hundredth file replaced. `dir` walks a stable tree instead and streams each file
through a reusable buffer.

Each case prints one CSV row with wall time, throughput, files/s, and counters
for Xorbs, shards, references, batches and allocations.

## Checkpoint loading

`bench-checkpoint` compares the same safetensors reads through xet.zig
and xet-core. It requires Python 3.10+ and `hf_xet==1.8.0`. Install the wheel in
a virtual environment and put that environment's Python on `PATH`, or pass
`-Dpython=/path/to/python`.

```sh
zig build bench-checkpoint -Doptimize=ReleaseFast
zig build bench-checkpoint -Doptimize=ReleaseFast -- --delay-ms 2 --rounds 6
zig build bench-checkpoint -Doptimize=ReleaseFast -- --readers 64 --delay-ms 5 --shards 1 --tensors 16
zig build bench-checkpoint -Doptimize=ReleaseFast -- --input-shards samples/*.safetensors
```

The fixture uploads four deterministic shards to an in-memory loopback CAS.
Each contains 64 tensors of 256 KiB. `--input-shards` uses real local shards
and keeps their encoded Xorbs in server memory. Both clients read the same
stored objects, with caching disabled by default. Each trial alternates
client order and starts a fresh process per scenario. The loader checks CRC32
against the original files and tensors. Timings include these checks.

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
keeps the reference chunk cache disabled. Shard caching stays disabled.
The mounted and native Rust modes do not support these options.

The default Rust client uses the released Python binding. To benchmark native
xet-core directly, build the small adapter pinned to v1.8.0. Both native clients
then write into the same Python-owned buffers and use native whole-file downloads
for cache fills.

```sh
RUSTFLAGS="-C target-cpu=native" cargo build --release --manifest-path bench/checkpoint/reference/Cargo.toml
zig build bench-checkpoint -Doptimize=ReleaseFast -- \
    --core-lib bench/checkpoint/reference/target/release/libcheckpoint_reference.so
```

| Scenario | Measured work |
| --- | --- |
| `read-full` | Keep all shard bytes alive and sample anonymous RSS before releasing them. Stop before the next shard would exceed `--retain-limit-mib` of retained payload. |
| `seq-read` | Read each shard in order into one reusable buffer of up to 16 MiB. Remote clients request one range per buffer. |
| `range-ordered`, `range-scatter` | Fetch the eight-byte length and JSON header for every shard, then read each tensor once in file order or seeded shuffled order. |
| `batch-ordered`, `batch-scatter` | Read shard headers concurrently, group adjacent tensor ranges within each window, then check tensors in file or shuffled order. |
| `cold-file-batch` | Run batched scatter while complete shards download in the background. |
| `cold-file` | Keep the cold foreground handles on remote ranges and concurrently download each complete shard into an empty directory. `--jobs` bounds background fills. |
| `mmap-scatter` | Reopen all populated files, map them, then copy tensors in the same shuffled order. The `local` row runs the same loop on the original files. |
| `stage-first` | Download all shards into an empty directory, then reopen and run the mapped scatter. Timing includes both phases. |

`--readers N` runs only `shared-page`. A barrier releases N independent reads
of the first 4 KiB of the same shard. Each reader verifies its own buffer.
The Zig adapter shares one download session for partial reads. Whole-file
downloads stay verified. The CSV counts actual transfers, including requests
from any reader that starts after the previous transfer has finished.

Batched reads use up to `--range-jobs` concurrent ranges (4 by default).
Each window holds up to `--batch-tensors` tensors (64) and `--batch-mib` MiB
of tensor payload (16). A larger tensor runs alone. The loader reads up to
8 KiB of each header first and fetches any missing suffix. The Rust controls
use the same windows and merge rules with a worker pool.

CSV reports foreground seconds, seconds until both foreground and fills finish
(`ready_s`), bytes consumed, end-of-load anonymous RSS growth, process peak RSS,
reconstruction requests, object GETs and encoded object response bytes. Setup
and interpreter startup are outside the timer. The host page cache stays active.
The loopback fixture issues explicit tensor ranges. FUSE page faults,
hf-mount's adaptive readahead and the production CDN require a runner measurement.

On a runner, replay the filesystem workload directly. Only Python is required.
The first two passes close and reopen every mapping. Their cache state depends
on the mount's existing contents and whether its background fills have finished.

```sh
python3 bench/checkpoint/bench.py --hf-home /mnt/cache \
    --model Qwen/Qwen3-Omni-30B-A3B-Instruct --rounds 1 --max-shards 2 \
    --retain-limit-mib 10240 --scenarios mmap-scatter mmap-scatter read-full seq-read
```

`--files PATH ...` accepts explicit shard paths. `--hf-home` resolves both Hub
cache layouts and reports which mount actually contains each resolved checkpoint.
On a real mount the CAS counters are unavailable.

## Mapped checkpoint cache

`bench-cache` compares one immutable pack per checkpoint with one file per
unique shard. Both layouts stream identical, verified xet.zig downloads
into temporary files and publish by rename. The pack contains a little-endian
header, a linear-probing table of 32-bit slots, 48-byte records (full
Xet ID, offset, length), and contiguous uncompressed shard payloads. Each slot
packs a one-based record number and a short fingerprint into the same word. A hit
compares the full ID. The index has a BLAKE3 checksum. The first payload starts
on a 4 KiB boundary and each shard starts on a 64-byte boundary. The mapping owns
all borrowed tensor views.

```sh
zig build bench-cache -Doptimize=ReleaseFast -- --states warm evict --rounds 9
zig build bench-cache -Doptimize=ReleaseFast -- --input-shards samples/*.safetensors
zig build bench-cache -Doptimize=ReleaseFast -- --shards 1024 --tensors 1 --tensor-kib 64
```

Use the same Python environment as `bench-checkpoint`. Set `TMPDIR` to the
filesystem under test. JSONL separates verified fill, map and ID lookup, header
parsing, first traversal, repeated traversal on live mappings, and unmapping.
Each traversal checks the source CRC32. The sparse case rotates the selected
shard and tensor and compares default readahead with `MADV_RANDOM` plus
page-aligned `MADV_WILLNEED` for exactly the required index, header and tensor
ranges on POSIX. Windows uses a read-only file mapping with the system's default
readahead. Warm trials prime the page cache on Linux, macOS, FreeBSD and Windows.
Use `--states evict` where Python exposes `POSIX_FADV_DONTNEED`. This asks the OS
to discard the clean pages after syncing the files. Unavailable counters are
reported as null. Both fills are serial by default. Set `--pack-jobs N` to
measure concurrent downloads into the pack and compare the reported job counts.
The fixture serves batch reconstruction and combines adjacent chunk ranges in
one Xorb. To exercise pack fills for many small files, use
`--shards 192 --tensors 1 --tensor-kib 1 --pack-jobs 4`. Check the number of
reconstruction calls, object GETs and wire bytes alongside elapsed time.
Cache fills time buffered publication and exclude a durability sync. The pack
is a regenerable snapshot. Publication exposes the complete generation and
pinned readers keep their previous generation.
