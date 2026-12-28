# Benchmarking Xet

Run from the repository root with Zig 0.17.1. The default suite uses fast
optimization, 64 MiB of seeded input, eight jobs and five measured rounds.
All 73 cases run locally. No credentials or extra tools are needed.

```sh
zig build test
zig build bench -- --list
zig build bench -- --runs 7 --save before.json
```

## Catch a regression

`zig build test` exercises allocation and transfer limits on fixed inputs
without a baseline. It checks raw and sparse encoding, buffer recycling,
warm reads, shared and local ranges, staging and overwrite alignment.
These checks run with the normal tests and have no speed requirement.

For relative checks, save a new **schema 2** baseline on each machine.
The earlier schema lacks cumulative allocation and I/O counts. After
changing one thing, repeat the affected cases and then the whole suite.

```sh
zig build bench -- codec push.sync http.upload --runs 7 --compare before.json
zig build bench -- --runs 7 --compare before.json --save after.json --fail
```

`--fail` requires at least five measured samples on each side. The command
writes the report before returning failure for a regression. Incorrect
outputs, leaks and incompatible baselines fail on their own. `--save` always
requires a new path. Use `--json` for JSON alone on stdout.

- Read `regressions` and `next`, then the affected row's `change`, `summary`,
  `mib_per_s` and `samples`. JSON times are in nanoseconds.
- `!` flags a cost increase exceeding both `--threshold` (5% by default) and
  three times the larger median absolute deviation (MAD). A decrease past
  both limits is a gain. `~` marks a change past the percentage threshold
  within the noise band. `new` means the old median was zero.
- Wall, CPU, wall plus sync, live heap peak, cumulative allocation growth,
  allocation count, HTTP client RSS, encoded size, positional reads and
  writes, writes ending off page boundaries and payload fetches are checked
  independently. A gain cannot cancel a regression. CPU deltas need nonzero
  medians on both sides. Faults, socket reads and concurrency are diagnostic.
- Compare on a quiet machine. Record the commit, filesystem and power mode.
  If a result is noisy or surprising, reverse build order, repeat with 11
  rounds and run the unchanged executable twice. Load can shift a whole run.
- Keep the Zig version, target CPU and features, CPU count, page size, build
  mode, jobs and dataset fixed. Input ID, chunk count, pacing, case names and
  byte counts are checked. Only an explicit selection can use a subset of a
  saved suite. Increase the schema in `main.zig` when case semantics change.

## Find the affected path

| Optimization | Cases to compare | What to watch |
| --- | --- | --- |
| Keyed BLAKE3 and duplicate chunks | `hash.std`, `hash.xet`, `hash.batch`, `hash.repeat` | Single-thread ratio and worker CPU |
| Chunking, read-ahead and manifest reuse | `scan.serial`, `scan.parallel`, `scan.file`, `scan.reuse` | CPU, allocations and positional reads |
| Xorb sizing and raw fallback | `codec.raw`, `codec.random`, `codec.head`, `codec.tail` | Peak, sum and allocation count |
| LZ4 and byte grouping | `codec.encode`, `codec.decode`, `codec.short`, `codec.bg4`, `codec.unbg4` | CPU, encoded size and scratch space |
| Match lengths and inputs | `lz4.token4` through `lz4.token32`, `lz4.varied`, `lz4.source` | Frame compression time and exact encoded bytes |
| Upload ownership and queueing | `push.sync`, `push.queued`, `push.lz4`, `http.upload` | Sum versus peak, RSS and encoded bytes |
| Deduplication and shard publication | `push.unique`, `push.prepared`, `push.repeat`, `push.relocated`, `push.tiny` | Reused and published bytes |
| Staging, verification and write locality | `pull.memory`, `pull.write`, `pull.file`, `pull.overwrite`, `pull.tight` | Peak, write CPU, off-page ends and sync |
| Range layout and local reuse | `pull.wide`, `pull.tiny`, `pull.local`, `pull.mixed`, `pull.shared` | Payload fetches, reads and writes |
| Decoded cache and pinning | `cache.fill`, `cache.borrow`, `cache.linear`, `cache.scatter`, `cache.evict` | Extra allocations on hits and bounded eviction |
| Indexed packs and batched reads | `pack.create`, `pack.scatter`, `pack.ranges` | CPU, syscall-facing I/O and allocations |
| Small-file batching and cache views | `http.batch`, `http.views` | Payload GETs, reuse and allocations |
| Large HTTP downloads | `http.fast`, `http.paced` | Client RSS, CPU split, concurrency and total time |

Use a separate baseline for each size and worker setting. Exercise the
larger window to include batching of consecutive ready terms.

```sh
zig build bench -- hash scan --jobs 1
zig build bench -- pull.tiny pack.ranges --jobs 16
zig build bench -- http.fast http.paced --mib 1024 --runs 5 --save gib.json
```

The last command writes 12 GiB including warmups, one output at a time.
Allow several GiB of RAM for the server and verification data at that size.
Temporary files use the current volume and are removed on exit.

## Change the codec

Save a fresh baseline with the new cases on each CPU before editing the encoder.
Run both groups together so a source-code speedup cannot hide a slower short match.

```sh
zig build bench -- codec lz4 --runs 9 --save codec-before.json
# After changing the encoder
zig build test
zig build bench -- codec lz4 --runs 9 --compare codec-before.json --fail
```

- `codec` times 8 MiB Xorbs. Encoding includes allocation. Chunking and
  round-trip checks are outside the timer. `codec.encode` and `codec.decode`
  use repeated 2 KiB halves. BG4 and float-like cases include byte grouping.
- `lz4` times 2 MiB of data in independent 64 KiB frames with preallocated
  output and reusable scratch. `lz4.tiny` uses 4 KiB frames. Every frame is
  decoded and checked after timing. The token cases repeat 4, 5, 6, 8, 12,
  16, 20, 28 or 32 bytes separated by three seeded random bytes.
- Source cases repeat embedded Zig benchmark files. The report checks a
  fingerprint of that text to reject comparisons across different inputs.
  `enc bytes` gives exact encoded lengths. Equal lengths alone do not prove
  byte-identical encodings.

## Read the numbers

Each case gets an excluded warmup. Successive rounds reverse case order.
Throughput uses logical bytes divided by median wall time. The table shows
nearest-rank p90 and MAD as a percentage of median wall time. Each column
is summarized independently. File downloads and the write-only control time
the final sync separately. Total adds that sync to wall time per sample.
Readback is outside timing. Pack creation includes publication without a
separate sync.

**Heap** measures bytes requested through the trial allocator. Peak is the
highest live amount above the initial level. Sum adds each new allocation
and positive resize or remap delta. Allocating and freeing the same 1 MiB
eight times can therefore show a 1 MiB peak and an 8 MiB sum. Allocs counts
successful allocations, resizes and remaps. Primed caches and scanner
capacity are excluded from warm measurements. Setup buffers, worker stacks
and allocator retention are outside these counters.

**RSS** is the high-water mark of a fresh HTTP client process on Linux
(with procfs) and macOS. A dash means unavailable. It includes runtime,
stacks, initialization and any warm cache. Large fixtures, readback and
the server live in separate processes. Small-file cases include their
local output buffers. Faults count minor page faults during the timed call.

**Work** counts payload GETs or in-memory source opens, successful positional
I/O operations, writes ending between OS page boundaries and reused bytes.
Encoded bytes cover frame bodies for reads and submitted objects for pushes.
Client CPU includes all its threads. Read and write CPU sum calling-thread
time in socket waits and positional writes. Other CPU includes verification,
decoding and scheduling. Peak network depth counts simultaneous socket waits.
`3+ %` is the share of bytes starting a write with two or more writes active.

## Fixtures

- `--mib` accepts multiples of eight from 8 to 1024. The seed is 1903.
  `--jobs` requests 1–16 workers. Individual algorithms may use fewer.
  Chunk digests are checked against Zig's keyed BLAKE3. After Zig upgrades,
  compare the two hashes within the new build and recheck full downloads.
- Additional codec cases use 8 MiB of random bytes, repeated halves of 4 KiB or
  32-byte blocks, or zeros with 128 KiB of random data at one end. The
  repeated hash input is all zeros. File scans use an 8 MiB buffer.
- Synchronous and queued uploads use a 1 MiB Xorb target with zero and
  4 MiB of staging respectively. The compressed case uses 8 MiB. Relocation
  republishes two reordered runs after flushing the first 8 MiB batch.
  The checked sink validates object metadata. Uploads disable SHA-256.
- Ordinary pulls use roughly 8 MiB uncompressed Xorbs. Wide uses one Xorb
  up to 64 MiB. Tight shares a 16 MiB staging budget. Tiny, local and
  mixed use one term per canonical chunk in 8 MiB. Mixed fetches every
  eighth term. Shared reads A, B, A, C from one compressed grant.
- Warm cache reads use 1 MiB sequential or permuted 4 KiB ranges. Eviction
  cycles through one-chunk files with eight slots and a 1 MiB byte limit.
  Tiny uploads and packs use 1,024 distinct 4 KiB files. Batched pack reads
  submit four interleaved adjacent slices per file.
- HTTP uses the normal client and a Zig loopback server. Pacing shares
  400 MiB/s across connections in 64 KiB steps. Serial upload streams an
  8 MiB file and checks each raw Xorb body against expected bytes. Batch
  and views read 32 distinct 4 KiB files eight times. The warm case checks
  every borrowed view and requires zero additional socket reads.
