# Benchmarking Xet

Run from the repository root with Zig 0.17.1. The default build uses fast
optimization, 64 MiB of seeded data, eight jobs and five measured rounds.
Everything runs locally. No credentials or additional tools are needed.

```sh
zig build bench
zig build bench -- --list
zig build bench -- --help
```

## Iterate on one change

1. Run the tests and save the full suite on a quiet machine.

   ```sh
   zig build test
   zig build bench -- --runs 7 --save before.json
   ```

2. Follow `Next` to a case and a control. Change one thing, then compare the
   affected cases. Groups and individual names can be combined.

   ```sh
   zig build bench -- hash pull.memory http.fast --runs 7 --compare before.json
   ```

3. Recheck the whole suite before keeping a change. Save the candidate even
   when a regression makes the command fail.

   ```sh
   zig build test
   zig build bench -- --runs 7 --compare before.json --save after.json --fail
   ```

Record the commit, filesystem and power settings with the results. Keep the
machine and workload fixed. Repeat close calls with both builds in reverse
order. A busy host can shift every sample in the same direction.

## Choose a control

| Question | Cases to compare | Where to look |
| --- | --- | --- |
| Has Zig caught up on keyed BLAKE3? | `hash.std`, `hash.xet`, `hash.batch` | `src/blake3.zig`, `src/hash.zig` |
| Does scanning scale from memory to a file? | `scan.serial`, `scan.parallel`, `scan.file` | `src/chunker.zig`, `src/scan.zig` |
| Did Xorb encoding, decoding or size change? | `codec` | `src/xorb.zig`, `src/lz4.zig` |
| Which match lengths got slower? | `lz4.token4` through `lz4.token32`, `lz4.varied`, `lz4.source` | `src/lz4.zig` |
| Does deduplication pay for itself? | `push.unique`, `push.repeat`, `push.tiny` | `src/upload.zig`, `src/store.zig` |
| Is the cost reconstruction, writing or extending a file? | `pull.memory`, `pull.write`, `pull.file`, `pull.overwrite` | `src/concurrent.zig`, `src/verify.zig` |
| Is the cache slow to fill or serve? | `cache.fill`, `cache.linear`, `cache.scatter` | `src/cache.zig` |
| Is the cost building the pack or reading by ID? | `pack.create`, `pack.scatter` | `src/pack.zig` |
| Does a CPU saving survive network pacing? | `http.fast`, `http.paced`, `pull.file` | `src/transport.zig`, `src/http.zig` |

For a larger transfer or a single-worker control, use a separate baseline
for each configuration.

```sh
zig build bench -- http --mib 1024 --runs 3
zig build bench -- hash scan --jobs 1
```

The first command writes 8 GiB including warmups, reusing one output path.
Allow several GiB of RAM for fixtures and readback at that size. The suite
uses a temporary directory on the current volume and removes it on exit.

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

## Read the report

- Each case gets one unmeasured warmup. Successive rounds reverse case order.
  Throughput uses logical bytes divided by median wall time. The table shows
  nearest-rank p90 and median absolute deviation (MAD) as a percentage of
  median wall time. Each column is summarized independently.
- CPU is process time across client threads. The loopback server runs in a
  separate process. Read and write CPU sum calling-thread time inside timed
  socket waits and positional writes. Other CPU is the per-sample remainder,
  including verification, decoding and scheduling. Use controls to isolate it.
- Reads and writes count successful instrumented Zig I/O operations. Peak
  counts simultaneous socket waits. `3+ %` counts the share of bytes written
  by calls starting while at least two other writes were active.
- Heap is peak live bytes requested through the trial allocator, in KiB.
  It excludes fixtures, preallocated outputs, warm indexes and caches,
  worker stacks and allocator retention. Use a process monitor for RSS.
  Allocs includes successful resizes and remaps.
- File downloads and `pull.write` time the final sync separately. Total adds
  that sync to wall time per sample. Readback and fixture preparation are
  outside timing. Pack creation includes publication without a separate sync.
  Encoded size counts frame bodies for reads and all published objects for pushes.

## Check regressions

`--compare` recomputes medians from the baseline samples. A change must exceed
both `--threshold` (5% by default) and three times the larger absolute MAD.
`!` marks regressions and `~` marks changes above the percentage threshold
within that noise band. Negative values favor the candidate. A new cost with
a zero baseline is marked `new`. CPU deltas need a nonzero median on each side.

Wall time, CPU, total time, heap peak, allocations and encoded bytes are checked separately.
A regression in any one flags the case. `--fail` requires at least five samples
on both sides and returns a failing exit status for regressions. Shorter runs
are exploratory. Incorrect outputs, malformed baselines and incompatible
configurations fail independently of `--fail`.

Use `--json` for JSON alone on stdout. `--save` writes the same report to a new
file and refuses to replace an existing one. Read `next` and `regressions`,
then inspect each row's `change`, `summary`, `mib_per_s` and `samples`.
Times in JSON are nanoseconds. Baselines must match the schema, Zig version,
target, CPU features and count, page size, build mode, jobs, seed, pacing,
input ID, chunk count and byte counts. Only an explicit selection can compare
a subset. Bump the schema in `main.zig` when changing the meaning of a case.

## Workload details

- `--mib` accepts multiples of eight from 8 to 1024. The random input uses
  seed 1903. Chunk digests are checked against Zig's keyed BLAKE3. On targets
  where the local path falls back to Zig, the single-thread cases can tie.
  After a compiler upgrade compare both within the new build, then recheck HTTP.
- `--jobs` requests 1–16 workers where supported. Xet may use fewer for small
  inputs. `scan.file` uses an 8 MiB buffer and a warm file.
- Push uses a checked in-memory sink with SHA-256 and compression disabled.
  Repeat submits the same file twice in one session, counts both logical
  copies and checks deduplication. Tiny files and packs use 1,024 distinct
  4 KiB files. Pack reads permute IDs after opening the index.
- Pull uses roughly 8 MiB uncompressed Xorbs. The write-only control issues
  sequential 1 MiB positional writes. Overwrite starts with a synced file of
  zeros. Warm decoded cache reads use sequential 1 MiB or permuted 4 KiB ranges.
- HTTP uses the normal client, v2 reconstruction, read-ahead and timeouts over
  plain loopback HTTP. The paced server shares a 400 MiB/s budget across
  connections in 64 KiB steps. Each download checks transfer counters and
  compares every output byte with the input.
