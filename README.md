# xet.zig

Zig library for Xet, the content-addressed storage protocol behind Hugging
Face's Hub.

It reads and writes Xet file IDs, Xorbs and MDB shards, and moves them over
HTTP. Everything comes from `std`, so the module has no dependencies. A `Client`
talks to an authenticated CAS endpoint, while `xet.Upload` hands objects to a
caller-supplied `xet.Store`, so the library carries no Hub or filesystem policy.

- Streaming uploads from `std.Io.Reader` and downloads into `std.Io.Writer`
- Sessions that share Xorbs and dedup metadata across files
- Chunk manifests for callers that keep their own index
- Reuse of stored chunk runs when only part of a file changed
- Restore planning with a pluggable resolver for term locations

## Design

| Type                | Role                                                              |
| ------------------- | ----------------------------------------------------------------- |
| `xet.Client`        | HTTP transport for one CAS endpoint                               |
| `xet.Upload`        | packs files and schedules writes or returns work to the caller    |
| `xet.Download`      | shares active byte ranges across concurrent reads                 |
| `xet.Download.File` | plans verified local copies and remote fetches for one file       |
| `xet.Cache`         | shares decoded Xorb ranges and lends verified file bytes          |
| `xet.Manifest`      | owns the file layout and checked chunks from a shard              |
| `xet.Pack`          | lends slices from an immutable mapping                            |
| `xet.Pack.Index`    | resolves IDs to file offsets and lengths using only the directory |
| `xet.Pack.File`     | serves positional reads from an open pack                         |
| `xet.Store`         | callback that receives Xorbs and shards                           |

## Requirements

Zig 0.17.1. The application supplies the allocator and `std.Io`. Use the
same I/O runtime for the client and cache. Keep that runtime alive until all
readers, writers and borrowed buffers have finished.

## Installation

```sh
zig fetch --save git+https://github.com/angt/xet.zig
```

```zig
const xet = b.dependency("xet", .{ .target = target, .optimize = optimize });
exe.root_module.addImport("xet", xet.module("xet"));
```

## Quick start

```zig
const xet = @import("xet");

var client = try xet.Client.init(gpa, io, endpoint, token);
defer client.deinit();

const file = try client.upload(reader, .{});
_ = try client.download(file.file_hash, writer, .{});
try writer.flush();
```

`upload` publishes the Xorbs and the shard before it returns. `download` writes
through the writer but never flushes it, and a failed whole-file check can arrive
after bytes reached it, so call `flush()` on success and treat partial output as
disposable.

## Choose where work runs

The supplied `std.Io` handles transfers and, by default, parallel hashing.
To run parallel chunking and verification tasks on a separate pool, set
`compute` before starting transfers. Keep both runtimes alive through completion.

```zig
var cpu: std.Io.Threaded = .init(gpa, .{ .async_limit = .limited(4) });
defer cpu.deinit();
client.compute = cpu.io();
```

For a custom store, set `upload.compute` after `Upload.initConcurrent`, or pass
`.compute` to `Upload.init`. Storage writes keep their own runtime. Use a
thread-safe allocator across workers. `async` may execute inline and waiting for
a threaded job can block the caller. For a latency-sensitive event loop,
keep blocking work on workers. `Download.next` and `Upload.next` let the caller
control dispatch. A download request can wait for capacity or an earlier read.

## Read a local checkpoint pack

A pack stores complete files by Xet ID. Pass one entry per distinct ID.
The client verifies the downloads and atomically replaces the named file on
success. Use one job for serial fills or a thread-safe allocator for parallel
fills. Each worker batches small files into 64 KiB and streams larger files.

```zig
try client.createPack(dir, "checkpoint.pack", entries, 4);
```

For zero-copy reads, map the immutable file and keep the mapping alive for all
borrowed slices. `getMany` fills results in request order. Missing IDs give null.

```zig
const pack = try xet.Pack.open(mapped_bytes);
const shard = try pack.get(file_id) orelse return error.CacheMiss;
```

For a filesystem daemon, open the file once and bound the directory allocation.
The caller owns the handle. Keep the pack at a stable address, and drain reads
before closing that generation. Replacing the path leaves open readers on the
old generation.

```zig
var local = try xet.Pack.File.init(gpa, io, file, .limited(64 << 20));
defer local.deinit(gpa);
local.fallback = client.source();

var reads = try xet.Download.init(gpa, io, local.source(), .{});
defer reads.deinit();
try reads.read(file_id, offset, dest);
```

Only missing IDs use the optional fallback. A short local read fails. Keep
each pack and its fallback within one authorization scope. Opening a pack checks
the index checksum. The payload is trusted local data.

To schedule storage yourself, `local.index.get(id)` and `getMany` return checked
64-bit offsets and byte lengths. For a caller-owned index, read
`Pack.Index.header_size` bytes, get the prefix length from
`Pack.Index.byteLen(header, file_size)` and pass that prefix to
`Pack.Index.open(prefix, file_size)`. Keep the prefix alive while using the index.

To build a pack from a custom source, call
`xet.Pack.create(gpa, io, dir, name, entries, source, jobs)`. The source provides
`pub fn downloadMany(self: @This(), outputs: []const xet.Download.Output) !void`.
It verifies each ID, writes to the borrowed writers and finishes all work
before returning. Calls can overlap across jobs. The pack checks byte counts.

## Upload a set of files

Use one session so the files share Xorbs and dedup metadata. `.per_file` asks the
server about the first chunk of every file and can discover more existing data.
`.per_session` asks once and only samples later chunks, which is faster for a new
snapshot.

```zig
var session = try client.uploadSession(gpa, .{});
defer session.deinit();
session.first_chunk_probe = .per_session;

for (readers) |reader| _ = try session.addFile(reader);
try session.finish();

for (session.results()) |file|
    std.debug.print("{s}\n", .{xet.hash.toHex(file.file_hash)});
```

HTTP and custom stores accept `addFile` for a reader, `addBytes`
for a slice and `addChunks` for trusted chunks. Each returns a file result.
For a stream of writes, declare `var file: xet.Client.UploadSession.File = undefined;`
and call `try session.beginFile(&file);`. Both backends initialize the file
in place and provide `write`, `reuse`, `finish` and a standard writer in
`interface`. Check `file.err` after a writer failure and release the file
with `file.deinit()`. Wait for publication before updating bucket paths.

Chunks known to be new are packed immediately. Deduplication can look ahead
up to 64 chunks for a possible match. Incremental writes retain at most
1 MiB of copied chunks for lookup, so a long stored run may take several
queries. Contiguous chunks can borrow the input until the call returns.
The chunker, open Xorb, queued operations and index use separate storage.

Call `flushBatch()` between files to publish each batch and release its file
plans. A flushed batch is visible immediately and survives a later failure. The
session keeps its chunk index and ordered results across flushes.

Set `session.dedup_source` to an `xet.Upload.Source` to reuse a caller-owned
index of chunks known to exist at the destination. The session checks its own
index and shard hints first, then the caller index, then the remote probe policy.
Keep the source alive throughout the session. Return null for a miss.
Use the query allocator for temporary storage and the returned nodes only.
Keep long-lived index data on your own allocator.

## Download a set of files

`downloadMany(outputs)` reads whole files in input order, batching as many as
fit. With independent writers and a thread-safe client allocator,
`downloadManyConcurrent(outputs, 4)` keeps up to four batches in flight.
As batches finish, idle workers help with independent reads in the remaining
batches. Files that can share one object request stay together. Repeated IDs
within a window share one verified stream.

For independent byte ranges with known offsets, pass disjoint destination slices
in any order. Within a call the client joins overlapping and adjacent ranges of
the same file and fetches up to the requested number of runs concurrently.
Each range has the same integrity guarantees as a partial `download`. The caller
controls payload memory by choosing how many slices to submit together.

```zig
try client.readRanges(&.{
    .{ .id = shard_b, .start = expert_b_offset, .dest = expert_b },
    .{ .id = shard_a, .start = expert_a_offset, .dest = expert_a },
}, 4);
```

## Share reads across callers

Keep one session per authorized store. Resolve paths to immutable file IDs in
the application and pin an ID for each open handle. FUSE, NFS and prefetch
workers can call the same session concurrently.

```zig
var reads = try client.downloadSession(gpa, .{
    .max_requests = 16,
    .max_bytes = 64 << 20,
});
defer reads.deinit();

try reads.read(id, offset, dst);
try reads.readRanges(&.{
    .{ .id = id, .start = a, .dest = first },
    .{ .id = id, .start = b, .dest = second },
});
```

Clamp each range at EOF. Use disjoint destinations and thread-safe allocators.
The session splits oversized reads and limits concurrent source calls and
logical bytes in flight. Transport buffers, decoder scratch and caller memory
are outside this limit. A single read uses preallocated scheduler slots.
The I/O runtime may allocate task state. Batches can also allocate descriptors.

When a read overlaps one active fill, `read` and `readRanges` can start the
missing prefix or suffix while waiting for the shared bytes. This uses a spare
slot only when the entire extra interval fits the remaining byte budget.
If the runtime cannot run another task, the caller finishes that interval
after the shared fill. Manual scheduling through `next` leaves every source
call to the caller.

The producer writes directly into its destinations. Other requests can copy
overlapping bytes after a successful fill. A canceled waiter can leave early.
If the producer returns `error.Canceled`, waiting readers retry the missing
bytes. Other errors propagate to the waiters. Finish all calls before releasing
the session or its client. The session keeps no completed payloads. A later
read fetches again unless the source provides a cache.

For a custom backend, pass a `Download.Source` to `Download.init(gpa, io, source,
options)`. The source writes an inclusive interval to a borrowed writer. To
schedule the work yourself, initialize `Download.Request` with a sorted,
contiguous run and call `reads.next(&request)`. Each operation exposes `id`,
`range` and `writer`. Call `op.run()` to use the source, or fill the writer and
call `op.complete()` or `op.fail(err)` exactly once. Completion consumes the
operation even on a short fill. Dispatch outstanding work before calling
`next` again, since it can wait for capacity or overlapping work. Join issued
operations before releasing their buffers and descriptors.

A range read has no whole-file hash check. For a verified cache fill, use
`client.download`, `downloadManyConcurrent` or `client.createPack`. A mapped
hit from `Pack.get` can go straight to the caller without passing through the
session.

When the destination is already in memory, pass a `std.Io.Writer.fixed` over
it. Whole-file downloads can decode directly into the unused buffer, with
workers filling disjoint slices and the caller advancing the writer in file
order. Keep the buffer exclusive until the call returns. Discard its contents
on error, including any prefetched bytes past the writer's end.

## Share Xorb data between readers and fills

Attach a cache before starting any workers. Keep one per authorization scope.
A hit can skip the network entirely, so the application must still authorize
each open. Drop the cache when access changes.

```zig
var cache = try xet.Cache.init(gpa, io, .{
    .max_bytes = 128 << 20,
    .max_entries = 2048,
});
defer cache.deinit();
client.cache = &cache;
defer client.cache = null;

const opts: xet.Client.DownloadOptions = .{
    .range = .{ .start = offset, .end = offset + len - 1 },
};
if (try client.borrow(id, opts)) |hit| {
    var read = hit;
    defer read.release();
    try writer.writeVecAll(read.buffers());
} else {
    _ = try client.download(id, writer, opts);
}
```

For a file or socket writer, call `client.download` directly. It already sends
cached runs as a vector. Use `client.borrow` when a filesystem reply or other
consumer needs to keep the bytes alive. Pass a nonempty inclusive range or
omit it for the entire file. A single run needs no descriptor allocation.
Multiple runs share one vector of immutable slices, without a contiguous copy.

Keep the `Cache.Read` in place once you take its vector. The slice descriptors
are mutable for `writeVecAll`, which restores them after partial writes.
Release exactly once **after** the last operation completes, including on
cancellation. No cache lock is held during the write. Keep the cache at a
stable address and use a thread-safe allocator.

`client.borrow` can fetch a plan and fill missing data. A newly fetched range
has `read.verified == false`. A whole file or a hit on a verified file has
`read.verified == true`. A disabled cache, empty output, custom chunking or
insufficient capacity can return `null`. Retrying via `download` can fetch a
second plan. Prefer `download` upfront for large streaming transfers.

For verified cache hits only, `cache.get` lends one contiguous slice and
`cache.borrow` spans runs. Both can join a pending fill. `cache.write`
leaves the writer untouched on a miss. The cache indexes verified positions
by file offset within each hash bucket. After pinning the first run, a vector
lookup follows consecutive positions under one lock. Waiting for a pending
fill temporarily releases the lock.

For a queue of small files, `cache.getPrefix(ids, views)` fills caller-provided
slots up to the first miss or multi-run file. It returns the occupied slice.
Call `xet.Cache.View.releaseAll(slice)` after the last consumer finishes.
The lookup and release each take the cache lock once per group. Waiting
for an in-flight fill temporarily releases the lock.

A whole-file fill publishes file slices after verifying the file ID. A partial
read can reuse decoded data only through a reconstruction plan. Matching uses the
Xorb hash and a covering chunk interval, even across files and URL changes.
Each run has one inline file position. Shared and repeated runs can remember
up to `max_entries` extra positions across the cache. Missing positions can
still require a plan. Custom chunking strategies bypass
the cache. Ordered batches can serve a prefix of verified single-run files
from cache. Independent batches can also serve a cached suffix. Keeping the
middle together lets a single grant cover nearby files even with cache hits
between them. A requested chunk list still requires reconstruction.

The cache reserves decoded data and frame offsets up front and evicts the
least recently used idle runs. Consecutive terms covered by the same run
count once against the byte budget. `max_entries` separately bounds the
index and the number of terms in an admitted plan. Metadata, worker scratch,
transport buffers and caller buffers are extra. Whole-file fills can use
temporary hashes for repeated runs and large parallel transfers. A hash
can be reused only at a canonical chunk boundary.
Plans that exceed either limit or cannot evict enough idle data stream through
the ordinary path. Set `.retain = false` for in-flight sharing only. Leave
`client.cache` null to disable both. `cache.stats()` returns a snapshot of usage,
pins that joined a fill, hits, evictions and capacity bypasses.

A custom backend can pass an `xet.Download.File.Plan` and
`xet.Download.File.Opener` to `cache.borrowPlan` or `cache.tryConsume`.
A null result requests the caller's normal streaming path and leaves the
writer untouched. A successful borrow is independent of the plan's lifetime.

## Keep a chunk manifest

Pass a caller-owned list to record one entry per chunk, including reused
chunks. Whole-file downloads accept the same list through `.chunks`, both in
`xet.Client.download` and in each `xet.Client.Output`. The same slice of
`xet.hash.Node` works with `xet.Download.File.init` and `xet.Upload.Run`. Keep the
Xorb placements separately when you need to reuse runs on upload.

```zig
var chunks: std.ArrayList(xet.hash.Node) = .empty;
defer chunks.deinit(gpa);

const file = try client.upload(reader, .{
    .chunks = &chunks,
    .sha256 = false,
});
try saveManifest(file.file_hash, chunks.items);
```

Set `.sha256 = false` when the destination only needs the Xet ID. Reuse the
list's capacity between files with `clearRetainingCapacity()`. To scan local data
without a connection, use `xet.chunker.Chunker` and `xet.chunker.Iterator`.

## Stream to a custom store

Use a bounded window when the store can accept concurrent Xorb writes.

```zig
var upload = try xet.Upload.initConcurrent(gpa, io, destination, 2);
defer upload.deinit();

for (readers, 0..) |reader, i| _ = try upload.addFile(i, reader, .{});
try upload.finish();
```

One producer feeds the session. The allocator and store must be thread-safe.
Keep the session at a stable address. The window limits outstanding Xorb writes
in addition to the Xorb being packed. File plans, the chunk index and the read
buffer use separate memory. Writes can complete out of order. `finish()` and
`flushBatch()` wait for them before publishing a shard. A failure can leave
unreferenced Xorbs at the destination.

Set `upload.external_source` before adding files to supply a dedup index. An
optional `may_contain_fn` can rule out a first chunk cheaply. Return true
whenever unsure so the library keeps looking ahead for a matching run.

For caller-managed scheduling or reference notifications use `Upload.init`.
Only this mode exposes work through `next()` and `pending()`.

## Reuse data from a previous snapshot

If a trusted snapshot or change journal proves a whole file unchanged, carry its
file ID forward. For a partially changed file, append known runs from the
destination's chunk index and write bytes only into the gaps.

```zig
var upload = xet.Upload.init(gpa, destination, .{ .compute = io });
defer upload.deinit();

var file: xet.Upload.File = undefined;
try upload.beginFile(&file, file_index, .{});
defer file.deinit();
try file.reuse(prefix); // xet.Upload.Run
try file.write(changed_bytes);
try file.reuse(suffix);
const result = try file.finish();

try upload.close();
while (upload.next()) |issued| {
    var op = issued;
    errdefer op.deinit();
    if (op.work == .store) try destination.put(op.work.store);
    op.complete();
}
try upload.finish();
return result.file_hash;
```

A run carries a stored Xorb hash, a starting chunk index and a borrowed slice of
`xet.hash.Node`. The caller proves the destination still holds that Xorb and that
the nodes describe its chunks. Splices must fall on chunk boundaries of the new
file, and after an insertion or deletion the chunker must resynchronize before a
suffix is reused. Reuse still computes the Xet file ID and segment checks, but
skips the optional whole-file SHA-256.

Use `manifest.runs()` to iterate the original Xorb placements in file order.
Each `next()` returns an `xet.Upload.Run` that borrows the manifest's chunks.
Both upload backends accept these runs through `file.reuse` when the destination
has the data. A normal HTTP reconstruction alone lacks the chunk hashes needed
to build a manifest.

One thread owns each `Upload` planner and its open file. Drain `upload.next()`
during ingestion, call `upload.close()` to queue the final Xorb, then drain
again. Keep each issued operation alive until its storage write completes and
release it with `op.complete()` or `op.deinit()`. Reference operations only need
`op.complete()`, since the destination already holds that Xorb. Publish with
`flushBatch()` or `finish()` after draining.

## Restore files from a snapshot

Open one index per shard, then plan and dispatch each file. The index borrows the
immutable shard bytes and can be shared by workers.

```zig
const index = try xet.Manifest.Index.init(shard_bytes);

for (file_ids) |id| {
    var target = try index.plan(gpa, id);
    defer target.deinit(gpa);

    var cursor = try target.cursor(gpa, base);
    defer cursor.deinit();
    // Dispatch operations from cursor.next() to the storage backend.
}
```

`base` is an optional `xet.Download.File.Base` that finds chunks already present
locally, so they are copied instead of fetched. Pass `null` to fetch every chunk.
Each operation is either a `copy`, which checks the bytes against the expected
chunk, or a `fetch`, which decodes one run from a Xorb.

Set `cursor.resolver` to choose where terms are read from, for example frames
the caller can fetch itself. The callback returns a location for a term, or
`null` to use the plan's locations. `xet.Download.File.Frames` parses a stored
object's frame table and produces the byte range for a term:

```zig
const Stored = struct {
    frames: xet.Download.File.Frames,
    url: []const u8,

    fn locate(ctx: *anyopaque, term: xet.Download.File.Term) !?xet.Download.File.Location {
        const self: *const Stored = @ptrCast(@alignCast(ctx));
        if (!xet.hash.eql(self.frames.hash, term.hash)) return null;
        return .{
            .hash = term.hash,
            .range = term.range,
            .url = self.url,
            .byte_range = try self.frames.range(term.range.start, term.range.end),
        };
    }
};
```

## Development

```sh
zig build test -Doptimize=ReleaseSafe
zig fmt --check src tests bench build.zig
zig build docs
```

Benchmarks live in [`bench/README.md`](bench/README.md).
