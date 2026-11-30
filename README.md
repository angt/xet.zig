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

| Type | Role |
| --- | --- |
| `xet.Client` | HTTP transport for one CAS endpoint |
| `xet.Upload` | plans files and queues storage work for the caller |
| `xet.Download` | turns a plan into copy and fetch operations |
| `xet.Store` | callback that receives Xorbs and shards |

## Requirements

Zig 0.17.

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

## Upload a set of files

Use one session so the files share Xorbs and dedup metadata. `.per_file` asks the
server about the first chunk of every file and can discover more existing data.
`.per_session` asks once and only samples later chunks, which is faster for a new
snapshot.

```zig
var session = try client.uploadSession(gpa, .{});
defer session.deinit();
session.first_chunk_probe = .per_session;

for (readers) |reader| try session.addFile(reader);
try session.finish();

for (session.results()) |file|
    std.debug.print("{s}\n", .{xet.hash.toHex(file.file_hash)});
```

Call `flushBatch()` between files to publish each batch and release its file
plans. A flushed batch is visible immediately and survives a later failure. The
session keeps its chunk index and ordered results across flushes.

`downloadMany(outputs)` reads whole files in input order, batching as many as
fit. With independent writers and a thread-safe client allocator,
`downloadManyConcurrent(outputs, 4)` keeps up to four batches in flight, and
repeated IDs within a window share one verified stream.

## Keep a chunk manifest

Pass a caller-owned list to record one entry per chunk, including reused
chunks. Whole-file downloads accept the same list through `.chunks`, both in
`xet.Client.download` and in each `xet.Client.Output`.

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

## Reuse data from a previous snapshot

If a trusted snapshot or change journal proves a whole file unchanged, carry its
file ID forward. For a partially changed file, append known runs from the
destination's chunk index and write bytes only into the gaps.

```zig
var upload = xet.Upload.init(gpa, destination, .{ .io = io });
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

Sessions from `Client.uploadSession` accept `reuse` through their own file
handle, so a mixed snapshot can upload new files and reuse old runs in one
session.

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
const index = try xet.Download.Index.init(shard_bytes);

for (file_ids) |id| {
    var target = try index.plan(gpa, id);
    defer target.deinit(gpa);

    var cursor = try xet.Download.init(gpa, &target.plan, target.chunks, base);
    defer cursor.deinit();
    // Dispatch operations from cursor.next() to the storage backend.
}
```

`base` is an optional `xet.Download.Base` that finds chunks already present
locally, so they are copied instead of fetched. Pass `null` to fetch every chunk.
Each operation is either a `copy`, which checks the bytes against the expected
chunk, or a `fetch`, which decodes one run from a Xorb.

Set `cursor.resolver` to choose where terms are read from, for example frames
the caller can fetch itself. The callback returns a location for a term, or
`null` to use the plan's locations. `xet.Download.Frames` parses a stored
object's frame table and produces the byte range for a term:

```zig
const Stored = struct {
    frames: xet.Download.Frames,
    url: []const u8,

    fn locate(ctx: *anyopaque, term: xet.Download.Term) !?xet.Download.Location {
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

## Benchmark

```sh
zig build bench -Doptimize=ReleaseFast
zig build bench -Doptimize=ReleaseFast -- threaded 1
zig build bench -Doptimize=ReleaseFast -- uring 1
zig build bench -Doptimize=ReleaseFast -- serial dir /path/to/tree
```

The benchmark runs offline and writes every object into one temporary file. The
optional mode selects how those writes are submitted: positional calls, tasks
from `std.Io.concurrent`, or `io_uring` on Linux.

For the generated cases, the scale multiplies the file count. They cover empty
files, tiny unique and duplicate files, one chunk per Xorb, random and zero-filled
8 MiB files, warm snapshots, one dirty chunk, and a 1,024-file tree with every
hundredth file replaced. `dir` walks a stable tree instead and streams each file
through a reusable buffer.

Each case prints one CSV row with wall time, throughput, files/s, and counters
for Xorbs, shards, references, batches and allocations.

## Development

```sh
zig build test -Doptimize=ReleaseSafe
zig fmt --check src tests bench build.zig
zig build docs
```
