# xet.zig

A standalone Zig library for Xet CAS. It uses the standard library for
I/O, HTTP, threading and cryptography. It reads and writes Xet file IDs,
Xorbs and MDB shards. The library takes an authenticated CAS endpoint
supplied by the application. It has no Hub or filesystem policy.

## Stream a file

```zig
const std = @import("std");
const xet = @import("xet");

pub fn roundTrip(
    gpa: std.mem.Allocator,
    io: std.Io,
    endpoint: []const u8,
    token: []const u8,
    input: *std.Io.Reader,
    output: *std.Io.Writer,
) !xet.Hash {
    var client = try xet.Client.init(gpa, io, endpoint, token);
    defer client.deinit();

    const file = try client.upload(input, .{});
    _ = try client.download(file.file_hash, output, .{});
    try output.flush();
    return file.file_hash;
}
```

## Transfer a directory

Use one upload session for all files so they share Xorbs and dedup metadata.
For a new snapshot, `.per_session` probes the first chunk once and samples
later chunks. The default `.per_file` also probes the first chunk of each
file, which can discover more existing data on the server.

```zig
var session = try client.uploadSession(gpa, .{});
defer session.deinit();
session.first_chunk_probe = .per_session;
for (readers) |reader| try session.addFile(reader);
try session.finish();
for (session.results()) |file|
    std.debug.print("{s}\n", .{xet.hash.toHex(file.file_hash)});
```

For independent output writers and a thread-safe client allocator, use
`try client.downloadManyConcurrent(outputs, 4)` to run up to four batches
of up to 48 files concurrently. Use `client.downloadMany(outputs)` when the
writers must be called in input order.

To keep a local chunk manifest, supply a caller-owned list. The upload adds
one entry per chunk, including reused chunks. A whole-file download accepts
the same list through `.chunks`, including per-output lists in a batch.

```zig
var chunks: std.ArrayList(xet.hash.Node) = .empty;
defer chunks.deinit(gpa);
const result = try client.upload(reader, .{ .chunks = &chunks, .sha256 = false });
try saveManifest(result.file_hash, chunks.items);
```

Use `.sha256 = false` when the destination only needs the Xet ID. The default
also calculates SHA-256 when the full byte stream is available. For a directory,
reuse the list's capacity with `clearRetainingCapacity()` between files. To scan
local data independently, use `xet.chunker.Chunker` and `xet.chunker.Iterator`.

## Publish large snapshots in batches

Call `try session.flushBatch()` between files to publish the current HTTP upload
batch and release its file plans. Call `finish()` after the last file. Each
flushed batch is visible immediately and survives a failure in a later batch.
The session keeps its chunk index and ordered results across flushes.

For caller-scheduled `xet.Upload`, `flushBatch()` can return
`error.PendingOperations`. Complete the outstanding operations from `next()`
and retry `flushBatch()`.

## Reuse data from a previous snapshot

Keep the path-to-file-ID manifest in the application. If a trusted filesystem
snapshot or change journal proves a whole file unchanged, carry its ID forward.
For a partially changed file, append known runs from the destination's chunk
index and feed bytes for the gaps in target file order.

```zig
var upload = xet.Upload.init(gpa, destination, .{
    .io = io,
    .report_references = false,
});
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

A successful `upload.finish()` publishes the file metadata. The caller can
then publish the returned file ID in its directory manifest.

A run supplies a stored Xorb hash, the starting chunk index and a borrowed
slice of `xet.hash.Node`. Each node supplies a chunk hash and its byte length.
The caller guarantees the object is reachable and the nodes describe that
range. Splices must fall on chunk boundaries of the **new** file. After an
insertion or deletion, read through the dirty region until the chunker has
resynchronized before reusing a suffix. Direct reuse computes the normal Xet
file ID and segment checks and omits the optional whole-file SHA-256.
`Client.uploadSession` files also accept `reuse`.

One thread owns each `Upload` planner and its open file. Drain `upload.next()`
during ingestion, call `upload.close()` to queue the final Xorb, then drain
again. Keep each issued operation alive until its storage write completes.
Call `op.complete()` on success or `op.deinit()` on failure. Use a thread-safe
allocator when a worker can release a payload during planning or another
worker's release. Publish with `flushBatch()` or `finish()` after draining.
Setting `report_references = false` skips the
notification and node copy on a dedup hit. The default delivers each reference.

## Restore files from a snapshot

Open one index for each shard containing the file and its Xorb metadata.
The index borrows the immutable shard bytes and can be shared by workers.
Each plan owns its allocations and can outlive the index.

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

To read only the missing frames, set `cursor.resolver` to a backend that maps
a term to a transport location. The callback runs synchronously on the planner
for each missing run. Returning `null` selects the existing plan location.
The backend supplies a URL valid for the chosen byte range. For example, a
backend holding a parsed frame table for one object can use this callback.

```zig
const Stored = struct {
    frames: xet.Download.Frames,
    url: []const u8,

    fn locate(ctx: *anyopaque, term: xet.Download.Term) !?xet.Download.Location {
        const self: *const @This() = @ptrCast(@alignCast(ctx));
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

Use `Frames.init(object_bytes)` when storing a complete object, or
`Frames.initTail(footer_with_trailer, object_size)` with a cached V1 footer.
Keep the footer bytes immutable for the lifetime of the table. For asynchronous
metadata I/O, a worker can call `fetch.useLocation(location)` after lookup and
before `fetch.write()`. The latter verifies every decoded chunk.

## Offline snapshot benchmark

```sh
zig build bench -Doptimize=ReleaseFast -- serial 1
zig build bench -Doptimize=ReleaseFast -- threaded 1
zig build bench -Doptimize=ReleaseFast -- uring 1
zig build bench -Doptimize=ReleaseFast -- threaded dir /path/to/stable/tree
```

The scale multiplies the file count. The generated cases cover empty files,
tiny unique and duplicate files, one chunk per Xorb, random and zero-filled
8 MiB files, warm snapshots, one dirty chunk, and a 1,024-file tree with
every hundredth file replaced. Two cases reuse a known prefix and rescan the
edited tail in one write or in 64 KiB writes. Setup reads back the encoded
object and shard from disk and imports real chunk placements for the warm
cases. The benchmark checks file IDs between scan and reuse, including the
ordered IDs for the mixed tree. In `dir` mode it walks
regular files recursively and streams each through a reusable 1 MiB buffer.
Supply a stable input tree. Paths, permissions and directory manifests remain
application-owned.

The three modes select the **object write** backend. All write a temporary
append-only file on the current filesystem. `serial` uses positional writes,
`threaded` dispatches them through `std.Io.concurrent`, and Linux `uring`
submits positional writes to a real io_uring and drains completion events.
Both concurrent backends hold up to eight issued objects. The ring starts
submitting at four and collects completions in batches. The planner can keep
ingesting while the writes are pending. The example publishes metadata
synchronously after outstanding writes, batches every 256 files and syncs the
output once per measured case. The temporary file is discarded after the run.

CSV reports wall time, logical MiB/s, files/s, input bytes and calls, reused
runs, external index lookups, reference events, object and shard writes, encoded
bytes, batches, peak held object operations and source read calls (including
EOF probes). Backend submissions count positional write jobs in serial/threaded
mode and ring submit calls in uring mode. Allocator calls count successful
allocations, frees, resizes and remaps. Peak bytes measure live allocations
requested by Xet. Fixture generation, external index memory, worker stacks,
the directory read buffer and OS page cache are outside this measurement.
Generated cases start with resident input. `dir` includes traversal and reads.
