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
of eight files concurrently. Use `client.downloadMany(outputs)` when the
writers must be called in input order.

## Publish large snapshots in batches

Call `try session.flushBatch()` between files to publish the current HTTP upload
batch and release its file plans. Call `finish()` after the last file. Each
flushed batch is visible immediately and survives a failure in a later batch.
The session keeps its chunk index and ordered results across flushes.

For caller-scheduled `xet.Upload`, `flushBatch()` can return
`error.PendingOperations`. Complete the outstanding operations from `next()`
and retry `flushBatch()`.
