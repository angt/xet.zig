# xet.zig

Transfer files by content ID with Zig 0.17.1 and the standard library.
The application owns paths, permissions, the I/O runtime and publication
of names. Xet turns bytes into objects and reconstructs bytes from IDs.

| I want to | Start here |
| --- | --- |
| Upload one file or restore it to a writer | [Client](#one-file-over-http) |
| Sync a tree and reuse earlier scans | [Scan and UploadSession](#scan-once-and-upload-many-files) |
| Load model weights into a file while readers wait | [Download.Fill](#follow-a-download) |
| Serve random reads for a mount | [Download](#positional-reads) |
| Share decoded data across readers | [Cache](#decoded-cache) |
| Serve an immutable local collection | [Pack](#immutable-packs) |
| Store objects elsewhere or schedule every write | [Upload and Store](#custom-storage) |
| Repair from a shard and local chunks | [Manifest and Download.File](#plans-manifests-and-repair) |
| Compute identities without a server | [chunker and hash](#chunk-boundaries-and-ids) |
| Bound concurrent work and measure traffic | [Budget, Compute and Stats](#resources-and-progress) |

## Add the package

Pin the revision you intend to deploy in `build.zig.zon`. For a local
checkout use `.xet = .{ .path = "../xet.zig" }` under `.dependencies`.
For a published revision use `zig fetch --save=xet` with its Git URL and
commit. Import the `xet` module on the target that needs it.

```zig
const std = @import("std");
const xet = @import("xet");
const Io = std.Io;
const Allocator = std.mem.Allocator;
```

Add the dependency to your executable in `build.zig`.

```text
const dep = b.dependency("xet", .{ .target = target, .optimize = optimize });
exe.root_module.addImport("xet", dep.module("xet"));
```

The Zig examples below share the four declarations above. They take open
handles and application resources as parameters. Run `sh tests/guide.sh`
to check them against the public module. `zig build docs` generates the
declaration reference in `zig-out/docs`.

## One file over HTTP

A Hub or another service supplies a content-addressed storage (CAS)
endpoint and a raw access token. `Client.init` copies both and accepts
an optional trailing `/v1` or `/v2`. Give the client a stable address
before starting work. Keep it alive until all jobs and adapters finish.

```zig
pub fn roundTrip(
    a: Allocator,
    io: Io,
    endpoint: []const u8,
    token: []const u8,
    bytes: []const u8,
    out: *Io.Writer,
) !xet.Hash {
    var client = try xet.Client.init(a, io, endpoint, token);
    defer client.deinit();
    const file = try client.upload(.{ .bytes = bytes }, .{});
    const n = try client.download(file.file_hash, out, .{});
    if (n != file.size) return error.SizeMismatch;
    try out.flush();
    return file.file_hash;
}
```

Use a grant with the permissions needed by the operation. For separate
read and write grants use separate clients. Refresh credentials in the
application. Drain work before replacing a client. Keep shared budgets
and counters alive across refreshes.

**A successful upload publishes content.** The application can now
publish its name and file ID. Xet splits a file into chunks, packs
chunks into objects called Xorbs and records their locations in shards.
Several files can share one Xorb. `Upload.Result` contains `file_hash`,
`size` in bytes and `xorb_count`, a segment count that can include
several references to one Xorb.

**A successful whole download verifies the file ID.** Bytes can reach
a writer before verification. Write to a temporary file, check any
expected length, flush, apply your durability policy and only then
replace the destination. On any failure discard the partial output.
A pipe or callback may already have observed bytes. Buffer them first
if the recipient needs verified input.

| Operation | What success establishes |
| --- | --- |
| `client.getPlan` | The server supplied reconstruction metadata |
| `client.download` with `.range` | Bytes for the requested interval, possibly clipped at EOF |
| `Download.read` | Exactly the requested number of bytes from the chosen source |
| `client.download` without `.range` | The complete file matches the requested Xet ID |
| `UploadSession.add` or `file.finish` | The session accepted a file and computed its ID |
| `UploadSession.finish` | The remaining data and shard writes succeeded |

### Writers and batches

For files, pass the original `&writer.interface`, including through
helpers. Xet can place ranges directly in a regular positional file.
Use an empty temporary file opened with `.read = true` and without
append mode. A transforming writer receives an ordered stream. A fixed
writer allows direct placement into disjoint slices. Keep its entire
buffer exclusive until return, even beyond the current logical end.

```zig
pub fn restoreFile(
    client: *xet.Client,
    io: Io,
    id: xet.Hash,
    tmp: Io.File,
    expected: u64,
) !void {
    var buf: [8192]u8 = undefined;
    var w = tmp.writer(io, &buf);
    const n = client.download(id, &w.interface, .{}) catch |err|
        return w.err orelse err;
    if (n != expected) return error.SizeMismatch;
    try w.flush();
}
```

Use `client.downloadMany(outputs)` for ordered whole files. It can
prefetch the current file. `client.downloadManyConcurrent(outputs, limit)`
shares one request limit across files and ranges. One serializes requests,
zero fails and `null` uses the shared request count or eight. With spare
capacity, identical canonical IDs can share a verified stream within a
window of 4,096 outputs. Custom strategies are checked independently.

Each `Download.Output` needs an `id` and a `writer`. Keep writers, scratch,
chunk lists and view slots independent. Flush writers on success. A
failure can leave several outputs partially or completely populated.

| Optional field | Caller contract |
| --- | --- |
| `size` | Scheduling hint. Check the delivered size yourself |
| `view` | Pointer to a null `?Cache.View`. A returned view replaces the write. Release every populated slot even after a batch error |
| `base` | Stable local file with optional prior CAS ID and canonical nodes |
| `reuse_buffer` | Separate scratch for a complete local reconstruction when a writer cannot rewind |
| `chunks` | Append nodes in order using the client allocator. Discard newly appended entries on failure |
| `strategy` | Independent boundary detector for this file, incompatible with `base` |

Single-file `Client.DownloadOptions` shares `base`, `reuse_buffer`,
`chunks` and `strategy`. It also takes `range` and a positive `window`
(default eight). A range excludes `base` and `chunks`. One request at a
time still permits parallel verification.

For an edit, supply `.base = .{ .file = old, .id = prior_id }`. Omit
`id` for a local-only base. Pass `.nodes` from a scan to make exact
matches available. For other local files set `client.files` to a
`Download.Files` callback that returns an open handle by ID and size,
or `null`. Calls can overlap. Keep handles open and unchanged until the
transfer ends. Store output separately from every candidate.

On a failed reuse attempt Xet can rewind and fetch again. For a
non-rewindable sink offer enough `reuse_buffer` for the entire result.
Otherwise Xet can skip the local attempt. A shared stream can use the
largest scratch slice offered by its outputs.

## Scan once and upload many files

Use one producer per session. Keep the session in place. Add nearby
files together when readers usually fetch them together. This gives
the packer a chance to put them in the same Xorb.

```zig
pub fn publishFiles(client: *xet.Client, a: Allocator, files: []const Io.File) !void {
    var s = try client.uploadSession(a, .{});
    defer s.deinit();
    for (files) |file| _ = try s.addFile(file, .{});
    try s.finish();
    for (s.results()) |r| std.debug.print("{s}\n", .{xet.hash.toHex(r.file_hash)});
}
```

`flushBatch` publishes completed files and releases their plans. The
session keeps its index and retained results. A later error cannot undo
a published batch. `results()` exposes the ordered slice after successful
`finish` and until `deinit`. Set `retain_results = false` before adding
files when recording each result directly. `deinit` cancels pending
work and frees resources. It never substitutes for publication.

### Choose the input you already have

| Input | Call |
| --- | --- |
| Contiguous bytes | `s.add(.{ .bytes = data })` |
| Stream from its current position through EOF | `s.add(.{ .reader = reader })` |
| Empty file | `s.add(.{})` |
| Seekable file from offset zero | `s.addFile(file, .{})` |
| Complete scan | `s.addFile(file, .{ .data = result.data, .size = size })` |
| Prefix followed by an unread file suffix | `s.addPrepared(.{ .prefix = &p }, .{ .file = file, .size = total })` |
| Bytes in several callbacks | `s.beginFile(&file)`, writes, `file.finish()`, `file.deinit()` |

`Upload.Input` works with `client.upload`, `s.add` and custom storage.
It consumes trusted complete `chunks` first, then `bytes` and a `reader`
as one continuous stream. A cut can cross the bytes/reader boundary.
All fields are optional and borrowed for the call. Complete chunks
must have correct hashes and valid boundaries for this file and strategy.
An earlier EOF may cease to be a boundary after an append. Use
`addPrepared` for this case.

### A full scan

A `Scan` reads exactly `size` bytes from offset zero without moving the
file cursor. Use the same chunking strategy for the scan and upload.
This example assumes canonical boundaries.

```zig
pub fn addChanged(
    s: *xet.Client.UploadSession,
    scan: *xet.Scan,
    io: Io,
    file: Io.File,
    size: u64,
    buf: []u8,
    old: xet.Hash,
) !?xet.Upload.Result {
    const result = try scan.file(io, file, size, buf, .{
        .retain = if (size <= buf.len) .chunks else .{ .nodes = 128 * 1024 },
    });
    if (xet.hash.eql(result.id, old)) return null;
    return try s.addFile(file, .{
        .size = size,
        .base = old,
        .data = result.data,
        .scratch = if (result.data == .chunks) &.{} else buf,
    });
}
```

Initialize `var scan: xet.Scan = .{ .allocator = a }` and defer
`scan.deinit()`. A scan invalidates the previous result's lists.
A file bigger than the buffer needs at least two bytes of scratch.
Xet alternates halves of the buffer to overlap reading and hashing.

- `.none` computes the ID. Pass `.size` to constrain the next file read.
- `.chunks` requires the entire file to fit. The data borrows the
  original buffer. Keep it intact until the upload returns.
- `.{ .nodes = limit }` keeps hashes and sizes. On overflow the scan
  still returns the complete ID with `.data = .none`.

Retained chunks or nodes determine the extent. Keep scan data separate
from upload scratch and output chunk lists. A previous CAS ID in `base`
can enable indexed reuse with nodes. For a large replacement,
`s.tryRewrite(file, size, old, scratch)` may already add the file.
Only `null` calls for the normal scan and add path.

`Scan.Options.writer` receives a copy during scanning and can run on a
read-ahead task. Keep it exclusive and flush after success. An optional
atomic `progress` accumulates bytes. `compute` selects a compute runtime.
The application must detect changes to a mutable source.

### A prepared prefix

```zig
pub fn resumeUpload(
    s: *xet.Client.UploadSession,
    a: Allocator,
    head: []const u8,
    file: Io.File,
    total: u64,
) !xet.Upload.Result {
    const p = try xet.Scan.prefix(a, null, head, head.len == total);
    defer a.free(p.chunks);
    if (head.len == total) return s.addPrepared(.{ .prefix = &p }, null);
    return s.addPrepared(.{ .prefix = &p }, .{ .file = file, .size = total });
}
```

`Scan.prefix` always uses canonical boundaries. Pass `null` for scalar
work or a `Compute` value for parallel work. The descriptor slice belongs
to the caller. Chunks and tail borrow `head`. Set `final` only at EOF.
A prefix of `Scan.max_chunk_size` bytes contains at least one full chunk.

The file suffix starts at `p.len` and stops at the **total file size**.
A short read fails. Extra bytes are ignored. The prefix must be
unchanged. Xet joins the unfinished tail to the suffix, reopens a chunk
cut solely by an earlier EOF and reapplies a custom strategy to the
original bytes. Passing `null` consumes the entire prefix, tail included.
An optional `Prepared.fallback` overrides the next-file hint for one call.

### Incremental writes and tuning

Initialize an `xet.Upload.File` in place. Between `beginFile` and
`file.finish()` use `file.write(bytes)` or `&file.interface`. Inspect
`file.err` after `error.WriteFailed`. Always call `file.deinit()` before
starting another file or releasing the session.

`writeIndexed(io, source, offset, nodes)` reads and checks missing
chunks. `reuse(run)` trusts a run already present at the destination.
Both require valid chunk boundaries at each splice. Referencing stored
runs can omit the optional whole-file SHA-256. The Xet ID still applies.

- `Client.UploadOptions.pack` selects `.auto`, `.none`, `.lz4` or
  `.bg4_lz4` compression. The default target is 8 MiB of decoded data
  per Xorb. The format allows 64 MiB and 8,192 chunks per Xorb. A single
  chunk can exceed the target. `sha256` defaults to true. A `chunks`
  list receives nodes with the session allocator.
- `limits` defaults to two requests without a budget and 64 MiB of
  queued encoded bytes. Explicit limits can reduce shared capacity.
  One request serializes writes and probes. A zero byte limit sends
  synchronously. An oversized Xorb can drain the queue first.
  `queue_threshold` defaults to 4 MiB of raw or encoded data.
- `probes.first` accepts `.auto`, `.per_file`, `.per_session`,
  `.adaptive` or `.never`. Auto backs off for known files below
  `per_file_min` (256 KiB by default). Unknown lengths probe per file.
  `sample` independently enables eligible global lookups. `.none` on
  `probes` disables both. Local indexes and explicit bases still work.
- Between files `prefetchChunks` can start distinct lookups for auto
  and per-file policies. It replaces unused speculative work.
  `probeWait` reports a minimum wait after repeated synchronous misses.
  `fallback_chunk` hints at a later file. `before_upload` can enforce
  application ordering before a Xorb is sent or queued.

## Positional reads

`Download.ByteRange` uses inclusive offsets. The interval `[7, 7]`
selects one byte. Reversed intervals and `[0, maxInt(u64)]` fail with
`error.InvalidRange` because a byte count must fit in `u64`. In contrast,
`Download.Range` takes a starting offset and a destination. Its length
is the slice length.

Use `client.readRanges(ranges, concurrency)` for a single scatter read.
For a mount, keep one `client.downloadSession(a, options)` per immutable
authorization scope. Overlapping callers can join an active read.
Retaining bytes for later reads is a separate cache decision.

```zig
pub fn pread(
    reads: *xet.Download,
    id: xet.Hash,
    size: u64,
    offset: u64,
    dest: []u8,
) !usize {
    if (offset >= size) return 0;
    const n: usize = @intCast(@min(dest.len, size - offset));
    try reads.read(id, offset, dest[0..n]);
    return n;
}
```

`reads.readRanges` groups adjacent or overlapping file intervals even
when input is unsorted. Destinations must be disjoint. Empty slices
need no work. Keep buffers valid until return and discard partial output
on error. Check for arithmetic overflow when converting host offsets.

For a custom backend call `Download.init(a, io, source, options)`.
A `Download.Source` contains a context and `read_fn`. It must write the
exact inclusive interval or fail, and release the writer before returning.
`source.read` validates the interval and delegates. In a scheduled read,
completion also checks the byte count. The HTTP adapter `client.source()`
checks the count itself. Use `source.readRanges` for a standalone batch.

`max_requests` (16) and `max_bytes` (64 MiB) limit simultaneous
source calls and logical bytes in flight across the session. Both must
be positive. Large reads split. An attached client budget can lower
the request cap. Keep the source, client and session stable until all
operations have been consumed. Call `reads.deinit()` once.

### Drive the scheduler yourself

`Download.Request.init(ranges)` accepts one file, sorted by start,
with no holes. Overlap is valid. An empty list or a single empty slice
requires no work. Use an automatic batch for scattered work.
Keep the request at a stable address, with its descriptors and buffers
alive. Choose one scheduling interface for its lifetime.

| Interface | How to make progress | When storage is free |
| --- | --- | --- |
| `reads.next(&req)` | Dispatch each issued operation before calling again. This call can block | After null or error **and** all issued work has joined |
| `reads.poll(&req)` | Dispatch `.ready`, retry `.pending` when progress is possible | At `.done` or terminal error |

Consume each operation exactly once. `try op.run()` drives the source
and consumes the operation even on error. Alternatively write the
interval to `op.writer` and call `try op.complete()`. A short fill fails.
Use `op.fail(err)` or `op.cancel()` only after the backend has stopped
using the writer. `op.deinit()` is cancellation. Never defer it across
another consuming call.

For a polled request call `reads.cancel(&req)` to stop new work. Finish
or cancel all issued operations and keep polling until the terminal
error. Other readers can retry a canceled fill. A source failure can
reach all readers sharing that fill.

## Follow a download

When a model loader needs the header before the entire file arrives,
let one task write the file and let readers wait for their own regions.
Use an empty, readable and writable temporary file. Keep the handle
exclusive to this fill until all tasks have joined.

```zig
pub fn loadHeader(
    client: *xet.Client,
    io: Io,
    id: xet.Hash,
    file: Io.File,
    header: []u8,
) !u64 {
    var fill: xet.Download.Fill = .{ .io = io, .file = file };
    var buf: [8192]u8 = undefined;
    var job = try io.concurrent(xet.Client.fill, .{ client, id, &fill, &buf, .{} });
    defer _ = job.cancel(io) catch {};
    try fill.read(0, header);
    return try job.await(io);
}
```

Use `fill.wait(offset, len)` before your own positional read. A region
can become available out of order. An early read is **provisional**.
If the producer fails, discard derived results as well as file contents.
The producer flushes the file. With `base` or `client.files`, readers
wait for verification because retries may replace speculative bytes.
The producer accepts whole files only. If readers are already waiting
and launch fails, call `fill.fail(err)` once to wake them. A distant read
may be faster as a separate positional request.

## Decoded cache

Create `var cache = try xet.Cache.init(a, io, .{})` and attach it with
`client.cache = &cache` before sharing the client. A hit can bypass the
server. Use a separate cache for each permission scope. Finish all users
and release every pin before `cache.deinit()`.

```zig
pub fn streamOrBorrow(client: *xet.Client, id: xet.Hash, w: *Io.Writer) !u64 {
    if (try client.borrow(id, .{})) |value| {
        var read = value;
        return read.write(w);
    }
    return client.download(id, w, .{});
}
```

The caller flushes `w`. `client.borrow` can fetch missing runs. A null
result requests streaming fallback, for example when admission fails,
the cache is absent or the caller uses custom boundaries. A range can
come from a previously verified whole file. Inspect `read.verified`
before depending on that property.

| Operation | Ownership |
| --- | --- |
| `cache.get(id, range)` | Optional single-run `View`. Release it once |
| `cache.getPrefix` and `getReadyPrefix` | Provide a slot per ID. Release the returned prefix with `Cache.View.releaseAll`. The ready variant stops at a pending fill |
| `cache.borrow(id, range)` | Optional verified `Read` spanning one or more runs. A miss drops partial pins |
| `read.buffers()` | Borrow a vector in file order. Keep the read at a stable address. Release after the last I/O completion |
| `read.write(w)` | Consumes the read on success **and** failure |
| `read.writeOrLend(w, slot)` | Consumes the read. An empty slot can receive a verified single-run whole file. Pass null for a range |
| `cache.write` | Write a cache hit, release it and return the count. Null means a miss |

For a plan authorized by the application, use `cache.borrowPlan` or
`cache.tryConsume` with an opener and `ReadOptions`. Null allows streaming
fallback. A partial plan alone cannot establish a verified file ID.
Use an allocator safe for the requested parallelism.

`max_bytes` reserves decoded bytes and frame offsets, including fills in
progress. The default is 64 MiB plus 8,192 offsets of eight bytes each.
`max_entries` defaults to 1,024 and limits resident runs and admitted
plan terms. Both limits must be positive. Pinned runs cannot be evicted.
`retain = false` drops each run on its last release and still allows
overlapping readers to share it. `cache.stats()` reports usage and hits.

## Immutable packs

A `Pack` stores decoded files in one local image. Its directory checksum
covers the index. Trust the payload or verify it separately. Keep the
opened generation immutable for its readers.

```zig
pub fn readLocal(
    client: *xet.Client,
    a: Allocator,
    io: Io,
    file: Io.File,
    id: xet.Hash,
    range: xet.Download.ByteRange,
    out: *Io.Writer,
) !void {
    var pack = try xet.Pack.File.init(a, io, file, .limited(16 << 20));
    defer pack.deinit(a);
    pack.fallback = client.source();
    try pack.source().read(id, range, out);
}
```

`Pack.File.init` loads only the directory with a caller-selected metadata
limit. It borrows the open file. Only an absent ID reaches `fallback`.
A bad interval or short local read fails. Keep the pack at a stable
address while a source borrows it. Flush the output after success.

- `Pack.open(image)` borrows a mapping. `get` returns a borrowed slice
  or null. `getMany` fills an equally sized output slice in input order.
- `Pack.Index.byteLen(header, file_size)` computes the required prefix
  from at least `header_size` bytes. Bound the allocation, then use
  `Index.open(prefix, file_size)`. Lookups return checked `Extent`
  values with byte offsets and sizes.
- `client.createPack(dir, name, entries, jobs)` verifies distinct
  `Pack.Entry` IDs and lengths and replaces the name on success.
  `Pack.create` accepts a custom `downloadMany` implementation. It must
  verify IDs and complete all writes. Use a positive job count and
  thread-safe resources when jobs can overlap.

## Custom storage

A `Store` receives `Store.Item` values with a `kind` of `.xorb` or
`.shard`, a hash, encoded data and raw size. A synchronous `put_fn`
borrows bytes until it returns. Copy anything retained. An optional
`take_fn` accepts ownership of a completed Xorb on success. Free that
buffer with the supplied allocator. On error ownership stays with Xet.

```zig
pub fn storeOne(a: Allocator, store: xet.Store, data: []const u8) !xet.Upload.Result {
    var u = xet.Upload.init(a, store, .{});
    defer u.deinit();
    const result = try u.add(0, .{ .bytes = data }, .{});
    try u.close();
    while (u.next()) |issued| {
        var op = issued;
        try op.run();
    }
    try u.finish();
    return result;
}
```

The integer in `add` identifies this file to the caller. The last
argument is `Upload.FileOptions`. For incremental packing use
`u.beginFile(&file, file_id, options)`. Finish and release each file
before starting another. Keep one producer in charge of the session.

| Dispatch | Publication |
| --- | --- |
| `Upload.initConcurrent(a, io, store, limits)` | Workers issue writes. Use a thread-safe store and allocator. `finish` drains and publishes |
| `Upload.init` with `next` | Drain during ingestion to bound queued memory. Close input, drain again and join issued work. `finish` writes the shards |
| `Upload.init` with `poll` | Close input when ready. Poll until `.done`, which includes shard completion. This path replaces `finish` |

For manual dispatch `next() == null` means the queue is empty at that
instant. `pending()` counts queued and issued work. `flushBatch` can
return `error.PendingOperations`. Drain and complete outstanding work
before retrying. Polling can allocate and encode a shard. It does not
invoke the store. A `.pending` result can mean that more input is needed.

An operation borrows its payload until consumed. `op.run()` uses the
store and consumes the operation on both success and failure. For your
own backend write `op.work.store` before `op.complete()`. A `.reference`
only reports existing content and requires completion without a write.
Disable those notifications with `report_references = false`. On failure
or cancellation, stop using the payload, call `op.fail(err)` or
`op.cancel()` and join all other issued work before `u.deinit()`.

`Upload.Source.init(&index)` adapts a public `find(nodes)` method to a
deduplication lookup. Return a matching prefix as an `Upload.Run` or
null. A false `mayContain(hash)` must guarantee a miss. Keep run nodes
alive during use. Attach the source through `dedup_source` on manual
options or an HTTP session, or `external_source` on a custom session.
`client.store()` adapts a CAS client to the same storage callbacks.
`putXorb` and `putShard` send already encoded objects.

## Plans, manifests and repair

A reconstruction plan describes what to fetch. A manifest also supplies
the expected chunks. Choose the smallest representation that has the
information your application needs.

- `client.getPlan(id, range)` returns a `Download.File.OwnedPlan`.
  Use `owned.plan` and defer `owned.deinit(client.allocator)`.
  `Plan.dupe(a)` copies terms, locations and URLs into a new owner.
- A `Plan` borrows ordered `Term` values and available `Location`
  records. Term ranges are **half-open chunk indices**. Location byte
  ranges are **inclusive encoded offsets**. `offset_into_first_range`
  and `output_length` trim decoded bytes. `file_hash` requires a whole
  file.
- `plan.validate()` checks structure. `validateChunks` checks supplied
  node sizes and the optional file ID. `plan.write(a, opener, w)`
  decodes in order and verifies an attached file ID. Flush on success.
- `client.opener()` handles HTTP object reads. A custom
  `Download.File.Opener` receives the Xorb hash, URL and optional byte
  range. Close every manually opened reader with the same opener.
  `Frames.init` or `Frames.initTail` reads a frame table. `frames.range`
  converts a half-open chunk interval into inclusive encoded bytes.

### Filter donors before a scan

For many same-size candidates, fetch a plan for a single interior byte
at `pos`. Call `owned.plan.sample(.{ .hash = id, .size = size }, pos)`.
A null result means the plan supplies no useful filter. The returned
sample can outlive the plan.

```zig
pub fn excludeDonor(
    sample: xet.Download.File.Plan.Sample,
    io: Io,
    file: Io.File,
    buf: []u8,
) !bool {
    if (buf.len < sample.len) return false;
    const n = try file.readPositionalAll(io, buf[0..sample.len], sample.offset);
    return sample.rejects(buf[0..n]);
}
```

Only true rules out a canonical candidate. A short read is inconclusive.
A boundary can occur in unrelated content. Verify the complete identity
of every survivor. For a known previous plan, `Download.File.reuseOffsets`
can suggest one local byte offset per target term. Null means no match.
Free an allocated offset slice and verify the reconstructed file.

### Reconstruct from a shard

`Manifest.fromShard(a, bytes, id)` owns the selected plan and chunks.
For several IDs use `Manifest.Index.init(bytes)` once, then
`index.plan(a, id)` for each. The index borrows immutable shard bytes.
The manifest can outlive the index. `manifest.runs()` yields borrowed
stored runs for uploads to the same destination.

```zig
pub fn repair(
    a: Allocator,
    m: *const xet.Manifest,
    base: ?xet.Download.File.Base,
    local: *const fn (xet.Download.File.BaseMatch) anyerror![]const u8,
    opener: xet.Download.File.Opener,
    out: *Io.Writer,
) !void {
    var cursor = try xet.Download.File.fromManifest(a, m, base);
    defer cursor.deinit();
    while (try cursor.next()) |issued| {
        var op = issued;
        defer op.deinit();
        switch (op) {
            .copy => |copy| try copy.write(try local(copy.source), out),
            .fetch => |*fetch| _ = try fetch.write(a, opener, out),
        }
    }
    try out.flush();
}
```

`Download.File.init` accepts a plan and matching expected chunks
directly. Keep both alive through the last fetch. A cursor can hold a
lookahead match. Release the cursor and every issued operation, then
call `m.deinit(a)` on the owned manifest.

A base matcher returns a `BaseMatch` for a `TargetChunk` or null.
`copy.write` checks length and hash. Preserve local bytes still needed
by future operations. A fetch verifies the decoded chunks. A shard
contains hashes with empty URLs. Use a hash-aware opener or supply
`cursor.resolver` to locate objects. A null resolution uses the plan.
`fetch.useLocation` can replace a location after an asynchronous lookup.
Keep the URL alive until completion.

## Chunk boundaries and IDs

`Hash` contains 32 bytes. Use `hash.toHex` and `hash.fromHex` for the
64-character Xet text form. Use `hash.eql` for equality, `hash.order`
for Xet ordering and `hash.Map(V)` for a table keyed by full IDs.
`hash.zero` is the empty file ID.

```zig
pub fn identify(a: Allocator, data: []const u8) !xet.Hash {
    const chunks = try xet.chunker.chunkBuffer(a, data);
    defer a.free(chunks);
    var tree: xet.hash.Aggregator = .{};
    for (chunks) |chunk| try tree.add(chunk.node());
    return tree.fileHash();
}

test "empty and single-chunk files use file IDs" {
    const t = std.testing;
    try t.expectEqual(xet.hash.zero, try identify(t.allocator, ""));
    const id = try identify(t.allocator, "abc");
    try t.expectEqual(xet.hash.fileFromRoot(xet.hash.data("abc")), id);
    try t.expectEqual(id, try xet.hash.fromHex(&xet.hash.toHex(id)));
}
```

A `chunker.Chunk` borrows bytes. Its `node()` contains the leaf hash
and byte length. Free arrays returned by `chunkBuffer` and `chunkWith`.
A canonical interior chunk is 8–128 KiB. The last chunk may be shorter.

- For fragments, keep a `chunker.Chunker` across calls. Advance by
  `result.consumed`, use each returned chunk before the next call,
  and finish the tail at EOF. Use `reset` for a new file and
  `deinit(a)` to free storage. `Iterator.next` can batch hashing.
  `Iterator.nextBorrowed` leaves the unfinished tail in its input.
- `chunker.Fixed.init(size)` gives a fixed-size detector. For other
  detectors adapt `next(previous, input) !?usize` with `Strategy.init`.
  Return a positive offset in the new input or null to continue.
  Optional `reset` runs before a file and after each chunk. Keep mutable
  detectors exclusive to a file. Boundary choices can change IDs.
- `chunker.Batch.collect` and `collectMore` reuse descriptor storage.
  Process returned chunks before the next call and handle the remainder.
  `hashBatch` hashes known boundaries. `reuse` can reuse matching input
  patterns. `isCompleteChunk` tests a canonical cut independently of EOF.
- `hash.data` identifies a chunk. `hash.aggregate` and `hash.xorb`
  compute Merkle roots from ordered nodes. Use `hash.file` or
  `Aggregator.fileHash` for a file ID. `Aggregator.root` returns the
  Xorb root. `Verification`, `verification` and `verificationNodes`
  compute verification hashes for runs. `keyed`, `internal` and
  `fromStandard` expose lower-level format operations.
- For independent ranges, create a `hash.Subtree` per run of complete
  chunks. Set `at_start` and `at_end` only for actual file edges. Join
  adjacent summaries in file order with `concat` or mutate the left
  summary with `append`. Release each owner with `deinit(a)`. Root
  and file ID stay null until both edges are known. Repeated hashes
  can require retaining every node. Re-chunk across edits until the
  old boundaries line up.

## Resources and progress

Start with defaults. Configure the client before sharing it. Use a
thread-safe allocator when calls, workers, probes or callbacks can
overlap. The client allocator owns HTTP work. An explicit session or
cache allocator owns its own data. Keep each allocator alive through
the final release of its allocations.

```zig
pub fn measured(
    a: Allocator,
    io: Io,
    endpoint: []const u8,
    token: []const u8,
    items: []const xet.Download.Output,
) !xet.Stats.Snapshot {
    var stats: xet.Stats = .{};
    var budget: xet.Budget = .{ .requests = 8, .compute = .{ .io = io } };
    var client = try xet.Client.init(a, io, endpoint, token);
    defer client.deinit();
    client.stats = &stats;
    client.budget = &budget;
    try client.downloadManyConcurrent(items, null);
    return stats.snapshot();
}
```

For shared use, allocate the budget and stats in the application and keep
them attached until after client teardown. The application still owns
the output writers and any returned views.

| Control | Scope and default |
| --- | --- |
| `Budget.requests` | 16 CAS requests across attached clients on the same I/O runtime, including metadata, probes and open responses |
| `Budget.staging_bytes` | 128 MiB shared by queued encoded uploads and logical prefetch outside the decoded cache |
| `client.prefetch_bytes` | 128 MiB read-ahead target per file outside the cache. Zero streams one term at a time |
| `Compute` | Up to eight lanes including the caller per batch. Below 512 KiB the default runs inline. Zero or one lane runs inline |
| `Download.Options` | Bounds active logical range reads across one scheduler |
| `Cache.Options` | Bounds admitted runs, decoded data and frame offsets |

A missing compute override uses the transfer runtime. Use a separate
runtime to control aggregate compute work. Request limits can reduce
concurrency without disabling parallel hashing. Staging is only part
of memory use. Include the open Xorb, scratch, indexes, client buffers,
queued plans, cache metadata and output storage in capacity estimates.
Use a bounded allocator when an allocation ceiling is required.

`Stats.snapshot()` samples independent counters. Logical bytes can roll
back after a failed file. `reused` counts locally supplied download
bytes and `deduplicated` counts upload bytes referenced instead of packed.
`verified` counts download bytes covered by file verification. `sent` and
`received` count object payload traffic including retries. They exclude
HTTP framing and can differ from logical bytes. `active_requests` counts
outstanding CAS requests. Join producers before resetting or reading
final totals.

## HTTP failures

Required requests retry eligible transport errors and HTTP 408, 429,
500, 502, 503 and 504 at most twice. Delays start at 250 ms and 1 s
with up to 25% jitter. Numeric `Retry-After` can extend a delay to 60 s.
Longer values and HTTP dates return the error. A retryable v2 shard
response shares this budget. Optional probes and previous plans can
fall back immediately. A replayed read skips bytes already delivered.

`client.transport.timeout_ms` defaults to 60,000 for connection setup
and each socket read. Uploads check progress at intervals in 1 MiB
increments. A stall may take two intervals to stop. Deadlines require
concurrent tasks and cancelable network I/O. Zero disables them.
`Client.Transport` exposes the same send, receive, body-error and retry
helpers for application requests. Keep it alive while its connections
are pooled.

| Failure | Caller action |
| --- | --- |
| `InvalidRange`, `InvalidOptions`, `InvalidConcurrency` | Correct the interval, incompatible fields or zero concurrency |
| `Unauthorized` or `Forbidden` | Check the grant and permission scope before starting another operation |
| `UnexpectedEndOfFile` while scanning or uploading | Recheck the file and rescan if the original prefix or extent changed |
| `SizeMismatch` or `HashMismatch` | Discard partial data and check the source, expected ID and strategy |
| `WriteFailed` or `ReadFailed` | Inspect the underlying writer or reader error when available |
| `Canceled` | Join workers and consume issued operations before releasing their buffers |

## Development

```sh
zig build test --summary all
sh tests/guide.sh
zig build docs
zig build bench -- --help
```

The benchmarks validate output. Compare the same workload, fixture,
job count, target and compiler mode. Report sync separately when the
timer excludes it. A memory-backed positional write exercises a
different part of the transfer than a real filesystem write.
