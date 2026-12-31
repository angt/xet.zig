# xet.zig

A Zig 0.17.1 library for streaming, storing and restoring files with the
Xet protocol used by Hugging Face. It depends only on the Zig standard
library.

The application supplies an allocator and `std.Io`. For HTTP transfers
it also supplies a content-addressed storage (CAS) endpoint and access
token. The application maps paths to Xet file IDs and decides when to
publish those paths.

## Quick start

From a Zig project with a `build.zig.zon`, run

```sh
zig fetch --save=xet git+https://github.com/angt/xet.zig
```

Add the module to your executable in `build.zig`.

```zig
const xet = b.dependency("xet", .{ .target = target, .optimize = optimize });
exe.root_module.addImport("xet", xet.module("xet"));
```

Given a CAS endpoint, token, Xet file ID and a `*std.Io.Writer`,
download and verify a file in four lines. For parallel file writes, pass
the interface of a temporary file writer opened with `.read = true`.

```zig
var client = try xet.Client.init(gpa, io, endpoint, token);
defer client.deinit();
_ = try client.download(id, writer, .{});
try writer.flush();
```

You can also upload a stream and download it by its Xet file ID.

```zig
const std = @import("std");
const xet = @import("xet");

fn roundTrip(
    gpa: std.mem.Allocator,
    io: std.Io,
    endpoint: []const u8,
    token: []const u8,
    reader: *std.Io.Reader,
    writer: *std.Io.Writer,
) !xet.Hash {
    var client = try xet.Client.init(gpa, io, endpoint, token);
    defer client.deinit();

    const file = try client.upload(reader, .{});
    _ = try client.download(file.file_hash, writer, .{});
    try writer.flush();
    return file.file_hash;
}
```

Pass the raw token. The client adds `Bearer`. Use `xet.hash.toHex` and
`xet.hash.fromHex` to convert between binary IDs and their 64-digit Xet
form.

Whole-file downloads hash the decoded chunks at their stored Xorb
boundaries and verify the resulting file ID. A failure can arrive after
bytes reach the writer. For a local file, write to a temporary file and
publish it only after the download and flush succeed. Range reads alone
cannot verify the whole file.

## HTTP failures

Required plans, object reads and uploads retry transient network
failures and HTTP 408, 429, 500, 502, 503 and 504 at most twice. Backoff
starts at 250 ms and 1 s with up to 25% jitter. A numeric `Retry-After`
can extend either wait to 60 s. Longer waits and HTTP dates return the
error to the caller. V2 shard errors marked `retryable` share this
budget. Optional deduplication probes and old plans fall back
immediately on failure.

A resumed read repeats the signed request and discards the prefix
already delivered. The caller still needs to discard partial output on
final failure.

Set `client.transport.timeout_ms` before sharing the client. The default
is 60 seconds for connection setup and each socket read. Uploads check
for progress every interval in 1 MiB increments. A stalled upload can
take up to two intervals to stop. Deadlines require a runtime with
concurrent tasks and cancelable network I/O. Set the value to zero to
disable them.

## Design

| Type                | Role                                                              |
| ------------------- | ----------------------------------------------------------------- |
| `xet.Client`        | HTTP transport for one CAS endpoint                               |
| `xet.Budget`        | shares request slots, a compute runtime and staging space         |
| `xet.Compute`       | sets the runtime and parallelism within a batch                   |
| `xet.Stats`         | tracks file progress, reuse and CAS traffic                       |
| `xet.Scan`          | hashes a local file and optionally retains chunks or an index     |
| `xet.Upload`        | packs files and schedules writes or returns work to the caller    |
| `xet.Download`      | shares active byte ranges across concurrent reads                 |
| `xet.Download.File` | plans verified local copies and remote fetches for one file       |
| `xet.Cache`         | shares decoded Xorb ranges and lends verified file bytes          |
| `xet.Manifest`      | owns the file layout and checked chunks from a shard              |
| `xet.Pack`          | lends slices from an immutable mapping                            |
| `xet.Pack.Index`    | resolves IDs to file offsets and lengths using only the directory |
| `xet.Pack.File`     | serves positional reads from an open pack                         |
| `xet.Store`         | callback that receives Xorbs and shards                           |

Xet splits files into chunks and stores groups of chunks in objects
called Xorbs. A shard records the Xorb ranges needed to reconstruct each
file. A local pack holds complete, decoded files and can serve reads
offline.

## Scan a local file

Use `Scan` to decide whether to transfer a file before opening a CAS
session. The caller supplies scratch space and the size to read from
offset zero. The scanner leaves the file position alone. It overlaps
hashing with one read into the other half of the buffer when the file
does not fit.

```zig
var scan: xet.Scan = .{ .allocator = gpa };
defer scan.deinit();

const result = try scan.file(io, file, size, buffer, .{
    .retain = if (size <= buffer.len) .chunks else .{ .nodes = 128 * 1024 },
});
if (xet.hash.eql(result.id, previous_id)) return;

_ = try session.addFile(file, .{
    .size = size,
    .data = result.data,
    .base = previous_id,
    .scratch = buffer,
});
```

With `.{}` options, only the file ID is computed. A node limit caps the
number retained. Exceeding it still returns the complete ID and `.none`,
so a partial index can never be mistaken for a full one. Reuse the
scanner across files. The lists are valid until its next scan or deinit.
Borrowed chunks also require the original buffer to stay intact. Keep
the source stable while using a result. The application handles metadata
checks on mutable files.

Set `.writer` to copy the bytes as they are hashed. The writer may run
on the read-ahead task. Keep it exclusive and use a thread-safe
allocator if shared with the scanner. Flush on success and discard
partial output on failure. An optional `.progress` counter accumulates
scanned bytes.

For an in-memory prefix, `Scan.prefix(gpa, compute, bytes, final)`
returns complete canonical chunks and a borrowed tail suitable for
`addPrefixed`. Pass `.{ .io = io }` for parallel work or `null` for
scalar chunking. Set `final` only at EOF. Free the descriptors with
`gpa.free(prefix.chunks)`.

## Upload a directory

Use one session to share Xorbs and deduplication metadata across files.
Feed it from one producer. By default Xet backs off first-chunk lookups
for small files after a miss and resumes them on a hit.

When readers usually request files in path order, feed them to the
session in that order. Small files share the open Xorb until it reaches
a packing limit or the session flushes. Keeping neighbors together lets
a batch read them from one response.

```zig
var session = try client.uploadSession(gpa, .{});
defer session.deinit();

for (files) |file| _ = try session.addFile(file, .{});
try session.finish();

for (session.results()) |file|
    std.debug.print("{s}\n", .{xet.hash.toHex(file.file_hash)});
```

- `addFile(file, .{})` reads a stable, seekable `std.Io.File` from
  offset zero. Pass `.size` for an exact byte count or use a retained
  [scan](#scan-a-local-file). Lend `.scratch` for the duration of the
  call or let the session allocate a buffer.

- `addReader(reader)` consumes a `*std.Io.Reader` from its current
  position to EOF. Use it for pipes, network streams and file slices.

- `addBytes` accepts a complete slice. `addChunks` accepts trusted
  chunks with matching hashes and boundaries.

- If you already scanned a prefix, call `session.addPrefixed(reader,
  chunks, tail)`. Pass the complete chunks and the unfinished bytes that
  follow them. Position the reader after both. The session joins the
  tail to the rest of the stream and borrows the prefix only until the
  call returns.

- For incremental writes, call `session.beginFile(&file)` with a
  `xet.Upload.File`. Use `file.write` or `&file.interface`. Inspect
  `file.err` on `error.WriteFailed`. Call `file.finish()` to queue its
  metadata and `file.deinit()` to release it.

- `flushBatch` publishes completed files between batches and frees their
  plans. The session keeps its index and results. A later failure cannot
  undo a successful flush.

- `finish` waits for outstanding Xorbs and publishes the remaining
  shards. `results()` borrows the ordered results until
  `session.deinit()`.

If you use each file ID as soon as the add call returns, set
`session.retain_results = false` before the first file. This keeps the
deduplication index across flushes and leaves `results()` empty. Wait
for a successful flush or finish before publishing the IDs.

### Tune uploads

Use `client.upload(reader, .{})` for one file. Both `upload` and
`uploadSession` accept the same options. Set `.limits` to cap one
session within the client's [shared budget](#share-an-execution-budget).

```zig
const file = try client.upload(reader, .{
    .limits = .{ .max_requests = 8, .max_bytes = 24 << 20 },
    .pack = .{ .sha256 = false },
});
```

- Omitting `.limits` uses the shared request count, or two without a
  budget. Explicit `.limits` default to two requests. Xorb writes,
  deduplication lookups and base plans share the smaller of the two
  limits. One makes requests serial and disables speculative probes.
  Zero is invalid.

- `max_bytes` bounds queued Xorb data after compression. The default is
  64 MiB. An oversized Xorb drains outstanding writes and goes straight
  to the store. Zero sends every Xorb synchronously. The current Xorb,
  input buffer, index, metadata and transport use separate memory.

- `queue_threshold` starts the HTTP write queue when a Xorb reaches 4
  MiB by default, before or after compression. Zero queues even small
  Xorbs when the limits permit it. Final publication still drains
  writes.

- Set `.pack` to choose a chunking strategy, compression or Xorb size.
  Uploads target 8 MiB of decoded data per Xorb. By default, `.auto`
  samples each chunk to choose plain LZ4 or byte grouping followed by
  LZ4 (BG4). If the frame would not shrink, the original bytes are stored.
  Set `.pack = .{ .compression = .lz4 }` to force plain LZ4. The other
  fixed choices are `.bg4_lz4` and `.none`.

LZ4 frames use the decoded size in the Xorb chunk header and omit the
optional content checksum. Readers validate any supplied checksums.
Whole-file downloads verify the file ID. For isolated ranges, compare
decoded chunks with trusted hashes when integrity is required.

A failed upload can surface on a subsequent write, at `flushBatch` or at
`finish`. Always check the result before publishing the file IDs.

Set `.probes` on either upload call or change `session.probes` between
files.

- `first` defaults to `.auto`. For `addFile`, `addBytes` and
  `addChunks`, files smaller than `per_file_min` (256 KiB) use adaptive
  probing. Files at or above the threshold and streams of unknown size
  probe per file. After the first miss, the default checks again once
  the open Xorb holds 128 KiB or at the next 256-file interval. If a
  batch of independent one-chunk files ends sooner, Xet can check a
  middle chunk before publishing. A hit can recover earlier buffered
  files. If all sampled chunks are new, Xet can resend unchanged data.

- Set `first` to `.per_file` to favor discovery, `.per_session` to try
  once, `.adaptive` to back off for every size or `.never` to skip
  first-chunk probes. Adaptive probes multiply the interval by `backoff`
  (default 16) on misses and reset it on a hit. Both `.auto` and
  `.per_file` support prefetch and the optional fallback chunk.

- `sample` independently enables lookups for eligible chunks by default.

- `.probes = .none` skips all remote chunk probes. This can save round
  trips on new data or send more bytes on repeated uploads. Session
  matches, shard hints and the caller index still work. Passing a base
  ID explicitly can still fetch its reconstruction.

Set `session.dedup_source = .init(&index)` to check a caller index
after the session and shard indexes, before a network probe. Keep the index
alive at a stable address. Its public `find(self, nodes: []const xet.hash.Node)`
returns `!?xet.Upload.Run`. Return null on a miss. On a hit, borrow a
prefix of `nodes` or return stable index nodes. Xet checks the hashes
and sizes and uses the input slice after lookup. An optional public
`mayContain(self, hash: xet.Hash) bool` can skip known misses.

The publisher can look ahead up to 64 chunks. Incremental writes keep at
most 1 MiB of copied chunk data for this lookup. The chunker, open Xorb,
pending writes, file plans and index use separate memory.

## Download files

`downloadMany` processes whole files in order. With independent writers
and chunk lists, `downloadManyConcurrent` can reorder work and share
requests for nearby ranges of a Xorb.

```zig
try client.downloadManyConcurrent(&.{
    .{ .id = id_a, .writer = writer_a, .size = size_a },
    .{ .id = id_b, .writer = writer_b },
}, 4);
```

The limit applies to this call, including a batch containing just one
file. Pass `null` to use the shared request count or eight without a
budget. A local limit can only reduce the shared limit. With a limit of
one, files stay in order and requests run serially. `downloadMany` also
preserves order, but can prefetch ranges of the current file. With a
higher limit, workers can borrow idle slots. Canonical files with equal
IDs share one verified stream within each window of 4,096 outputs.
`size` is an optional scheduling hint. The caller owns and flushes the
writers.

To borrow a verified whole file from a shared response, give each output
its own `var slot: ?xet.Cache.View = null` and set `.view = &slot`. If
Xet fills the slot, read `slot.?.bytes`. Otherwise it uses the supplied
writer. Release every populated slot before closing the cache, even on
batch failure.

Concurrent positional downloads can also share an exact Xorb chunk range
across different file IDs. Keep the output files open and exclusive
until the call returns. Readers copy blocks from the first output as
they land. Each file checks its own root. The batch shares up to 64
ranges and 8,192 chunk hashes without retaining decoded blocks. If
either limit is reached, new ranges can proceed independently.

An attached decoded cache still handles plans it can admit. Ordered
writers and local repairs that may rewind keep their existing paths.

For a single download, `.window` limits concurrent terms and defaults to
eight. The shared request budget also limits concurrency. Plan fetch
time never changes the window. A larger window can use more staging and
CPU even on a fast connection. With 8 MiB terms and a 16-request window,
ordered prefetch can use 128 MiB of staging. To keep the same request
limit with smaller buffers, lower `prefetch_bytes`.

A window of one keeps requests serial. For large whole files, Xet can
verify one group of frames while decoding the next. Set `compute.lanes`
to one to keep verification inline. The two buffers share 2 MiB across
terms or use 4 MiB for a single term. They count against both
`client.prefetch_bytes` and `budget.staging_bytes`. If either limit is
too low or the buffer allocation fails, Xet falls back before opening
the first range. Cached data and files that fit in the writer's unused
buffer need no extra staging.

Set `client.prefetch_bytes` before sharing the client. This per-file
target defaults to 128 MiB outside the cache. Ordered reads reserve the
bytes staged for each range until consumed. Positional reads reserve
decode space per active worker. Local repairs use up to eight workers
and at most 256 KiB per local read. Zero turns off read-ahead on these
paths. A single term can always make progress. Cache storage, repeated
ranges, transport buffers and verification use separate memory. For a
strict allocation budget, supply a bounded allocator and handle
`error.OutOfMemory`.

`client.download` accepts a `*std.Io.Writer` or a `*std.Io.File.Writer`.
Open the temporary file with `.read = true` for parallel positional
writes. Both `&writer` and `&writer.interface` work for a single file.
In a batch, use `.writer = &writer.interface` for each file.

```zig
var writer = file.writer(io, &buffer);
_ = try client.download(id, &writer, .{});
try writer.interface.flush();
```

For eligible whole files, Xet writes independent ranges at their final
offsets. The remote window allows one worker per 2 MiB of staging, up to
16. By default, parallel workers verify each group before reusing a
single 2 MiB buffer. Above eight workers, or when two full groups per
worker would exceed the staging target, the buffer shrinks to 896 KiB per worker.
An explicit `budget.compute` keeps its runtime and lanes. It overlaps
decoding and verification with two 2 MiB buffers per worker, or two
1 MiB buffers in the smaller configuration.

At eight workers, a fresh file can use ordered prefetch when the plan
spans more than one window and each term fits in one eighth of the
staging limit, up to 8 MiB per term. This lets a single writer batch
verified ranges while requests run in parallel. This optimization
leaves positional overwrites, fills, local repairs and shared batch
reads unchanged.

For sustained reads above eight workers, Xet prefers ordered prefetch
when the staging limit can hold a window of average-sized terms. Plans
made of large ranges (32 MiB or more before the final term) still use
positional writes. Small terms and long runs of maximum-sized chunks can
also use ordered reads. For either path, the default compute policy
divides hashing lanes across the remote window. With eight or more
workers, each verifies its own frames inline. An explicit compute policy
keeps its own runtime and lane count.

A slot is reused once its hashes have been merged in file order. Local
bytes without stored boundaries still use the chunker. If a local range
ends inside a chunk, Xet reads back the affected bytes using up to 128
KiB of scratch until the boundaries agree again.

Write-only files use the ordered path from the first request. Keep the
output exclusive to the download. Flush after success and discard the
temporary file on failure.

A download can reuse the same signed Xorb range at different positions
in one file, even with no cache attached. This also applies to partial
reads and a window of one. Each read starts with an empty set. When a
plan already requires a larger range, it can also serve smaller requests
covered by both its chunks and its byte range. The reader never combines
grants to request a wider range.

The streaming path can hold up to 64 repeated ranges and 16,384 frame
indexes per reconstruction. Encoded data and retained decompressed
frames share a 64 MiB limit, separate from the prefetch window, frame
metadata and decoder scratch. Other terms stream normally. The reader
checks the size of every occurrence and verifies the complete file in
output order.

To update a local file, pass its open handle and previous Xet ID. Write
to a separate destination and replace the old file only after success.

```zig
_ = try client.download(id, writer, .{
    .base = .{ .id = previous_id, .file = previous_file },
});
try writer.flush();
```

The client can ask the CAS for both IDs. It reads matching Xorb ranges
from the local file at their original offsets and verifies the complete
result. A matching prefix or suffix can move to a new offset. If the
previous plan is unavailable, the client uses the target plan alone. A
failed local read or a hash mismatch during reuse triggers one retry
without the base. The retry must still match the requested ID.

The ordered reader uses up to 4 MiB of scratch per slot for local reads.
When the writer has room for a whole term, Xet reads directly into it.
Positional workers group adjacent local ranges into jobs of up to 4 MiB
and stream larger terms alone. Each uses at most 256 KiB of read scratch.

If you already scanned the base with `xet.Scan`, pass its canonical
`.nodes` alongside `.file`. This can recover whole Xorbs even when the
previous plan is missing. Omit `.id` to keep the base local. Keep the
nodes alive until the call returns.

For other local files, set `client.files` to a `Download.Files` lookup
before sharing the client. The callback receives a candidate Xet file ID
and byte length for a complete Xorb in the requested plan. Return a
readable file or null. The client never queries the store for those
candidate IDs. Lookups from different downloads can overlap. Keep the
borrowed handles stable until the downloads finish. The client checks
the reconstructed file and can retry without local sources.

Keep the base open and stable until the call returns. Use `.base` only
for complete files with canonical chunk boundaries. Batch outputs accept
the same field. Xet can retry in place on a regular positional file or
when the entire result fits in the writer’s unused buffer.

For a pipe, append-only file or other streaming destination, optionally
set `.reuse_buffer` on the download or batch output. Keep this scratch
exclusive and separate from the destination until the call returns. Xet
uses it only for a local match when the writer cannot rewind and the
whole result fits. Only verified local reconstructions reach the writer.
When outputs share one stream, the largest offered slice can serve the
group. Without enough scratch, non-rewindable outputs skip local reuse.
Discard partial output on error, including after a remote retry.

For an in-memory destination, pass a `std.Io.Writer.fixed` over the
buffer. Workers can decode directly into disjoint slices. Keep the
buffer exclusive until the call returns. Discard its contents on
failure, including bytes prefetched beyond the writer's logical end.

## Read ranges

For a single batch, use `client.readRanges(ranges, concurrency)`. For a
filesystem daemon or concurrent prefetchers, share one session per
authorized store. Pin an immutable file ID for each open handle.

```zig
var reads = try client.downloadSession(gpa, .{
    .max_requests = 16,
    .max_bytes = 64 << 20,
});
defer reads.deinit();

try reads.read(id, offset, dest);
try reads.readRanges(&.{
    .{ .id = id, .start = a, .dest = first },
    .{ .id = id, .start = b, .dest = second },
});
```

Clamp requests at EOF. `read` and `readRanges` fill exactly the
destination length. Use disjoint buffers, even for overlapping file
ranges. Batches accept any order and merge overlapping or adjacent
ranges of the same file. `Download.ByteRange` uses an inclusive last
byte. Xorb chunk ranges use an exclusive end index.

The session limits simultaneous source calls and logical bytes in
flight. It splits oversized requests. Caller buffers, transport buffers,
decoder scratch and task storage are separate. A single read uses
preallocated slots. Batches can allocate descriptors.

Concurrent readers share overlapping bytes while a fill is active. A
free slot can fetch a missing prefix or suffix within the byte budget.
Waiters retry if the producer is canceled. Other errors propagate. Once
all readers finish, only the underlying source or a cache can serve a
later hit.

### Read a file while downloading it

When a whole-file download is already planned, share its destination
with range readers. Start one producer and route reads of that ID to the
same `Fill`. The caller owns the temporary file, opened empty with
`.read = true` and without append mode.

```zig
var fill: xet.Download.Fill = .{ .io = io, .file = file };
var job = try io.concurrent(xet.Download.Fill.run, .{
    &fill, &client, id, &buffer, .{},
});
defer _ = job.cancel(io) catch {};

try fill.read(offset, dest);
_ = try job.await(io);
```

The producer flushes the file. A read waits only for its bytes to reach
the file, including out-of-order positional writes. Use `try
fill.wait(offset, len)` to do your own positional I/O. There is no
second CAS request or decoded cache requirement. A distant read can wait
behind the write window. Use an independent range request when latency
matters more than duplicate traffic.

Early bytes are provisional. Check the producer result before trusting
them or publishing the file. With `.base` or `client.files`, readers
wait for verification because a failed reuse attempt can replace earlier
writes. Keep the fill and file alive until all tasks finish. If readers
are already waiting and the producer cannot start, call `fill.fail(err)`.

### Schedule requests yourself

Pass a `Download.Source` to `Download.init` to supply a backend. The
source writes exactly one inclusive interval into a borrowed writer. To
dispatch individual operations, use a sorted, gap-free run of ranges for
one ID.

```zig
var request = try xet.Download.Request.init(ranges);
while (try reads.next(&request)) |issued| {
    var op = issued;
    try op.run();
}
```

Dispatch each operation before asking for the next one. `next` can wait
for capacity or another reader. Null ends dispatch. Join all issued
operations before releasing the buffers, including on error.

For an event loop, use `poll` throughout the request. Keep the request
at a stable address. Each turn can issue work up to your own limit.

```zig
switch (try reads.poll(&request)) {
    .ready => |op| queue.appendAssumeCapacity(op),
    .pending => return,
    .done => return finishRead(),
}
```

`poll` starts no tasks and never waits for a slot, reader or lock. Retry
on a later turn, including after a completion. There is no wakeup
callback. A shared read copies bytes into waiting destinations during
completion. Only `.done` or an error from `poll` releases the request,
range descriptors and destinations.

Consume each operation exactly once. Run `try op.run()` on a worker or
fill `op.writer` yourself and call `try op.complete()`, `op.fail(err)`
or `op.cancel()`. Both `run` and `complete` consume the operation even
on error. Call `reads.cancel(&request)` to stop issuing work and detach
a waiting reader. Stop your backend before canceling issued operations,
then keep polling until the terminal result. Other readers can retry a
canceled source read.

## Cache decoded Xorbs

Attach a cache before starting workers. Use the same I/O runtime for the
cache and client. A hit can bypass the network, so authorize each open
and isolate caches by authorization scope. Retire a cache when access
changes.

```zig
var cache = try xet.Cache.init(gpa, io, .{
    .max_bytes = 128 << 20,
    .max_entries = 2048,
});
defer cache.deinit();
client.cache = &cache;
defer client.cache = null;

_ = try client.download(id, writer, .{});
try writer.flush();
```

For a writer, `download` already sends cached slices as a vector. To
hold the bytes for a reply, borrow them. A filesystem daemon can release
the borrow when its last I/O completes.

```zig
const opts: xet.Client.DownloadOptions = .{
    .range = .{ .start = first_byte, .end = last_byte },
};
if (try client.borrow(id, opts)) |hit| {
    var read = hit;
    defer read.release();
    try writer.writeVecAll(read.buffers());
} else {
    _ = try client.download(id, writer, opts);
}
try writer.flush();
```

Keep `read` at a stable address after taking its vector. Release it
exactly once, including on cancellation. A single run needs no
descriptor allocation.

- `client.borrow` can fetch missing data. It returns null when the cache
  is disabled or the plan needs streaming. A retry through `download`
  can fetch a second plan. Prefer `download` directly for large
  streaming transfers.

- `read.verified` is true for verified files and subranges borrowed from
  them. A partial fill requires a reconstruction plan and cannot publish
  a verified file entry. A whole-file check can reuse decoded runs
  across files.

- For verified hits only, `cache.get` lends one contiguous slice and
  `cache.borrow` can span runs. `cache.write` leaves the writer
  untouched on a miss. `cache.getPrefix(ids, views)` stops at the first
  miss or multi-run file. Provide at least one slot per ID and call
  `xet.Cache.View.releaseAll` on the returned prefix.

- `max_bytes` covers decoded data and frame offsets, including
  reservations. `max_entries` limits runs and the number of terms in an
  admitted plan. Repeated slices can share one reservation even when
  other terms appear between them. Metadata and worker scratch cost
  extra. Oversized plans or a fully pinned cache can fall back to
  streaming. `cache.stats()` reports usage and hits.

- `.retain = false` shares active fills and drops runs after the last
  release. Leave `client.cache` null to disable the decoded cache. A
  `Download` session can still share in-flight reads. Custom chunking
  bypasses the cache.

A custom backend can use `cache.borrowPlan` or `cache.tryConsume` with a
`Download.File.Plan`, a `Download.File.Opener` and `Cache.ReadOptions`.
A null result requests the ordinary streaming path. A successful borrow
can outlive the plan.

A `Download.File.Plan` borrows its terms, locations and URLs. Keep them
immutable until the last read finishes. Each reader has its own lookup
state. Use `plan.dupe(allocator)` for a detached copy or `client.getPlan`
for an owned HTTP reconstruction.

```zig
var owned = try client.getPlan(id, null);
defer owned.deinit(client.allocator);
const n = try owned.plan.write(allocator, client.opener(), sink);
```

For a custom backend, `xet.Download.File.reuseOffsets(allocator, old,
target)` matches two slices of `Download.File.Term` without fetching
data. Each target term gets a byte offset from the start of `old` or
`null` for a miss. Free the slice with the same allocator. The call
returns `null` if nothing matches. A prefix or suffix can match a larger
term. An interior slice would need individual chunk sizes. Verify the
assembled file against its expected ID.

## Read an immutable pack

Build a pack from one `xet.Pack.Entry` per distinct file ID. The client
verifies the files and atomically replaces the named pack on success.
Use one job for a serial fill. Each worker batches small files in a 64
KiB buffer and streams larger files.

```zig
try client.createPack(dir, "checkpoint.pack", entries, 4);
```

Opening a pack checks the directory checksum. Payload bytes are trusted
local data. Keep each generation immutable while readers use it.

For borrowed slices, keep a read-only mapping alive through the last
use. `getMany` fills results in request order. Missing IDs produce null.

```zig
const pack = try xet.Pack.open(mapped_bytes);
const bytes = try pack.get(id) orelse return error.CacheMiss;
try writer.writeAll(bytes);
```

For positional reads, open the file once and cap the directory
allocation. The caller owns the file handle. The optional fallback
serves missing IDs in the same authorization scope. A short local read
fails.

```zig
var local = try xet.Pack.File.init(gpa, io, file, .limited(64 << 20));
defer local.deinit(gpa);
local.fallback = client.source();

var reads = try xet.Download.init(gpa, io, local.source(), .{});
defer reads.deinit();
try reads.read(id, offset, dest);
```

To schedule storage yourself, `local.index.get(id)` and `getMany`
resolve 64-bit offsets and byte lengths. For a caller-owned index, read
`Pack.Index.header_size` bytes. Use `Pack.Index.byteLen(header,
file_size)` to size the prefix from offset zero. Keep that prefix alive
while using `Pack.Index.open(prefix, file_size)`.

To build a pack from a custom source, use `xet.Pack.create(gpa, io, dir,
name, entries, source, jobs)`. The source's public `downloadMany` method
receives `[]const xet.Download.Output`. It must verify each file ID and
finish using all writers before returning. Calls can overlap across
jobs. The pack checks the byte counts.

## Keep a chunk manifest

Upload and whole-file download options accept a caller-owned `.chunks`
list. Use the same allocator as the transfer. Here `gpa` is the client
allocator and `saveManifest` is an application callback. Discard newly
appended entries on failure and clear the list between files.

```zig
var chunks: std.ArrayList(xet.hash.Node) = .empty;
defer chunks.deinit(gpa);

const file = try client.upload(reader, .{
    .pack = .{ .chunks = &chunks, .sha256 = false },
});
try saveManifest(file.file_hash, chunks.items);
```

Set `.pack.sha256 = false` when the destination needs only the Xet ID.
Requesting chunk hashes on download requires reconstruction even on a
verified file hit. For offline scans, use `xet.chunker.Chunker` or
`xet.chunker.Iterator`. A normal HTTP reconstruction does not include
expected chunk hashes.

For a large replacement, call `try session.tryRewrite(file, size,
previous_id, scratch)` before scanning if you can upload immediately.
Pass `&.{}` for session-managed scratch. A result means the file was
queued. On `null`, scan the file and pass `.data = result.data` to
`addFile`. The session keeps at most one old plan for that call.

With scanned data, `.chunks` supplies the complete trusted file in
memory and `.nodes` reads only missing chunks. Use matching chunk
boundaries and hashes. The scan determines the size in both cases. Only
`.nodes` uses `.base`, the previous file ID at this destination. Keep
scratch separate from nodes. It may overlap borrowed chunks, which need
no scratch. With `.none`, Xet reads the file normally.

On a chunk lookup miss, the client can ask the CAS for the previous
reconstruction. It first checks Xorbs at the same distance from either
end of the file. After a prepend, it can also re-chunk up to four chunks
at the old start to verify and reuse the tail of the first Xorb.

In the gaps, the client searches the scanned nodes for relocated Xorbs.
A match requires the same chunk count, decoded length and Xorb hash.
This search has a per-file work limit and needs no extra file reads or
CAS requests. Remaining gaps use normal chunk deduplication.

For a range, both HTTP and custom upload sessions accept the original
byte offset and the ordered nodes for that range.

```zig
var file: xet.Upload.File = undefined;
try session.beginFile(&file);
defer file.deinit();
try file.writeIndexed(io, source_file, offset, nodes);
_ = try file.finish();
```

The index must describe the intended data at chunk boundaries. Xet looks
up stored runs, then reads and verifies the gaps before packing them. A
hit uses the supplied hashes without reading the corresponding local
bytes. Keep the source stable and the input nodes separate from any
output `.chunks` list. Reusing a stored run skips the optional
whole-file SHA-256.

## Combine chunk ranges

Use `xet.hash.Aggregator` for one ordered stream. For independent
ranges, keep a `Subtree` for each run of complete chunks. Mark only the
actual file edges. The caller must supply adjacent ranges in file order.
Re-chunk across an edit until the boundaries match before reusing a
suffix.

```zig
const Subtree = xet.hash.Subtree;
var left = try Subtree.init(gpa, prefix, .{ .at_start = true });
defer left.deinit(gpa);
var right = try Subtree.init(gpa, suffix, .{ .at_end = true });
defer right.deinit(gpa);

var joined = try left.concat(gpa, &right);
defer joined.deinit(gpa);
const id = joined.fileHash().?;
```

`concat` preserves both summaries. Use `try left.append(gpa, &right)` to
replace the left one. Both `root()` and `fileHash()` return `null` until
both file edges are known. With repeated hashes a range can retain all
its nodes. Build in batches to limit temporary storage for large inputs.

## Write to a custom store

Implement `xet.Store.put_fn` for Xorbs and shards. The object bytes are
borrowed for the duration of the call. A bounded session can overlap
storage writes with ingestion. Use `xet.Store.Kind` for `item.kind` and
`xet.Upload.Compression` for the file's `compression` option. It defaults
to `.auto` just like HTTP uploads.

```zig
var upload = try xet.Upload.initConcurrent(gpa, io, destination, .{
    .max_requests = 4,
    .max_bytes = 16 << 20,
});
defer upload.deinit();

for (readers, 0..) |reader, i| _ = try upload.addReader(i, reader, .{});
try upload.finish();
```

HTTP and custom sessions both use `xet.Upload.File`. A helper taking
`*xet.Upload.File` can stream bytes, write indexed ranges or reuse runs
with either destination. To continue after `xet.Scan.prefix`, call
`upload.addPrefixed(i, reader, prefix.chunks, prefix.tail, .{})`.

The last argument to `initConcurrent` is the same `xet.Upload.Limits`
used by HTTP uploads. The limits bound queued Xorb writes in addition to
the open Xorb. With manual dispatch, the caller controls when to drain
the queue. Writes may finish out of order. `finish` and `flushBatch`
wait for them before publishing shards. A failure can leave unreferenced
Xorbs at the destination. Set `upload.external_source` before adding
files to supply a deduplication index, or pass `.dedup_source = .init(&index)`
to `xet.Upload.init`.

### Reuse existing chunks and dispatch writes

If a trusted snapshot proves a file unchanged, carry its ID forward. For
a partial edit, reuse runs from Xorbs already at the destination. Both
HTTP and custom upload files support `reuse`. This example uses a custom
store and dispatches the resulting operations on the caller's thread.

```zig
var upload = xet.Upload.init(gpa, destination, .{ .compute = .{ .io = io } });
defer upload.deinit();

var file: xet.Upload.File = undefined;
try upload.beginFile(&file, file_index, .{});
defer file.deinit();
try file.reuse(prefix);
try file.write(changed_bytes);
try file.reuse(suffix);
const result = try file.finish();

try upload.close();
while (upload.next()) |issued| {
    var op = issued;
    try op.run();
}
try upload.finish();
return result.file_hash;
```

A `xet.Upload.Run` names a Xorb, its starting chunk and the matching
nodes. Splice only at chunk boundaries of the new file. After an
insertion or deletion, wait for the chunker to resynchronize before
reusing a suffix. Direct reuse computes the Xet ID and segment checks
but omits the optional SHA-256.

One producer owns planning and dispatch. Drain work during ingestion as
well as after `close` to bound queued memory. With `next`, `finish`
publishes the shards synchronously. Drain and retry if `flushBatch`
returns `error.PendingOperations`.

To schedule **all** writes yourself, use `upload.poll()` on a session
created with `Upload.init`. It returns the same three states as
`Download.poll`. Before `close`, an empty queue means `.pending`. After
`close` and successful completion of all data operations, it encodes and
yields one shard at a time. Polling can allocate and encode metadata but
never calls the store. Stop at `.done` without calling `finish`.

Use `try op.run()` or write `op.work.store` yourself and call
`op.complete()`. A `.reference` needs only completion. Set
`.report_references = false` to skip it. The payload is borrowed until
completion. On failure or cancellation, stop using it and call
`op.fail(err)` or `op.cancel()`. Finish or cancel every issued operation
before releasing the session. Polling reports the first error after
those operations drain. Writes already stored are not rolled back.

## Restore from a shard

Build one index over immutable shard bytes. Each plan owns its metadata
and can outlive the index. `manifest.runs()` yields borrowed
`xet.Upload.Run` values in file order. A restore cursor uses an optional
`Download.File.Base` to find chunks already present locally.

```zig
const index = try xet.Manifest.Index.init(shard_bytes);
var manifest = try index.plan(gpa, id);
defer manifest.deinit(gpa);

var cursor = try manifest.cursor(gpa, base);
defer cursor.deinit();
while (try cursor.next()) |issued| {
    var op = issued;
    defer op.deinit();
    switch (op) {
        .copy => |copy| try copy.write(try localBytes(copy.source), writer),
        .fetch => |*fetch| _ = try fetch.write(gpa, opener, writer),
    }
}
try writer.flush();
```

Here `localBytes` reads the application's base match. `copy.write`
checks its size and hash. Preserve local data needed by later copies
when updating in place. Pass `null` as the base to fetch every chunk.

Shard plans identify Xorbs by hash and have empty URLs. Supply an opener
that understands those hashes, or set `cursor.resolver` to provide
locations for missing runs. Returning null selects the plan location. A
resolved URL must remain valid through the fetch.
`Download.File.Frames.range` converts a half-open chunk range into an
inclusive byte range in the encoded object.

## Choose chunk boundaries

The same bytes can have different Xet IDs with different chunk
boundaries. Leave `.strategy` unset for Hub downloads. The stored frames
include the original boundaries, even when the uploader used a custom
detector.

If a custom source splits the bytes differently, pass the original
strategy when streaming. On an ID mismatch, a complete output buffer, a
pinned cache view or a readable positional worker output also allows a
local check with the default chunker. This never reopens the source. For
fixed boundaries use `var fixed = try xet.chunker.Fixed.init(16 << 10);`
and `fixed.strategy()`.

A custom detector only needs a public `next` method. This one cuts at
newlines.

```zig
const Lines = struct {
    delimiter: u8 = '\n',

    pub fn next(self: *@This(), _: []const u8, input: []const u8) !?usize {
        const i = std.mem.findScalar(u8, input, self.delimiter) orelse return null;
        return i + 1;
    }
};

var lines: Lines = .{};
const strategy = xet.chunker.Strategy.init(&lines);
const file = try client.upload(reader, .{ .pack = .{ .strategy = strategy } });
_ = try client.download(file.file_hash, writer, .{});
try writer.flush();
```

The first slice holds earlier bytes of the current chunk. Return a
positive offset in the new input or `null` to continue. Xet cuts at 128
KiB and calls an optional public `reset()` before a file and after every
chunk. Keep the detector alive and at a stable address. If you override
`.strategy` on download, give each active file its own detector. These
files skip the decoded cache and local base reuse and are verified
independently.

## Share an execution budget

Independent calls can share a single limit. Attach the same budget to
clients using the same transfer runtime before starting work. Keep it at
a stable address until every client is done. No allocation or cleanup is
required for the budget itself.

```zig
var cpu: std.Io.Threaded = .init(gpa, .{
    .async_limit = .limited(4),
    .concurrent_limit = .limited(4),
});
defer cpu.deinit();

var budget: xet.Budget = .{
    .requests = 16,
    .compute = .{ .io = cpu.io(), .lanes = 4 },
    .staging_bytes = 128 << 20,
};
reader.budget = &budget;
writer.budget = &budget;

var upload = try writer.uploadSession(gpa, .{});
defer upload.deinit();
_ = try upload.addReader(source);
try reader.downloadManyConcurrent(outputs, null);
for (outputs) |out| try out.writer.flush();
try upload.finish();
```

- `requests` defaults to 16. A slot covers one HTTP attempt through
  response close. Plans, range reads, lookups, Xorbs and shards all
  count. Retry delays release the slot. Speculative lookups always leave
  room for a required request. Close borrowed readers promptly,
  especially before starting another request with a single slot.

- `compute` selects the runtime for chunking, hashing and verification.
  HTTP defaults to the transfer runtime. For a local scan, pass
  `.compute = budget.compute`. A separate compute runtime keeps indexed
  reads on the file runtime and parallelizes only their hashing.

- `lanes` limits how many tasks share one batch, including the caller.
  The default and maximum are eight, or four for a group of decoded
  frames. Values below two keep a batch serial. Batches smaller than
  `min_bytes` (default 512 KiB) also stay serial. Separate batches,
  read-ahead and transfers can overlap. Use the runtime to bound the
  total number of background tasks.

- `staging_bytes` defaults to 128 MiB. Queued Xorbs charge their encoded
  size until reaped. Downloads return staging as workers finish or
  ordered ranges are consumed. If space is tight, a transfer shrinks its
  window or streams synchronously. Zero disables this staging. Decoded
  cache entries, retained buffers, reuse buffers, the Xorb being packed,
  metadata, transport and caller buffers have separate lifetimes. Use a
  bounded allocator for a hard allocation limit.

Use thread-safe allocators and callbacks for concurrent work. Configure
limits once before starting workers. Separate credentials and caches
remain independent when clients share a budget.

For a custom store, set `upload.compute` after `Upload.initConcurrent`
or pass `.compute` to `Upload.init`. This leaves storage scheduling with
its original runtime. `std.Io.async` may execute inline. Joining a
threaded job can block the caller. Keep blocking work off a
latency-sensitive event loop.

## Observe transfers

Attach counters before starting work. Share them across clients for one
total, or give each client its own. Leave `client.stats` null to disable
accounting. The counters need no allocator or cleanup.

```zig
var stats: xet.Stats = .{};
client.stats = &stats;

_ = try client.download(id, writer, .{});
const bytes = stats.snapshot();
std.debug.print("{d} verified, {d} reused, {d} received\n", .{
    bytes.verified, bytes.reused, bytes.received,
});
```

A UI can call `stats.snapshot()` from another task. Fields are sampled
independently. On threaded targets, read an individual counter with
`stats.logical.load(.monotonic)`. Keep the counters alive at the same
address until all operations finish.

- `logical` tracks bytes packed or restored. A failed file can roll back
  its progress. Finishing an upload file precedes shard publication.
  Duplicate whole-file destinations count separately. Overlapping range
  requests count the intervals passed to the client after merging.

- `reused` counts bytes served from local bases, cached runs or other
  outputs. `verified` counts bytes covered by a verified file ID,
  including cached slices. An ordinary range response does not establish
  a file ID.

- `deduplicated` counts upload bytes referenced instead of newly packed,
  including matches found before sealing a batch. For custom stores set
  `upload.stats` on an `xet.Upload` to track packing and deduplication.

- `sent` counts flushed Xorb and shard bodies. `received` counts
  consumed Xorb data and successful shard lookup bodies. Retries count
  again. These exclude JSON, headers and transport overhead.
  `active_requests` includes metadata requests and open responses.

## Development

```sh
zig build test
zig build test -Doptimize=ReleaseSafe
zig fmt --check src tests bench build.zig
zig build docs
```

Run `zig build bench` for the [benchmark suite and regression checks](bench/README.md).
